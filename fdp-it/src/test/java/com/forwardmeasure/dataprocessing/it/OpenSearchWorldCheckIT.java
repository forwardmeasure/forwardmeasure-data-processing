package com.forwardmeasure.dataprocessing.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.dataprocessing.api.Backend;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ErrorPolicy;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.compiler.FdpCoreBindings;
import com.forwardmeasure.dataprocessing.connectors.files.FdpFileBindings;
import com.forwardmeasure.dataprocessing.connectors.opensearch.FdpOpenSearchBindings;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import com.forwardmeasure.dataprocessing.runtime.flink.FdpFlinkRuntime;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.opensearch.testcontainers.OpenSearchContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * End-to-end Testcontainers OpenSearch integration test using the cached {@code
 * forwardmeasure/opensearch:3.10.1} image (zero Mockito): WorldCheck ISO-8859-1 TSV ->
 * NormalizeFields -> ValidateContract -> WriteToOpenSearch (_bulk + strict mapping + idempotent
 * replay).
 */
@Testcontainers(disabledWithoutDocker = true)
class OpenSearchWorldCheckIT {

  @Container
  static final OpenSearchContainer<?> OPENSEARCH =
      new OpenSearchContainer<>(
              DockerImageName.parse("forwardmeasure/opensearch:3.10.1")
                  .asCompatibleSubstituteFor("opensearchproject/opensearch"))
          .withEnv("DISABLE_SECURITY_PLUGIN", "true");

  @TempDir Path tempDir;

  @Test
  void indexesWorldCheckWithStrictMappingAndIdempotentReplay() throws Exception {
    Path tsv = tempDir.resolve("worldcheck.tsv");
    Files.writeString(
        tsv,
        "UID\tLAST NAME\tFIRST NAME\tCATEGORY\n"
            + "wc-1\tSmith\tJosé\tindividual\n"
            + "wc-2\tIvanov\tPetr\tindividual\n"
            + "wc-3\tAcme Holdings\t\torganization\n"
            + "wc-4\tMV Example Star\t\tvessel\n",
        Charset.forName("ISO-8859-1"));

    Path settings = tempDir.resolve("wc-settings.json");
    Files.writeString(
        settings,
        """
        {
          "mappings": {
            "dynamic": "strict",
            "properties": {
              "UID": { "type": "keyword" },
              "LAST NAME": { "type": "text" },
              "FIRST NAME": { "type": "text" },
              "CATEGORY": { "type": "keyword" }
            }
          }
        }
        """);

    String baseUrl = OPENSEARCH.getHttpHostAddress();
    String index = "fdp-worldcheck-it";
    String yaml =
        """
        pipeline:
          transforms:
            - type: ReadDelimitedFile
              name: ReadWc
              config:
                path: "worldcheck.tsv"
                delimiter: "\\t"
                charset: "ISO-8859-1"
                schema:
                  UID: STRING
                  "LAST NAME": STRING
                  "FIRST NAME": STRING
                  CATEGORY: STRING
            - type: NormalizeFields
              name: Norm
              input: ReadWc
              config:
                rules:
                  UID: trim
                  CATEGORY: upper
            - type: WriteToOpenSearch
              name: OsSink
              input: Norm
              config:
                url: "%s"
                index: "%s"
                id_field: "UID"
                batch_size: 2
                index_settings_file: "%s"
        """
            .formatted(baseUrl, index, settings);

    PipelineSpec spec =
        new PipelineSpec(
            FdpPlanner.API_VERSION,
            "wc-to-opensearch",
            "tenant-a",
            ExecutionMode.BOUNDED,
            DeliverySemantics.EXACTLY_ONCE,
            new ErrorPolicy("dlq", 0.0, true),
            1,
            yaml,
            Backend.AUTO);
    FdpExecutionPlan plan = new FdpPlanner().plan(spec);
    SecretResolver secrets = SecretResolver.fromMap(Map.of());
    FdpOpenSearchBindings.provisionAll(plan.beamPlan().nodes(), secrets, null, tempDir);
    Map<String, NodeBinding> bindings = new LinkedHashMap<>(FdpCoreBindings.all());
    bindings.putAll(FdpFileBindings.all(tempDir));
    bindings.putAll(FdpOpenSearchBindings.all(secrets));

    // Run twice to verify idempotent _id replay & ensureIndex reuse
    assertEquals(
        PipelineResult.State.DONE,
        FdpFlinkRuntime.run(plan, bindings, "[local]", 5_000L).waitUntilFinish());
    assertEquals(
        PipelineResult.State.DONE,
        FdpFlinkRuntime.run(plan, bindings, "[local]", 5_000L).waitUntilFinish());

    HttpClient http = HttpClient.newHttpClient();
    http.send(
        HttpRequest.newBuilder(URI.create(baseUrl + "/" + index + "/_refresh"))
            .POST(HttpRequest.BodyPublishers.noBody())
            .build(),
        HttpResponse.BodyHandlers.discarding());

    HttpResponse<String> countResp =
        http.send(
            HttpRequest.newBuilder(URI.create(baseUrl + "/" + index + "/_count")).GET().build(),
            HttpResponse.BodyHandlers.ofString());
    assertEquals(200, countResp.statusCode());
    JsonNode countJson = com.forwardmeasure.core.api.JsonTrees.mapper().readTree(countResp.body());
    assertEquals(4, countJson.path("count").asInt());

    HttpResponse<String> docResp =
        http.send(
            HttpRequest.newBuilder(URI.create(baseUrl + "/" + index + "/_doc/wc-1")).GET().build(),
            HttpResponse.BodyHandlers.ofString());
    assertEquals(200, docResp.statusCode());
    JsonNode src =
        com.forwardmeasure.core.api.JsonTrees.mapper().readTree(docResp.body()).path("_source");
    assertEquals("José", src.path("FIRST NAME").asText());
    assertEquals("INDIVIDUAL", src.path("CATEGORY").asText());
    assertTrue(src.has("LAST NAME"));
  }

  @Test
  void routesPermanentBulkItemFailureToDlqAsErrorRecord() throws Exception {
    String baseUrl = OPENSEARCH.getHttpHostAddress();
    String index = "fdp-bulk-dlq-it";
    String settingsJson =
        """
        {
          "mappings": {
            "dynamic": "strict",
            "properties": {
              "id": { "type": "keyword" },
              "count": { "type": "integer" }
            }
          }
        }
        """;
    FdpOpenSearchBindings.ensureIndex(baseUrl, index, settingsJson, null, null);

    // No output_schema_url / index_settings_* -> bypasses pre-flight check so OpenSearch itself
    // rejects "not-a-number" in _bulk with HTTP 400 mapper_parsing_exception while indexing "ok-1".
    String yaml =
        """
        pipeline:
          transforms:
            - type: Create
              name: Docs
              config:
                elements:
                  - { id: "ok-1", count: "42" }
                  - { id: "bad-1", count: "not-a-number" }
            - type: WriteToOpenSearch
              name: OsSink
              input: Docs
              config:
                url: "%s"
                index: "%s"
                id_field: "id"
                batch_size: 2
                max_retries: 0
                error_handling:
                  output: dlq
            - type: WriteToText
              name: DlqOut
              input: OsSink.dlq
              config:
                path: "%s"
        """
            .formatted(baseUrl, index, tempDir.resolve("os-dlq"));

    PipelineSpec spec =
        new PipelineSpec(
            FdpPlanner.API_VERSION,
            "os-bulk-dlq",
            "tenant-a",
            ExecutionMode.BOUNDED,
            DeliverySemantics.AT_LEAST_ONCE,
            new ErrorPolicy("dlq", 1.0, true),
            1,
            yaml,
            Backend.AUTO);
    FdpExecutionPlan plan = new FdpPlanner().plan(spec);
    Map<String, NodeBinding> bindings = new LinkedHashMap<>(FdpCoreBindings.all());
    bindings.putAll(FdpFileBindings.all(tempDir));
    bindings.putAll(FdpOpenSearchBindings.all(SecretResolver.fromMap(Map.of())));

    assertEquals(
        PipelineResult.State.DONE,
        FdpFlinkRuntime.run(plan, bindings, "[local]", 5_000L).waitUntilFinish());

    HttpClient http = HttpClient.newHttpClient();
    http.send(
        HttpRequest.newBuilder(URI.create(baseUrl + "/" + index + "/_refresh"))
            .POST(HttpRequest.BodyPublishers.noBody())
            .build(),
        HttpResponse.BodyHandlers.discarding());
    HttpResponse<String> countResp =
        http.send(
            HttpRequest.newBuilder(URI.create(baseUrl + "/" + index + "/_count")).GET().build(),
            HttpResponse.BodyHandlers.ofString());
    assertEquals(
        1,
        com.forwardmeasure.core.api.JsonTrees.mapper()
            .readTree(countResp.body())
            .path("count")
            .asInt());

    String dlqJoined;
    try (var files = Files.list(tempDir)) {
      dlqJoined =
          files
              .filter(p -> p.getFileName().toString().startsWith("os-dlq"))
              .flatMap(
                  p -> {
                    try {
                      return Files.readAllLines(p).stream();
                    } catch (Exception e) {
                      throw new RuntimeException(e);
                    }
                  })
              .filter(l -> !l.isBlank())
              .reduce("", (a, b) -> a + "\n" + b);
    }
    assertTrue(dlqJoined.contains("OPENSEARCH_BULK_REJECTED"), dlqJoined);
    assertTrue(dlqJoined.contains("mapper_parsing_exception"), dlqJoined);
    assertTrue(dlqJoined.contains("bad-1"), dlqJoined);
  }
}
