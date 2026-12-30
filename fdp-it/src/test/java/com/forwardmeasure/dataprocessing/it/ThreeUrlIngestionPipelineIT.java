package com.forwardmeasure.dataprocessing.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.forwardmeasure.dataprocessing.api.Backend;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ErrorPolicy;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.api.SchemaResolver;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.compiler.FdpCoreBindings;
import com.forwardmeasure.dataprocessing.connectors.camel.FdpCamelBindings;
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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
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
 * End-to-end 3-URL contract-driven ingestion IT against real {@code
 * forwardmeasure/opensearch:3.10.1}, Flink 2.2.1, and Apache Camel 4.23.0:
 *
 * <ul>
 *   <li><b>URL 1 (input data):</b> WorldCheck ISO-8859-1 TSV ingested via {@code ReadFromCamel}
 *       with {@code delimited_to_json} 1-to-N fan-out.
 *   <li><b>URL 2 (input schema):</b> external JSON Schema Draft 2020-12 resolved at plan time and
 *       pinned into {@link FdpExecutionPlan#specDigest()}.
 *   <li><b>URL 3 (output schema):</b> external OpenSearch {@code dynamic: strict} mapping with
 *       nested {@code names: [{value, name_type}]} and {@code identifiers: [{value, scheme}]}.
 * </ul>
 */
@Testcontainers(disabledWithoutDocker = true)
class ThreeUrlIngestionPipelineIT {

  @Container
  static final OpenSearchContainer<?> OPENSEARCH =
      new OpenSearchContainer<>(
              DockerImageName.parse("forwardmeasure/opensearch:3.10.1")
                  .asCompatibleSubstituteFor("opensearchproject/opensearch"))
          .withEnv("DISABLE_SECURITY_PLUGIN", "true");

  @TempDir Path tempDir;

  @Test
  void ingestsWorldCheckThroughThreeUrlsToNestedOpenSearchWithDlqAndIdempotentReplay()
      throws Exception {
    Path inDir = tempDir.resolve("input");
    Path schemaDir = tempDir.resolve("schemas");
    Files.createDirectories(inDir);
    Files.createDirectories(schemaDir);

    // URL 1: WorldCheck ISO-8859-1 TSV (2 valid rows + 1 invalid category row)
    Files.writeString(
        inDir.resolve("worldcheck.tsv"),
        "UID\tLAST NAME\tFIRST NAME\tALIAS\tCATEGORY\n"
            + "wc-1\tSmith\tJosé\tJ. Smith\tindividual\n"
            + "wc-2\tAcme Holdings\t\tAcme Ltd\torganization\n"
            + "wc-bad\tUnknown Co\t\t\tinvalid_cat\n",
        Charset.forName("ISO-8859-1"));

    // URL 2: input JSON Schema Draft 2020-12
    Path inputSchema = schemaDir.resolve("worldcheck-input.schema.json");
    Files.writeString(
        inputSchema,
        """
        {
          "$schema": "https://json-schema.org/draft/2020-12/schema",
          "type": "object",
          "required": ["UID", "LAST NAME", "CATEGORY"],
          "properties": {
            "UID": { "type": "string", "minLength": 1 },
            "LAST NAME": { "type": "string" },
            "CATEGORY": { "type": "string", "enum": ["individual", "organization", "vessel"] }
          }
        }
        """,
        StandardCharsets.UTF_8);

    // URL 3: output OpenSearch mapping (dynamic: strict, nested names & identifiers)
    Path outputSchema = schemaDir.resolve("party-opensearch-mapping.json");
    Files.writeString(
        outputSchema,
        """
        {
          "mappings": {
            "dynamic": "strict",
            "properties": {
              "party_id": { "type": "keyword" },
              "category": { "type": "keyword" },
              "names": {
                "type": "nested",
                "dynamic": "strict",
                "properties": {
                  "value": { "type": "text" },
                  "name_type": { "type": "keyword" }
                }
              },
              "identifiers": {
                "type": "nested",
                "dynamic": "strict",
                "properties": {
                  "value": { "type": "keyword" },
                  "scheme": { "type": "keyword" }
                }
              }
            }
          }
        }
        """,
        StandardCharsets.UTF_8);

    String baseUrl = OPENSEARCH.getHttpHostAddress();
    String index = "fdp-party-3url-it";
    String inputSchemaUrl = inputSchema.toUri().toString();
    String outputSchemaUrl = outputSchema.toUri().toString();

    String yaml =
        """
        pipeline:
          transforms:
            - type: ReadFromCamel
              name: ReadWc
              config:
                uri: "file://%s?noop=true&antInclude=worldcheck.tsv&charset=ISO-8859-1"
                max_records: 50
                poll_timeout_ms: 500
                schema:
                  payload: STRING
                post_steps:
                  - type: delimited_to_json
                    delimiter: "\\t"
            - type: ValidateJsonSchema
              name: CheckInput
              input: ReadWc
              config:
                input_schema_url: "%s"
                error_handling:
                  output: dlq
            - type: TransformPayload
              name: ToParty
              input: CheckInput
              config:
                schema:
                  payload: STRING
                steps:
                  - type: jq
                    expression: '{party_id: .UID, category: (.CATEGORY | ascii_upcase), names: ([{value: (if (."FIRST NAME" | length) > 0 then (."FIRST NAME" + " " + ."LAST NAME") else ."LAST NAME" end), name_type: "PRIMARY"}] + (if (.ALIAS | length) > 0 then [{value: .ALIAS, name_type: "ALIAS"}] else [] end)), identifiers: [{value: .UID, scheme: "WORLDCHECK"}]}'
            - type: WriteToOpenSearch
              name: OsSink
              input: ToParty
              config:
                url: "%s"
                index: "%s"
                id_field: "party_id"
                batch_size: 2
                output_schema_url: "%s"
            - type: WriteToText
              name: DlqOut
              input: CheckInput.dlq
              config:
                path: "%s"
        """
            .formatted(
                inDir,
                inputSchemaUrl,
                baseUrl,
                index,
                outputSchemaUrl,
                tempDir.resolve("dlq-3url"));

    SecretResolver secrets = SecretResolver.fromMap(Map.of());
    SchemaResolver schemaResolver = SchemaResolver.standard(schemaDir, secrets);
    PipelineSpec spec =
        new PipelineSpec(
            FdpPlanner.API_VERSION,
            "worldcheck-3url",
            "tenant-a",
            ExecutionMode.BOUNDED,
            DeliverySemantics.EXACTLY_ONCE,
            new ErrorPolicy("dlq", 0.5, true),
            1,
            yaml,
            Backend.AUTO);

    FdpExecutionPlan plan = new FdpPlanner(schemaResolver).plan(spec);
    assertTrue(plan.resolvedSchemas().containsKey(inputSchemaUrl));
    assertTrue(plan.resolvedSchemas().containsKey(outputSchemaUrl));
    assertEquals(64, plan.resolvedSchemas().get(inputSchemaUrl).sha256().length());
    assertEquals(64, plan.resolvedSchemas().get(outputSchemaUrl).sha256().length());

    FdpOpenSearchBindings.provisionAll(plan.beamPlan().nodes(), secrets, schemaResolver, null);
    Map<String, NodeBinding> bindings = new LinkedHashMap<>(FdpCoreBindings.all(schemaResolver));
    bindings.putAll(FdpFileBindings.all(tempDir));
    bindings.putAll(FdpCamelBindings.all(secrets, tempDir));
    bindings.putAll(FdpOpenSearchBindings.all(secrets, schemaResolver));

    // Run twice to verify idempotent _id replay against nested dynamic:strict mapping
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

    ObjectMapper mapper = com.forwardmeasure.core.api.JsonTrees.mapper();
    HttpResponse<String> countResp =
        http.send(
            HttpRequest.newBuilder(URI.create(baseUrl + "/" + index + "/_count")).GET().build(),
            HttpResponse.BodyHandlers.ofString());
    assertEquals(200, countResp.statusCode());
    assertEquals(2, mapper.readTree(countResp.body()).path("count").asInt());

    HttpResponse<String> docResp =
        http.send(
            HttpRequest.newBuilder(URI.create(baseUrl + "/" + index + "/_doc/wc-1")).GET().build(),
            HttpResponse.BodyHandlers.ofString());
    assertEquals(200, docResp.statusCode());
    JsonNode src = mapper.readTree(docResp.body()).path("_source");
    assertEquals("INDIVIDUAL", src.path("category").asText());
    assertEquals("José Smith", src.path("names").get(0).path("value").asText());
    assertEquals("PRIMARY", src.path("names").get(0).path("name_type").asText());
    assertEquals("J. Smith", src.path("names").get(1).path("value").asText());
    assertEquals("ALIAS", src.path("names").get(1).path("name_type").asText());
    assertEquals("wc-1", src.path("identifiers").get(0).path("value").asText());
    assertEquals("WORLDCHECK", src.path("identifiers").get(0).path("scheme").asText());

    List<String> dlqLines;
    try (var s = Files.list(tempDir)) {
      dlqLines =
          s.filter(p -> p.getFileName().toString().startsWith("dlq-3url"))
              .flatMap(
                  p -> {
                    try {
                      return Files.readAllLines(p, StandardCharsets.UTF_8).stream();
                    } catch (Exception e) {
                      throw new RuntimeException(e);
                    }
                  })
              .toList();
    }
    String dlqText = String.join("\n", dlqLines);
    assertTrue(dlqText.contains("JSON_SCHEMA_INVALID"));
    assertTrue(dlqText.contains("invalid_cat"));
  }
}
