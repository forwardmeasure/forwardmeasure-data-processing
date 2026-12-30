package com.forwardmeasure.dataprocessing.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.dataprocessing.api.Backend;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ErrorPolicy;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.compiler.FdpCoreBindings;
import com.forwardmeasure.dataprocessing.connectors.camel.FdpCamelBindings;
import com.forwardmeasure.dataprocessing.connectors.camel.FdpKameletCatalog;
import com.forwardmeasure.dataprocessing.connectors.files.FdpFileBindings;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import com.forwardmeasure.dataprocessing.runtime.flink.FdpFlinkRuntime;
import com.sun.net.httpserver.HttpServer;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Verifies the Apache Camel Kamelet architecture ({@code camel-kamelets:4.23.0}):
 *
 * <ul>
 *   <li>Every curated Kamelet in {@link FdpKameletCatalog#DEFAULT_ALLOWED_KAMELETS} loads cleanly
 *       from {@code camel-kamelets:4.23.0} with real JSON Schema metadata.
 *   <li>Allowlist, role ({@code source}/{@code sink}), JSON Schema validation, and {@code
 *       secret://} hygiene reject bad configs before execution.
 *   <li>End-to-end Flink 2.2.1 execution through the real {@code http-sink} Kamelet (hitting an
 *       embedded JDK {@link HttpServer}).
 *   <li>{@code allowedRoot} confines {@code file:} URIs against worker path traversal.
 *   <li>No silent 1,000-row truncation: 1,050 rows stream through with no {@code max_records} cap.
 * </ul>
 */
class KameletConnectorIT {

  @TempDir Path tempDir;

  @Test
  void validatesCuratedKameletCatalogAndEnforcesAllowlistRoleSchemaAndSecrets() {
    // 1. Every single curated Kamelet actually exists in camel-kamelets:4.23.0
    for (String name : FdpKameletCatalog.DEFAULT_ALLOWED_KAMELETS) {
      FdpKameletCatalog.KameletMetadata meta =
          FdpKameletCatalog.load(name, FdpKameletCatalog.DEFAULT_ALLOWED_KAMELETS);
      assertFalse(meta.definitionJson().isBlank(), name + " must declare JSON schema definition");
      assertFalse(meta.type().isBlank(), name + " must declare source/sink/action type");
    }

    // 2. Unknown / unallowlisted Kamelet rejected
    assertThrows(
        SecurityException.class,
        () -> FdpKameletCatalog.load("exec-source", FdpKameletCatalog.DEFAULT_ALLOWED_KAMELETS));

    // 3. Role mismatch rejected (http-sink used as source)
    assertThrows(
        IllegalArgumentException.class,
        () ->
            FdpKameletCatalog.validate(
                "http-sink",
                "source",
                Map.of("url", "https://example.com"),
                FdpKameletCatalog.DEFAULT_ALLOWED_KAMELETS));

    // 4. Missing required property and bad URL pattern rejected by Kamelet JSON Schema
    assertThrows(
        IllegalArgumentException.class,
        () ->
            FdpKameletCatalog.validate(
                "http-sink", "sink", Map.of(), FdpKameletCatalog.DEFAULT_ALLOWED_KAMELETS));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            FdpKameletCatalog.validate(
                "http-sink",
                "sink",
                Map.of("url", "ftp://not-http"),
                FdpKameletCatalog.DEFAULT_ALLOWED_KAMELETS));

    // 5. Inline literal credential rejected on aws-s3-sink; secret:// accepted
    assertThrows(
        IllegalArgumentException.class,
        () ->
            FdpKameletCatalog.validate(
                "aws-s3-sink",
                "sink",
                Map.of(
                    "bucketNameOrArn", "my-bucket",
                    "accessKey", "AKIA_LITERAL_BAD",
                    "secretKey", "secret://tenant-a/s3-secret"),
                FdpKameletCatalog.DEFAULT_ALLOWED_KAMELETS));
    FdpKameletCatalog.KameletMetadata s3Meta =
        FdpKameletCatalog.validate(
            "aws-s3-sink",
            "sink",
            Map.of(
                "bucketNameOrArn", "my-bucket",
                "region", "us-east-1",
                "accessKey", "secret://tenant-a/s3-access",
                "secretKey", "secret://tenant-a/s3-secret"),
            FdpKameletCatalog.DEFAULT_ALLOWED_KAMELETS);
    assertTrue(s3Meta.secretProperties().contains("secretKey"));

    // 6. EndpointSpec serialization preserves secret:// tokens without resolved values
    FdpCamelBindings.EndpointSpec spec =
        new FdpCamelBindings.EndpointSpec(
            "aws-s3-sink",
            Map.of("secretKey", "secret://tenant-a/s3-secret"),
            null,
            FdpCamelBindings.DEFAULT_ALLOWED_SCHEMES,
            null);
    assertTrue(spec.redact().contains("secret://tenant-a/s3-secret"));

    // 7. file: URI path confinement blocks traversal outside allowedRoot
    Path allowed = tempDir.resolve("allowed");
    assertThrows(
        SecurityException.class,
        () ->
            FdpCamelBindings.resolveUri(
                "file:///etc/passwd",
                SecretResolver.fromMap(Map.of()),
                FdpCamelBindings.DEFAULT_ALLOWED_SCHEMES,
                allowed));
  }

  @Test
  void writesTransformedPayloadThroughRealHttpSinkKameletOnFlink22() throws Exception {
    AtomicReference<String> receivedMethod = new AtomicReference<>("");
    AtomicReference<String> receivedBody = new AtomicReference<>("");
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/ingest",
        exchange -> {
          receivedMethod.set(exchange.getRequestMethod());
          receivedBody.set(
              new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
          byte[] ok = "{\"status\":\"accepted\"}".getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, ok.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(ok);
          }
        });
    server.start();
    try {
      String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/ingest";
      String yaml =
          """
          pipeline:
            transforms:
              - type: Create
                name: Seed
                config:
                  elements:
                    - {id: "ord-99", country: "fr"}
              - type: WriteToCamel
                name: HttpKameletSink
                input: Seed
                config:
                  kamelet: http-sink
                  properties:
                    url: "%s"
                    method: POST
                  pre_steps:
                    - type: jq
                      expression: '{order_id: .id, region: (.country | ascii_upcase)}'
          """
              .formatted(url);

      PipelineSpec spec =
          new PipelineSpec(
              FdpPlanner.API_VERSION,
              "kamelet-http-sink",
              "tenant-a",
              ExecutionMode.BOUNDED,
              DeliverySemantics.AT_LEAST_ONCE,
              new ErrorPolicy("dlq", 0.0, true),
              1,
              yaml,
              Backend.AUTO);
      FdpExecutionPlan plan = new FdpPlanner().plan(spec);
      Map<String, NodeBinding> bindings = new LinkedHashMap<>(FdpCoreBindings.all());
      bindings.putAll(FdpCamelBindings.all(SecretResolver.fromMap(Map.of()), tempDir));

      assertEquals(
          PipelineResult.State.DONE,
          FdpFlinkRuntime.run(plan, bindings, "[local]", 5_000L).waitUntilFinish());
      assertEquals("POST", receivedMethod.get());
      JsonNode json = com.forwardmeasure.core.api.JsonTrees.mapper().readTree(receivedBody.get());
      assertEquals("ord-99", json.path("order_id").asText());
      assertEquals("FR", json.path("region").asText());
    } finally {
      server.stop(0);
    }
  }

  @Test
  void readsMoreThan1000RowsWithoutSilentTruncationWhenMaxRecordsOmitted() throws Exception {
    Path inDir = tempDir.resolve("bulk-in");
    Files.createDirectories(inDir);
    StringBuilder csv = new StringBuilder("id,name\n");
    for (int i = 1; i <= 1050; i++) {
      csv.append("r-").append(i).append(",Name").append(i).append('\n');
    }
    Files.writeString(inDir.resolve("big.csv"), csv.toString(), StandardCharsets.UTF_8);

    String yaml =
        """
        pipeline:
          transforms:
            - type: ReadFromCamel
              name: BigSrc
              config:
                uri: "file://%s?noop=true&antInclude=big.csv"
                poll_timeout_ms: 500
                schema:
                  payload: STRING
                post_steps:
                  - type: delimited_to_json
                    delimiter: ","
            - type: WriteToText
              name: Out
              input: BigSrc
              config:
                path: "%s"
        """
            .formatted(inDir, tempDir.resolve("big-out"));

    PipelineSpec spec =
        new PipelineSpec(
            FdpPlanner.API_VERSION,
            "kamelet-unbounded-read",
            "tenant-a",
            ExecutionMode.BOUNDED,
            DeliverySemantics.AT_LEAST_ONCE,
            new ErrorPolicy("dlq", 0.0, true),
            1,
            yaml,
            Backend.AUTO);
    FdpExecutionPlan plan = new FdpPlanner().plan(spec);
    Map<String, NodeBinding> bindings = new LinkedHashMap<>(FdpCoreBindings.all());
    bindings.putAll(FdpFileBindings.all(tempDir));
    bindings.putAll(FdpCamelBindings.all(SecretResolver.fromMap(Map.of()), tempDir));

    assertEquals(
        PipelineResult.State.DONE,
        FdpFlinkRuntime.run(plan, bindings, "[local]", 5_000L).waitUntilFinish());

    List<String> lines;
    try (var s = Files.list(tempDir)) {
      lines =
          s.filter(p -> p.getFileName().toString().startsWith("big-out"))
              .flatMap(
                  p -> {
                    try {
                      return Files.readAllLines(p, StandardCharsets.UTF_8).stream();
                    } catch (Exception e) {
                      throw new RuntimeException(e);
                    }
                  })
              .filter(l -> !l.isBlank())
              .toList();
    }
    assertEquals(1050, lines.size());
  }
}
