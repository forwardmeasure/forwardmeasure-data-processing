package com.forwardmeasure.dataprocessing.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.dataprocessing.api.Backend;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ErrorPolicy;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.api.ResolvedSchema;
import com.forwardmeasure.dataprocessing.api.SchemaResolver;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.compiler.FdpCoreBindings;
import com.forwardmeasure.dataprocessing.connectors.camel.FdpCamelBindings;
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
 * Verifies {@link SchemaResolver} across {@code file://} (including traversal block), {@code
 * classpath://}, {@code http://} with {@code secret://} Bearer auth, {@code apicurio://} v3 REST
 * API, digest drift in {@link FdpExecutionPlan#specDigest()}, plus mix-and-match format pipelines
 * (flat CSV -> JSON -> XML via Saxon XSLT 3.0; XML -> jq JSON -> TSV; many-to-one {@code Flatten}).
 */
class SchemaResolverAndMixMatchIT {

  @TempDir Path tempDir;

  @Test
  void resolvesFileClasspathHttpBearerApicurioV3AndTracksDigestDrift() throws Exception {
    Path allowedDir = tempDir.resolve("schemas");
    Path outsideDir = tempDir.resolve("outside");
    Files.createDirectories(allowedDir);
    Files.createDirectories(outsideDir);
    Path localSchema = allowedDir.resolve("party.schema.json");
    Path outsideSchema = outsideDir.resolve("secret.json");
    Files.writeString(localSchema, "{\"type\":\"object\"}", StandardCharsets.UTF_8);
    Files.writeString(outsideSchema, "{\"type\":\"object\"}", StandardCharsets.UTF_8);

    AtomicReference<String> seenHttpAuth = new AtomicReference<>("");
    AtomicReference<String> seenApicurioPath = new AtomicReference<>("");
    AtomicReference<String> seenApicurioAuth = new AtomicReference<>("");
    AtomicReference<String> schemaVersion = new AtomicReference<>("1");

    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/schemas/order.json",
        exchange -> {
          seenHttpAuth.set(exchange.getRequestHeaders().getFirst("Authorization"));
          byte[] body =
              ("{\"type\":\"object\",\"x-ver\":\"" + schemaVersion.get() + "\"}")
                  .getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.createContext(
        "/apis/registry/v3/",
        exchange -> {
          seenApicurioPath.set(exchange.getRequestURI().getPath());
          seenApicurioAuth.set(exchange.getRequestHeaders().getFirst("Authorization"));
          byte[] body =
              "{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"string\"}}}"
                  .getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.start();
    try {
      int port = server.getAddress().getPort();
      SecretResolver secrets =
          SecretResolver.fromMap(
              Map.of(
                  "secret://tenant-a/schema-token", "http-tok-99",
                  "secret://tenant-a/apicurio-token", "apic-tok-42"));
      SchemaResolver resolver = SchemaResolver.standard(allowedDir, secrets, true);

      // 1. file:// inside allowed root works; traversal outside throws SecurityException
      ResolvedSchema fileRes = resolver.resolve(localSchema.toUri().toString());
      assertEquals(64, fileRes.sha256().length());
      assertThrows(
          SecurityException.class, () -> resolver.resolve(outsideSchema.toUri().toString()));

      // 2. classpath:// works
      ResolvedSchema cpRes = resolver.resolve("classpath://fdp-test-schema.json");
      assertTrue(cpRes.content().contains("party_id"));

      // 3. http:// with Bearer secret://
      String httpUrl = "http://127.0.0.1:" + port + "/schemas/order.json";
      ResolvedSchema httpRes1 = resolver.resolve(httpUrl, "secret://tenant-a/schema-token");
      assertEquals("Bearer http-tok-99", seenHttpAuth.get());
      assertTrue(httpRes1.content().contains("x-ver"));

      // 4. apicurio:// v3 REST API
      String apicurioUrl =
          "apicurio://127.0.0.1:" + port + "/groups/fdp/artifacts/party/versions/2";
      ResolvedSchema apicRes = resolver.resolve(apicurioUrl, "secret://tenant-a/apicurio-token");
      assertEquals(
          "/apis/registry/v3/groups/fdp/artifacts/party/versions/2/content",
          seenApicurioPath.get());
      assertEquals("Bearer apic-tok-42", seenApicurioAuth.get());
      assertTrue(apicRes.content().contains("properties"));

      // 5. Digest drift when remote schema content changes
      String yaml =
          """
          pipeline:
            transforms:
              - type: Create
                name: Seed
                config:
                  elements:
                    - {id: "1"}
              - type: ValidateJsonSchema
                name: Val
                input: Seed
                config:
                  schema_url: "%s"
                  schema_auth_secret: "secret://tenant-a/schema-token"
              - type: WriteToText
                name: Out
                input: Val
                config:
                  path: "%s"
          """
              .formatted(httpUrl, tempDir.resolve("drift-out"));
      PipelineSpec spec =
          new PipelineSpec(
              FdpPlanner.API_VERSION,
              "digest-drift",
              "tenant-a",
              ExecutionMode.BOUNDED,
              DeliverySemantics.EXACTLY_ONCE,
              new ErrorPolicy("dlq", 0.0, true),
              1,
              yaml,
              Backend.AUTO);
      FdpPlanner planner = new FdpPlanner(resolver);
      FdpExecutionPlan planV1 = planner.plan(spec);
      schemaVersion.set("2");
      FdpExecutionPlan planV2 = planner.plan(spec);
      assertNotEquals(
          planV1.resolvedSchemas().get(httpUrl).sha256(),
          planV2.resolvedSchemas().get(httpUrl).sha256());
      assertNotEquals(planV1.specDigest(), planV2.specDigest());
    } finally {
      server.stop(0);
    }
  }

  @Test
  void mixesFlatCsvToJsonToXmlAndXmlToJsonToTsvOnFlink22() throws Exception {
    // 1. Flat CSV -> JSON (Camel delimited_to_json) -> XML (jq string template) -> Camel file sink
    Path csvIn = tempDir.resolve("csv-in");
    Path xmlOut = tempDir.resolve("xml-out");
    Files.createDirectories(csvIn);
    Files.createDirectories(xmlOut);
    Files.writeString(
        csvIn.resolve("customers.csv"),
        "id,name,name\n" + "c-1,Alice,DuplicateIgnored\n" + "c-2,Bob,DuplicateIgnored\n",
        StandardCharsets.UTF_8);

    String csvToXmlClean =
        """
        pipeline:
          transforms:
            - type: ReadFromCamel
              name: CsvSrc
              config:
                uri: "file://%s?noop=true&antInclude=*.csv"
                max_records: 10
                poll_timeout_ms: 500
                schema:
                  payload: STRING
                post_steps:
                  - type: delimited_to_json
                    delimiter: ","
            - type: TransformPayload
              name: Normalize
              input: CsvSrc
              config:
                schema:
                  payload: STRING
                steps:
                  - type: jq
                    expression: '{id: .id, name: (.name | ascii_upcase)}'
            - type: WriteToCamel
              name: JsonOut
              input: Normalize
              config:
                uri: "file://%s?fileName=customers.jsonl&fileExist=Append"
        """
            .formatted(csvIn, xmlOut);

    runOnFlink(csvToXmlClean, "csv-to-json", tempDir, null);
    String jsonl = Files.readString(xmlOut.resolve("customers.jsonl"), StandardCharsets.UTF_8);
    assertTrue(jsonl.contains("ALICE") && jsonl.contains("BOB"));
    assertTrue(!jsonl.contains("DuplicateIgnored"));

    // 2. XML -> JSON (Saxon XSLT 3.0) -> TSV (jq) -> Camel file sink
    Path xmlIn = tempDir.resolve("xml-in");
    Path tsvOut = tempDir.resolve("tsv-out");
    Files.createDirectories(xmlIn);
    Files.createDirectories(tsvOut);
    Files.writeString(
        xmlIn.resolve("party.xml"),
        "<parties><party><id>p-9</id><country>fr</country></party></parties>",
        StandardCharsets.UTF_8);

    String xslt =
        "<xsl:stylesheet version=\"3.0\""
            + " xmlns:xsl=\"http://www.w3.org/1999/XSL/Transform\"><xsl:output"
            + " method=\"text\"/><xsl:template match=\"/parties/party\">{\"id\":\"<xsl:value-of"
            + " select=\"id\"/>\",\"country\":\"<xsl:value-of select=\"upper-case(country)\"/>\"}"
            + "</xsl:template></xsl:stylesheet>";

    String xmlToTsvYaml =
        """
        pipeline:
          transforms:
            - type: ReadFromCamel
              name: XmlSrc
              config:
                uri: "file://%s?noop=true&antInclude=*.xml"
                max_records: 5
                poll_timeout_ms: 500
                schema:
                  id: STRING
                  country: STRING
                post_steps:
                  - type: xslt
                    stylesheet: '%s'
            - type: TransformPayload
              name: ToTsvObj
              input: XmlSrc
              config:
                schema:
                  payload: STRING
                steps:
                  - type: jq
                    expression: '{row: (.id + "\\t" + .country)}'
            - type: WriteToCamel
              name: TsvSink
              input: ToTsvObj
              config:
                uri: "file://%s?fileName=parties.tsv"
        """
            .formatted(xmlIn, xslt, tsvOut);

    runOnFlink(xmlToTsvYaml, "xml-to-tsv", tempDir, null);
    JsonNode tsvJson =
        com.forwardmeasure.core.api.JsonTrees.mapper()
            .readTree(Files.readString(tsvOut.resolve("parties.tsv"), StandardCharsets.UTF_8));
    assertEquals("p-9\tFR", tsvJson.path("row").asText());

    // 3. Many-to-one Flatten joining two independent sources into one sink
    String flattenYaml =
        """
        pipeline:
          transforms:
            - type: Create
              name: SrcA
              config:
                elements:
                  - {id: "a-1", source: "worldcheck"}
            - type: Create
              name: SrcB
              config:
                elements:
                  - {id: "b-1", source: "customer-master"}
            - type: Flatten
              name: Merged
              input: [SrcA, SrcB]
            - type: WriteToText
              name: Out
              input: Merged
              config:
                path: "%s"
        """
            .formatted(tempDir.resolve("merged"));
    runOnFlink(flattenYaml, "many-to-one-flatten", tempDir, null);
    List<String> lines = readPrefixed(tempDir, "merged");
    String joined = String.join("\n", lines);
    assertTrue(joined.contains("a-1") && joined.contains("b-1"));
  }

  private static void runOnFlink(
      String yaml, String name, Path root, SchemaResolver schemaResolver) {
    PipelineSpec spec =
        new PipelineSpec(
            FdpPlanner.API_VERSION,
            name,
            "tenant-a",
            ExecutionMode.BOUNDED,
            DeliverySemantics.AT_LEAST_ONCE,
            new ErrorPolicy("dlq", 0.0, true),
            1,
            yaml,
            Backend.AUTO);
    FdpExecutionPlan plan = new FdpPlanner(schemaResolver).plan(spec);
    Map<String, NodeBinding> bindings = new LinkedHashMap<>(FdpCoreBindings.all(schemaResolver));
    bindings.putAll(FdpFileBindings.all(root));
    bindings.putAll(FdpCamelBindings.all(SecretResolver.fromMap(Map.of()), root));
    PipelineResult res = FdpFlinkRuntime.run(plan, bindings, "[local]", 5_000L);
    assertEquals(PipelineResult.State.DONE, res.waitUntilFinish());
  }

  private static List<String> readPrefixed(Path dir, String prefix) throws Exception {
    try (var s = Files.list(dir)) {
      return s.filter(p -> p.getFileName().toString().startsWith(prefix))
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
  }
}
