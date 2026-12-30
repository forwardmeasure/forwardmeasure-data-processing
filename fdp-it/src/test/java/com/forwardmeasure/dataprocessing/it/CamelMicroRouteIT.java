package com.forwardmeasure.dataprocessing.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
import com.forwardmeasure.dataprocessing.compiler.PayloadTransformStep;
import com.forwardmeasure.dataprocessing.connectors.camel.FdpCamelBindings;
import com.forwardmeasure.dataprocessing.connectors.files.FdpFileBindings;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import com.forwardmeasure.dataprocessing.runtime.flink.FdpFlinkRuntime;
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

/**
 * Verifies the generic Apache Camel micro-route connector ({@code pre_steps -> endpoint ->
 * post_steps}) with pure-Java {@code jq} (JSON) and Saxon XSLT 3.0 (XML) payload transforms, scheme
 * allowlist enforcement, and {@code secret://} resolution.
 */
class CamelMicroRouteIT {

  @TempDir Path tempDir;

  @Test
  void writesJsonThroughCamelPreStepJqTransformOnFlink22() throws Exception {
    Path outDir = tempDir.resolve("camel-out");
    Files.createDirectories(outDir);

    String yaml =
        """
        pipeline:
          transforms:
            - type: Create
              name: Seed
              config:
                elements:
                  - {id: "ord-42", country: "gb"}
            - type: WriteToCamel
              name: CamelSink
              input: Seed
              config:
                uri: "file://%s?fileName=order.json"
                pre_steps:
                  - type: jq
                    expression: "{order_id: .id, region: (.country | ascii_upcase)}"
        """
            .formatted(outDir);

    PipelineSpec spec =
        new PipelineSpec(
            FdpPlanner.API_VERSION,
            "camel-jq-sink",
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

    PipelineResult res = FdpFlinkRuntime.run(plan, bindings, "[local]", 5_000L);
    assertEquals(PipelineResult.State.DONE, res.waitUntilFinish());

    Path written = outDir.resolve("order.json");
    assertTrue(Files.exists(written));
    JsonNode json =
        com.forwardmeasure.core.api.JsonTrees.mapper()
            .readTree(Files.readString(written, StandardCharsets.UTF_8));
    assertEquals("ord-42", json.path("order_id").asText());
    assertEquals("GB", json.path("region").asText());
  }

  @Test
  void readsXmlThroughCamelPostStepSaxonXslt3ToTypedRowsOnFlink22() throws Exception {
    Path inDir = tempDir.resolve("camel-in");
    Files.createDirectories(inDir);
    Files.writeString(
        inDir.resolve("event.xml"),
        "<event><id>evt-7</id><country>de</country></event>",
        StandardCharsets.UTF_8);

    String xslt =
        "<xsl:stylesheet version=\"3.0\""
            + " xmlns:xsl=\"http://www.w3.org/1999/XSL/Transform\"><xsl:output"
            + " method=\"text\"/><xsl:template match=\"/event\">{\"id\":\"<xsl:value-of"
            + " select=\"id\"/>\",\"country\":\"<xsl:value-of select=\"upper-case(country)\"/>\"}"
            + "</xsl:template></xsl:stylesheet>";

    String yaml =
        """
        pipeline:
          transforms:
            - type: ReadFromCamel
              name: CamelSrc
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
            - type: WriteToText
              name: Out
              input: CamelSrc
              config:
                path: "%s"
        """
            .formatted(inDir, xslt, tempDir.resolve("xslt-out"));

    PipelineSpec spec =
        new PipelineSpec(
            FdpPlanner.API_VERSION,
            "camel-xslt-source",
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

    PipelineResult res = FdpFlinkRuntime.run(plan, bindings, "[local]", 5_000L);
    assertEquals(PipelineResult.State.DONE, res.waitUntilFinish());

    List<String> lines;
    try (var s = Files.list(tempDir)) {
      lines =
          s.filter(p -> p.getFileName().toString().startsWith("xslt-out"))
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
    assertEquals(1, lines.size());
    assertTrue(lines.get(0).contains("evt-7") && lines.get(0).contains("DE"));
  }

  @Test
  void enforcesSchemeAllowlistSecretResolutionAndStepValidation() {
    SecretResolver secrets = SecretResolver.fromMap(Map.of("secret://tenant-a/tok", "s3cr3t"));
    assertThrows(
        SecurityException.class,
        () ->
            FdpCamelBindings.resolveUri(
                "exec:id", secrets, FdpCamelBindings.DEFAULT_ALLOWED_SCHEMES));
    assertThrows(
        SecurityException.class,
        () ->
            FdpCamelBindings.resolveUri(
                "bean:evil", secrets, FdpCamelBindings.DEFAULT_ALLOWED_SCHEMES));
    assertEquals(
        "https://api.example.com?token=s3cr3t",
        FdpCamelBindings.resolveUri(
            "https://api.example.com?token=secret://tenant-a/tok",
            secrets,
            FdpCamelBindings.DEFAULT_ALLOWED_SCHEMES));
    assertThrows(
        IllegalArgumentException.class,
        () -> new PayloadTransformStep("jq", ".[invalid").validate());
    assertThrows(
        IllegalArgumentException.class,
        () -> new PayloadTransformStep("xslt", "<not-xml").validate());
    assertThrows(
        IllegalArgumentException.class, () -> new PayloadTransformStep("groovy", "println 1"));
  }

  @Test
  void streamsDelimitedLinesOnWorkerRespectingMaxRecords() throws Exception {
    Path inDir = tempDir.resolve("stream-in");
    Files.createDirectories(inDir);
    StringBuilder csv = new StringBuilder("id,city\n");
    for (int i = 1; i <= 10; i++) {
      csv.append("r-").append(i).append(",City").append(i).append('\n');
    }
    Files.writeString(inDir.resolve("rows.csv"), csv.toString(), StandardCharsets.UTF_8);

    String yaml =
        """
        pipeline:
          transforms:
            - type: ReadFromCamel
              name: StreamSrc
              config:
                uri: "file://%s?noop=true&antInclude=rows.csv"
                max_records: 3
                poll_timeout_ms: 500
                schema:
                  payload: STRING
                post_steps:
                  - type: delimited_to_json
                    delimiter: ","
            - type: WriteToText
              name: Out
              input: StreamSrc
              config:
                path: "%s"
        """
            .formatted(inDir, tempDir.resolve("stream-out"));

    PipelineSpec spec =
        new PipelineSpec(
            FdpPlanner.API_VERSION,
            "camel-stream-max-records",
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
          s.filter(p -> p.getFileName().toString().startsWith("stream-out"))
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
    assertEquals(3, lines.size());
  }
}
