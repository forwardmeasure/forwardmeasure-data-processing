package com.forwardmeasure.dataprocessing.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ErrorPolicy;
import com.forwardmeasure.dataprocessing.api.ErrorRecord;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.FdpProblems;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.compiler.FdpCompiler;
import com.forwardmeasure.dataprocessing.compiler.FdpCoreBindings;
import com.forwardmeasure.dataprocessing.compiler.PayloadTransformStep;
import com.forwardmeasure.dataprocessing.connectors.files.FdpFileBindings;
import com.forwardmeasure.dataprocessing.migrations.FdpMigrationsMain;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import com.forwardmeasure.dataprocessing.runtime.flink.FdpFlinkRuntime;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CompiledPipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Unit & Flink 2.2 local verification for FdpPlanner, NormalizeFields, ValidateContract, and
 * ReadDelimitedFile.
 */
class FdpPlannerAndCompilerTest {

  @TempDir Path tempDir;

  @Test
  void rejectsInlineSecretsAndUnboundedCepPatterns() {
    FdpPlanner planner = new FdpPlanner();

    PipelineSpec inlineSecret =
        spec(
            "secret-leak",
            ExecutionMode.BOUNDED,
            """
            pipeline:
              transforms:
                - type: ReadFromJdbc
                  name: Src
                  config:
                    jdbc_url: "jdbc:postgresql://localhost:5432/db"
                    username: "app"
                    password: "hardcoded-plaintext-password"
                    query: "select id from t"
            """);
    IllegalArgumentException secEx =
        assertThrows(IllegalArgumentException.class, () -> planner.plan(inlineSecret));
    assertTrue(secEx.getMessage().contains("secret://"), secEx.getMessage());

    PipelineSpec unboundedCep =
        spec(
            "cep-bad",
            ExecutionMode.CONTINUOUS,
            """
            pipeline:
              transforms:
                - type: Create
                  name: Tx
                  config:
                    elements:
                      - {account_id: "a1", amount: 9000, country: "US"}
                - type: DetectPattern
                  name: BadRule
                  input: Tx
                  config:
                    within: "10m"
                    max_states_per_key: 100
                    steps:
                      - name: small_tx
                        quantifier: {min: 1, unbounded: true}
            """);
    IllegalArgumentException cepEx =
        assertThrows(IllegalArgumentException.class, () -> planner.plan(unboundedCep));
    assertTrue(cepEx.getMessage().contains("finite quantifier"), cepEx.getMessage());

    PipelineSpec missingWithin =
        spec(
            "cep-no-within",
            ExecutionMode.CONTINUOUS,
            """
            pipeline:
              transforms:
                - type: Create
                  name: Tx
                  config:
                    elements:
                      - {account_id: "a1", amount: 9000, country: "US"}
                - type: DetectPattern
                  name: NoWithin
                  input: Tx
                  config:
                    max_states_per_key: 100
                    steps:
                      - name: small_tx
                        quantifier: {min: 1, max: 3}
            """);
    assertThrows(IllegalArgumentException.class, () -> planner.plan(missingWithin));
  }

  @Test
  void readsPipeDelimitedFileWithDuplicateHeaderFirstWinsAndRoutesContractViolations()
      throws IOException {
    // Reproduces legacy FDS customer-master duplicate header quirk (A7) + enum violation (A1/A3)
    Path csv = tempDir.resolve("customers.psv");
    Files.writeString(
        csv,
        "ID|KIND|KIND|\n"
            + "001| person |IGNORED|\n"
            + "002|ORGANIZATION|IGNORED|\n"
            + "003|mystery_kind|IGNORED|\n",
        StandardCharsets.UTF_8);

    String yaml =
        """
        pipeline:
          transforms:
            - type: ReadDelimitedFile
              name: Raw
              config:
                path: "customers.psv"
                delimiter: "|"
                schema:
                  ID: string
                  KIND: string
            - type: NormalizeFields
              name: Norm
              input: Raw
              config:
                rules:
                  KIND: lower
            - type: ValidateContract
              name: Check
              input: Norm
              config:
                required: [ID, KIND]
                enums:
                  KIND: [person, organization]
                include_offending_value: true
                error_handling:
                  output: dlq
        """;

    FdpExecutionPlan plan =
        new FdpPlanner()
            .plan(
                new PipelineSpec(
                    FdpPlanner.API_VERSION,
                    "cm-load",
                    "tenant-a",
                    ExecutionMode.BOUNDED,
                    DeliverySemantics.AT_LEAST_ONCE,
                    new ErrorPolicy("dlq", 0.5, true),
                    2,
                    yaml));
    CompiledPipeline compiled =
        FdpCompiler.withBindings(FdpFileBindings.all(tempDir))
            .compile(plan, FdpFlinkRuntime.optionsFor(plan, "[local]", 5_000L));

    PCollection<Row> good = compiled.rows(OutputRef.main("Check")).orThrow();
    PCollection<Row> dlq = compiled.rows(OutputRef.of("Check", "dlq")).orThrow();
    PAssert.that(good)
        .satisfies(
            rows -> {
              int count = 0;
              for (Row r : rows) {
                count++;
                String kind = r.getValue("KIND").toString();
                assertTrue("person".equals(kind) || "organization".equals(kind));
              }
              assertEquals(2, count);
              return null;
            });
    PAssert.that(dlq)
        .satisfies(
            rows -> {
              int count = 0;
              var mapper = FdpCoreBindings.errorObjectMapper();
              for (Row r : rows) {
                count++;
                String err = r.getValue("error_message").toString();
                try {
                  ErrorRecord rec = mapper.readValue(err, ErrorRecord.class);
                  assertEquals("Check", rec.stage());
                  assertEquals("ENUM_VALUE_INVALID", rec.reasonCode());
                  assertEquals("KIND", rec.fieldPath());
                  assertEquals("mystery_kind", rec.offendingValue());
                } catch (Exception e) {
                  throw new AssertionError("DLQ payload is not a valid ErrorRecord: " + err, e);
                }
              }
              assertEquals(1, count);
              return null;
            });

    assertEquals(PipelineResult.State.DONE, compiled.pipeline().run().waitUntilFinish());

    // Same 1/3 (33.3%) failure rate MUST fail when ErrorPolicy.max_error_ratio is 0.05
    FdpExecutionPlan strictPlan =
        new FdpPlanner().plan(spec("cm-load-strict-ratio", ExecutionMode.BOUNDED, yaml));
    CompiledPipeline strictCompiled =
        FdpCompiler.withBindings(FdpFileBindings.all(tempDir))
            .compile(strictPlan, FdpFlinkRuntime.optionsFor(strictPlan, "[local]", 5_000L));
    Exception ratioEx =
        assertThrows(Exception.class, () -> strictCompiled.pipeline().run().waitUntilFinish());
    String causeChain = collectMessages(ratioEx);
    assertTrue(causeChain.contains("max_error_ratio exceeded"), causeChain);
  }

  private static String collectMessages(Throwable t) {
    StringBuilder sb = new StringBuilder();
    for (Throwable cur = t; cur != null; cur = cur.getCause()) {
      sb.append(cur.getMessage()).append(" | ");
    }
    return sb.toString();
  }

  @Test
  void validatesOuterContractTranslatesBeamErrorsAndPreservesTenantJdbcOptions() {
    FdpPlanner planner = new FdpPlanner();

    // Bad api_version
    assertThrows(
        IllegalArgumentException.class,
        () ->
            planner.plan(
                new PipelineSpec(
                    "wrong/v1",
                    "p",
                    "t",
                    ExecutionMode.BOUNDED,
                    DeliverySemantics.AT_LEAST_ONCE,
                    new ErrorPolicy("dlq", 0.0, false),
                    1,
                    "pipeline: { transforms: [] }")));

    // Name > 256 chars
    assertThrows(
        IllegalArgumentException.class,
        () -> planner.plan(spec("x".repeat(257), ExecutionMode.BOUNDED, "pipeline: {}")));

    // Zero parallelism
    assertThrows(
        IllegalArgumentException.class,
        () ->
            planner.plan(
                new PipelineSpec(
                    FdpPlanner.API_VERSION,
                    "p",
                    "t",
                    ExecutionMode.BOUNDED,
                    DeliverySemantics.AT_LEAST_ONCE,
                    new ErrorPolicy("dlq", 0.0, false),
                    0,
                    "pipeline: {}")));

    // Error ratio > 1.0
    assertThrows(
        IllegalArgumentException.class,
        () ->
            planner.plan(
                new PipelineSpec(
                    FdpPlanner.API_VERSION,
                    "p",
                    "t",
                    ExecutionMode.BOUNDED,
                    DeliverySemantics.AT_LEAST_ONCE,
                    new ErrorPolicy("dlq", 1.5, false),
                    1,
                    "pipeline: {}")));

    // Malformed YAML translates BeamYamlException -> IllegalArgumentException (HTTP 400)
    assertThrows(
        IllegalArgumentException.class,
        () -> planner.plan(spec("bad-yaml", ExecutionMode.BOUNDED, "not: [valid: yaml")));

    // Inline schema_auth_secret rejected
    assertThrows(
        IllegalArgumentException.class,
        () ->
            planner.plan(
                spec(
                    "bad-schema-secret",
                    ExecutionMode.BOUNDED,
                    """
                    pipeline:
                      transforms:
                        - type: Create
                          name: Seed
                          config:
                            elements: [{id: "1"}]
                        - type: ValidateJsonSchema
                          name: Val
                          input: Seed
                          config:
                            schema_url: "https://example.com/s.json"
                            schema_auth_secret: "plaintext-bearer-token"
                    """)));

    // FdpProblems.correlationIdReused does not forge /pipeline-runs/{uuid}
    String instance =
        FdpProblems.correlationIdReused("corr 123", java.util.UUID.randomUUID()).getInstance();
    assertEquals("/pipeline-runs?correlation_id=corr+123", instance);

    // FdpMigrationsMain preserves JDBC query options on tenant fan-out
    assertEquals(
        "jdbc:postgresql://db.example.com:5432/tenant_alpha?sslmode=verify-full&sslrootcert=/ca.pem",
        FdpMigrationsMain.tenantJdbcUrl(
            "jdbc:postgresql://db.example.com:5432/control?sslmode=verify-full&sslrootcert=/ca.pem",
            "tenant_alpha"));
  }

  @Test
  void rejectsUnsupportedExactlyOnceSinksAndUnboundedDurationsAndParsesRfc4180Csv()
      throws IOException {
    FdpPlanner planner = new FdpPlanner();

    // Non-transactional sinks must reject EXACTLY_ONCE at admission
    for (String sinkYaml :
        List.of(
            """
            - type: WriteToPulsar
              name: S
              input: Seed
              config: { service_url: "pulsar://localhost:6650", topic: "t" }
            """,
            """
            - type: WriteToKafka
              name: S
              input: Seed
              config: { bootstrap_servers: "localhost:9092", topic: "t" }
            """,
            """
            - type: WriteToJdbc
              name: S
              input: Seed
              config:
                jdbc_url: "jdbc:postgresql://localhost:5432/db"
                username: "app"
                password: "secret://t/pg"
                statement: "INSERT INTO t VALUES (?)"
            """,
            """
            - type: WriteToCamel
              name: S
              input: Seed
              config: { kamelet: "http-sink", properties: { url: "https://example.com" } }
            """)) {
      String fullYaml =
          """
          pipeline:
            transforms:
              - type: Create
                name: Seed
                config:
                  elements: [{id: "1"}]
          """
              + sinkYaml.indent(4);
      IllegalArgumentException ex =
          assertThrows(
              IllegalArgumentException.class,
              () -> planner.plan(spec("eo-rejected", ExecutionMode.BOUNDED, fullYaml)));
      assertTrue(ex.getMessage().contains("EXACTLY_ONCE"), ex.getMessage());
    }

    // parseBoundedDuration enforces finite positive bounds
    assertThrows(
        IllegalArgumentException.class, () -> FdpPlanner.parseBoundedDuration("forever", "rule"));
    assertThrows(
        IllegalArgumentException.class, () -> FdpPlanner.parseBoundedDuration("0s", "rule"));
    assertThrows(IllegalArgumentException.class, () -> FdpPlanner.parseBoundedDuration("", "rule"));
    assertEquals(Duration.ofMinutes(10), FdpPlanner.parseBoundedDuration("10m", "rule"));
    assertEquals(Duration.ofSeconds(45), FdpPlanner.parseBoundedDuration("PT45S", "rule"));

    // RFC-4180 record parsing: quoted delimiters, doubled quote escapes, multiline quoted field
    assertEquals(
        List.of("001", "Smith, \"José\"", "GB"),
        PayloadTransformStep.parseDelimitedRecord("001,\"Smith, \"\"José\"\"\",GB", ","));
    try (BufferedReader reader =
        new BufferedReader(new StringReader("001,\"Line 1\nLine 2\",GB\n002,Single,US\n"))) {
      assertEquals("001,\"Line 1\nLine 2\",GB", PayloadTransformStep.readLogicalRecord(reader));
      assertEquals("002,Single,US", PayloadTransformStep.readLogicalRecord(reader));
      assertEquals(null, PayloadTransformStep.readLogicalRecord(reader));
    }
  }

  private static PipelineSpec spec(String name, ExecutionMode mode, String yaml) {
    return new PipelineSpec(
        FdpPlanner.API_VERSION,
        name,
        "tenant-a",
        mode,
        DeliverySemantics.EXACTLY_ONCE,
        new ErrorPolicy("dlq", 0.05, true),
        2,
        yaml);
  }
}
