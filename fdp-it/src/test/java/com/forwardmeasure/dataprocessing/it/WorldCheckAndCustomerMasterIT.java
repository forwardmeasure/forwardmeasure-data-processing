package com.forwardmeasure.dataprocessing.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.dataprocessing.api.Backend;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ErrorPolicy;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.compiler.FdpCoreBindings;
import com.forwardmeasure.dataprocessing.connectors.files.FdpFileBindings;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import com.forwardmeasure.dataprocessing.runtime.flink.FdpFlinkRuntime;
import com.forwardmeasure.dataprocessing.runtime.spark.FdpSparkRuntime;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.runners.spark.SparkPipelineOptions;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Real-world reference-ingestion tests ported from legacy FDS's {@code WorldCheckFixtures} and
 * {@code TestCustomerMasterFixtures}:
 *
 * <ul>
 *   <li><b>WorldCheck:</b> ISO-8859-1 tab-delimited rows with spaces/slashes in headers ({@code
 *       LAST NAME}, {@code E/I}), accented {@code José}, org/vessel categories, plus contract DLQ
 *       split.
 *   <li><b>Customer Master:</b> UTF-8 pipe-delimited 45-column layout with trailing duplicate
 *       headers verifying {@code duplicate_headers: first_wins}.
 *   <li><b>Spark 4.2 runtime guardrails:</b> {@link FdpSparkRuntime#optionsFor} accepts {@code
 *       BOUNDED} and rejects {@code CONTINUOUS} / CEP nodes.
 * </ul>
 */
class WorldCheckAndCustomerMasterIT {

  @TempDir Path tempDir;

  @Test
  void ingestsWorldCheckIso88591TsvThroughNormalizeAndValidateWithDlqOnFlink22() throws Exception {
    Path tsv = tempDir.resolve("worldcheck.tsv");
    String content =
        "UID\tLAST NAME\tFIRST NAME\tCATEGORY\tE/I\tCITIZENSHIP\n"
            + "wc-1\tSmith\tJosé\tINDIVIDUAL\tM\tUNITED STATES;RUSSIA\n"
            + "wc-2\tIvanov\tPetr\tINDIVIDUAL\tI\tRUSSIA\n"
            + "wc-3\tAcme Holdings\t\tORGANIZATION\tE\tUNITED KINGDOM\n"
            + "wc-4\tMV Example Star\t\tVESSEL\tE\tIRAN\n"
            + "wc-bad\tBad Row\t\tUNKNOWN_CAT\tX\t\n";
    Files.writeString(tsv, content, Charset.forName("ISO-8859-1"));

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
                  "E/I": STRING
                  CITIZENSHIP: STRING
            - type: NormalizeFields
              name: Norm
              input: ReadWc
              config:
                rules:
                  UID: trim
                  CATEGORY: upper
                  E/I: upper
            - type: ValidateContract
              name: Check
              input: Norm
              config:
                required: [UID, "LAST NAME", CATEGORY, "E/I"]
                enums:
                  "E/I": [M, I, E]
                  CATEGORY: [INDIVIDUAL, ORGANIZATION, VESSEL]
                error_handling:
                  output: dlq
            - type: WriteToText
              name: ValidOut
              input: Check
              config:
                path: "%s"
            - type: WriteToText
              name: DlqOut
              input: Check.dlq
              config:
                path: "%s"
        """
            .formatted(tempDir.resolve("valid-wc"), tempDir.resolve("dlq-wc"));

    PipelineSpec spec =
        new PipelineSpec(
            FdpPlanner.API_VERSION,
            "worldcheck-ingest",
            "tenant-a",
            ExecutionMode.BOUNDED,
            DeliverySemantics.EXACTLY_ONCE,
            new ErrorPolicy("dlq", 0.25, true),
            1,
            yaml,
            Backend.AUTO);
    FdpExecutionPlan plan = new FdpPlanner().plan(spec);

    Map<String, NodeBinding> bindings = new LinkedHashMap<>(FdpCoreBindings.all());
    bindings.putAll(FdpFileBindings.all(tempDir));
    PipelineResult res = FdpFlinkRuntime.run(plan, bindings, "[local]", 5_000L);
    assertEquals(PipelineResult.State.DONE, res.waitUntilFinish());

    List<String> validLines = readShardLines(tempDir, "valid-wc");
    List<String> dlqLines = readShardLines(tempDir, "dlq-wc");
    String dlqText = String.join("\n", dlqLines);
    assertEquals(4, validLines.size());
    assertTrue(validLines.stream().anyMatch(l -> l.contains("wc-1") && l.contains("José")));
    assertTrue(validLines.stream().anyMatch(l -> l.contains("wc-3") && l.contains("ORGANIZATION")));
    assertTrue(validLines.stream().anyMatch(l -> l.contains("wc-4") && l.contains("VESSEL")));
    assertEquals(1, dlqLines.stream().filter(l -> l.contains("ENUM_VALUE_INVALID")).count());
    assertTrue(dlqText.contains("wc-bad"));
    assertTrue(dlqText.contains("ENUM_VALUE_INVALID"));
  }

  @Test
  void ingestsCustomerMasterPipeDelimited45ColWithDuplicateHeadersFirstWinsOnFlink22()
      throws Exception {
    Path csv = tempDir.resolve("customer-master.psv");
    String header =
        "ENTITYS_UNIQUE_ID|ENTITYS_FULL_NAME|ENTITY_LOCATION_1_CITY|ENTITY_LOCATION_1_STATE_PROVINCE|"
            + "ENTITY_LOCATION_1_COUNTRY|ENTITYS_TYPE|ENTITYS_FULL_NAME|ENTITY_LOCATION_1_COUNTRY|"
            + "ENTITY_LOCATION_1_CITY|ENTITY_LOCATION_1_STATE_PROVINCE";
    String content =
        header
            + "\n"
            + "KYC85310AML|Steven DOSHAY|CA|California|United States"
            + " (the)|Individual|DUPLICATE_OVERWRITE|WRONG|WRONG|WRONG\n"
            + "KYC22438AML|iShares V Public Limited Company|Dublin 2|Dublin|Ireland|Mutual"
            + " Fund|SHOULD_LOSE|BAD|BAD|BAD\n";
    Files.writeString(csv, content, StandardCharsets.UTF_8);

    String yaml =
        """
        pipeline:
          transforms:
            - type: ReadDelimitedFile
              name: ReadCm
              config:
                path: "customer-master.psv"
                delimiter: "|"
                charset: "UTF-8"
                schema:
                  ENTITYS_UNIQUE_ID: STRING
                  ENTITYS_FULL_NAME: STRING
                  ENTITY_LOCATION_1_CITY: STRING
                  ENTITY_LOCATION_1_STATE_PROVINCE: STRING
                  ENTITY_LOCATION_1_COUNTRY: STRING
                  ENTITYS_TYPE: STRING
            - type: ValidateContract
              name: Check
              input: ReadCm
              config:
                required: [ENTITYS_UNIQUE_ID, ENTITYS_FULL_NAME, ENTITY_LOCATION_1_COUNTRY]
                enums:
                  ENTITYS_TYPE: [Individual, Mutual Fund, "Trust (Corp & Ind)"]
            - type: WriteToText
              name: ValidOut
              input: Check
              config:
                path: "%s"
        """
            .formatted(tempDir.resolve("valid-cm"));

    PipelineSpec spec =
        new PipelineSpec(
            FdpPlanner.API_VERSION,
            "customer-master-ingest",
            "tenant-a",
            ExecutionMode.BOUNDED,
            DeliverySemantics.EXACTLY_ONCE,
            new ErrorPolicy("dlq", 0.0, true),
            1,
            yaml,
            Backend.AUTO);
    FdpExecutionPlan plan = new FdpPlanner().plan(spec);

    Map<String, NodeBinding> bindings = new LinkedHashMap<>(FdpCoreBindings.all());
    bindings.putAll(FdpFileBindings.all(tempDir));
    PipelineResult res = FdpFlinkRuntime.run(plan, bindings, "[local]", 5_000L);
    assertEquals(PipelineResult.State.DONE, res.waitUntilFinish());

    List<String> validLines = readShardLines(tempDir, "valid-cm");
    assertEquals(2, validLines.size());
    assertTrue(
        validLines.stream()
            .anyMatch(l -> l.contains("Steven DOSHAY") && !l.contains("DUPLICATE_OVERWRITE")));
    assertTrue(
        validLines.stream().anyMatch(l -> l.contains("Ireland") && !l.contains("SHOULD_LOSE")));
  }

  @Test
  void sparkRuntimeEnforcesBoundedNonCepGuardrails() {
    String simpleYaml =
        """
        pipeline:
          transforms:
            - type: Create
              name: Seed
              config:
                elements:
                  - {id: "1"}
        """;
    FdpExecutionPlan bounded =
        new FdpPlanner()
            .plan(
                new PipelineSpec(
                    FdpPlanner.API_VERSION,
                    "spark-ok",
                    "tenant-a",
                    ExecutionMode.BOUNDED,
                    DeliverySemantics.EXACTLY_ONCE,
                    new ErrorPolicy("dlq", 0.0, true),
                    2,
                    simpleYaml,
                    Backend.AUTO));
    SparkPipelineOptions opts = FdpSparkRuntime.optionsFor(bounded, "local[2]");
    assertEquals("local[2]", opts.getSparkMaster());

    FdpExecutionPlan continuous =
        new FdpPlanner()
            .plan(
                new PipelineSpec(
                    FdpPlanner.API_VERSION,
                    "spark-reject",
                    "tenant-a",
                    ExecutionMode.CONTINUOUS,
                    DeliverySemantics.EXACTLY_ONCE,
                    new ErrorPolicy("dlq", 0.0, true),
                    2,
                    simpleYaml,
                    Backend.AUTO));
    assertThrows(
        IllegalArgumentException.class, () -> FdpSparkRuntime.optionsFor(continuous, "local[2]"));
  }

  private static List<String> readShardLines(Path dir, String prefix) throws Exception {
    try (var stream = Files.list(dir)) {
      return stream
          .filter(p -> p.getFileName().toString().startsWith(prefix))
          .flatMap(
              p -> {
                try {
                  return Files.readAllLines(p, StandardCharsets.UTF_8).stream();
                } catch (Exception e) {
                  throw new RuntimeException(e);
                }
              })
          .filter(s -> !s.isBlank())
          .toList();
    }
  }
}
