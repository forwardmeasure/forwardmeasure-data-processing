package com.forwardmeasure.dataprocessing.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
import com.forwardmeasure.dataprocessing.runtime.spark.FdpSparkRuntime;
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
 * Executes a real bounded Beam YAML pipeline on Apache Spark {@code 4.2.1} ({@code local[*]})
 * proving {@link FdpSparkRuntime} works end-to-end — closing Codex R10 / Claude §2.
 */
class SparkBatchExecutionIT {

  @TempDir Path tempDir;

  @Test
  void executesBoundedPipelineEndToEndOnSpark42() throws Exception {
    Path csv = tempDir.resolve("spark-in.csv");
    Files.writeString(
        csv,
        "id,name,note\n" + "s-1,alice,\"hello, world\"\n" + "s-2,bob,\"quoted \"\"text\"\"\"\n",
        StandardCharsets.UTF_8);

    String yaml =
        """
        pipeline:
          transforms:
            - type: ReadDelimitedFile
              name: Src
              config:
                path: "spark-in.csv"
                delimiter: ","
                schema:
                  id: STRING
                  name: STRING
                  note: STRING
            - type: NormalizeFields
              name: Norm
              input: Src
              config:
                rules:
                  name: upper
            - type: WriteToText
              name: Out
              input: Norm
              config:
                path: "%s"
        """
            .formatted(tempDir.resolve("spark-out"));

    PipelineSpec spec =
        new PipelineSpec(
            FdpPlanner.API_VERSION,
            "spark-bounded-e2e",
            "tenant-a",
            ExecutionMode.BOUNDED,
            DeliverySemantics.AT_LEAST_ONCE,
            new ErrorPolicy("dlq", 0.0, false),
            2,
            yaml,
            Backend.AUTO);
    FdpExecutionPlan plan = new FdpPlanner().plan(spec);
    Map<String, NodeBinding> bindings = new LinkedHashMap<>(FdpCoreBindings.all());
    bindings.putAll(FdpFileBindings.all(tempDir));

    PipelineResult res = FdpSparkRuntime.run(plan, bindings, "local[2]");
    assertEquals(PipelineResult.State.DONE, res.waitUntilFinish());

    List<String> lines;
    try (var s = Files.list(tempDir)) {
      lines =
          s.filter(p -> p.getFileName().toString().startsWith("spark-out"))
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
    String joined = String.join("\n", lines);
    assertTrue(joined.contains("ALICE") && joined.contains("hello, world"), joined);
    assertTrue(joined.contains("BOB") && joined.contains("quoted \"text\""), joined);
  }
}
