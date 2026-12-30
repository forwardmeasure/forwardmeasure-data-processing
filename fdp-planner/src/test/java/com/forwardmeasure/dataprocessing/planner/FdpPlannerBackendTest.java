package com.forwardmeasure.dataprocessing.planner;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.dataprocessing.api.Backend;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ErrorPolicy;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import org.junit.jupiter.api.Test;

/** How the planner chooses the runner: every branch of the rule, through {@link FdpPlanner}. */
final class FdpPlannerBackendTest {

  private static final long THRESHOLD = 1_000L;
  private static final String SHA = "a".repeat(64);

  private final FdpPlanner planner =
      new FdpPlanner(FdpPlanner.standardCatalogue(), null, StepCatalogue.byName(), THRESHOLD);

  private static String read(String name, String sizeBytes) {
    String size = sizeBytes == null ? "" : ", size_bytes: " + sizeBytes;
    return String.join(
            "\n",
            "    - type: ReadWithLayout",
            "      name: %s",
            "      config:",
            "        layout: {uri: \"location://platform/layouts/x.yaml\", sha256: \"%s\"}",
            "        input: {uri: \"location://inputs/%s.tsv\", sha256: \"%s\"%s}",
            "")
        .formatted(name, SHA, name, SHA, size);
  }

  private static final String UNBOUNDED_KAFKA =
      String.join(
          "\n",
          "    - type: ReadFromKafka",
          "      name: Stream",
          "      config:",
          "        bootstrap_servers: \"kafka:9092\"",
          "        topic: \"events\"",
          "");

  private static String pipeline(String... steps) {
    return "pipeline:\n  transforms:\n" + String.join("", steps);
  }

  private static PipelineSpec spec(ExecutionMode mode, Backend backend, String yaml) {
    return new PipelineSpec(
        FdpPlanner.API_VERSION,
        "orders",
        "tenant-a",
        mode,
        DeliverySemantics.AT_LEAST_ONCE,
        new ErrorPolicy("dlq", 0.0, false),
        2,
        yaml,
        backend);
  }

  private FdpExecutionPlan plan(Backend backend, String yaml) {
    return planner.plan(spec(ExecutionMode.BOUNDED, backend, yaml));
  }

  @Test
  void defaultThresholdIsOneGibibyte() {
    assertEquals(1L << 30, FdpPlanner.DEFAULT_SPARK_THRESHOLD_BYTES);
    assertEquals(
        1L << 30,
        new FdpPlanner(null, FdpPlanner.DEFAULT_SPARK_THRESHOLD_BYTES).sparkThresholdBytes());
  }

  @Test
  void aThresholdBelowOneIsRefusedNamingTheSetting() {
    IllegalArgumentException ex =
        assertThrows(IllegalArgumentException.class, () -> new FdpPlanner(null, 0L));
    assertTrue(ex.getMessage().contains("fdp.planner.spark-threshold-bytes"), ex.getMessage());
  }

  @Test
  void autoJustBelowTheThresholdRunsOnFlink() {
    FdpExecutionPlan p = plan(Backend.AUTO, pipeline(read("A", "999")));
    assertEquals(RunnerBackend.BEAM_FLINK, p.backend());
    assertEquals("beam-flink-2.2", p.loweringBackend());
    assertTrue(
        p.backendReason().contains("999 bytes is below the Spark threshold of 1000"),
        p.backendReason());
  }

  @Test
  void autoAtTheThresholdRunsOnSpark() {
    FdpExecutionPlan p = plan(Backend.AUTO, pipeline(read("A", "1000")));
    assertEquals(RunnerBackend.BEAM_SPARK, p.backend());
    assertEquals("beam-spark-4.2", p.loweringBackend());
    assertTrue(p.backendReason().contains("reaches the Spark threshold"), p.backendReason());
  }

  @Test
  void autoSumsTheDeclaredSizesOfEveryRead() {
    FdpExecutionPlan p = plan(Backend.AUTO, pipeline(read("A", "600"), read("B", "400")));
    assertEquals(RunnerBackend.BEAM_SPARK, p.backend());
    assertTrue(p.backendReason().contains("declared input 1000 bytes"), p.backendReason());
  }

  @Test
  void autoWithAReadOfUnknownSizeRunsOnFlinkAndSaysWhy() {
    FdpExecutionPlan p = plan(Backend.AUTO, pipeline(read("A", "5000"), read("B", null)));
    assertEquals(RunnerBackend.BEAM_FLINK, p.backend());
    assertTrue(
        p.backendReason().contains("'B' declares no config.input.size_bytes"), p.backendReason());
  }

  @Test
  void autoWithoutReadWithLayoutRunsOnFlink() {
    FdpExecutionPlan p = plan(Backend.AUTO, pipeline(UNBOUNDED_KAFKA));
    assertEquals(RunnerBackend.BEAM_FLINK, p.backend());
    assertTrue(p.backendReason().contains("no ReadWithLayout step"), p.backendReason());
  }

  @Test
  void anAbsentBackendIsAuto() {
    FdpExecutionPlan p = plan(null, pipeline(read("A", "1000")));
    assertEquals(Backend.AUTO, p.spec().backend());
    assertEquals(RunnerBackend.BEAM_SPARK, p.backend());
  }

  @Test
  void autoAboveTheThresholdWithAnOutputSparkCannotRunStaysOnFlink() {
    FdpExecutionPlan p = plan(Backend.AUTO, pipeline(read("A", "5000"), UNBOUNDED_KAFKA));
    assertEquals(RunnerBackend.BEAM_FLINK, p.backend());
    assertTrue(p.backendReason().contains("Spark cannot run this plan"), p.backendReason());
    assertTrue(p.backendReason().contains("RUNNER_001"), p.backendReason());
  }

  @Test
  void flinkAskedForIsFlinkWhateverTheSize() {
    FdpExecutionPlan p = plan(Backend.FLINK, pipeline(read("A", "5000")));
    assertEquals(RunnerBackend.BEAM_FLINK, p.backend());
    assertEquals("FLINK asked for", p.backendReason());
  }

  @Test
  void sparkAskedForIsSparkWhateverTheSize() {
    FdpExecutionPlan p = plan(Backend.SPARK, pipeline(read("A", null)));
    assertEquals(RunnerBackend.BEAM_SPARK, p.backend());
    assertEquals("SPARK asked for", p.backendReason());
  }

  @Test
  void sparkAskedForAPlanWithAnUnboundedOutputIsRefusedWithTheReason() {
    IllegalArgumentException ex =
        assertThrows(
            IllegalArgumentException.class,
            () -> plan(Backend.SPARK, pipeline(read("A", "5000"), UNBOUNDED_KAFKA)));
    assertTrue(
        ex.getMessage().contains("asks for backend SPARK, which cannot run it"), ex.getMessage());
    assertTrue(ex.getMessage().contains("RUNNER_001"), ex.getMessage());
  }

  @Test
  void continuousRunsGoToFlinkEvenWhenLarge() {
    FdpExecutionPlan p =
        planner.plan(spec(ExecutionMode.CONTINUOUS, Backend.AUTO, pipeline(UNBOUNDED_KAFKA)));
    assertEquals(RunnerBackend.BEAM_FLINK, p.backend());
    assertEquals("a continuous run runs on Flink", p.backendReason());
  }

  @Test
  void sparkAskedForAContinuousRunIsRefusedNamingF10() {
    IllegalArgumentException ex =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                planner.plan(
                    spec(ExecutionMode.CONTINUOUS, Backend.SPARK, pipeline(UNBOUNDED_KAFKA))));
    assertTrue(
        ex.getMessage()
            .contains(
                "Spark is refused for continuous runs and complex event processing (design F10)"),
        ex.getMessage());
  }

  @Test
  void complexEventProcessingGoesToFlinkCepAndRefusesSpark() {
    var executionPlan = plan(Backend.FLINK, pipeline(read("A", "5000"))).beamPlan();
    BackendRule.Choice cep =
        BackendRule.resolve(
            Backend.AUTO, ExecutionMode.BOUNDED, true, executionPlan, "orders", THRESHOLD);
    assertEquals(RunnerBackend.FLINK_CEP, cep.backend());
    assertEquals("flink-2.2-cep", cep.backend().id());
    IllegalArgumentException ex =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                BackendRule.resolve(
                    Backend.SPARK,
                    ExecutionMode.BOUNDED,
                    true,
                    executionPlan,
                    "orders",
                    THRESHOLD));
    assertTrue(ex.getMessage().contains("design F10"), ex.getMessage());
  }

  @Test
  void aMalformedSizeIsRefusedWhicheverRunnerIsAskedFor() {
    for (Backend b : Backend.values()) {
      for (String bad : new String[] {"-1", "1.5", "\"1000\""}) {
        IllegalArgumentException ex =
            assertThrows(
                IllegalArgumentException.class,
                () -> plan(b, pipeline(read("A", bad))),
                b + " " + bad);
        assertTrue(
            ex.getMessage().contains("ReadWithLayout step 'A': input")
                && ex.getMessage().contains("size_bytes"),
            ex.getMessage());
      }
    }
  }

  @Test
  void theRecordedBackendIsKeptAndTheDifferenceExplained() {
    FdpExecutionPlan below = plan(Backend.AUTO, pipeline(read("A", "999")));
    assertSame(below, below.onRecordedBackend(RunnerBackend.BEAM_FLINK));
    FdpExecutionPlan pinned = below.onRecordedBackend(RunnerBackend.BEAM_SPARK);
    assertEquals(RunnerBackend.BEAM_SPARK, pinned.backend());
    assertEquals(below.specDigest(), pinned.specDigest());
    assertTrue(
        pinned.backendReason().startsWith("recorded for the run at admission"),
        pinned.backendReason());
  }

  @Test
  void aRecordedBackendThatCannotRunThePlanIsRefused() {
    FdpExecutionPlan unbounded = plan(Backend.AUTO, pipeline(UNBOUNDED_KAFKA));
    IllegalArgumentException ex =
        assertThrows(
            IllegalArgumentException.class,
            () -> unbounded.onRecordedBackend(RunnerBackend.BEAM_SPARK));
    assertTrue(ex.getMessage().contains("cannot run on beam-spark-4.2"), ex.getMessage());
    assertThrows(
        IllegalArgumentException.class, () -> unbounded.onRecordedBackend(RunnerBackend.FLINK_CEP));
  }

  @Test
  void runnerBackendIdsRoundTripAndUnknownIdsAreRefused() {
    for (RunnerBackend b : RunnerBackend.values()) {
      assertSame(b, RunnerBackend.fromId(b.id()));
    }
    IllegalArgumentException ex =
        assertThrows(IllegalArgumentException.class, () -> RunnerBackend.fromId("beam-dask"));
    assertTrue(ex.getMessage().contains("beam-spark-4.2"), ex.getMessage());
  }
}
