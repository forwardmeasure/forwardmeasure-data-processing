package com.forwardmeasure.dataprocessing.compiler;

import com.forwardmeasure.core.api.ContractJson;
import java.util.Map;
import java.util.TreeMap;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.metrics.MetricQueryResults;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.MetricsFilter;

/**
 * What a finished run reports (design section 7): every FDP counter, by step and sink, with the
 * run's state and backend. Steps count under {@code fdp.step.<step>} (and {@code
 * fdp.step.<step>.<block>} for an entity mapping's blocks), sinks under {@code fdp.sink.<sink>}.
 *
 * <p>Counts are read once the run has ended. A runner that commits metrics reports committed
 * values; one that does not (Flink) reports attempted values, which equal the committed ones once a
 * bounded run has finished.
 */
public final class RunOutcome {

  private RunOutcome() {}

  /** The outcome of {@code result}, which must have ended. */
  public static com.forwardmeasure.dataprocessing.api.RunOutcome of(
      PipelineResult result, String backend) {
    PipelineResult.State state = result.getState();
    if (!state.isTerminal()) {
      throw new IllegalStateException(
          "A run's outcome is read only once it has ended; it is " + state);
    }
    MetricQueryResults metrics = result.metrics().queryMetrics(MetricsFilter.builder().build());
    Map<String, Map<String, Long>> counters = new TreeMap<>();
    for (MetricResult<Long> c : metrics.getCounters()) {
      String namespace = c.getName().getNamespace();
      if (!namespace.startsWith("fdp.")) continue;
      counters
          .computeIfAbsent(namespace, n -> new TreeMap<>())
          .merge(c.getName().getName(), value(c), Long::sum);
    }
    return new com.forwardmeasure.dataprocessing.api.RunOutcome(
        state.name(), backend, counters, false, null);
  }

  /** Where a runner writes its outcome: Kubernetes' termination message, unless overridden. */
  public static final String PATH_VARIABLE = "FDP_OUTCOME_PATH";

  public static final String DEFAULT_PATH = "/dev/termination-log";

  /** Kubernetes keeps at most this many bytes of a termination message. */
  public static final int TERMINATION_MESSAGE_LIMIT = 4096;

  /**
   * Writes {@code outcome} where the deployment reads it ({@value #PATH_VARIABLE}, else the
   * termination message when the runner runs in a pod) and returns its text. An outcome larger than
   * a termination message can hold is not cut: the file then says so, with its size, and the
   * complete outcome is in the runner's log, which the caller writes.
   */
  public static String write(com.forwardmeasure.dataprocessing.api.RunOutcome outcome) {
    String text = ContractJson.write(outcome).toString();
    String configured = System.getenv(PATH_VARIABLE);
    java.nio.file.Path path =
        java.nio.file.Path.of(
            configured == null || configured.isBlank() ? DEFAULT_PATH : configured);
    boolean termination = path.toString().equals(DEFAULT_PATH);
    if (termination && !java.nio.file.Files.exists(path)) return text;
    byte[] bytes = text.getBytes(java.nio.charset.StandardCharsets.UTF_8);
    if (termination && bytes.length > TERMINATION_MESSAGE_LIMIT) {
      com.forwardmeasure.dataprocessing.api.RunOutcome tooLarge =
          new com.forwardmeasure.dataprocessing.api.RunOutcome(
              outcome.runnerState(), outcome.backend(), null, true, (long) bytes.length);
      bytes =
          ContractJson.write(tooLarge).toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
    }
    try {
      java.nio.file.Files.write(path, bytes);
    } catch (java.io.IOException ex) {
      throw new java.io.UncheckedIOException("Cannot write the run outcome to " + path, ex);
    }
    return text;
  }

  private static long value(MetricResult<Long> c) {
    try {
      Long committed = c.getCommitted();
      if (committed != null) return committed;
    } catch (UnsupportedOperationException notCommitted) {
      // Flink reports attempted values only; for an ended bounded run they are final.
    }
    Long attempted = c.getAttempted();
    return attempted == null ? 0 : attempted;
  }
}
