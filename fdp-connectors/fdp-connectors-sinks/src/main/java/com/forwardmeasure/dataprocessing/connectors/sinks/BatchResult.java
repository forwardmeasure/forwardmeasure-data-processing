package com.forwardmeasure.dataprocessing.connectors.sinks;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * The result of one {@link SinkWriter#write} call.
 *
 * @param outcomes one outcome per record, in the order the records were given
 * @param signals what the sink said about its own state during this attempt, as codes the engine
 *     matches against {@code adaptive.on}: HTTP statuses as text ({@code "429"}, {@code "503"}) and
 *     sink error types ({@code "es_rejected_execution_exception"})
 * @param retryAfter the sink's {@code Retry-After}, when it sent one
 */
public record BatchResult(
    List<RecordOutcome> outcomes, Set<String> signals, Optional<Duration> retryAfter) {

  public BatchResult {
    outcomes = List.copyOf(Objects.requireNonNull(outcomes, "outcomes"));
    signals = Set.copyOf(Objects.requireNonNull(signals, "signals"));
    Objects.requireNonNull(retryAfter, "retryAfter");
    retryAfter.ifPresent(
        d -> {
          if (d.isNegative()) {
            throw new IllegalArgumentException("retryAfter must not be negative: " + d);
          }
        });
  }

  /** Every record written, nothing signalled. */
  public static BatchResult allWritten(int size) {
    return new BatchResult(
        java.util.Collections.nCopies(size, RecordOutcome.written()), Set.of(), Optional.empty());
  }

  /** The same outcome for every record of the batch (a batch-level answer such as HTTP 503). */
  public static BatchResult uniform(
      int size, RecordOutcome outcome, Set<String> signals, Optional<Duration> retryAfter) {
    return new BatchResult(java.util.Collections.nCopies(size, outcome), signals, retryAfter);
  }
}
