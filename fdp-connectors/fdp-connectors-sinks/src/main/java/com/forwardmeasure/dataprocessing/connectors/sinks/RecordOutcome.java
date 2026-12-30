package com.forwardmeasure.dataprocessing.connectors.sinks;

import java.util.Objects;

/**
 * What a sink did with one record of a batch.
 *
 * <ul>
 *   <li>{@link Status#WRITTEN}: the sink committed it.
 *   <li>{@link Status#THROTTLED}: the sink is up and asked the writer to slow down (HTTP 429,
 *       OpenSearch {@code es_rejected_execution_exception}). The record is retried and the retry
 *       does not use up an attempt: backpressure only slows a run, it never fails it.
 *   <li>{@link Status#TRANSIENT}: the attempt failed for a reason that may clear (HTTP 503, a
 *       connection error). Retried, and the retry uses up an attempt.
 *   <li>{@link Status#PERMANENT}: the sink refused this record and will refuse it again (for
 *       example an OpenSearch {@code mapper_parsing_exception}). The record goes to the error
 *       output with {@link #reason()}.
 * </ul>
 *
 * @param status the outcome
 * @param reason a reason code; for a sink refusal, the sink's own error type. Null only for {@link
 *     Status#WRITTEN}
 * @param detail the sink's message, carried to the error output and logs; may be null
 */
public record RecordOutcome(Status status, String reason, String detail) {

  /** Outcome kinds. */
  public enum Status {
    WRITTEN,
    THROTTLED,
    TRANSIENT,
    PERMANENT
  }

  private static final RecordOutcome WRITTEN_OUTCOME =
      new RecordOutcome(Status.WRITTEN, null, null);

  public RecordOutcome {
    Objects.requireNonNull(status, "status");
    if (status != Status.WRITTEN && (reason == null || reason.isBlank())) {
      throw new IllegalArgumentException("A " + status + " outcome needs a reason");
    }
  }

  public static RecordOutcome written() {
    return WRITTEN_OUTCOME;
  }

  public static RecordOutcome throttled(String reason, String detail) {
    return new RecordOutcome(Status.THROTTLED, reason, detail);
  }

  public static RecordOutcome transientFailure(String reason, String detail) {
    return new RecordOutcome(Status.TRANSIENT, reason, detail);
  }

  public static RecordOutcome permanent(String reason, String detail) {
    return new RecordOutcome(Status.PERMANENT, reason, detail);
  }

  /** True when the record still has to be sent again. */
  public boolean retryable() {
    return status == Status.THROTTLED || status == Status.TRANSIENT;
  }
}
