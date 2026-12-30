package com.forwardmeasure.dataprocessing.connectors.sinks;

/**
 * The typed failure of a sink step. It names the sink, its kind and the cause, and it is resumable:
 * every write is idempotent by the record's id, so rerunning the run after the cause is fixed
 * writes the same documents again and nothing twice.
 *
 * <p>It is raised only when a record can be neither written nor sent to the error output. It is
 * never raised for backpressure: a throttling sink only slows the run.
 */
public final class SinkWriteFailedException extends RuntimeException {

  private static final long serialVersionUID = 1L;

  /** Why the sink step failed. */
  public enum Failure {
    /**
     * Records still failed transiently after {@code retry.max_attempts} attempts: the sink stayed
     * down past the retry policy.
     */
    RETRIES_EXHAUSTED,
    /** The sink refused a whole batch for a reason that retrying will not clear. */
    BATCH_REFUSED,
    /** A record was refused and the step declares no {@code error_handling.output} to carry it. */
    REJECTED_WITHOUT_ERROR_OUTPUT
  }

  private final String sink;
  private final String sinkKind;
  private final Failure failure;
  private final String reason;
  private final int attempts;
  private final int records;

  public SinkWriteFailedException(
      String sink,
      String sinkKind,
      Failure failure,
      String reason,
      int attempts,
      int records,
      String message,
      Throwable cause) {
    super(
        "Sink '"
            + sink
            + "' ("
            + sinkKind
            + ") failed: "
            + failure
            + ", reason "
            + reason
            + ", "
            + records
            + " record(s), "
            + attempts
            + " attempt(s). "
            + message
            + " The run can be resumed: writes are idempotent by id.",
        cause);
    this.sink = sink;
    this.sinkKind = sinkKind;
    this.failure = failure;
    this.reason = reason;
    this.attempts = attempts;
    this.records = records;
  }

  public String sink() {
    return sink;
  }

  public String sinkKind() {
    return sinkKind;
  }

  public Failure failure() {
    return failure;
  }

  /** The last reason code seen, such as {@code 503} or {@code http_401}. */
  public String reason() {
    return reason;
  }

  /** Attempts made for the failing batch (or 0 for a refusal before writing). */
  public int attempts() {
    return attempts;
  }

  /** Records affected. */
  public int records() {
    return records;
  }

  /** Always true: rerunning is safe because writes are idempotent by id. */
  public boolean resumable() {
    return true;
  }
}
