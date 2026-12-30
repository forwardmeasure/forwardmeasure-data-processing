package com.forwardmeasure.dataprocessing.connectors.sinks;

/**
 * Thrown by a {@link SinkWriter} when the sink refused a whole batch for a reason that retrying
 * will not clear: wrong credentials, no permission, a request the sink cannot parse, a response the
 * writer cannot match to the batch. The engine fails the run with a {@link
 * SinkWriteFailedException} of kind {@link SinkWriteFailedException.Failure#BATCH_REFUSED}.
 */
public final class SinkBatchRefusedException extends Exception {

  private static final long serialVersionUID = 1L;

  private final String reason;

  public SinkBatchRefusedException(String reason, String message) {
    super(message);
    this.reason = reason;
  }

  public SinkBatchRefusedException(String reason, String message, Throwable cause) {
    super(message, cause);
    this.reason = reason;
  }

  /** A short reason code such as {@code http_401}. */
  public String reason() {
    return reason;
  }
}
