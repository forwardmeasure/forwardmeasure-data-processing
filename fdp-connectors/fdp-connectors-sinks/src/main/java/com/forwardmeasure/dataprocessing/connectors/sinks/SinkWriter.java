package com.forwardmeasure.dataprocessing.connectors.sinks;

/**
 * The part of a sink that a sink kind implements: write one batch and say, per record, what
 * happened. Everything else (sharding, batching, the rate budget, adaptive slowdown, retry, payload
 * limits, metrics and the error output) is the engine's.
 *
 * <p>Implementations must be thread-safe: with {@code in_flight_per_writer > 1} several batches are
 * written at once through one instance.
 *
 * <p>A writer never retries on its own and never drops a record. Every record it is given comes
 * back with an outcome; a whole-batch answer that may clear (HTTP 503, a connection error) is a
 * {@link RecordOutcome.Status#TRANSIENT} outcome for every record, and the writer logs or carries
 * the cause. A whole-batch answer that will not clear (bad credentials, a malformed request) is a
 * {@link SinkBatchRefusedException}.
 */
public interface SinkWriter extends AutoCloseable {

  /**
   * Writes one batch.
   *
   * @param batch the records, in order; never empty
   * @return one outcome per record, in the same order
   * @throws SinkBatchRefusedException when the sink refused the whole batch for a reason that will
   *     not clear by retrying
   * @throws InterruptedException when the writing thread is interrupted
   */
  BatchResult write(java.util.List<SinkRecord> batch)
      throws SinkBatchRefusedException, InterruptedException;

  @Override
  void close();
}
