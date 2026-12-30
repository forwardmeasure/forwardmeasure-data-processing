package com.forwardmeasure.dataprocessing.connectors.sinks;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.TreeSet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Writes one batch through a {@link SinkWriter} under a writer's {@link WriterBudget}: takes budget
 * before every attempt, retries what failed transiently, cuts the budget on overload, honours
 * {@code Retry-After}, and returns what was written and what the sink refused.
 *
 * <ul>
 *   <li>Only the records that need it are sent again, in their original order.
 *   <li>A {@link RecordOutcome.Status#TRANSIENT} failure uses up an attempt; after {@code
 *       retry.max_attempts} attempts the batch fails with {@link SinkWriteFailedException} ({@link
 *       SinkWriteFailedException.Failure#RETRIES_EXHAUSTED}).
 *   <li>A {@link RecordOutcome.Status#THROTTLED} answer does not use up an attempt: backpressure
 *       slows the run and never fails it.
 *   <li>With {@code ordering: per_key}, when a record is sent again, every later record of the
 *       batch with the same id is sent again after it, so the sink's last write for an id is the
 *       batch's last record for that id.
 * </ul>
 *
 * <p>Thread-safe: it keeps no state between calls.
 */
public final class ConstrainedBatchWriter {

  private static final Logger LOG = LoggerFactory.getLogger(ConstrainedBatchWriter.class);

  /** A record the sink refused for good. */
  public record Rejection(
      String recordId, String document, String reason, String detail, int attempts) {}

  /** What happened to a batch. */
  public record BatchReport(
      int records,
      int written,
      List<Rejection> rejections,
      int attempts,
      int transientRetries,
      int throttledRetries,
      int adaptiveCuts) {}

  private final String sinkName;
  private final String sinkKind;
  private final SinkConstraints constraints;
  private final SinkWriter writer;
  private final SinkClock clock;

  public ConstrainedBatchWriter(
      String sinkName,
      String sinkKind,
      SinkConstraints constraints,
      SinkWriter writer,
      SinkClock clock) {
    this.sinkName = Objects.requireNonNull(sinkName, "sinkName");
    this.sinkKind = Objects.requireNonNull(sinkKind, "sinkKind");
    this.constraints = Objects.requireNonNull(constraints, "constraints");
    this.writer = Objects.requireNonNull(writer, "writer");
    this.clock = Objects.requireNonNull(clock, "clock");
  }

  /** Writes {@code records} to the sink under {@code budget}. */
  public BatchReport write(WriterBudget budget, List<SinkRecord> records)
      throws InterruptedException {
    int n = records.size();
    RecordOutcome[] last = new RecordOutcome[n];
    int[] sends = new int[n];
    List<Integer> pending = new ArrayList<>(n);
    for (int i = 0; i < n; i++) {
      pending.add(i);
    }
    SinkConstraints.Retry retry = constraints.retry();
    SinkConstraints.Adaptive adaptive = constraints.adaptive();
    int attempts = 0;
    int transientFailures = 0;
    int throttleRounds = 0;
    int transientRetries = 0;
    int throttledRetries = 0;
    int cuts = 0;

    while (true) {
      List<SinkRecord> send = new ArrayList<>(pending.size());
      long bytes = 0;
      for (int i : pending) {
        send.add(records.get(i));
        bytes += records.get(i).sizeBytes();
      }
      budget.acquire(send.size(), bytes);
      BatchResult result;
      try {
        result = writer.write(send);
      } catch (SinkBatchRefusedException ex) {
        LOG.error(
            "Sink '{}' ({}) refused a batch of {} record(s): {} {}",
            sinkName,
            sinkKind,
            send.size(),
            ex.reason(),
            ex.getMessage(),
            ex);
        throw new SinkWriteFailedException(
            sinkName,
            sinkKind,
            SinkWriteFailedException.Failure.BATCH_REFUSED,
            ex.reason(),
            attempts + 1,
            send.size(),
            String.valueOf(ex.getMessage()),
            ex);
      }
      attempts++;
      if (result.outcomes().size() != send.size()) {
        throw new IllegalStateException(
            "Sink writer for '"
                + sinkName
                + "' ("
                + sinkKind
                + ") returned "
                + result.outcomes().size()
                + " outcome(s) for "
                + send.size()
                + " record(s)");
      }
      for (int k = 0; k < send.size(); k++) {
        int idx = pending.get(k);
        sends[idx]++;
        last[idx] = Objects.requireNonNull(result.outcomes().get(k), "outcome");
      }
      if (adaptive.triggeredBy(result.signals())) {
        budget.onOverload();
        cuts++;
      }
      Duration retryAfter = adaptive.honourRetryAfter() ? result.retryAfter().orElse(null) : null;
      if (retryAfter != null) {
        budget.pauseFor(retryAfter);
      }

      List<Integer> retryable = new ArrayList<>();
      for (int idx : pending) {
        if (last[idx].retryable()) {
          retryable.add(idx);
        }
      }
      if (retryable.isEmpty()) {
        break;
      }
      TreeSet<Integer> next = new TreeSet<>(retryable);
      if (constraints.ordering() == SinkConstraints.Ordering.PER_KEY) {
        for (int idx : retryable) {
          String id = records.get(idx).id();
          for (int j = idx + 1; j < n; j++) {
            if (records.get(j).id().equals(id)) {
              next.add(j);
            }
          }
        }
      }
      RecordOutcome firstTransient = null;
      for (int idx : retryable) {
        if (last[idx].status() == RecordOutcome.Status.TRANSIENT) {
          firstTransient = last[idx];
          break;
        }
      }
      Duration delay;
      if (firstTransient != null) {
        transientFailures++;
        if (transientFailures >= retry.maxAttempts()) {
          LOG.error(
              "Sink '{}' ({}): {} record(s) still failing after {} attempt(s): {} {}",
              sinkName,
              sinkKind,
              retryable.size(),
              transientFailures,
              firstTransient.reason(),
              firstTransient.detail());
          throw new SinkWriteFailedException(
              sinkName,
              sinkKind,
              SinkWriteFailedException.Failure.RETRIES_EXHAUSTED,
              firstTransient.reason(),
              attempts,
              retryable.size(),
              "Last answer: " + firstTransient.detail(),
              null);
        }
        delay = retry.backoffAfter(transientFailures);
        transientRetries++;
      } else {
        throttleRounds++;
        delay = retry.backoffAfter(Math.min(throttleRounds, retry.maxAttempts()));
        throttledRetries++;
      }
      if (retryAfter != null && retryAfter.compareTo(delay) > 0) {
        delay = retryAfter;
      }
      RecordOutcome sample = firstTransient != null ? firstTransient : last[retryable.get(0)];
      if (firstTransient != null) {
        LOG.warn(
            "Sink '{}' ({}): {} of {} record(s) failed transiently ({}: {}); attempt {} of {},"
                + " retrying in {}",
            sinkName,
            sinkKind,
            retryable.size(),
            n,
            sample.reason(),
            sample.detail(),
            transientFailures,
            retry.maxAttempts(),
            delay);
      } else {
        LOG.info(
            "Sink '{}' ({}): throttled on {} of {} record(s) ({}: {}); budget now {}, retrying in"
                + " {}",
            sinkName,
            sinkKind,
            retryable.size(),
            n,
            sample.reason(),
            sample.detail(),
            budget.fraction(),
            delay);
      }
      clock.sleep(delay);
      pending = new ArrayList<>(next);
    }

    int written = 0;
    List<Rejection> rejections = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      RecordOutcome o = last[i];
      if (o.status() == RecordOutcome.Status.WRITTEN) {
        written++;
      } else if (o.status() == RecordOutcome.Status.PERMANENT) {
        SinkRecord r = records.get(i);
        rejections.add(new Rejection(r.id(), r.documentText(), o.reason(), o.detail(), sends[i]));
      } else {
        throw new IllegalStateException(
            "Record " + i + " of a batch for '" + sinkName + "' ended " + o.status());
      }
    }
    return new BatchReport(
        n, written, List.copyOf(rejections), attempts, transientRetries, throttledRetries, cuts);
  }
}
