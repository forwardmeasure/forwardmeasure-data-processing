package com.forwardmeasure.dataprocessing.launcher;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Background daemon loop driving {@link PipelineRunDispatcher#reconcileOnce(int)} inside launcher
 * deployments when {@code fdp.dispatch.enabled=true}. Errors on individual ticks are logged and
 * retried on the next scheduled tick rather than terminating the executor.
 */
public final class ScheduledPipelineRunDispatcher implements AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(ScheduledPipelineRunDispatcher.class);

  private final PipelineRunDispatcher dispatcher;
  private final int batchSize;
  private final Duration pollInterval;
  private final ScheduledExecutorService executor;
  private final AtomicBoolean running = new AtomicBoolean(false);

  public ScheduledPipelineRunDispatcher(
      PipelineRunDispatcher dispatcher, Duration pollInterval, int batchSize) {
    this.dispatcher = Objects.requireNonNull(dispatcher, "dispatcher");
    this.pollInterval = Objects.requireNonNull(pollInterval, "pollInterval");
    if (pollInterval.isZero() || pollInterval.isNegative()) {
      throw new IllegalArgumentException("pollInterval must be positive");
    }
    if (batchSize < 1) {
      throw new IllegalArgumentException("batchSize must be >= 1");
    }
    this.batchSize = batchSize;
    this.executor =
        Executors.newSingleThreadScheduledExecutor(
            r -> {
              Thread t = new Thread(r, "fdp-pipeline-run-dispatcher");
              t.setDaemon(true);
              return t;
            });
  }

  public void start() {
    if (!running.compareAndSet(false, true)) {
      return;
    }
    long periodMs = Math.max(100L, pollInterval.toMillis());
    LOG.info(
        "Starting FDP pipeline run dispatcher loop (interval={}ms, batchSize={})",
        periodMs,
        batchSize);
    executor.scheduleWithFixedDelay(this::tick, 0L, periodMs, TimeUnit.MILLISECONDS);
  }

  void tick() {
    try {
      int handled = dispatcher.reconcileOnce(batchSize);
      if (handled > 0) {
        LOG.debug("FDP dispatcher reconciled {} pipeline run(s)", handled);
      }
    } catch (RuntimeException ex) {
      LOG.warn("FDP dispatcher tick failed; will retry on next interval", ex);
    }
  }

  @Override
  public void close() {
    running.set(false);
    executor.shutdownNow();
    try {
      executor.awaitTermination(5, TimeUnit.SECONDS);
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
    }
  }
}
