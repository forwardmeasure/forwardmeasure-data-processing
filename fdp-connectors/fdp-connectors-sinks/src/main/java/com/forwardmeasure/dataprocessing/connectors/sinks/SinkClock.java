package com.forwardmeasure.dataprocessing.connectors.sinks;

import java.io.Serializable;
import java.time.Duration;

/**
 * Time as the sink engine sees it: a monotonic tick and a sleep. The rate budget, adaptive
 * slowdown, back-off and {@code Retry-After} all go through it, so tests drive them with a fake
 * clock instead of waiting.
 */
public interface SinkClock extends Serializable {

  /** Monotonic nanoseconds, as {@link System#nanoTime()}. */
  long nanoTime();

  /** Sleeps for {@code duration}; returns at once for zero or negative. */
  void sleep(Duration duration) throws InterruptedException;

  /** The real clock. */
  SinkClock SYSTEM = new SystemClock();

  /** The real clock, a singleton across serialization. */
  final class SystemClock implements SinkClock {
    private static final long serialVersionUID = 1L;

    private SystemClock() {}

    @Override
    public long nanoTime() {
      return System.nanoTime();
    }

    @Override
    public void sleep(Duration duration) throws InterruptedException {
      if (duration.isNegative() || duration.isZero()) {
        return;
      }
      Thread.sleep(duration);
    }

    private Object readResolve() {
      return SYSTEM;
    }
  }
}
