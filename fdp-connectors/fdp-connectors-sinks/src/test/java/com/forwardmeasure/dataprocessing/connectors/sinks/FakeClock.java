package com.forwardmeasure.dataprocessing.connectors.sinks;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/** A clock that only moves when something sleeps on it. Single-threaded tests only. */
final class FakeClock implements SinkClock {
  private static final long serialVersionUID = 1L;

  private long now = 1_000_000_000L;
  final List<Duration> sleeps = new ArrayList<>();

  @Override
  public long nanoTime() {
    return now;
  }

  @Override
  public void sleep(Duration duration) {
    sleeps.add(duration);
    if (!duration.isNegative()) {
      now += duration.toNanos();
    }
  }

  void advance(Duration d) {
    now += d.toNanos();
  }

  /** Seconds since the clock was made. */
  double seconds() {
    return (now - 1_000_000_000L) / 1e9;
  }
}
