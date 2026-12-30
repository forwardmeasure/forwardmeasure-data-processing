package com.forwardmeasure.dataprocessing.connectors.sinks;

import java.time.Duration;
import java.util.Objects;

/**
 * One writer's budget: a token bucket for records and, when set, one for bytes, both scaled by an
 * adaptive fraction (additive increase, multiplicative decrease), plus a pause for the sink's
 * {@code Retry-After}.
 *
 * <ul>
 *   <li>Each bucket refills at {@code rate x fraction} per second and holds at most one second of
 *       that. A writer that has been idle may therefore send one second's worth at once; over any
 *       interval of length T it sends at most {@code rate x T + rate x 1 s + one batch}.
 *   <li>A request bigger than the bucket (one batch over one second of budget) waits for a full
 *       bucket and then takes the bucket into debt, which later requests wait out. So a large batch
 *       is never refused and the long-run rate still holds.
 *   <li>{@link #onOverload()} multiplies the fraction by {@code decrease}, never below {@code
 *       min_fraction}; the fraction then grows by {@code recover_per_second} each second back to 1.
 *       Tokens refill by the exact integral of the fraction over time.
 *   <li>{@link #pauseFor(Duration)} stops all grants of this writer until the pause ends.
 * </ul>
 *
 * <p>Thread-safe. Waiting happens outside the lock through the {@link SinkClock}, so tests run it
 * on a fake clock.
 */
public final class WriterBudget {

  private static final double NANOS = 1_000_000_000d;

  /** Tolerance for floating-point refill error: a billionth of a token or byte. */
  private static final double EPSILON = 1e-9;

  private final SinkClock clock;
  private final double recordsPerSecond;
  private final double bytesPerSecond;
  private final boolean hasByteBudget;
  private final SinkConstraints.Adaptive adaptive;

  private double recordTokens;
  private double byteTokens;
  private long lastRefill;
  private double cutFraction = 1.0;
  private long cutAt;
  private long pausedUntil;
  private boolean paused;
  private long cuts;

  public WriterBudget(
      double recordsPerSecond,
      Double bytesPerSecond,
      SinkConstraints.Adaptive adaptive,
      SinkClock clock) {
    if (!(recordsPerSecond > 0)) {
      throw new IllegalArgumentException("recordsPerSecond must be > 0");
    }
    if (bytesPerSecond != null && !(bytesPerSecond > 0)) {
      throw new IllegalArgumentException("bytesPerSecond must be > 0");
    }
    this.clock = Objects.requireNonNull(clock, "clock");
    this.adaptive = Objects.requireNonNull(adaptive, "adaptive");
    this.recordsPerSecond = recordsPerSecond;
    this.hasByteBudget = bytesPerSecond != null;
    this.bytesPerSecond = hasByteBudget ? bytesPerSecond : 0;
    long now = clock.nanoTime();
    this.lastRefill = now;
    this.cutAt = now;
    this.recordTokens = recordsPerSecond;
    this.byteTokens = this.bytesPerSecond;
  }

  /** Waits until {@code records} records and {@code bytes} bytes may be sent, and takes them. */
  public void acquire(int records, long bytes) throws InterruptedException {
    while (true) {
      long waitNanos;
      synchronized (this) {
        long now = clock.nanoTime();
        refill(now);
        if (paused && now - pausedUntil < 0) {
          waitNanos = pausedUntil - now;
        } else {
          paused = false;
          double f = fraction(now);
          double needRecords = Math.min(records, recordsPerSecond * f);
          double needBytes = hasByteBudget ? Math.min(bytes, bytesPerSecond * f) : 0;
          boolean recordsOk = recordTokens + EPSILON >= needRecords;
          boolean bytesOk = !hasByteBudget || byteTokens + EPSILON >= needBytes;
          if (recordsOk && bytesOk) {
            recordTokens -= records;
            if (hasByteBudget) {
              byteTokens -= bytes;
            }
            return;
          }
          double waitSeconds = 0;
          if (!recordsOk) {
            waitSeconds = (needRecords - recordTokens) / (recordsPerSecond * f);
          }
          if (!bytesOk) {
            waitSeconds = Math.max(waitSeconds, (needBytes - byteTokens) / (bytesPerSecond * f));
          }
          waitNanos = Math.max(1_000L, (long) Math.ceil(waitSeconds * NANOS));
        }
      }
      clock.sleep(Duration.ofNanos(waitNanos));
    }
  }

  /** The sink signalled overload: cut this writer's budget. */
  public synchronized void onOverload() {
    long now = clock.nanoTime();
    refill(now);
    double next = Math.max(adaptive.minFraction(), fraction(now) * adaptive.decrease());
    cutFraction = next;
    cutAt = now;
    recordTokens = Math.min(recordTokens, recordsPerSecond * next);
    if (hasByteBudget) {
      byteTokens = Math.min(byteTokens, bytesPerSecond * next);
    }
    cuts++;
  }

  /** The sink asked for no requests for {@code duration}: pause this writer until then. */
  public synchronized void pauseFor(Duration duration) {
    if (duration.isNegative() || duration.isZero()) {
      return;
    }
    long until = clock.nanoTime() + duration.toNanos();
    if (!paused || until - pausedUntil > 0) {
      pausedUntil = until;
    }
    paused = true;
  }

  /** The current fraction of the full budget, in {@code [min_fraction, 1]}. */
  public synchronized double fraction() {
    return fraction(clock.nanoTime());
  }

  /** How many times the budget has been cut. */
  public synchronized long cuts() {
    return cuts;
  }

  private double fraction(long now) {
    if (cutFraction >= 1.0) {
      return 1.0;
    }
    double elapsed = (now - cutAt) / NANOS;
    return Math.min(1.0, cutFraction + adaptive.recoverPerSecond() * elapsed);
  }

  /** The integral of the fraction over {@code [from, to]}, in seconds. */
  private double fractionIntegral(long from, long to) {
    double a = (from - cutAt) / NANOS;
    double b = (to - cutAt) / NANOS;
    if (b <= a) {
      return 0;
    }
    if (cutFraction >= 1.0) {
      return b - a;
    }
    double r = adaptive.recoverPerSecond();
    double full = (1.0 - cutFraction) / r;
    double total = 0;
    double rampEnd = Math.min(b, full);
    if (a < rampEnd) {
      total += cutFraction * (rampEnd - a) + r / 2 * (rampEnd * rampEnd - a * a);
    }
    double flatStart = Math.max(a, full);
    if (b > flatStart) {
      total += b - flatStart;
    }
    return total;
  }

  private void refill(long now) {
    if (now - lastRefill <= 0) {
      return;
    }
    double grant = fractionIntegral(lastRefill, now);
    double f = fraction(now);
    recordTokens = Math.min(recordsPerSecond * f, recordTokens + recordsPerSecond * grant);
    if (hasByteBudget) {
      byteTokens = Math.min(bytesPerSecond * f, byteTokens + bytesPerSecond * grant);
    }
    lastRefill = now;
  }
}
