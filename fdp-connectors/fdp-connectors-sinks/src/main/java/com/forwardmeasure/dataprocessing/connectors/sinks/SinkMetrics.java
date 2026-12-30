package com.forwardmeasure.dataprocessing.connectors.sinks;

import com.forwardmeasure.dataprocessing.api.RunCounter;
import com.forwardmeasure.dataprocessing.api.RunCounterReason;
import com.forwardmeasure.dataprocessing.api.RunCounters;
import java.util.Locale;

/**
 * Beam metric names of a sink step. All are counters in the namespace {@code fdp.sink.<step>}.
 *
 * <ul>
 *   <li>{@code received}: records that reached the step.
 *   <li>{@code written}: records the sink committed.
 *   <li>{@code rejected}: records sent to the error output (or that failed the run when there is
 *       none); {@code rejected.<reason>} counts them by reason.
 *   <li>{@code batches}: batches written; {@code retries.transient} and {@code retries.throttled}:
 *       attempts made again; {@code adaptive.cuts}: budget cuts.
 * </ul>
 *
 * <p>For a run that succeeded, {@code received = written + rejected}.
 */
public final class SinkMetrics {

  public static final String RECEIVED = RunCounter.RECEIVED.getValue();
  public static final String WRITTEN = RunCounter.WRITTEN.getValue();
  public static final String REJECTED = RunCounter.REJECTED.getValue();
  public static final String REJECTED_PREFIX = RunCounterReason.REJECTED.getValue();
  public static final String BATCHES = RunCounter.BATCHES.getValue();
  public static final String RETRIES_TRANSIENT = RunCounter.RETRIES_TRANSIENT.getValue();
  public static final String RETRIES_THROTTLED = RunCounter.RETRIES_THROTTLED.getValue();
  public static final String ADAPTIVE_CUTS = RunCounter.ADAPTIVE_CUTS.getValue();

  private SinkMetrics() {}

  /** The namespace of the step {@code sinkName}. */
  public static String namespace(String sinkName) {
    return RunCounters.sink(sinkName);
  }

  /** The counter name for rejections with {@code reason}; the reason is kept to [a-z0-9_.-]. */
  public static String rejectedBy(String reason) {
    return REJECTED_PREFIX + reason.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9_.-]", "_");
  }
}
