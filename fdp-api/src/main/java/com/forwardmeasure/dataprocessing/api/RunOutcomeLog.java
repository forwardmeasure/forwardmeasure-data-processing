package com.forwardmeasure.dataprocessing.api;

import java.util.Optional;

/**
 * The run outcome's line in a runner's log. A runner always logs its complete outcome as one line
 * carrying {@link #MARKER}; when the outcome is larger than a Kubernetes termination message holds,
 * the termination message says so and the dispatcher reads the outcome from that line instead.
 */
public final class RunOutcomeLog {

  /** What precedes the outcome's JSON on its log line. */
  public static final String MARKER = "fdp-run-outcome: ";

  private RunOutcomeLog() {}

  /** The text a runner logs for {@code outcomeJson}. */
  public static String line(String outcomeJson) {
    return MARKER + outcomeJson;
  }

  /**
   * The outcome JSON of the last marked line of {@code log}: the text after the marker to the end
   * of that line. Empty when no line carries the marker.
   */
  public static Optional<String> last(String log) {
    if (log == null) return Optional.empty();
    int at = log.lastIndexOf(MARKER);
    if (at < 0) return Optional.empty();
    int start = at + MARKER.length();
    int end = log.indexOf('\n', start);
    String json = (end < 0 ? log.substring(start) : log.substring(start, end)).strip();
    return json.isEmpty() ? Optional.empty() : Optional.of(json);
  }
}
