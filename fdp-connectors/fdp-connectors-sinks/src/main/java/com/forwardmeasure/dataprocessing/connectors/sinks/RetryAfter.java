package com.forwardmeasure.dataprocessing.connectors.sinks;

import java.time.Duration;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** A sink's {@code Retry-After} header, in seconds or as an HTTP date (RFC 9110 §10.2.3). */
public final class RetryAfter {

  private static final Logger LOG = LoggerFactory.getLogger(RetryAfter.class);

  private RetryAfter() {}

  /**
   * The wait the header asks for; empty when the header is absent or unreadable (logged). A date in
   * the past is a wait of zero.
   */
  public static Optional<Duration> parse(String header) {
    if (header == null) {
      return Optional.empty();
    }
    String value = header.trim();
    try {
      long seconds = Long.parseLong(value);
      return Optional.of(Duration.ofSeconds(Math.max(0, seconds)));
    } catch (NumberFormatException notSeconds) {
      try {
        ZonedDateTime at = ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME);
        Duration d = Duration.between(ZonedDateTime.now(at.getZone()), at);
        return Optional.of(d.isNegative() ? Duration.ZERO : d);
      } catch (DateTimeParseException ex) {
        LOG.warn("Ignoring an unreadable Retry-After header '{}'", value, ex);
        return Optional.empty();
      }
    }
  }
}
