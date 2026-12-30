package com.forwardmeasure.dataprocessing.connectors.sinks;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/** The {@code Retry-After} reading both HTTP sink kinds share. */
class RetryAfterTest {

  @Test
  void secondsDatesAndUnreadableValues() {
    assertEquals(Optional.empty(), RetryAfter.parse(null));
    assertEquals(Optional.of(Duration.ofSeconds(3)), RetryAfter.parse(" 3 "));
    assertEquals(Optional.of(Duration.ZERO), RetryAfter.parse("-5"));
    assertEquals(Optional.empty(), RetryAfter.parse("soon"));
    String past =
        DateTimeFormatter.RFC_1123_DATE_TIME.format(
            ZonedDateTime.of(2000, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC));
    assertEquals(Optional.of(Duration.ZERO), RetryAfter.parse(past));
    String future =
        DateTimeFormatter.RFC_1123_DATE_TIME.format(
            ZonedDateTime.now(ZoneOffset.UTC).plusSeconds(120));
    Duration d = RetryAfter.parse(future).orElseThrow();
    assertTrue(
        d.compareTo(Duration.ofSeconds(100)) > 0 && d.compareTo(Duration.ofSeconds(121)) < 0,
        d::toString);
  }
}
