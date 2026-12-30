package com.forwardmeasure.dataprocessing.connectors.sinks;

import static com.forwardmeasure.dataprocessing.connectors.sinks.TestSupport.yaml;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class SinkConstraintsTest {

  /** The design's example (section 3.4), without the index template. */
  static final String DESIGN_EXAMPLE =
      """
      sink:
        kind: opensearch
        url: https://opensearch:9200
        index: screening-v2
        id: uid
        write_mode: index
      payload:
        max_record_bytes: 1048576
        field_limits: {"names[].value": {max_length: 4096}}
      batching:   {max_records: 1000, max_bytes: 8388608, max_linger: PT1S}
      concurrency: {writers: 8, in_flight_per_writer: 2}
      rate:       {records_per_second: 20000, bytes_per_second: 50000000}
      adaptive:   {on: [429, 503, es_rejected_execution], decrease: 0.5, recover_per_second: 0.05, honour_retry_after: true}
      retry:      {initial: PT1S, multiplier: 2, max_attempts: 10}
      ordering:   none
      delivery:   at_least_once_idempotent
      error_handling: {output: rejected_by_sink}
      """;

  @Test
  void theDesignExampleParses() {
    SinkConstraints c = SinkConstraints.parse("ScreeningIndex", yaml(DESIGN_EXAMPLE));
    assertEquals("opensearch", c.kind());
    assertEquals("uid", c.idPath());
    assertEquals(new SinkConstraints.Batching(1000, 8388608, Duration.ofSeconds(1)), c.batching());
    assertEquals(new SinkConstraints.Concurrency(8, 2), c.concurrency());
    assertEquals(2500.0, c.rate().recordsPerWriter(8));
    assertEquals(6250000.0, c.rate().bytesPerWriter(8));
    assertEquals(List.of("429", "503", "es_rejected_execution"), c.adaptive().on());
    assertTrue(c.adaptive().triggeredBy(Set.of("es_rejected_execution_exception")));
    assertTrue(c.adaptive().triggeredBy(Set.of("503")));
    assertFalse(c.adaptive().triggeredBy(Set.of("io_error")));
    assertEquals(10, c.retry().maxAttempts());
    assertEquals(Duration.ofSeconds(4), c.retry().backoffAfter(3));
    assertEquals(1048576, c.payload().maxRecordBytes());
    assertEquals(
        List.of(new SinkConstraints.FieldLimit("names[].value", 4096, null)),
        c.payload().fieldLimits());
    assertEquals(SinkConstraints.Ordering.NONE, c.ordering());
    assertEquals("rejected_by_sink", c.errorOutput());
    assertEquals(2, c.effectiveInFlightPerWriter());
    Set<String> kindKeys = new java.util.HashSet<>();
    SinkConstraints.kindConfig(yaml(DESIGN_EXAMPLE)).fieldNames().forEachRemaining(kindKeys::add);
    assertEquals(Set.of("url", "index", "write_mode"), kindKeys);
  }

  @Test
  void defaultsAreTheDesignValues() {
    SinkConstraints c =
        SinkConstraints.parse(
            "s",
            yaml(
                """
                sink: {kind: memory, id: uid}
                batching: {max_records: 10, max_bytes: 1000, max_linger: PT0.5S}
                concurrency: {writers: 2}
                rate: {records_per_second: 100}
                ordering: per_key
                """));
    assertEquals(1, c.concurrency().inFlightPerWriter());
    assertNull(c.rate().bytesPerSecond());
    assertEquals(0.5, c.adaptive().decrease());
    assertEquals(0.05, c.adaptive().recoverPerSecond());
    assertTrue(c.adaptive().honourRetryAfter());
    assertEquals(new SinkConstraints.Retry(Duration.ofSeconds(1), 2, 10), c.retry());
    assertEquals(1000, c.payload().maxRecordBytes());
    assertNull(c.errorOutput());
    assertEquals(1, c.effectiveInFlightPerWriter());
  }

  @Test
  void mistakesAreRefusedNamingTheKey() {
    String base =
        """
        sink: {kind: memory, id: uid}
        batching: {max_records: 10, max_bytes: 1000, max_linger: PT1S}
        concurrency: {writers: 2, in_flight_per_writer: 1}
        rate: {records_per_second: 100}
        """;
    assertRefused(base + "retries: {max_attempts: 3}\n", "retries");
    assertRefused(base.replace("max_linger", "max_lingr"), "max_linger");
    assertRefused(base + "payload: {max_record_bytes: 2000}\n", "must not exceed max_bytes");
    assertRefused(base + "delivery: exactly_once\n", "delivery");
    assertRefused(base + "ordering: by_id\n", "ordering");
    assertRefused(base.replace("writers: 2", "writers: 0"), "writers must be greater than 0");
    assertRefused(base + "adaptive: {decrease: 1.5}\n", "decrease must be between 0 and 1");
    assertRefused(base + "retry: {initial: 1s}\n", "ISO-8601");
    assertRefused(
        base + "payload: {field_limits: {\"names[].value\": {}}}\n",
        "max_length or max_bytes is given");
    assertRefused(base.replace("rate: {records_per_second: 100}", ""), "rate");
  }

  private static void assertRefused(String text, String expected) {
    IllegalArgumentException ex =
        assertThrows(IllegalArgumentException.class, () -> SinkConstraints.parse("s", yaml(text)));
    assertTrue(ex.getMessage().contains(expected), () -> ex.getMessage() + " lacks " + expected);
  }
}
