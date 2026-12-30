package com.forwardmeasure.dataprocessing.connectors.sinks;

import static com.forwardmeasure.dataprocessing.connectors.sinks.TestSupport.yaml;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import org.junit.jupiter.api.Test;

/** Retry, adaptive slowdown, Retry-After and per-key re-sends, on a fake clock. */
class ConstrainedBatchWriterTest {

  static SinkConstraints constraints(String extra) {
    return SinkConstraints.parse(
        "Test",
        yaml(
            """
            sink: {kind: memory, id: uid}
            batching: {max_records: 100, max_bytes: 100000, max_linger: PT1S}
            concurrency: {writers: 1}
            rate: {records_per_second: 1000000}
            retry: {initial: PT1S, multiplier: 2, max_attempts: 3}
            error_handling: {output: rejected}
            """
                + extra));
  }

  /** A writer answering from a script: (call number from 0, batch) -> result. */
  static final class Scripted implements SinkWriter {
    final BiFunction<Integer, List<SinkRecord>, BatchResult> script;
    final List<List<String>> calls = new ArrayList<>();
    final List<Double> callTimes = new ArrayList<>();
    final FakeClock clock;

    Scripted(FakeClock clock, BiFunction<Integer, List<SinkRecord>, BatchResult> script) {
      this.clock = clock;
      this.script = script;
    }

    @Override
    public BatchResult write(List<SinkRecord> batch) {
      calls.add(batch.stream().map(SinkRecord::documentText).toList());
      callTimes.add(clock.seconds());
      return script.apply(calls.size() - 1, batch);
    }

    @Override
    public void close() {}
  }

  static List<SinkRecord> records(String... idAndTag) {
    List<SinkRecord> out = new ArrayList<>();
    for (String s : idAndTag) {
      String id = s.split(":")[0];
      out.add(new SinkRecord(id, s.getBytes(StandardCharsets.UTF_8)));
    }
    return out;
  }

  static BatchResult all(int n, RecordOutcome o, Set<String> signals, Duration retryAfter) {
    return BatchResult.uniform(n, o, signals, Optional.ofNullable(retryAfter));
  }

  static final RecordOutcome UNAVAILABLE = RecordOutcome.transientFailure("503", "HTTP 503");
  static final RecordOutcome THROTTLED = RecordOutcome.throttled("429", "HTTP 429");

  static WriterBudget budget(SinkConstraints c, FakeClock clock) {
    return new WriterBudget(c.rate().recordsPerSecond(), null, c.adaptive(), clock);
  }

  @Test
  void transientFailuresAreRetriedWithBackoff() throws Exception {
    FakeClock clock = new FakeClock();
    SinkConstraints c = constraints("");
    Scripted w =
        new Scripted(
            clock,
            (call, batch) ->
                call < 2
                    ? all(batch.size(), UNAVAILABLE, Set.of("503"), null)
                    : BatchResult.allWritten(batch.size()));
    ConstrainedBatchWriter.BatchReport r =
        new ConstrainedBatchWriter("Test", "memory", c, w, clock)
            .write(budget(c, clock), records("a", "b"));
    assertEquals(2, r.written());
    assertEquals(3, r.attempts());
    assertEquals(2, r.transientRetries());
    assertEquals(List.of(Duration.ofSeconds(1), Duration.ofSeconds(2)), clock.sleeps);
    assertEquals(2, r.adaptiveCuts(), "503 is in the default adaptive.on");
  }

  @Test
  void afterMaxAttemptsTheTypedResumableFailureIsRaised() {
    FakeClock clock = new FakeClock();
    SinkConstraints c = constraints("");
    Scripted w =
        new Scripted(clock, (call, batch) -> all(batch.size(), UNAVAILABLE, Set.of(), null));
    SinkWriteFailedException ex =
        assertThrows(
            SinkWriteFailedException.class,
            () ->
                new ConstrainedBatchWriter("ScreeningIndex", "memory", c, w, clock)
                    .write(budget(c, clock), records("a", "b", "c")));
    assertEquals(SinkWriteFailedException.Failure.RETRIES_EXHAUSTED, ex.failure());
    assertEquals("ScreeningIndex", ex.sink());
    assertEquals("memory", ex.sinkKind());
    assertEquals("503", ex.reason());
    assertEquals(3, ex.attempts());
    assertEquals(3, ex.records());
    assertTrue(ex.resumable());
    assertTrue(ex.getMessage().contains("ScreeningIndex"), ex.getMessage());
    assertEquals(3, w.calls.size());
    assertEquals(List.of(Duration.ofSeconds(1), Duration.ofSeconds(2)), clock.sleeps);
  }

  @Test
  void throttlingSlowsButNeverFails() throws Exception {
    FakeClock clock = new FakeClock();
    SinkConstraints c = constraints("");
    Scripted w =
        new Scripted(
            clock,
            (call, batch) ->
                call < 6
                    ? all(batch.size(), THROTTLED, Set.of("429"), null)
                    : BatchResult.allWritten(batch.size()));
    WriterBudget budget = budget(c, clock);
    ConstrainedBatchWriter.BatchReport r =
        new ConstrainedBatchWriter("Test", "memory", c, w, clock).write(budget, records("a"));
    assertEquals(1, r.written());
    assertEquals(7, r.attempts(), "six throttled answers did not use up the three attempts");
    assertEquals(6, r.throttledRetries());
    assertEquals(0, r.transientRetries());
    assertEquals(
        List.of(1L, 2L, 4L, 4L, 4L, 4L),
        clock.sleeps.stream().map(Duration::toSeconds).toList(),
        "back-off grows as for transient failures but stops at max_attempts");
    assertEquals(6, budget.cuts());
  }

  @Test
  void retryAfterIsHonouredAndPausesTheWriter() throws Exception {
    FakeClock clock = new FakeClock();
    SinkConstraints c = constraints("");
    Scripted w =
        new Scripted(
            clock,
            (call, batch) ->
                call == 0
                    ? all(batch.size(), THROTTLED, Set.of("429"), Duration.ofSeconds(7))
                    : BatchResult.allWritten(batch.size()));
    new ConstrainedBatchWriter("Test", "memory", c, w, clock).write(budget(c, clock), records("a"));
    assertEquals(List.of(0.0, 7.0), w.callTimes);
  }

  @Test
  void retryAfterIsIgnoredWhenNotHonoured() throws Exception {
    FakeClock clock = new FakeClock();
    SinkConstraints c = constraints("adaptive: {honour_retry_after: false}\n");
    Scripted w =
        new Scripted(
            clock,
            (call, batch) ->
                call == 0
                    ? all(batch.size(), THROTTLED, Set.of("429"), Duration.ofSeconds(7))
                    : BatchResult.allWritten(batch.size()));
    new ConstrainedBatchWriter("Test", "memory", c, w, clock).write(budget(c, clock), records("a"));
    assertEquals(List.of(0.0, 1.0), w.callTimes);
  }

  @Test
  void overloadSignalsCutTheBudget() throws Exception {
    FakeClock clock = new FakeClock();
    SinkConstraints c = constraints("");
    WriterBudget budget = budget(c, clock);
    Scripted w =
        new Scripted(
            clock,
            (call, batch) ->
                call == 0
                    ? all(batch.size(), THROTTLED, Set.of("es_rejected_execution_exception"), null)
                    : BatchResult.allWritten(batch.size()));
    ConstrainedBatchWriter.BatchReport r =
        new ConstrainedBatchWriter("Test", "memory", c, w, clock).write(budget, records("a"));
    assertEquals(1, r.adaptiveCuts());
    assertEquals(1, budget.cuts());
    // Cut to 0.5 at t=0, then 1 s of back-off at +0.05/s.
    assertEquals(0.55, budget.fraction(), 1e-9);
  }

  @Test
  void onlyFailedRecordsAreSentAgainAndRefusalsCarryTheSinksReason() throws Exception {
    FakeClock clock = new FakeClock();
    SinkConstraints c = constraints("");
    Scripted w =
        new Scripted(
            clock,
            (call, batch) ->
                call == 0
                    ? new BatchResult(
                        List.of(
                            RecordOutcome.permanent(
                                "mapper_parsing_exception", "failed to parse [dob]"),
                            UNAVAILABLE,
                            RecordOutcome.written()),
                        Set.of(),
                        Optional.empty())
                    : BatchResult.allWritten(batch.size()));
    ConstrainedBatchWriter.BatchReport r =
        new ConstrainedBatchWriter("Test", "memory", c, w, clock)
            .write(budget(c, clock), records("a:1", "b:1", "c:1"));
    assertEquals(List.of(List.of("a:1", "b:1", "c:1"), List.of("b:1")), w.calls);
    assertEquals(2, r.written());
    assertEquals(
        List.of(
            new ConstrainedBatchWriter.Rejection(
                "a", "a:1", "mapper_parsing_exception", "failed to parse [dob]", 1)),
        r.rejections());
  }

  @Test
  void perKeyResendsLaterWritesOfTheSameIdAfterARetriedOne() throws Exception {
    BiFunction<Integer, List<SinkRecord>, BatchResult> script =
        (call, batch) ->
            call == 0
                ? new BatchResult(
                    List.of(UNAVAILABLE, RecordOutcome.written(), RecordOutcome.written()),
                    Set.of(),
                    Optional.empty())
                : BatchResult.allWritten(batch.size());

    FakeClock clock = new FakeClock();
    SinkConstraints perKey = constraints("ordering: per_key\n");
    Scripted w = new Scripted(clock, script);
    new ConstrainedBatchWriter("Test", "memory", perKey, w, clock)
        .write(budget(perKey, clock), records("x:v1", "y:v1", "x:v2"));
    assertEquals(
        List.of(List.of("x:v1", "y:v1", "x:v2"), List.of("x:v1", "x:v2")),
        w.calls,
        "x:v2 is written again after x:v1, so x ends at v2");

    FakeClock clock2 = new FakeClock();
    SinkConstraints none = constraints("ordering: none\n");
    Scripted w2 = new Scripted(clock2, script);
    new ConstrainedBatchWriter("Test", "memory", none, w2, clock2)
        .write(budget(none, clock2), records("x:v1", "y:v1", "x:v2"));
    assertEquals(List.of(List.of("x:v1", "y:v1", "x:v2"), List.of("x:v1")), w2.calls);
  }

  @Test
  void aRefusedBatchFailsAtOnceWithoutRetrying() {
    FakeClock clock = new FakeClock();
    SinkConstraints c = constraints("");
    SinkWriter w =
        new SinkWriter() {
          @Override
          public BatchResult write(List<SinkRecord> batch) throws SinkBatchRefusedException {
            throw new SinkBatchRefusedException("http_401", "HTTP 401: unauthorized");
          }

          @Override
          public void close() {}
        };
    SinkWriteFailedException ex =
        assertThrows(
            SinkWriteFailedException.class,
            () ->
                new ConstrainedBatchWriter("Test", "memory", c, w, clock)
                    .write(budget(c, clock), records("a")));
    assertEquals(SinkWriteFailedException.Failure.BATCH_REFUSED, ex.failure());
    assertEquals("http_401", ex.reason());
    assertTrue(ex.getCause() instanceof SinkBatchRefusedException);
    assertTrue(clock.sleeps.isEmpty());
  }
}
