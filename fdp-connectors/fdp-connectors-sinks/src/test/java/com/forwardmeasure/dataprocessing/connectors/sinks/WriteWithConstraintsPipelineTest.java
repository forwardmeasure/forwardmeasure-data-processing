package com.forwardmeasure.dataprocessing.connectors.sinks;

import static com.forwardmeasure.dataprocessing.connectors.sinks.TestSupport.causeOf;
import static com.forwardmeasure.dataprocessing.connectors.sinks.TestSupport.counters;
import static com.forwardmeasure.dataprocessing.connectors.sinks.TestSupport.options;
import static com.forwardmeasure.dataprocessing.connectors.sinks.TestSupport.yaml;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.dataprocessing.api.steps.SinkRejection;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.SchemaConverter;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Origin;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.SourceId;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.Boundedness;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.CollectionContract;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.FieldContract;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.FieldType;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.RowContract;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.WindowContract;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.junit.jupiter.api.Test;

/** The whole step on Beam's direct runner, with the in-memory sink. */
class WriteWithConstraintsPipelineTest {

  static final Schema NAME = Schema.builder().addStringField("value").build();
  static final Schema RECORD =
      Schema.builder()
          .addNullableField("uid", Schema.FieldType.STRING)
          .addInt32Field("seq")
          .addArrayField("names", Schema.FieldType.row(NAME))
          .addNullableField("notes", Schema.FieldType.STRING)
          .addDoubleField("score")
          .addBooleanField("reject")
          .build();

  static Row record(String uid, int seq) {
    return record(uid, seq, "n" + seq, "", 1.0, false);
  }

  static Row record(String uid, int seq, String name, String notes, double score, boolean reject) {
    return Row.withSchema(RECORD)
        .addValues(
            uid, seq, List.of(Row.withSchema(NAME).addValue(name).build()), notes, score, reject)
        .build();
  }

  static String config(String extra) {
    return """
    sink: {kind: memory, id: uid}
    batching: {max_records: 5, max_bytes: 100000, max_linger: PT0.2S}
    """
        + extra;
  }

  record Run(PipelineResult result, List<Row> rejected) {}

  static Run run(String name, List<Row> rows, String config, MemorySink sink) {
    Pipeline p = Pipeline.create(options());
    PCollection<Row> input = p.apply(Create.of(rows).withRowSchema(RECORD));
    SinkConstraints c = SinkConstraints.parse(name, yaml(config));
    PCollection<Row> rejected =
        input.apply(name, WriteWithConstraints.of(name, c, sink.factory(), null));
    String key = Collected.collect(rejected);
    PipelineResult result = p.run();
    result.waitUntilFinish();
    return new Run(result, Collected.rows(key));
  }

  @Test
  void atMostWritersTimesInFlightBatchesAreWrittenAtOnce() {
    MemorySink sink = MemorySink.create();
    sink.writeDelayMillis = 15;
    List<Row> rows = new ArrayList<>();
    for (int i = 0; i < 600; i++) {
      rows.add(record("id-" + i, i));
    }
    Run run =
        run(
            "InFlight",
            rows,
            config(
                """
                concurrency: {writers: 3, in_flight_per_writer: 2}
                rate: {records_per_second: 1000000}
                error_handling: {output: rejected}
                """),
            sink);
    assertEquals(600, sink.docs.size());
    int max = sink.maxInFlight.get();
    System.out.println("InFlight: max batches in flight observed = " + max + " (bound 6)");
    assertTrue(max <= 6, "observed " + max + " batches in flight; the bound is 3 x 2");
    assertTrue(max >= 2, "batches were written concurrently (observed " + max + ")");
    assertEquals(600L, counters(run.result(), "InFlight").get(SinkMetrics.WRITTEN));
  }

  @Test
  void perKeyOrderingSerialisesWritesForAnId() {
    MemorySink sink = MemorySink.create();
    sink.writeDelayMillis = 5;
    List<Row> rows = new ArrayList<>();
    for (int i = 0; i < 400; i++) {
      rows.add(record("id-" + (i % 20), i));
    }
    run(
        "PerKey",
        rows,
        config(
            """
            concurrency: {writers: 4, in_flight_per_writer: 3}
            rate: {records_per_second: 1000000}
            ordering: per_key
            error_handling: {output: rejected}
            """),
        sink);
    assertEquals(0, sink.perKeyViolations.get(), "two writes of one id were in flight together");
    assertEquals(20, sink.docs.size());
    assertEquals(400, sink.writesById.values().stream().mapToInt(List::size).sum());
    assertTrue(sink.maxInFlight.get() <= 4, "per_key allows one batch in flight per writer");
  }

  @Test
  void theRateBudgetHoldsInRealTime() {
    MemorySink sink = MemorySink.create();
    List<Row> rows = new ArrayList<>();
    for (int i = 0; i < 1200; i++) {
      rows.add(record("id-" + i, i));
    }
    double rate = 400;
    int writers = 2;
    int maxRecords = 20;
    run(
        "Rate",
        rows,
        """
        sink: {kind: memory, id: uid}
        batching: {max_records: 20, max_bytes: 100000, max_linger: PT0.1S}
        concurrency: {writers: 2, in_flight_per_writer: 2}
        rate: {records_per_second: 400}
        error_handling: {output: rejected}
        """,
        sink);
    assertEquals(1200, sink.docs.size());
    List<long[]> grants = new ArrayList<>(sink.grants);
    grants.sort((a, b) -> Long.compare(a[0], b[0]));
    long t0 = grants.get(0)[0];
    long cumulative = 0;
    // Tolerance, stated: in any interval of T seconds the step sends at most
    // rate x T + rate x 1 s (each writer's full bucket) + one batch per writer.
    double allowance = rate + writers * maxRecords;
    for (long[] g : grants) {
      cumulative += g[1];
      double t = (g[0] - t0) / 1e9;
      assertTrue(
          cumulative <= rate * t + allowance,
          "by "
              + t
              + " s, "
              + cumulative
              + " records were sent; the budget allows "
              + (rate * t + allowance));
    }
    double elapsed = (grants.get(grants.size() - 1)[0] - t0) / 1e9;
    double minimum = (1200 - allowance) / rate;
    System.out.println(
        "Rate: 1200 records in " + elapsed + " s at a budget of 400/s (minimum " + minimum + " s)");
    assertTrue(elapsed >= minimum, "finished in " + elapsed + " s, faster than the budget");
    assertTrue(elapsed <= 3 * 1200 / rate + 5, "finished in " + elapsed + " s, far slower");
  }

  @Test
  void refusalsReachTheErrorOutputAndEveryRecordIsAccountedFor() {
    MemorySink sink = MemorySink.create();
    sink.flaky.put("flaky-1", new AtomicInteger(1));
    sink.flaky.put("flaky-2", new AtomicInteger(2));
    List<Row> rows = new ArrayList<>();
    for (int i = 0; i < 50; i++) {
      rows.add(record("ok-" + i, i));
    }
    rows.add(record("flaky-1", 100));
    rows.add(record("flaky-2", 101));
    rows.add(record("big", 102, "n", "x".repeat(600), 1.0, false));
    rows.add(record("long-name", 103, "ü".repeat(41), "", 1.0, false));
    rows.add(record(null, 104));
    rows.add(record("nan", 105, "n", "", Double.NaN, false));
    rows.add(record("refused-1", 106, "n", "", 1.0, true));
    rows.add(record("refused-2", 107, "n", "", 1.0, true));
    Run run =
        run(
            "Accounting",
            rows,
            config(
                """
                payload:
                  max_record_bytes: 500
                  field_limits: {"names[].value": {max_length: 40}}
                concurrency: {writers: 2, in_flight_per_writer: 2}
                rate: {records_per_second: 1000000}
                retry: {initial: PT0.01S, multiplier: 2, max_attempts: 5}
                error_handling: {output: rejected}
                """),
            sink);

    Map<String, SinkRejection> byReason = new HashMap<>();
    for (Row row : run.rejected()) {
      SinkRejection r = SinkErrors.read(row);
      assertNull(byReason.put(r.reason() + "/" + r.recordId(), r));
      assertEquals("Accounting", r.sink());
      assertEquals("memory", r.sinkKind());
    }
    assertEquals(6, run.rejected().size(), () -> run.rejected().toString());

    SinkRejection big = byReason.get("record_too_large/big");
    assertNotNull(big);
    assertTrue(big.detail().contains("payload.max_record_bytes is 500"));
    assertTrue(big.document().contains("x".repeat(600)), "never truncated");
    assertEquals(0, big.attempts());

    SinkRejection longName = byReason.get("field_too_long/long-name");
    assertNotNull(longName);
    assertEquals("names[0].value", longName.field());
    assertEquals("value has 41 characters; the limit is 40", longName.detail());
    assertTrue(longName.document().contains("ü".repeat(41)));

    SinkRejection missing = byReason.get("missing_id/null");
    assertNotNull(missing);
    assertEquals("uid", missing.field());
    assertTrue(missing.document().contains("\"seq\":104"));

    SinkRejection nan = byReason.get("value_not_representable/nan");
    assertNotNull(nan);
    assertEquals("score", nan.field());
    assertTrue(nan.document().contains("\"score\":\"NaN\""));

    for (String id : List.of("refused-1", "refused-2")) {
      SinkRejection r = byReason.get("mapper_parsing_exception/" + id);
      assertNotNull(r, id);
      assertEquals("failed to parse field [reject] of " + id, r.detail());
      assertTrue(r.document().contains("\"uid\":\"" + id + "\""));
      assertEquals(1, r.attempts());
    }

    assertEquals(52, sink.docs.size(), "50 ok + 2 flaky, retried until written");
    Map<String, Long> m = counters(run.result(), "Accounting");
    long received = m.get(SinkMetrics.RECEIVED);
    long written = m.get(SinkMetrics.WRITTEN);
    long rejected = m.get(SinkMetrics.REJECTED);
    assertEquals(rows.size(), received);
    assertEquals(received, written + rejected, "received = written + rejected");
    assertEquals(52, written);
    assertEquals(run.rejected().size(), rejected);
    assertEquals(1L, m.get(SinkMetrics.rejectedBy("record_too_large")));
    assertEquals(1L, m.get(SinkMetrics.rejectedBy("field_too_long")));
    assertEquals(1L, m.get(SinkMetrics.rejectedBy("missing_id")));
    assertEquals(1L, m.get(SinkMetrics.rejectedBy("value_not_representable")));
    assertEquals(2L, m.get(SinkMetrics.rejectedBy("mapper_parsing_exception")));
    assertTrue(m.get(SinkMetrics.RETRIES_TRANSIENT) >= 2, m.toString());
  }

  @Test
  void withoutAnErrorOutputARefusalFailsTheRunWithTheTypedFailure() {
    MemorySink sink = MemorySink.create();
    List<Row> rows = List.of(record("a", 1), record("b", 2, "n", "", 1.0, true));
    Exception ex =
        assertThrows(
            Exception.class,
            () ->
                run(
                    "NoErrorOutput",
                    rows,
                    config(
                        """
                        concurrency: {writers: 1}
                        rate: {records_per_second: 1000000}
                        """),
                    sink));
    SinkWriteFailedException typed = causeOf(ex, SinkWriteFailedException.class);
    assertNotNull(typed, () -> "no typed failure in " + ex);
    assertEquals(SinkWriteFailedException.Failure.REJECTED_WITHOUT_ERROR_OUTPUT, typed.failure());
    assertEquals("mapper_parsing_exception", typed.reason());
    assertEquals("NoErrorOutput", typed.sink());
  }

  @Test
  void aSinkThatStaysDownFailsTheRunAfterMaxAttempts() {
    MemorySink sink = MemorySink.create();
    sink.alwaysTransient = true;
    Exception ex =
        assertThrows(
            Exception.class,
            () ->
                run(
                    "Down",
                    List.of(record("a", 1)),
                    config(
                        """
                        concurrency: {writers: 1}
                        rate: {records_per_second: 1000000}
                        retry: {initial: PT0.01S, multiplier: 2, max_attempts: 3}
                        error_handling: {output: rejected}
                        """),
                    sink));
    SinkWriteFailedException typed = causeOf(ex, SinkWriteFailedException.class);
    assertNotNull(typed, () -> "no typed failure in " + ex);
    assertEquals(SinkWriteFailedException.Failure.RETRIES_EXHAUSTED, typed.failure());
    assertEquals(3, typed.attempts());
    assertEquals("Down", typed.sink());
  }

  // ------------------------------------------------------------------ the YAML binding

  static PlannedNode node(String config, List<String> errorFields) {
    JsonNode cfg = yaml(config);
    String errPort = cfg.path("error_handling").path("output").asText(null);
    Map<String, CollectionContract> outputs = new HashMap<>();
    if (errPort != null) {
      RowContract contract =
          errorFields == null
              ? SchemaConverter.fromBeamSchema(SinkErrors.SCHEMA)
              : new RowContract(
                  errorFields.stream()
                      .map(f -> FieldContract.of(f, FieldType.STRING, false))
                      .toList());
      outputs.put(
          errPort, new CollectionContract(contract, Boundedness.BOUNDED, WindowContract.GLOBAL));
    }
    return new PlannedNode(
        "ScreeningIndex",
        "ScreeningIndex",
        WriteWithConstraintsBinding.YAML_TYPE,
        WriteWithConstraintsBinding.DESCRIPTOR.bindingId(),
        WriteWithConstraintsBinding.DESCRIPTOR.version(),
        "ScreeningIndex",
        "",
        cfg,
        WindowContract.GLOBAL,
        List.of(),
        outputs,
        errPort,
        true,
        Origin.unknown(SourceId.programmatic("test"), "pipeline.transforms[1]"));
  }

  @Test
  void theYamlBindingCompilesRunsAndReturnsTheErrorOutput() {
    MemorySink sink = MemorySink.create();
    NodeBinding binding = WriteWithConstraintsBinding.binding(null, List.of(sink.kind()));
    assertEquals("WriteWithConstraints", binding.descriptor().yamlType());
    assertTrue(binding.descriptor().sink());
    assertTrue(binding.descriptor().supportsErrorOutput());
    Pipeline p = Pipeline.create(options());
    PCollection<Row> input =
        p.apply(
            Create.of(List.of(record("a", 1), record("b", 2, "n", "", 1.0, true)))
                .withRowSchema(RECORD));
    Map<String, PCollection<Row>> out =
        binding.apply(
            p,
            node(
                config(
                    """
                    concurrency: {writers: 2}
                    rate: {records_per_second: 1000000}
                    error_handling: {output: rejected_by_sink}
                    """),
                null),
            Map.of("input", input));
    assertEquals(List.of("rejected_by_sink"), List.copyOf(out.keySet()));
    String key = Collected.collect(out.get("rejected_by_sink"));
    p.run().waitUntilFinish();
    List<Row> rejected = Collected.rows(key);
    assertEquals(1, rejected.size());
    assertEquals("b", SinkErrors.read(rejected.get(0)).recordId());
    assertEquals("ScreeningIndex", SinkErrors.read(rejected.get(0)).sink());
    assertEquals(1, sink.docs.size());
  }

  @Test
  void theBindingRefusesAnErrorContractThatIsNotTheSinkErrorSchema() {
    MemorySink sink = MemorySink.create();
    NodeBinding binding = WriteWithConstraintsBinding.binding(null, List.of(sink.kind()));
    Pipeline p = Pipeline.create(options());
    PCollection<Row> input = p.apply(Create.of(List.of(record("a", 1))).withRowSchema(RECORD));
    String cfg =
        config(
            """
            concurrency: {writers: 2}
            rate: {records_per_second: 1000000}
            error_handling: {output: rejected_by_sink}
            """);
    IllegalStateException ex =
        assertThrows(
            IllegalStateException.class,
            () ->
                binding.apply(
                    p,
                    node(cfg, List.of("failed_record", "error_message")),
                    Map.of("input", input)));
    assertTrue(ex.getMessage().contains("SinkErrors.SCHEMA"), ex.getMessage());

    IllegalArgumentException unknownKind =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                binding.apply(
                    p, node(cfg.replace("kind: memory", "kind: jdbc"), null), Map.of("in", input)));
    assertTrue(unknownKind.getMessage().contains("unknown sink.kind 'jdbc'"));

    IllegalArgumentException badPath =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                binding.apply(
                    p,
                    node(
                        cfg + "payload: {field_limits: {\"names.value\": {max_length: 3}}}\n",
                        null),
                    Map.of("in", input)));
    assertTrue(badPath.getMessage().contains("not a row"), badPath.getMessage());
  }
}
