package com.forwardmeasure.dataprocessing.connectors.sinks.opensearch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.DecimalNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.api.steps.Batching;
import com.forwardmeasure.dataprocessing.api.steps.Concurrency;
import com.forwardmeasure.dataprocessing.api.steps.ErrorHandling;
import com.forwardmeasure.dataprocessing.api.steps.ItinerisSink;
import com.forwardmeasure.dataprocessing.api.steps.OpenSearchSink;
import com.forwardmeasure.dataprocessing.api.steps.Rate;
import com.forwardmeasure.dataprocessing.api.steps.Retry;
import com.forwardmeasure.dataprocessing.api.steps.SinkRejection;
import com.forwardmeasure.dataprocessing.api.steps.SinkTarget;
import com.forwardmeasure.dataprocessing.api.steps.WriteWithConstraintsConfig;
import com.forwardmeasure.dataprocessing.connectors.sinks.BatchResult;
import com.forwardmeasure.dataprocessing.connectors.sinks.RecordOutcome;
import com.forwardmeasure.dataprocessing.connectors.sinks.RowJsonTestData;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkBatchRefusedException;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkConstraints;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkErrors;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkMetrics;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkRecord;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkWriteFailedException;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkWriter;
import com.forwardmeasure.dataprocessing.connectors.sinks.WriteWithConstraints;
import java.io.IOException;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.Stream;
import org.apache.beam.runners.direct.DirectRunner;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.metrics.MetricNameFilter;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.MetricsFilter;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.junit.jupiter.api.Test;

/** The OpenSearch sink kind against a JDK HTTP server imitating {@code _bulk}. */
class OpenSearchSinkTest {

  static final SecretResolver SECRETS =
      SecretResolver.fromMap(Map.of("secret://tenant/os-password", "s3cret"));
  static final String AUTH =
      "Basic " + Base64.getEncoder().encodeToString("fdp:s3cret".getBytes(StandardCharsets.UTF_8));

  // A subject row's own columns, and the fields of the documents the write-mode test sends.
  static final String UID = "uid";
  static final String PERSON = "person";
  static final String X = "x";
  static final String Y = "y";

  static final Schema SUBJECT =
      Schema.builder()
          .addStringField(UID)
          .addRowField(PERSON, RowJsonTestData.PERSON)
          .addBooleanField(FakeOpenSearch.POISON)
          .build();

  private static final String UPSERT_DOC = ContractJson.name(OpenSearchBulkWriter.Upsert::doc);
  private static final String UPSERT_AS_DOC =
      ContractJson.name(OpenSearchBulkWriter.Upsert::docAsUpsert);

  static final String PASSWORD_REF = "secret://tenant/os-password";

  /** The sink, as basic-auth with the tenant's password. */
  static OpenSearchSink sink(String url, String index, OpenSearchSink.WriteMode mode) {
    return new OpenSearchSink(url, index, mode, "fdp", PASSWORD_REF, null, "PT60S");
  }

  /** The step's settings: the sink writing records by their uid, and how it retries. */
  static JsonNode config(String url, Retry retry) {
    return ContractJson.write(
        new WriteWithConstraintsConfig(
            ContractJson.merge(
                ContractJson.write(
                    new SinkTarget(OpenSearchSinkKind.KIND, SUBJECT.getField(0).getName())),
                sink(url, "screening-test", null)),
            null,
            new Batching(10, 1_000_000, "PT0.1S"),
            new Concurrency(1, null),
            new Rate(100_000, null),
            null,
            retry,
            null,
            null,
            new ErrorHandling("rejected_by_sink")));
  }

  static Row subject(String uid, boolean poison) {
    return Row.withSchema(SUBJECT).addValues(uid, RowJsonTestData.person(), poison).build();
  }

  /** The document the sink writes for a subject: the person exactly as RowJson writes it. */
  static String expectedDoc(String uid, boolean poison) {
    StringWriter out = new StringWriter();
    try (JsonGenerator g = JsonTrees.mapper().getFactory().createGenerator(out)) {
      g.writeStartObject();
      g.writeStringField(UID, uid);
      g.writeFieldName(PERSON);
      g.writeRawValue(RowJsonTestData.PERSON_JSON);
      g.writeBooleanField(FakeOpenSearch.POISON, poison);
      g.writeEndObject();
    } catch (IOException ex) {
      throw new UncheckedIOException(ex);
    }
    return out.toString();
  }

  /** A document of the write-mode test: name, value, name, value ... */
  static String document(Object... nameValue) {
    ObjectNode d = JsonNodeFactory.instance.objectNode();
    for (int i = 0; i < nameValue.length; i += 2) {
      String name = (String) nameValue[i];
      // set as it is: the node factory would strip a decimal's trailing zeros
      if (nameValue[i + 1] instanceof BigDecimal decimal) d.set(name, DecimalNode.valueOf(decimal));
      else d.put(name, (Integer) nameValue[i + 1]);
    }
    return text(d);
  }

  static String text(JsonNode tree) {
    return new String(JsonTrees.bytes(tree), StandardCharsets.UTF_8);
  }

  /** One action line of a _bulk body, as the writer sends it. */
  static String action(OpenSearchBulkWriter.WriteMode mode, String index, String id)
      throws Exception {
    return JsonTrees.mapper()
            .writeValueAsString(Map.of(mode.action, new OpenSearchBulkWriter.BulkAction(index, id)))
        + "\n";
  }

  /** One upsert line of a _bulk body, as the writer sends it. */
  static String upsert(String document) {
    ObjectNode line = JsonNodeFactory.instance.objectNode();
    line.set(UPSERT_DOC, JsonTrees.read(document.getBytes(StandardCharsets.UTF_8)));
    line.put(UPSERT_AS_DOC, true);
    return text(line) + "\n";
  }

  record Run(PipelineResult result, List<Row> rejected) {}

  static final Map<String, ConcurrentLinkedQueue<Row>> COLLECTED = new ConcurrentHashMap<>();

  static final class CollectFn extends DoFn<Row, Void> {
    final String key;

    CollectFn(String key) {
      this.key = key;
    }

    @ProcessElement
    public void process(@Element Row row) {
      COLLECTED.get(key).add(row);
    }
  }

  static Run run(String name, List<Row> rows, JsonNode cfg) throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    options.setRunner(DirectRunner.class);
    Pipeline p = Pipeline.create(options);
    PCollection<Row> input = p.apply(Create.of(rows).withRowSchema(SUBJECT));
    SinkConstraints c = SinkConstraints.parse(name, cfg);
    var factory = new OpenSearchSinkKind().configure(name, SinkConstraints.kindConfig(cfg));
    PCollection<Row> rejected =
        input.apply(name, WriteWithConstraints.of(name, c, factory, SECRETS));
    String key = UUID.randomUUID().toString();
    COLLECTED.put(key, new ConcurrentLinkedQueue<>());
    rejected.apply(ParDo.of(new CollectFn(key)));
    PipelineResult result = p.run();
    result.waitUntilFinish();
    return new Run(result, List.copyOf(COLLECTED.get(key)));
  }

  static Map<String, Long> counters(PipelineResult result, String sinkName) {
    Map<String, Long> out = new HashMap<>();
    for (MetricResult<Long> c :
        result
            .metrics()
            .queryMetrics(
                MetricsFilter.builder()
                    .addNameFilter(MetricNameFilter.inNamespace(SinkMetrics.namespace(sinkName)))
                    .build())
            .getCounters()) {
      out.merge(c.getName().getName(), c.getCommitted(), Long::sum);
    }
    return out;
  }

  @Test
  void nestedRowsArriveAsExactJsonAndRefusalsReachTheErrorOutput() throws Exception {
    try (FakeOpenSearch os = new FakeOpenSearch()) {
      os.expectedAuthorization = AUTH;
      Run run =
          run(
              "Screening",
              List.of(subject("S-1", false), subject("S-2", false), subject("S-3", true)),
              config(os.url(), null));
      assertEquals(expectedDoc("S-1", false), os.docs.get("screening-test/S-1"));
      assertEquals(expectedDoc("S-2", false), os.docs.get("screening-test/S-2"));
      assertEquals(2, os.docs.size());
      assertTrue(os.requests.stream().allMatch(r -> AUTH.equals(r.authorization())));

      assertEquals(1, run.rejected().size());
      Row errRow = run.rejected().get(0);
      assertEquals(SinkErrors.SCHEMA, errRow.getSchema());
      SinkRejection err = SinkErrors.read(errRow);
      assertEquals("Screening", err.sink());
      assertEquals(OpenSearchSinkKind.KIND, err.sinkKind());
      assertEquals("mapper_parsing_exception", err.reason());
      assertEquals("S-3", err.recordId());
      assertEquals(expectedDoc("S-3", true), err.document());
      assertTrue(err.detail().contains("failed to parse field [poison]"));
      assertEquals(1, err.attempts());

      Map<String, Long> m = counters(run.result(), "Screening");
      assertEquals(3L, m.get(SinkMetrics.RECEIVED));
      assertEquals(2L, m.get(SinkMetrics.WRITTEN));
      assertEquals(1L, m.get(SinkMetrics.REJECTED));
      assertEquals(1L, m.get(SinkMetrics.rejectedBy("mapper_parsing_exception")));
    }
  }

  @Test
  void throttlingWithRetryAfterIsHonouredInRealTimeAndCutsTheBudget() throws Exception {
    try (FakeOpenSearch os = new FakeOpenSearch()) {
      os.enqueue(429, "1", FakeOpenSearch.refusal("too many requests"));
      Run run =
          run(
              "Throttled",
              List.of(subject("S-1", false), subject("S-2", false), subject("S-3", false)),
              config(os.url(), new Retry("PT0.01S", 2.0, 1)));
      assertEquals(3, os.docs.size());
      assertEquals(2, os.requests.size());
      long gapMillis = (os.requests.get(1).nanos() - os.requests.get(0).nanos()) / 1_000_000;
      System.out.println(
          "Throttled: second _bulk came " + gapMillis + " ms after a Retry-After: 1");
      assertTrue(gapMillis >= 1000, "Retry-After: 1 was not honoured: " + gapMillis + " ms");
      Map<String, Long> m = counters(run.result(), "Throttled");
      assertEquals(1L, m.get(SinkMetrics.RETRIES_THROTTLED));
      assertEquals(1L, m.get(SinkMetrics.ADAPTIVE_CUTS));
      assertEquals(3L, m.get(SinkMetrics.WRITTEN), "max_attempts 1 did not fail a throttled run");
    }
  }

  @Test
  void aClusterThatStaysUnavailableFailsTheRunWithTheTypedFailure() throws Exception {
    try (FakeOpenSearch os = new FakeOpenSearch()) {
      for (int i = 0; i < 10; i++) {
        os.enqueue(503, null, FakeOpenSearch.refusal("unavailable"));
      }
      Exception ex =
          assertThrows(
              Exception.class,
              () ->
                  run(
                      "Unavailable",
                      List.of(subject("S-1", false)),
                      config(os.url(), new Retry("PT0.01S", 2.0, 3))));
      SinkWriteFailedException typed =
          Stream.iterate((Throwable) ex, t -> t != null, Throwable::getCause)
              .filter(SinkWriteFailedException.class::isInstance)
              .map(SinkWriteFailedException.class::cast)
              .findFirst()
              .orElse(null);
      assertNotNull(typed, () -> "no typed failure in " + ex);
      assertEquals(SinkWriteFailedException.Failure.RETRIES_EXHAUSTED, typed.failure());
      assertEquals("Unavailable", typed.sink());
      assertEquals(OpenSearchSinkKind.KIND, typed.sinkKind());
      assertEquals("503", typed.reason());
      assertEquals(3, typed.attempts());
      assertEquals(3, os.requests.size());
      assertTrue(os.docs.isEmpty());
    }
  }

  static SinkWriter writer(FakeOpenSearch os, OpenSearchSink.WriteMode mode, String password) {
    return new OpenSearchSinkKind()
        .configure("Direct", ContractJson.write(sink(os.url(), "idx", mode)))
        .open(SecretResolver.fromMap(Map.of(PASSWORD_REF, password)));
  }

  static SinkRecord rec(String id, String json) {
    return new SinkRecord(id, json.getBytes(StandardCharsets.UTF_8));
  }

  @Test
  void writeModesCreateUpsertAndDelete() throws Exception {
    try (FakeOpenSearch os = new FakeOpenSearch();
        SinkWriter create = writer(os, OpenSearchSink.WriteMode.CREATE, "s3cret");
        SinkWriter upsert = writer(os, OpenSearchSink.WriteMode.UPSERT, "s3cret");
        SinkWriter delete = writer(os, OpenSearchSink.WriteMode.DELETE, "s3cret")) {
      assertEquals(
          List.of(RecordOutcome.written(), RecordOutcome.written()),
          create.write(List.of(rec("a", document(X, 1)), rec("b", document(X, 1)))).outcomes());
      RecordOutcome conflict = create.write(List.of(rec("a", document(X, 9)))).outcomes().get(0);
      assertEquals(RecordOutcome.Status.PERMANENT, conflict.status());
      assertEquals("version_conflict_engine_exception", conflict.reason());
      assertEquals(document(X, 1), os.docs.get("idx/a"));

      // A decimal is sent and kept exactly as written: 2.50 stays 2.50.
      String exact = document(Y, new BigDecimal("2.50"));
      upsert.write(List.of(rec("a", exact), rec("c", document(Y, 3))));
      OpenSearchBulkWriter.WriteMode update = OpenSearchBulkWriter.WriteMode.UPSERT;
      assertEquals(
          action(update, "idx", "a")
              + upsert(exact)
              + action(update, "idx", "c")
              + upsert(document(Y, 3)),
          os.requests.get(os.requests.size() - 1).body());
      assertEquals(document(X, 1, Y, new BigDecimal("2.50")), os.docs.get("idx/a"));
      assertEquals(document(Y, 3), os.docs.get("idx/c"));

      BatchResult deleted = delete.write(List.of(rec("a", "{}"), rec("missing", "{}")));
      assertEquals(
          List.of(RecordOutcome.written(), RecordOutcome.written()),
          deleted.outcomes(),
          "deleting a missing document is a success: the write is idempotent");
      assertEquals(
          action(OpenSearchBulkWriter.WriteMode.DELETE, "idx", "a")
              + action(OpenSearchBulkWriter.WriteMode.DELETE, "idx", "missing"),
          os.requests.get(os.requests.size() - 1).body());
      assertEquals(Set.of("idx/b", "idx/c"), os.docs.keySet());
    }
  }

  @Test
  void perItemRejectedExecutionIsThrottledWithItsSignals() throws Exception {
    try (FakeOpenSearch os = new FakeOpenSearch();
        SinkWriter w = writer(os, OpenSearchSink.WriteMode.INDEX, "s3cret")) {
      os.enqueue(
          200,
          null,
          FakeOpenSearch.answer(
              true,
              List.of(
                  FakeOpenSearch.item(
                      OpenSearchBulkWriter.WriteMode.INDEX,
                      "idx",
                      "a",
                      429,
                      new FakeOpenSearch.ItemError(
                          "es_rejected_execution_exception",
                          "rejected execution of coordinating operation")),
                  FakeOpenSearch.item(
                      OpenSearchBulkWriter.WriteMode.INDEX, "idx", "b", 201, null))));
      BatchResult r = w.write(List.of(rec("a", "{}"), rec("b", "{}")));
      assertEquals(RecordOutcome.Status.THROTTLED, r.outcomes().get(0).status());
      assertEquals("es_rejected_execution_exception", r.outcomes().get(0).reason());
      assertEquals(RecordOutcome.written(), r.outcomes().get(1));
      assertEquals(Set.of("429", "es_rejected_execution_exception"), r.signals());

      os.enqueue(503, "2", "{}");
      BatchResult unavailable = w.write(List.of(rec("a", "{}")));
      assertEquals(RecordOutcome.Status.TRANSIENT, unavailable.outcomes().get(0).status());
      assertEquals(Set.of("503"), unavailable.signals());
      assertEquals(Duration.ofSeconds(2), unavailable.retryAfter().orElseThrow());
    }
  }

  @Test
  void badCredentialsRefuseTheBatch() throws Exception {
    try (FakeOpenSearch os = new FakeOpenSearch();
        SinkWriter w = writer(os, OpenSearchSink.WriteMode.INDEX, "wrong")) {
      os.expectedAuthorization = AUTH;
      SinkBatchRefusedException ex =
          assertThrows(SinkBatchRefusedException.class, () -> w.write(List.of(rec("a", "{}"))));
      assertEquals("http_401", ex.reason());
      assertTrue(os.docs.isEmpty());
    }
  }

  @Test
  void configurationIsCheckedAtCompileTime() {
    OpenSearchSinkKind kind = new OpenSearchSinkKind();
    String url = "https://opensearch:9200";
    // Each as an author might write it: the sink's members, one of them wrong.
    Map<ObjectNode, String> cases = new LinkedHashMap<>();
    cases.put(with(name(OpenSearchSink::password), "hunter2"), "secret://");
    cases.put(with(name(OpenSearchSink::index), "Bad Index"), "index name");
    cases.put(with(name(OpenSearchSink::writeMode), "replace"), name(OpenSearchSink::writeMode));
    cases.put(with(name(ItinerisSink::graph), "g"), name(ItinerisSink::graph));
    cases.put(with(name(OpenSearchSink::url), "ftp://x"), "http or https");
    ObjectNode noUser = ContractJson.write(sink(url, "idx", null));
    noUser.remove(name(OpenSearchSink::username));
    cases.put(noUser, "together");
    for (var c : cases.entrySet()) {
      IllegalArgumentException ex =
          assertThrows(IllegalArgumentException.class, () -> kind.configure("S", c.getKey()));
      assertTrue(
          ex.getMessage().contains(c.getValue()), () -> ex.getMessage() + " lacks " + c.getValue());
    }
  }

  private static <T> String name(ContractJson.Member<T> member) {
    return ContractJson.name(member);
  }

  private static ObjectNode with(String member, String value) {
    ObjectNode members = ContractJson.write(sink("https://opensearch:9200", "idx", null));
    members.put(member, value);
    return members;
  }
}
