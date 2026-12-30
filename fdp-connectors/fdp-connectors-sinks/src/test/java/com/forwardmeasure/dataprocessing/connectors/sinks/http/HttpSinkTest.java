package com.forwardmeasure.dataprocessing.connectors.sinks.http;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.api.steps.HttpSink;
import com.forwardmeasure.dataprocessing.connectors.sinks.BatchResult;
import com.forwardmeasure.dataprocessing.connectors.sinks.RecordOutcome;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkBatchRefusedException;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkRecord;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkWriter;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedDeque;
import org.junit.jupiter.api.Test;

/** The http sink: each batch is one POST, and the service's answer decides the whole batch. */
class HttpSinkTest {

  /** A refused record as the service takes it. */
  @JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
  record Item(String recordKey, String reasonCode) {}

  /** The body's fixed members the test service is sent. */
  @JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
  record Envelope(String tenantId) {}

  /** A body as the service receives it: the envelope's members beside the records. */
  @JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
  record Body(String tenantId, List<Item> records) {}

  /** An envelope that holds the records' own member, which the sink refuses. */
  record Clash(int records) {}

  private static final String ITEMS = ContractJson.name(Body::records);
  private static final String PATH = "/reference-populations/revisions/r-1/refused-records";
  private static final String CLIENT_SECRET_REF = "secret://service/client_secret";

  /** A batch operation on the loopback interface, answering as queued (204 when nothing is). */
  static final class FakeService implements AutoCloseable {
    record Request(String authorization, String correlationId, JsonNode body) {}

    record Answer(int status, String body, String retryAfter) {}

    final HttpServer server;
    final List<Request> requests = Collections.synchronizedList(new ArrayList<>());
    final Deque<Answer> queued = new ConcurrentLinkedDeque<>();

    FakeService() throws IOException {
      server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
      server.createContext(PATH, this::handle);
      server.start();
    }

    String url() {
      return "http://127.0.0.1:" + server.getAddress().getPort() + PATH;
    }

    private void handle(HttpExchange ex) throws IOException {
      requests.add(
          new Request(
              ex.getRequestHeaders().getFirst("Authorization"),
              ex.getRequestHeaders().getFirst("X-Correlation-ID"),
              JsonTrees.read(ex.getRequestBody().readAllBytes())));
      Answer answer = queued.poll();
      if (answer == null) answer = new Answer(204, null, null);
      if (answer.retryAfter() != null)
        ex.getResponseHeaders().add("Retry-After", answer.retryAfter());
      if (answer.body() == null) {
        ex.sendResponseHeaders(answer.status(), -1);
      } else {
        byte[] bytes = answer.body().getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().add("Content-Type", "application/problem+json");
        ex.sendResponseHeaders(answer.status(), bytes.length);
        ex.getResponseBody().write(bytes);
      }
      ex.close();
    }

    @Override
    public void close() {
      server.stop(0);
    }
  }

  private static HttpSink sink(String url) {
    return new HttpSink(url, ITEMS, null, null, null, null, null, null, "PT10S");
  }

  private static SinkWriter open(HttpSink sink) {
    return new HttpSinkKind()
        .configure("Refused", ContractJson.write(sink))
        .open(SecretResolver.fromMap(Map.of(CLIENT_SECRET_REF, FakeTokenEndpoint.CLIENT_SECRET)));
  }

  private static List<SinkRecord> batch(String... keys) {
    List<SinkRecord> records = new ArrayList<>();
    for (String key : keys)
      records.add(new SinkRecord(key, ContractJson.bytes(new Item(key, "date_unparsable"))));
    return records;
  }

  private static RecordOutcome.Status only(BatchResult result) {
    return result.outcomes().stream()
        .map(RecordOutcome::status)
        .distinct()
        .reduce((a, b) -> null)
        .orElseThrow();
  }

  @Test
  void aBatchIsOnePostOfTheEnvelopeAndItsRecordsInOrder() throws Exception {
    try (FakeService service = new FakeService()) {
      HttpSink withEnvelope =
          new HttpSink(
              service.url(),
              ITEMS,
              ContractJson.write(new Envelope("synthetic-tenant")),
              null,
              null,
              null,
              null,
              null,
              "PT10S");
      try (SinkWriter writer = open(withEnvelope)) {
        BatchResult result = writer.write(batch("ReadWorldCheck/0/a", "Entities/4096/b"));
        assertEquals(RecordOutcome.Status.WRITTEN, only(result));
      }
      assertEquals(1, service.requests.size());
      Body body = ContractJson.read(service.requests.get(0).body(), Body.class);
      assertEquals("synthetic-tenant", body.tenantId());
      assertEquals(
          List.of("ReadWorldCheck/0/a", "Entities/4096/b"),
          body.records().stream().map(Item::recordKey).toList());
      assertNull(service.requests.get(0).authorization());
      assertTrue(service.requests.get(0).correlationId().matches("[0-9a-f-]{36}"));
    }
  }

  @Test
  void aServiceThatAsksToSlowDownThrottlesTheBatchAfterItsRetryAfter() throws Exception {
    try (FakeService service = new FakeService();
        SinkWriter writer = open(sink(service.url()))) {
      service.queued.add(new FakeService.Answer(429, null, "7"));
      BatchResult result = writer.write(batch("k"));
      assertEquals(RecordOutcome.Status.THROTTLED, only(result));
      assertEquals(Optional.of(Duration.ofSeconds(7)), result.retryAfter());
      assertTrue(result.signals().contains("429"));
    }
  }

  @Test
  void aServiceErrorOrATimeoutAnswerRetriesTheBatch() throws Exception {
    try (FakeService service = new FakeService();
        SinkWriter writer = open(sink(service.url()))) {
      service.queued.add(
          new FakeService.Answer(
              503, "{\"title\":\"Service Unavailable\",\"detail\":\"db\"}", null));
      service.queued.add(new FakeService.Answer(408, null, null));
      BatchResult unavailable = writer.write(batch("k"));
      assertEquals(RecordOutcome.Status.TRANSIENT, only(unavailable));
      assertTrue(unavailable.outcomes().get(0).detail().contains("Service Unavailable: db"));
      assertEquals(RecordOutcome.Status.TRANSIENT, only(writer.write(batch("k"))));
    }
  }

  @Test
  void aServiceThatIsNotThereRetriesTheBatch() throws Exception {
    String url;
    try (FakeService gone = new FakeService()) {
      url = gone.url();
    }
    try (SinkWriter writer = open(sink(url))) {
      BatchResult result = writer.write(batch("k"));
      assertEquals(RecordOutcome.Status.TRANSIENT, only(result));
      assertEquals("no_answer", result.outcomes().get(0).reason());
    }
  }

  @Test
  void aBatchTheServiceRefusesIsRefusedWithTheServicesReason() throws Exception {
    try (FakeService service = new FakeService();
        SinkWriter writer = open(sink(service.url()))) {
      service.queued.add(
          new FakeService.Answer(
              409,
              "{\"title\":\"Conflict\",\"detail\":\"Reference population revision is not"
                  + " loading\"}",
              null));
      SinkBatchRefusedException refused =
          assertThrows(SinkBatchRefusedException.class, () -> writer.write(batch("k")));
      assertEquals("http_409", refused.reason());
      assertTrue(
          refused.getMessage().contains("Conflict: Reference population revision is not loading"),
          refused.getMessage());
    }
  }

  @Test
  void theSinksOwnClientSendsItsTokenAndRenewsOneTheServiceRefused() throws Exception {
    try (FakeService service = new FakeService();
        FakeTokenEndpoint idp = new FakeTokenEndpoint()) {
      HttpSink withClient =
          new HttpSink(
              service.url(),
              ITEMS,
              null,
              null,
              idp.url(),
              FakeTokenEndpoint.CLIENT_ID,
              CLIENT_SECRET_REF,
              null,
              "PT10S");
      try (SinkWriter writer = open(withClient)) {
        assertEquals(RecordOutcome.Status.WRITTEN, only(writer.write(batch("a"))));
        service.queued.add(new FakeService.Answer(401, null, null));
        assertEquals(RecordOutcome.Status.TRANSIENT, only(writer.write(batch("b"))));
        assertEquals(RecordOutcome.Status.WRITTEN, only(writer.write(batch("b"))));
      }
      assertEquals(2, idp.requests.size(), "the refused token was replaced, once");
      assertEquals("Bearer issued-1", service.requests.get(0).authorization());
      assertEquals("Bearer issued-1", service.requests.get(1).authorization());
      assertEquals("Bearer issued-2", service.requests.get(2).authorization());
    }
  }

  @Test
  void withoutItsOwnClientA401RefusesTheBatch() throws Exception {
    try (FakeService service = new FakeService();
        SinkWriter writer = open(sink(service.url()))) {
      service.queued.add(new FakeService.Answer(401, null, null));
      assertEquals(
          "http_401",
          assertThrows(SinkBatchRefusedException.class, () -> writer.write(batch("k"))).reason());
    }
  }

  @Test
  void theConfigurationIsCheckedWhenThePipelineIsBuilt() {
    String url = "http://service.example/x";
    assertThrows(
        NullPointerException.class,
        () -> new HttpSink(url, ITEMS, null, null, null, null, null, null, null));
    assertThrows(
        NullPointerException.class,
        () -> new HttpSink(url, null, null, null, null, null, null, null, "PT10S"));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new HttpSink(
                url,
                ITEMS,
                ContractJson.write(new Clash(1)),
                null,
                null,
                null,
                null,
                null,
                "PT10S"));
    assertThrows(IllegalArgumentException.class, () -> sink("ftp://service.example/x"));
    assertThrows(
        IllegalArgumentException.class,
        () -> new HttpSink(url, ITEMS, null, null, null, "c", null, null, "PT10S"));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new HttpSink(
                url,
                ITEMS,
                null,
                null,
                "http://idp.example/token",
                "c",
                "not-a-reference",
                null,
                "PT10S"));
    // A member the sink does not have is refused when the step is configured.
    var unknown = ContractJson.write(sink(url));
    unknown.set(
        ContractJson.name(Item::reasonCode), ContractJson.write(new Envelope("synthetic-tenant")));
    IllegalArgumentException refused =
        assertThrows(
            IllegalArgumentException.class, () -> new HttpSinkKind().configure("s", unknown));
    assertTrue(
        refused.getMessage().contains(ContractJson.name(Item::reasonCode)), refused::getMessage);
  }
}
