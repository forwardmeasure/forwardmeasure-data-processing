package com.forwardmeasure.dataprocessing.connectors.sinks.opensearch;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.JsonTrees;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.Executors;

/**
 * Imitates OpenSearch's {@code _bulk} on a JDK HTTP server: index, create, update with {@code
 * doc_as_upsert}, and delete, with per-item answers. A document whose {@link #POISON} field is true
 * is refused with {@code mapper_parsing_exception}. Canned whole responses, queued with {@link
 * #enqueue}, are answered first.
 */
final class FakeOpenSearch implements AutoCloseable {

  record Canned(int status, String retryAfter, String body) {}

  record Request(long nanos, String authorization, String body) {}

  /** A document's field that, when true, OpenSearch's mapping refuses (a test's own column). */
  static final String POISON = "poison";

  /** OpenSearch's answer to a _bulk request, as much of it as the fake gives. */
  record Answer(
      @JsonProperty("took") long took,
      @JsonProperty("errors") boolean errors,
      @JsonProperty("items") List<Map<String, Item>> items) {}

  /** One item of the answer, under its action's name. */
  record Item(
      @JsonProperty("_index") String index,
      @JsonProperty("_id") String id,
      @JsonProperty("status") int status,
      @JsonProperty("result") String result,
      @JsonProperty("error") ItemError error) {}

  /** Why an item failed. */
  record ItemError(@JsonProperty("type") String type, @JsonProperty("reason") String reason) {}

  /** What the fake answers a request it does not take. */
  record Refusal(@JsonProperty("error") String error) {}

  private static final String UPSERT_DOC = ContractJson.name(OpenSearchBulkWriter.Upsert::doc);

  /** A refusal of the whole request, as the fake (and a test's canned answer) gives it. */
  static String refusal(String error) {
    return ContractJson.write(new Refusal(error)).toString();
  }

  /** A whole _bulk answer, for a test to queue. */
  static String answer(boolean errors, List<Map<String, Item>> items) {
    return ContractJson.write(new Answer(1, errors, items)).toString();
  }

  /** The item of one record: its action, where it went and how it went. */
  static Map<String, Item> item(
      OpenSearchBulkWriter.WriteMode mode, String index, String id, int status, ItemError error) {
    return Map.of(mode.action, new Item(index, id, status, null, error));
  }

  private static JsonNode tree(String json) {
    return JsonTrees.read(json.getBytes(StandardCharsets.UTF_8));
  }

  private static boolean poisoned(JsonNode doc) {
    return doc.path(POISON).asBoolean(false) || doc.path(UPSERT_DOC).path(POISON).asBoolean(false);
  }

  final HttpServer server;
  final Map<String, String> docs = new ConcurrentHashMap<>();
  final List<Request> requests = Collections.synchronizedList(new ArrayList<>());
  final Deque<Canned> canned = new ConcurrentLinkedDeque<>();
  volatile String expectedAuthorization;

  FakeOpenSearch() throws IOException {
    server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.setExecutor(Executors.newCachedThreadPool());
    server.createContext("/_bulk", this::bulk);
    server.start();
  }

  String url() {
    return "http://127.0.0.1:" + server.getAddress().getPort();
  }

  void enqueue(int status, String retryAfter, String body) {
    canned.add(new Canned(status, retryAfter, body));
  }

  private void bulk(HttpExchange ex) throws IOException {
    String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
    String auth = ex.getRequestHeaders().getFirst("Authorization");
    requests.add(new Request(System.nanoTime(), auth, body));
    if (expectedAuthorization != null && !expectedAuthorization.equals(auth)) {
      respond(ex, 401, null, refusal("unauthorized"));
      return;
    }
    Canned c = canned.poll();
    if (c != null) {
      respond(ex, c.status(), c.retryAfter(), c.body());
      return;
    }
    if (!"application/x-ndjson".equals(ex.getRequestHeaders().getFirst("Content-Type"))) {
      respond(ex, 400, null, refusal("content type"));
      return;
    }
    String[] lines = body.split("\n", -1);
    List<Map<String, Item>> items = new ArrayList<>();
    boolean errors = false;
    int i = 0;
    while (i < lines.length && !lines[i].isEmpty()) {
      JsonNode action = tree(lines[i++]);
      String op = action.fieldNames().next();
      OpenSearchBulkWriter.WriteMode mode =
          Arrays.stream(OpenSearchBulkWriter.WriteMode.values())
              .filter(m -> m.action.equals(op))
              .findFirst()
              .orElseThrow(() -> new IllegalStateException("unknown op " + op));
      OpenSearchBulkWriter.BulkAction target =
          ContractJson.read(action.get(op), OpenSearchBulkWriter.BulkAction.class);
      String index = target.index();
      String id = target.id();
      String key = index + "/" + id;
      String doc = mode == OpenSearchBulkWriter.WriteMode.DELETE ? null : lines[i++];
      if (doc != null && poisoned(tree(doc))) {
        errors = true;
        items.add(
            item(
                mode,
                index,
                id,
                400,
                new ItemError(
                    "mapper_parsing_exception",
                    "failed to parse field [" + POISON + "] of type [long]")));
        continue;
      }
      switch (mode) {
        case INDEX ->
            items.add(item(mode, index, id, docs.put(key, doc) == null ? 201 : 200, null));
        case CREATE -> {
          if (docs.putIfAbsent(key, doc) != null) {
            errors = true;
            items.add(
                item(
                    mode,
                    index,
                    id,
                    409,
                    new ItemError(
                        "version_conflict_engine_exception",
                        "[" + id + "]: version conflict, document already exists")));
          } else {
            items.add(item(mode, index, id, 201, null));
          }
        }
        case UPSERT -> {
          ObjectNode merged =
              docs.containsKey(key)
                  ? (ObjectNode) tree(docs.get(key))
                  : JsonNodeFactory.instance.objectNode();
          merged.setAll((ObjectNode) tree(doc).get(UPSERT_DOC));
          docs.put(key, new String(JsonTrees.bytes(merged), StandardCharsets.UTF_8));
          items.add(item(mode, index, id, 200, null));
        }
        case DELETE -> {
          boolean found = docs.remove(key) != null;
          items.add(
              Map.of(
                  mode.action,
                  new Item(index, id, found ? 200 : 404, found ? "deleted" : "not_found", null)));
        }
      }
    }
    respond(ex, 200, null, answer(errors, items));
  }

  private static void respond(HttpExchange ex, int status, String retryAfter, String body)
      throws IOException {
    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
    ex.getResponseHeaders().add("Content-Type", "application/json");
    if (retryAfter != null) {
      ex.getResponseHeaders().add("Retry-After", retryAfter);
    }
    ex.sendResponseHeaders(status, bytes.length);
    try (OutputStream out = ex.getResponseBody()) {
      out.write(bytes);
    }
  }

  @Override
  public void close() {
    server.stop(0);
  }
}
