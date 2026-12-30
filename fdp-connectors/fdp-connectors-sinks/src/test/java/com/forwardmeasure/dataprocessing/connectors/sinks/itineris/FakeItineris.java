package com.forwardmeasure.dataprocessing.connectors.sinks.itineris;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.itineris.controlplane.api.model.Graph;
import com.forwardmeasure.itineris.controlplane.api.model.GraphCreate;
import com.forwardmeasure.itineris.controlplane.api.model.GraphState;
import com.forwardmeasure.itineris.controlplane.api.model.ItinerisProblemType;
import com.forwardmeasure.itineris.gremlin.api.model.GraphSchema;
import com.forwardmeasure.itineris.gremlin.api.model.GraphSchemaApplied;
import com.forwardmeasure.itineris.gremlin.api.model.GremlinRequest;
import com.forwardmeasure.itineris.gremlin.api.model.GremlinResponse;
import com.forwardmeasure.itineris.gremlin.api.model.GremlinResult;
import com.forwardmeasure.itineris.gremlin.api.model.GremlinStatus;
import com.forwardmeasure.itineris.gremlin.language.GremlinLanguage;
import com.forwardmeasure.openworkflow.common.model.PlatformProblemType;
import com.forwardmeasure.openworkflow.common.model.Problem;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.Executors;
import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.structure.io.graphson.GraphSONMapper;
import org.apache.tinkerpop.gremlin.structure.io.graphson.GraphSONVersion;
import org.apache.tinkerpop.gremlin.structure.io.graphson.TypeInfo;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;

/**
 * Imitates Itineris on a JDK HTTP server, its answers built from Itineris's generated models:
 *
 * <ul>
 *   <li>the control plane's {@code GET /v1/graphs/{name}} (404 problem until created, then the
 *       queued states, then READY) and {@code POST /v1/graphs};
 *   <li>{@code PUT /graphs/{name}/schema}, recording the schema;
 *   <li>{@code POST /gremlin/{name}}: the bindings are read with TinkerPop's own GraphSON 3 mapper,
 *       and the query is parsed with Itineris's own gremlin-lang parser ({@link GremlinLanguage})
 *       and run on an in-memory TinkerGraph; the results go back as GraphSON 3. A query that does
 *       not parse is a 400 problem and one that fails a 422 problem, as Itineris answers them.
 * </ul>
 *
 * Canned answers, queued per path prefix with {@link #enqueue}, are answered first.
 */
final class FakeItineris implements AutoCloseable {

  /** A canned answer for requests whose path starts with {@code pathPrefix}. */
  record Canned(String pathPrefix, int status, String retryAfter, String body) {}

  /**
   * One Gremlin request as received.
   *
   * @param gremlin the query
   * @param rawBindings the bindings as sent, typed GraphSON 3 JSON
   * @param bindings the bindings as TinkerPop reads them
   * @param authorization the Authorization header
   * @param timeoutMs the request's timeout_ms
   */
  record Sent(
      String gremlin,
      Map<String, JsonNode> rawBindings,
      Map<String, Object> bindings,
      String authorization,
      Long timeoutMs) {}

  static final ObjectMapper JSON =
      JsonTrees.mapper()
          .registerModule(new JavaTimeModule())
          .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

  static final org.apache.tinkerpop.shaded.jackson.databind.ObjectMapper GRAPHSON =
      GraphSONMapper.build()
          .version(GraphSONVersion.V3_0)
          .typeInfo(TypeInfo.PARTIAL_TYPES)
          .addDefaultXModule(true)
          .create()
          .createMapper();

  final HttpServer server;
  final TinkerGraph graph = TinkerGraph.open();
  final List<Sent> gremlin = Collections.synchronizedList(new ArrayList<>());
  final List<String> paths = Collections.synchronizedList(new ArrayList<>());
  final List<GraphSchema> schemas = Collections.synchronizedList(new ArrayList<>());
  final List<String> created = Collections.synchronizedList(new ArrayList<>());
  final Deque<Canned> canned = new ConcurrentLinkedDeque<>();
  final Deque<GraphState> statesAfterCreate = new ConcurrentLinkedDeque<>();
  volatile String expectedAuthorization;

  FakeItineris() throws IOException {
    server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.setExecutor(Executors.newCachedThreadPool());
    server.createContext("/", this::handle);
    server.start();
  }

  String url() {
    return "http://127.0.0.1:" + server.getAddress().getPort();
  }

  void enqueue(String pathPrefix, int status, String retryAfter, String body) {
    canned.add(new Canned(pathPrefix, status, retryAfter, body));
  }

  /** An Itineris problem as the generated model writes it. */
  static String problem(String type, int status, String detail) {
    try {
      return JSON.writeValueAsString(new Problem(type, "Problem " + status, status).detail(detail));
    } catch (IOException ex) {
      throw new IllegalStateException(ex);
    }
  }

  private synchronized void handle(HttpExchange ex) throws IOException {
    String path = ex.getRequestURI().getPath();
    String method = ex.getRequestMethod();
    byte[] body = ex.getRequestBody().readAllBytes();
    paths.add(method + " " + path);
    String auth = ex.getRequestHeaders().getFirst("Authorization");
    if (expectedAuthorization != null && !expectedAuthorization.equals(auth)) {
      respond(
          ex,
          401,
          null,
          problem(
              PlatformProblemType.AUTHENTICATION_REQUIRED.getValue(), 401, "bad token " + auth));
      return;
    }
    for (Canned c : canned) {
      if (path.startsWith(c.pathPrefix())) {
        canned.remove(c);
        if (path.startsWith("/gremlin/")) {
          GremlinRequest request = JSON.readValue(body, GremlinRequest.class);
          gremlin.add(
              new Sent(
                  request.getGremlin(),
                  request.getBindings(),
                  decode(request.getBindings()),
                  auth,
                  request.getTimeoutMs()));
        }
        respond(ex, c.status(), c.retryAfter(), c.body());
        return;
      }
    }
    if (path.startsWith("/v1/graphs")) {
      controlPlane(ex, method, path, body);
    } else if (path.startsWith("/graphs/") && path.endsWith("/schema") && method.equals("PUT")) {
      schemas.add(JSON.readValue(body, GraphSchema.class));
      respond(
          ex,
          200,
          null,
          JSON.writeValueAsString(
              new GraphSchemaApplied(
                  schemas.size() == 1 ? List.of("element_key") : List.of(), List.of(), List.of())));
    } else if (path.startsWith("/gremlin/") && method.equals("POST")) {
      gremlin(ex, body, auth);
    } else {
      respond(ex, 404, null, problem(PlatformProblemType.NOT_FOUND.getValue(), 404, path));
    }
  }

  private void controlPlane(HttpExchange ex, String method, String path, byte[] body)
      throws IOException {
    if (method.equals("POST") && path.equals("/v1/graphs")) {
      GraphCreate create = JSON.readValue(body, GraphCreate.class);
      created.add(create.getName());
      GraphState state = statesAfterCreate.isEmpty() ? GraphState.READY : statesAfterCreate.poll();
      respond(ex, 201, null, JSON.writeValueAsString(graph(create.getName(), state)));
      return;
    }
    String name = path.substring("/v1/graphs/".length());
    if (method.equals("GET")) {
      if (!created.contains(name)) {
        respond(
            ex,
            404,
            null,
            problem(ItinerisProblemType.GRAPH_NOT_FOUND.getValue(), 404, "no graph named " + name));
        return;
      }
      GraphState state = statesAfterCreate.isEmpty() ? GraphState.READY : statesAfterCreate.poll();
      respond(ex, 200, null, JSON.writeValueAsString(graph(name, state)));
      return;
    }
    respond(ex, 405, null, problem(PlatformProblemType.METHOD_NOT_ALLOWED.getValue(), 405, path));
  }

  private static Graph graph(String name, GraphState state) {
    OffsetDateTime now = OffsetDateTime.parse("2026-12-30T00:00:00Z");
    return new Graph(name, "ks_" + name.replace('-', '_'), "ix-" + name, state, now, now)
        .failure(state == GraphState.FAILED ? "keyspace creation failed" : null);
  }

  private void gremlin(HttpExchange ex, byte[] body, String auth) throws IOException {
    GremlinRequest request = JSON.readValue(body, GremlinRequest.class);
    Map<String, Object> bindings = decode(request.getBindings());
    gremlin.add(
        new Sent(
            request.getGremlin(), request.getBindings(), bindings, auth, request.getTimeoutMs()));
    Object parsed;
    try {
      parsed =
          GremlinLanguage.parse(
              request.getGremlin(), graph.traversal(), new LinkedHashMap<>(bindings));
    } catch (RuntimeException failure) {
      respond(
          ex,
          400,
          null,
          problem(PlatformProblemType.BAD_REQUEST.getValue(), 400, failure.toString()));
      return;
    }
    List<Object> results;
    try {
      results = ((Traversal<?, Object>) parsed).toList();
    } catch (RuntimeException failure) {
      respond(
          ex,
          422,
          null,
          problem(
              ItinerisProblemType.QUERY_UNPROCESSABLE.getValue(),
              422,
              "The query cannot run on the graph: " + failure));
      return;
    }
    List<JsonNode> data = new ArrayList<>();
    for (Object r : results) {
      data.add(JSON.readTree(GRAPHSON.writeValueAsBytes(r)));
    }
    respond(
        ex,
        200,
        null,
        JSON.writeValueAsString(
            new GremlinResponse(new GremlinResult(data), new GremlinStatus(200))));
  }

  /** The bindings as TinkerPop's GraphSON 3 mapper reads them. */
  static Map<String, Object> decode(Map<String, JsonNode> raw) {
    Map<String, Object> out = new LinkedHashMap<>();
    if (raw == null) {
      return out;
    }
    raw.forEach(
        (name, value) -> {
          try {
            out.put(name, GRAPHSON.readValue(JSON.writeValueAsBytes(value), Object.class));
          } catch (IOException e) {
            throw new IllegalStateException("binding " + name + " is not GraphSON 3", e);
          }
        });
    return out;
  }

  private static void respond(HttpExchange ex, int status, String retryAfter, String body)
      throws IOException {
    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
    ex.getResponseHeaders()
        .add(
            "Content-Type",
            status >= 400 ? "application/problem+json" : "application/vnd.gremlin-v3.0+json");
    if (retryAfter != null) {
      ex.getResponseHeaders().add("Retry-After", retryAfter);
    }
    ex.sendResponseHeaders(status, bytes.length);
    try (OutputStream out = ex.getResponseBody()) {
      out.write(bytes);
    }
  }

  @Override
  public void close() throws Exception {
    server.stop(0);
    graph.close();
  }
}
