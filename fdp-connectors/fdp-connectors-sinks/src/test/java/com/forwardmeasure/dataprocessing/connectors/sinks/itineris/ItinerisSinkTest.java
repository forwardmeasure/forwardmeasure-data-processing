package com.forwardmeasure.dataprocessing.connectors.sinks.itineris;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.core.followthemoney.FtmModel;
import com.forwardmeasure.core.followthemoney.FtmSchema;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.api.steps.Batching;
import com.forwardmeasure.dataprocessing.api.steps.Concurrency;
import com.forwardmeasure.dataprocessing.api.steps.ErrorHandling;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecord;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecordIssuesInner;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecordProfile;
import com.forwardmeasure.dataprocessing.api.steps.ItinerisSink;
import com.forwardmeasure.dataprocessing.api.steps.OpenSearchSink;
import com.forwardmeasure.dataprocessing.api.steps.Rate;
import com.forwardmeasure.dataprocessing.api.steps.SinkRejection;
import com.forwardmeasure.dataprocessing.api.steps.SinkTarget;
import com.forwardmeasure.dataprocessing.api.steps.WriteWithConstraintsConfig;
import com.forwardmeasure.dataprocessing.connectors.sinks.BatchResult;
import com.forwardmeasure.dataprocessing.connectors.sinks.RecordOutcome;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkBatchRefusedException;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkErrors;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkRecord;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkWriter;
import com.forwardmeasure.dataprocessing.connectors.sinks.WriteWithConstraintsBinding;
import com.forwardmeasure.dataprocessing.connectors.sinks.http.FakeTokenEndpoint;
import com.forwardmeasure.itineris.controlplane.api.model.GraphState;
import com.forwardmeasure.itineris.controlplane.api.model.ItinerisProblemType;
import com.forwardmeasure.itineris.gremlin.api.model.GremlinResponse;
import com.forwardmeasure.itineris.gremlin.api.model.GremlinResult;
import com.forwardmeasure.itineris.gremlin.api.model.GremlinStatus;
import com.forwardmeasure.itineris.gremlin.language.GremlinLanguage;
import com.forwardmeasure.openworkflow.common.model.PlatformProblemType;
import java.io.IOException;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.apache.beam.runners.direct.DirectRunner;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.RecordRows;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.SchemaConverter;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Origin;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.SourceId;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.Boundedness;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.CollectionContract;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.WindowContract;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.Element;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.junit.jupiter.api.Test;

/**
 * The itineris sink kind against {@link FakeItineris}: every query the sink sends is parsed by
 * Itineris's own gremlin-lang parser and run on a TinkerGraph, so what is asserted is what the
 * query does to a graph, not its text. All entities are synthetic.
 */
class ItinerisSinkTest {

  static final String TOKEN_REF = "secret://tenant/itineris-token";
  static final SecretResolver SECRETS = SecretResolver.fromMap(Map.of(TOKEN_REF, "t0ken"));
  static final String AUTH = "Bearer t0ken";
  static final String GRAPH = "ftm-test";

  // ------------------------------------------------------------------ synthetic entities

  /** A synthetic entity id: 64 hex characters, as FDP's entity mapping makes them. */
  static String id(String seed) {
    try {
      return HexFormat.of()
          .formatHex(
              MessageDigest.getInstance("SHA-256")
                  .digest(("synthetic:" + seed).getBytes(StandardCharsets.UTF_8)));
    } catch (Exception ex) {
      throw new IllegalStateException(ex);
    }
  }

  static final String A = id("person-a");
  static final String B = id("company-b");
  static final String C = id("person-c");
  static final String O = id("ownership-o");

  /** A synthetic source row, its columns as the source names them. */
  static final String SOURCE_ROW = json(values("row", 1, "file", "synthetic.csv"));

  static final String SOURCE_DATA = array(List.of(SOURCE_ROW));
  static final String DATASETS = array(List.of("synthetic-test"));

  private static final String KIND = ContractJson.name(FtmEntityRecordProfile::kind);
  private static final String SUBTYPE = ContractJson.name(FtmEntityRecordProfile::subtype);

  /** A member no ftm-entity-v1 object has. */
  static final String NOT_A_MEMBER = "score";

  /**
   * An ftm-entity-v1 document; {@code subtype}, {@code extensions}, {@code issues} may be null. The
   * JSON-valued members are written exactly as given, so a test can send any spacing.
   */
  static String doc(
      String id,
      String schema,
      String properties,
      String kind,
      String subtype,
      String extensions,
      String issues) {
    StringWriter out = new StringWriter();
    try (JsonGenerator g = JsonTrees.mapper().getFactory().createGenerator(out)) {
      g.writeStartObject();
      g.writeStringField(FtmEntityDocument.ID, id);
      g.writeStringField(FtmEntityDocument.SCHEMA, schema);
      g.writeFieldName(FtmEntityDocument.PROPERTIES);
      g.writeRawValue(properties);
      g.writeFieldName(FtmEntityDocument.DATASETS);
      g.writeRawValue(DATASETS);
      g.writeObjectFieldStart(FtmEntityDocument.PROFILE);
      g.writeStringField(KIND, kind);
      if (subtype == null) g.writeNullField(SUBTYPE);
      else g.writeStringField(SUBTYPE, subtype);
      g.writeEndObject();
      if (extensions != null) {
        g.writeFieldName(FtmEntityDocument.EXTENSIONS);
        g.writeRawValue(extensions);
      }
      if (issues != null) {
        g.writeFieldName(FtmEntityDocument.ISSUES);
        g.writeRawValue(issues);
      }
      g.writeFieldName(FtmEntityDocument.SOURCE_DATA);
      g.writeRawValue(SOURCE_DATA);
      g.writeEndObject();
    } catch (IOException ex) {
      throw new UncheckedIOException(ex);
    }
    return out.toString();
  }

  /** Name, value, name, value ...: the members of a JSON object, in order. */
  static Map<String, Object> values(Object... nameValue) {
    Map<String, Object> m = new LinkedHashMap<>();
    for (int i = 0; i < nameValue.length; i += 2) m.put((String) nameValue[i], nameValue[i + 1]);
    return m;
  }

  /** FollowTheMoney property values, one each: name, value, name, value ... */
  static String ftm(String... nameValue) {
    Map<String, Object> m = new LinkedHashMap<>();
    for (int i = 0; i < nameValue.length; i += 2) m.put(nameValue[i], List.of(nameValue[i + 1]));
    return json(m);
  }

  static String json(Map<String, ?> members) {
    return ContractJson.object(members).toString();
  }

  static String array(List<String> values) {
    ArrayNode a = JsonNodeFactory.instance.arrayNode();
    values.forEach(a::add);
    return a.toString();
  }

  /** Issues as an entity's JSON. */
  static String issues(FtmEntityRecordIssuesInner... issues) {
    ArrayNode a = JsonNodeFactory.instance.arrayNode();
    for (FtmEntityRecordIssuesInner i : issues) a.add(ContractJson.write(i));
    return a.toString();
  }

  static String person(String id, String name) {
    return doc(id, "Person", ftm("name", name), "person", null, null, null);
  }

  static String company(String id, String name) {
    return doc(id, "Company", ftm("name", name), "organization", "company", null, null);
  }

  static String ownershipProps(List<String> owners, List<String> assets) {
    return json(values("owner", owners, "asset", assets, "percentage", List.of("50")));
  }

  static String ownership(String id, List<String> owners, List<String> assets) {
    return doc(id, "Ownership", ownershipProps(owners, assets), "relationship", null, null, null);
  }

  /** {@code document} with {@code change} made to its JSON tree. */
  static String changed(String document, Consumer<ObjectNode> change) {
    ObjectNode tree = (ObjectNode) JsonTrees.read(document.getBytes(StandardCharsets.UTF_8));
    change.accept(tree);
    return tree.toString();
  }

  /** A document cut short: not JSON at all. */
  static String cutShort(String document) {
    return document.substring(0, document.length() / 2);
  }

  static SinkRecord rec(String id, String json) {
    return new SinkRecord(id, json.getBytes(StandardCharsets.UTF_8));
  }

  // ------------------------------------------------------------------ writers and the graph

  /** How long a query may take, unless a test says otherwise. */
  static final String TIMEOUT = "PT60S";

  /** The sink with a static token. */
  static ItinerisSink sink(String url, String requestTimeout) {
    return new ItinerisSink(url, GRAPH, TOKEN_REF, null, null, null, null, requestTimeout);
  }

  /** The sink with its own client, which gets and renews its tokens. */
  static ItinerisSink clientSink(String url, String tokenUrl, String clientId, String secret) {
    return new ItinerisSink(url, GRAPH, null, tokenUrl, clientId, secret, null, TIMEOUT);
  }

  static SinkWriter writer(FakeItineris it, String requestTimeout, SecretResolver secrets)
      throws Exception {
    return new ItinerisSinkKind()
        .configure("EntityGraph", ContractJson.write(sink(it.url(), requestTimeout)))
        .open(secrets);
  }

  static SinkWriter writer(FakeItineris it) throws Exception {
    return writer(it, TIMEOUT, SECRETS);
  }

  static FakeItineris fake() throws Exception {
    FakeItineris it = new FakeItineris();
    it.expectedAuthorization = AUTH;
    return it;
  }

  static void allWritten(BatchResult r, int n) {
    assertEquals(n, r.outcomes().size());
    for (RecordOutcome o : r.outcomes()) {
      assertEquals(RecordOutcome.Status.WRITTEN, o.status(), () -> "outcome " + o);
    }
    assertTrue(r.signals().isEmpty());
  }

  static Map<String, Object> props(Element e) {
    Map<String, Object> m = new TreeMap<>();
    e.properties().forEachRemaining(p -> m.put(p.key(), p.value()));
    return m;
  }

  static GraphTraversalSource g(FakeItineris it) {
    return it.graph.traversal();
  }

  static Vertex vertex(FakeItineris it, String key) {
    List<Vertex> vs = g(it).V().has(FtmGraphElements.ELEMENT_KEY, key).toList();
    assertEquals(1, vs.size(), () -> "vertices with " + FtmGraphElements.ELEMENT_KEY + " " + key);
    return vs.get(0);
  }

  static Edge edge(FakeItineris it, String key) {
    List<Edge> es = g(it).E().has(FtmGraphElements.ELEMENT_KEY, key).toList();
    assertEquals(1, es.size(), () -> "edges with " + FtmGraphElements.ELEMENT_KEY + " " + key);
    return es.get(0);
  }

  /** Every element of the graph with its label, ends and properties, in a stable order. */
  static List<String> snapshot(FakeItineris it) {
    List<String> out = new ArrayList<>();
    for (Vertex v : g(it).V().toList()) {
      out.add("V " + v.label() + " " + props(v));
    }
    for (Edge e : g(it).E().toList()) {
      out.add(
          "E "
              + e.label()
              + " "
              + e.outVertex().value(FtmGraphElements.ELEMENT_KEY)
              + "->"
              + e.inVertex().value(FtmGraphElements.ELEMENT_KEY)
              + " "
              + props(e));
    }
    out.sort(null);
    return out;
  }

  static Map<String, Object> expectedVertex(
      String id, String schema, String kind, String name, String properties) {
    Map<String, Object> m = new TreeMap<>();
    m.put(FtmGraphElements.ELEMENT_KEY, FtmGraphElements.KEY_PREFIX + id);
    m.put(FtmGraphElements.FTM_ID, id);
    m.put(FtmGraphElements.SCHEMA, schema);
    m.put(FtmGraphElements.ENTITY_KIND, kind);
    if (name != null) {
      m.put(FtmGraphElements.LABEL_TEXT, name);
    }
    m.put(FtmGraphElements.DATASETS, DATASETS);
    m.put(FtmGraphElements.PROPERTIES_JSON, properties);
    m.put(FtmGraphElements.SOURCE_DATA_JSON, SOURCE_DATA);
    m.put(FtmGraphElements.PLACEHOLDER, false);
    return m;
  }

  // ------------------------------------------------------------------ mapping

  @Test
  void aBatchOfVerticesAndAnEdgeIsOneRequestStoringExactJson() throws Exception {
    // Whitespace and a Unicode escape inside the properties: stored as sent, byte for byte.
    String aProps = "{ \"name\": [\"Synth\\u00e9tic Person A\"], \"birthDate\": [\"1970\"] }";
    String aExtensions = ftm("risk_note", "synthetic");
    String aIssues = issues(new FtmEntityRecordIssuesInner("birthDate", "partial_date", "1970-??"));
    String aDoc = doc(A, "Person", aProps, "person", "individual", aExtensions, aIssues);
    try (FakeItineris it = fake();
        SinkWriter w = writer(it)) {
      allWritten(
          w.write(
              List.of(
                  rec(A, aDoc),
                  rec(B, company(B, "Synthetic Company B")),
                  rec(O, ownership(O, List.of(A), List.of(B))))),
          3);

      assertEquals(
          List.of(
              "GET /v1/graphs/" + GRAPH,
              "POST /v1/graphs",
              "PUT /graphs/" + GRAPH + "/schema",
              "POST /gremlin/" + GRAPH),
          it.paths);
      assertEquals(List.of(GRAPH), it.created);
      assertEquals(List.of(FtmGraphSchema.schema()), it.schemas);
      assertEquals(1, it.gremlin.size());
      FakeItineris.Sent sent = it.gremlin.get(0);
      assertEquals(AUTH, sent.authorization());
      assertEquals(60_000L, sent.timeoutMs());

      Vertex a = vertex(it, FtmGraphElements.KEY_PREFIX + A);
      assertEquals(FtmGraphElements.VERTEX_LABEL, a.label());
      Map<String, Object> expectedA =
          expectedVertex(A, "Person", "person", "Synth\u00e9tic Person A", aProps);
      expectedA.put(FtmGraphElements.ENTITY_SUBTYPE, "individual");
      expectedA.put(FtmGraphElements.EXTENSIONS_JSON, aExtensions);
      expectedA.put(FtmGraphElements.ISSUES_JSON, aIssues);
      assertEquals(expectedA, props(a));

      Map<String, Object> expectedB =
          expectedVertex(
              B,
              "Company",
              "organization",
              "Synthetic Company B",
              ftm("name", "Synthetic Company B"));
      expectedB.put(FtmGraphElements.ENTITY_SUBTYPE, "company");
      assertEquals(expectedB, props(vertex(it, FtmGraphElements.KEY_PREFIX + B)));

      Edge o = edge(it, FtmGraphElements.KEY_PREFIX + O);
      assertEquals("Ownership", o.label());
      assertEquals(
          FtmGraphElements.KEY_PREFIX + A, o.outVertex().value(FtmGraphElements.ELEMENT_KEY));
      assertEquals(
          FtmGraphElements.KEY_PREFIX + B, o.inVertex().value(FtmGraphElements.ELEMENT_KEY));
      Map<String, Object> expectedO =
          expectedVertex(
              O, "Ownership", "relationship", null, ownershipProps(List.of(A), List.of(B)));
      expectedO.remove(FtmGraphElements.PLACEHOLDER);
      assertEquals(expectedO, props(o));
      assertEquals(2L, g(it).V().count().next());
      assertEquals(1L, g(it).E().count().next());

      // The bindings on the wire are exactly TinkerPop's GraphSON 3 of the intended maps.
      Map<Object, Object> create = new LinkedHashMap<>();
      create.put(T.label, FtmGraphElements.VERTEX_LABEL);
      create.put(FtmGraphElements.ELEMENT_KEY, FtmGraphElements.KEY_PREFIX + B);
      create.put(FtmGraphElements.FTM_ID, B);
      create.put(FtmGraphElements.SCHEMA, "Company");
      create.put(FtmGraphElements.ENTITY_KIND, "organization");
      create.put(FtmGraphElements.ENTITY_SUBTYPE, "company");
      create.put(FtmGraphElements.LABEL_TEXT, "Synthetic Company B");
      create.put(FtmGraphElements.DATASETS, DATASETS);
      create.put(FtmGraphElements.PROPERTIES_JSON, ftm("name", "Synthetic Company B"));
      create.put(FtmGraphElements.SOURCE_DATA_JSON, SOURCE_DATA);
      create.put(FtmGraphElements.PLACEHOLDER, false);
      assertEquals(
          FakeItineris.JSON.readTree(FakeItineris.GRAPHSON.writeValueAsBytes(create)),
          sent.rawBindings().get(GremlinBatch.binding(GremlinBatch.VERTEX_CREATE, 1)));
      assertEquals(
          create, sent.bindings().get(GremlinBatch.binding(GremlinBatch.VERTEX_CREATE, 1)));
      for (String name : sent.bindings().keySet()) {
        assertFalse(GremlinLanguage.keywords().contains(name), name);
      }
    }
  }

  @Test
  void anEdgeWrittenBeforeItsEntitiesLinksPlaceholdersThatTheirWriteFillsIn() throws Exception {
    try (FakeItineris it = fake();
        SinkWriter w = writer(it)) {
      allWritten(w.write(List.of(rec(O, ownership(O, List.of(A), List.of(B))))), 1);
      Map<String, Object> placeholderA = new TreeMap<>();
      placeholderA.put(FtmGraphElements.ELEMENT_KEY, FtmGraphElements.KEY_PREFIX + A);
      placeholderA.put(FtmGraphElements.FTM_ID, A);
      placeholderA.put(FtmGraphElements.PLACEHOLDER, true);
      Vertex a = vertex(it, FtmGraphElements.KEY_PREFIX + A);
      assertEquals(FtmGraphElements.VERTEX_LABEL, a.label());
      assertEquals(placeholderA, props(a));
      assertEquals(
          true, vertex(it, FtmGraphElements.KEY_PREFIX + B).value(FtmGraphElements.PLACEHOLDER));
      Edge o = edge(it, FtmGraphElements.KEY_PREFIX + O);
      assertEquals(a.id(), o.outVertex().id());

      allWritten(w.write(List.of(rec(A, person(A, "Synthetic Person A")))), 1);
      Vertex filled = vertex(it, FtmGraphElements.KEY_PREFIX + A);
      assertEquals(a.id(), filled.id(), "the placeholder itself is filled in");
      assertEquals(
          expectedVertex(
              A, "Person", "person", "Synthetic Person A", ftm("name", "Synthetic Person A")),
          props(filled));
      assertEquals(filled.id(), edge(it, FtmGraphElements.KEY_PREFIX + O).outVertex().id());
      assertEquals(
          true, vertex(it, FtmGraphElements.KEY_PREFIX + B).value(FtmGraphElements.PLACEHOLDER));
      assertEquals(2L, g(it).V().count().next());

      // A later edge to an entity already written leaves it as it is.
      String o2 = id("ownership-o2");
      allWritten(w.write(List.of(rec(o2, ownership(o2, List.of(A), List.of(B))))), 1);
      assertEquals(
          false, vertex(it, FtmGraphElements.KEY_PREFIX + A).value(FtmGraphElements.PLACEHOLDER));
      assertEquals(
          "Synthetic Person A",
          vertex(it, FtmGraphElements.KEY_PREFIX + A).value(FtmGraphElements.LABEL_TEXT));
      assertEquals(2L, g(it).V().count().next());
      assertEquals(2L, g(it).E().count().next());
    }
  }

  @Test
  void writingTheSameBatchAgainDuplicatesNothing() throws Exception {
    String multi = id("ownership-multi");
    List<SinkRecord> batch =
        List.of(
            rec(O, ownership(O, List.of(A), List.of(B))),
            rec(A, person(A, "Synthetic Person A")),
            rec(multi, ownership(multi, List.of(A, C), List.of(B))));
    try (FakeItineris it = fake();
        SinkWriter w = writer(it)) {
      allWritten(w.write(batch), 3);
      List<String> first = snapshot(it);
      assertEquals(3L, g(it).V().count().next());
      assertEquals(3L, g(it).E().count().next());
      allWritten(w.write(batch), 3);
      allWritten(w.write(batch), 3);
      assertEquals(first, snapshot(it));
      assertEquals(3, it.gremlin.size());
    }
  }

  @Test
  void anEntityWithSeveralPairsIsOneEdgePerPairAndARewriteRemovesEdgesItNoLongerHas()
      throws Exception {
    try (FakeItineris it = fake();
        SinkWriter w = writer(it)) {
      allWritten(w.write(List.of(rec(O, ownership(O, List.of(A, C, A), List.of(B))))), 1);
      // Duplicate values give one pair: (A,B) and (C,B), in document order.
      assertEquals(2L, g(it).E().count().next());
      assertEquals(
          FtmGraphElements.KEY_PREFIX + A,
          edge(it, FtmGraphElements.KEY_PREFIX + O + ":0")
              .outVertex()
              .value(FtmGraphElements.ELEMENT_KEY));
      assertEquals(
          FtmGraphElements.KEY_PREFIX + C,
          edge(it, FtmGraphElements.KEY_PREFIX + O + ":1")
              .outVertex()
              .value(FtmGraphElements.ELEMENT_KEY));
      assertEquals(
          O, edge(it, FtmGraphElements.KEY_PREFIX + O + ":1").value(FtmGraphElements.FTM_ID));

      allWritten(w.write(List.of(rec(O, ownership(O, List.of(C), List.of(B))))), 1);
      assertEquals(1L, g(it).E().count().next());
      Edge only = edge(it, FtmGraphElements.KEY_PREFIX + O);
      assertEquals(
          FtmGraphElements.KEY_PREFIX + C, only.outVertex().value(FtmGraphElements.ELEMENT_KEY));
      assertEquals(
          FtmGraphElements.KEY_PREFIX + B, only.inVertex().value(FtmGraphElements.ELEMENT_KEY));
    }
  }

  @Test
  void aRewriteMovesAnEdgeToItsNewEnds() throws Exception {
    try (FakeItineris it = fake();
        SinkWriter w = writer(it)) {
      allWritten(w.write(List.of(rec(O, ownership(O, List.of(A), List.of(B))))), 1);
      allWritten(w.write(List.of(rec(O, ownership(O, List.of(C), List.of(B))))), 1);
      assertEquals(1L, g(it).E().count().next());
      assertEquals(
          FtmGraphElements.KEY_PREFIX + C,
          edge(it, FtmGraphElements.KEY_PREFIX + O)
              .outVertex()
              .value(FtmGraphElements.ELEMENT_KEY));
      // The end it left stays, as the placeholder it was.
      assertEquals(
          true, vertex(it, FtmGraphElements.KEY_PREFIX + A).value(FtmGraphElements.PLACEHOLDER));
    }
  }

  @Test
  void optionalPropertiesARewriteNoLongerHasAreRemoved() throws Exception {
    String full =
        doc(
            A,
            "Person",
            ftm("name", "Synthetic Person A"),
            "person",
            "individual",
            ftm("note", "x"),
            issues());
    String bare = doc(A, "Person", ftm("nationality", "zz"), "person", null, null, null);
    String edgeFull =
        doc(
            O,
            "Ownership",
            ftm("owner", A, "asset", B, "name", "Stake"),
            "relationship",
            "equity",
            ftm("note", "x"),
            issues());
    String edgeBare = ownership(O, List.of(A), List.of(B));
    try (FakeItineris it = fake();
        SinkWriter w = writer(it)) {
      allWritten(w.write(List.of(rec(A, full), rec(O, edgeFull))), 2);
      Set<String> optional =
          Set.of(
              FtmGraphElements.ENTITY_SUBTYPE,
              FtmGraphElements.LABEL_TEXT,
              FtmGraphElements.EXTENSIONS_JSON,
              FtmGraphElements.ISSUES_JSON);
      assertTrue(props(vertex(it, FtmGraphElements.KEY_PREFIX + A)).keySet().containsAll(optional));
      assertTrue(props(edge(it, FtmGraphElements.KEY_PREFIX + O)).keySet().containsAll(optional));

      allWritten(w.write(List.of(rec(A, bare), rec(O, edgeBare))), 2);
      assertEquals(
          expectedVertex(A, "Person", "person", null, ftm("nationality", "zz")),
          props(vertex(it, FtmGraphElements.KEY_PREFIX + A)));
      Map<String, Object> e = props(edge(it, FtmGraphElements.KEY_PREFIX + O));
      for (String name : optional) {
        assertFalse(e.containsKey(name), name);
      }
      assertEquals(ownershipProps(List.of(A), List.of(B)), e.get(FtmGraphElements.PROPERTIES_JSON));
    }
  }

  @Test
  void recordsThatAreNotWritableEntitiesArePermanentAndTheRestAreWritten() throws Exception {
    String unknown = id("unknown");
    String abstractOne = id("abstract");
    String noAsset = id("no-asset");
    String blankOwner = id("blank-owner");
    String noDatasets = id("no-datasets");
    String extraField = id("extra-field");
    String extraProfile = id("extra-profile");
    List<SinkRecord> batch =
        List.of(
            rec(A, person(A, "Synthetic Person A")),
            rec("x", cutShort(person(A, "Synthetic Person A"))),
            rec(id("other"), person(C, "Synthetic Person C")),
            rec(unknown, doc(unknown, "Spaceship", "{}", "thing", null, null, null)),
            rec(abstractOne, doc(abstractOne, "Thing", "{}", "thing", null, null, null)),
            rec(noAsset, ownership(noAsset, List.of(A), List.of())),
            rec(blankOwner, ownership(blankOwner, List.of(" "), List.of(B))),
            rec(
                noDatasets,
                changed(
                    person(noDatasets, "Synthetic"), t -> t.remove(FtmEntityDocument.DATASETS))),
            rec(extraField, changed(person(extraField, "Synthetic"), t -> t.put(NOT_A_MEMBER, 1))),
            rec(
                extraProfile,
                changed(
                    person(extraProfile, "Synthetic"),
                    t -> ((ObjectNode) t.get(FtmEntityDocument.PROFILE)).put(NOT_A_MEMBER, "x"))));
    List<String> reasons =
        List.of(
            "",
            FtmGraphElements.MALFORMED,
            FtmGraphElements.ID_MISMATCH,
            FtmGraphElements.UNKNOWN_SCHEMA,
            FtmGraphElements.ABSTRACT_SCHEMA,
            FtmGraphElements.EDGE_END_MISSING,
            FtmGraphElements.EDGE_END_MISSING,
            FtmGraphElements.MALFORMED,
            FtmGraphElements.MALFORMED,
            FtmGraphElements.MALFORMED);
    try (FakeItineris it = fake();
        SinkWriter w = writer(it)) {
      BatchResult r = w.write(batch);
      assertEquals(RecordOutcome.Status.WRITTEN, r.outcomes().get(0).status());
      for (int i = 1; i < batch.size(); i++) {
        RecordOutcome o = r.outcomes().get(i);
        assertEquals(RecordOutcome.Status.PERMANENT, o.status(), "record " + i);
        assertEquals(reasons.get(i), o.reason(), "record " + i + ": " + o.detail());
        assertFalse(o.detail().isBlank());
      }
      assertTrue(r.outcomes().get(2).detail().contains("sink.id must be the entity's 'id'"));
      assertTrue(r.outcomes().get(3).detail().contains("'Spaceship'"));
      assertTrue(r.outcomes().get(5).detail().contains("'asset'"));
      assertTrue(
          r.outcomes().get(7).detail().contains(FtmEntityDocument.DATASETS),
          r.outcomes().get(7).detail());
      // A field the layout does not have is refused, never stored without it.
      assertTrue(
          r.outcomes().get(8).detail().contains("'" + NOT_A_MEMBER + "'"),
          r.outcomes().get(8).detail());
      assertTrue(
          r.outcomes().get(9).detail().contains(FtmEntityDocument.PROFILE + "." + NOT_A_MEMBER),
          r.outcomes().get(9).detail());
      assertEquals(1, it.gremlin.size());
      assertEquals(1L, g(it).V().count().next());

      // A batch with nothing writable sends nothing.
      int before = it.paths.size();
      BatchResult none = w.write(List.of(rec("x", "not json")));
      assertEquals(RecordOutcome.Status.PERMANENT, none.outcomes().get(0).status());
      assertEquals(before, it.paths.size());
    }
  }

  @Test
  void everyFollowTheMoneyEdgeSchemaIsDrawnAsAnEdgeAndNoOtherSchemaIs() {
    FtmModel model = FtmModel.pinned();
    FtmGraphElements elements = new FtmGraphElements(model);
    Map<String, String> edges = new TreeMap<>();
    for (String name : model.schemaNames()) {
      FtmSchema s = model.schema(name).orElseThrow();
      elements.edgeOf(name).ifPresent(e -> edges.put(name, e.source() + "->" + e.target()));
      if (s.edge() != null) {
        assertEquals(s.edge(), elements.edgeOf(name).orElseThrow(), name);
      }
    }
    Map<String, String> expected = new TreeMap<>();
    expected.put("Associate", "person->associate");
    expected.put("Debt", "debtor->creditor");
    expected.put("CourtCaseParty", "party->case");
    expected.put("Representation", "agent->client");
    expected.put("Occupancy", "holder->post");
    expected.put("Membership", "member->organization");
    expected.put("Succession", "predecessor->successor");
    expected.put("Control", "controller->controlled");
    expected.put("Family", "person->relative");
    expected.put("Employment", "employee->employer");
    expected.put("Directorship", "director->organization");
    expected.put("ProjectParticipant", "participant->project");
    expected.put("Documentation", "document->entity");
    expected.put("ContractAward", "contract->supplier");
    expected.put("Payment", "payer->beneficiary");
    expected.put("Ownership", "owner->asset");
    expected.put("UnknownLink", "subject->object");
    assertEquals(expected, edges);
  }

  // ------------------------------------------------------------------ answers

  static FakeItineris readyFake() throws Exception {
    FakeItineris it = fake();
    it.created.add(GRAPH);
    return it;
  }

  static List<SinkRecord> twoPeople() {
    return List.of(rec(A, person(A, "Synthetic Person A")), rec(C, person(C, "Synthetic C")));
  }

  @Test
  void throttlingIsNotAnAttemptAndCarriesRetryAfter() throws Exception {
    try (FakeItineris it = readyFake();
        SinkWriter w = writer(it)) {
      it.enqueue(
          "/gremlin/",
          429,
          "2",
          FakeItineris.problem(PlatformProblemType.TOO_MANY_REQUESTS.getValue(), 429, "slow down"));
      BatchResult r = w.write(twoPeople());
      for (RecordOutcome o : r.outcomes()) {
        assertEquals(RecordOutcome.Status.THROTTLED, o.status());
        assertEquals("429", o.reason());
        assertTrue(o.detail().contains("slow down") && o.detail().contains("correlation id"));
      }
      assertEquals(Set.of("429", PlatformProblemType.TOO_MANY_REQUESTS.getValue()), r.signals());
      assertEquals(Duration.ofSeconds(2), r.retryAfter().orElseThrow());
      assertEquals(0L, g(it).V().count().next());
      allWritten(w.write(twoPeople()), 2);
      assertEquals(2L, g(it).V().count().next());
    }
  }

  @Test
  void conflictsTimeoutsAndServerFailuresAreTransientAttempts() throws Exception {
    record Case(int status, String type, String retryAfter) {}
    List<Case> cases =
        List.of(
            new Case(409, ItinerisProblemType.TRANSACTION_CONFLICT.getValue(), null),
            new Case(408, PlatformProblemType.REQUEST_TIMEOUT.getValue(), null),
            new Case(500, PlatformProblemType.INTERNAL_ERROR.getValue(), null),
            new Case(503, PlatformProblemType.SERVICE_UNAVAILABLE.getValue(), "1"),
            new Case(504, PlatformProblemType.GATEWAY_TIMEOUT.getValue(), null));
    try (FakeItineris it = readyFake();
        SinkWriter w = writer(it)) {
      for (Case c : cases) {
        it.enqueue(
            "/gremlin/",
            c.status(),
            c.retryAfter(),
            FakeItineris.problem(c.type(), c.status(), "synthetic " + c.status()));
        BatchResult r = w.write(twoPeople());
        for (RecordOutcome o : r.outcomes()) {
          assertEquals(RecordOutcome.Status.TRANSIENT, o.status(), "HTTP " + c.status());
          assertEquals(Integer.toString(c.status()), o.reason());
          assertTrue(o.detail().contains("synthetic " + c.status()), o.detail());
        }
        assertEquals(Set.of(Integer.toString(c.status()), c.type()), r.signals());
        assertEquals(
            c.retryAfter() == null ? null : Duration.ofSeconds(1), r.retryAfter().orElse(null));
      }
      assertEquals(0L, g(it).V().count().next());
    }
  }

  @Test
  void noAnswerIsATransientIoError() throws Exception {
    int port;
    try (ServerSocket s = new ServerSocket(0)) {
      port = s.getLocalPort();
    }
    JsonNode cfg =
        ContractJson.write(
            new ItinerisSink(
                "http://127.0.0.1:" + port, GRAPH, null, null, null, null, null, TIMEOUT));
    try (SinkWriter w = new ItinerisSinkKind().configure("EntityGraph", cfg).open(null)) {
      BatchResult r = w.write(twoPeople());
      for (RecordOutcome o : r.outcomes()) {
        assertEquals(RecordOutcome.Status.TRANSIENT, o.status());
        assertEquals("io_error", o.reason());
        assertTrue(o.detail().contains("could not be reached"), o.detail());
      }
      assertEquals(Set.of("io_error"), r.signals());
    }
  }

  @Test
  void clientErrorsRefuseTheBatchWithItinerisWholeAnswer() throws Exception {
    Map<Integer, String> types = new LinkedHashMap<>();
    types.put(400, PlatformProblemType.BAD_REQUEST.getValue());
    types.put(401, PlatformProblemType.AUTHENTICATION_REQUIRED.getValue());
    types.put(403, PlatformProblemType.ACCESS_DENIED.getValue());
    types.put(404, ItinerisProblemType.GRAPH_NOT_FOUND.getValue());
    types.put(422, ItinerisProblemType.QUERY_UNPROCESSABLE.getValue());
    types.put(413, PlatformProblemType.PAYLOAD_TOO_LARGE.getValue());
    try (FakeItineris it = readyFake();
        SinkWriter w = writer(it)) {
      for (var e : types.entrySet()) {
        String body =
            FakeItineris.problem(e.getValue(), e.getKey(), "synthetic refusal " + e.getKey());
        it.enqueue("/gremlin/", e.getKey(), null, body);
        SinkBatchRefusedException ex =
            assertThrows(SinkBatchRefusedException.class, () -> w.write(twoPeople()));
        assertEquals("http_" + e.getKey(), ex.reason());
        assertTrue(ex.getMessage().contains(body), ex.getMessage());
        assertTrue(ex.getMessage().contains("correlation id"), ex.getMessage());
        if (e.getKey() == 413) {
          assertTrue(ex.getMessage().contains("batching.max_bytes"), ex.getMessage());
        }
      }
    }
  }

  @Test
  void anAnswerThatIsNotTheQuerysCountRefusesTheBatch() throws Exception {
    try (FakeItineris it = readyFake();
        SinkWriter w = writer(it)) {
      JsonNode two = FakeItineris.JSON.readTree(FakeItineris.GRAPHSON.writeValueAsBytes(2L));
      it.enqueue(
          "/gremlin/",
          200,
          null,
          FakeItineris.JSON.writeValueAsString(
              new GremlinResponse(new GremlinResult(List.of(two)), new GremlinStatus(200))));
      SinkBatchRefusedException wrongCount =
          assertThrows(SinkBatchRefusedException.class, () -> w.write(twoPeople()));
      assertEquals("malformed_response", wrongCount.reason());
      assertTrue(wrongCount.getMessage().contains("instead of the query's count [1]"));

      it.enqueue("/gremlin/", 200, null, "<html>not the API</html>");
      SinkBatchRefusedException notJson =
          assertThrows(SinkBatchRefusedException.class, () -> w.write(twoPeople()));
      assertEquals("malformed_response", notJson.reason());
    }
  }

  // ------------------------------------------------------------------ the graph's lifecycle

  @Test
  void theGraphIsCreatedWhenAbsentAndWaitedForWhileProvisioning() throws Exception {
    try (FakeItineris it = fake();
        SinkWriter w = writer(it)) {
      it.statesAfterCreate.add(GraphState.PROVISIONING);
      it.statesAfterCreate.add(GraphState.PROVISIONING);
      allWritten(w.write(twoPeople()), 2);
      assertEquals(
          List.of(
              "GET /v1/graphs/" + GRAPH,
              "POST /v1/graphs",
              "GET /v1/graphs/" + GRAPH,
              "GET /v1/graphs/" + GRAPH,
              "PUT /graphs/" + GRAPH + "/schema",
              "POST /gremlin/" + GRAPH),
          it.paths);
    }
  }

  @Test
  void anExistingGraphIsNotCreatedAgainAndIsPreparedOncePerWriter() throws Exception {
    try (FakeItineris it = readyFake();
        SinkWriter w = writer(it)) {
      allWritten(w.write(twoPeople()), 2);
      allWritten(w.write(twoPeople()), 2);
      assertEquals(
          List.of(
              "GET /v1/graphs/" + GRAPH,
              "PUT /graphs/" + GRAPH + "/schema",
              "POST /gremlin/" + GRAPH,
              "POST /gremlin/" + GRAPH),
          it.paths);
      assertEquals(List.of(GRAPH), it.created);
    }
  }

  @Test
  void aFailedGraphRefusesTheBatch() throws Exception {
    try (FakeItineris it = fake();
        SinkWriter w = writer(it)) {
      it.statesAfterCreate.add(GraphState.FAILED);
      SinkBatchRefusedException ex =
          assertThrows(SinkBatchRefusedException.class, () -> w.write(twoPeople()));
      assertEquals("graph_failed", ex.reason());
      assertTrue(ex.getMessage().contains("keyspace creation failed"), ex.getMessage());
      assertTrue(it.gremlin.isEmpty());
    }
  }

  @Test
  void aSchemaConflictIsTransientAndTheNextBatchPreparesTheGraphAgain() throws Exception {
    try (FakeItineris it = readyFake();
        SinkWriter w = writer(it)) {
      it.enqueue(
          "/graphs/",
          409,
          null,
          FakeItineris.problem(
              ItinerisProblemType.INDEX_NOT_REGISTERED.getValue(), 409, "index still registering"));
      BatchResult r = w.write(twoPeople());
      for (RecordOutcome o : r.outcomes()) {
        assertEquals(RecordOutcome.Status.TRANSIENT, o.status());
        assertEquals("409", o.reason());
        assertTrue(o.detail().contains("the schema of graph"), o.detail());
      }
      assertTrue(r.signals().contains(ItinerisProblemType.INDEX_NOT_REGISTERED.getValue()));
      assertTrue(it.gremlin.isEmpty());
      allWritten(w.write(twoPeople()), 2);
      assertEquals(1, it.schemas.size());
      assertEquals(1, it.gremlin.size());
    }
  }

  // ------------------------------------------------------------------ the token

  @Test
  void theTokenIsResolvedForEveryRequestSoARotatedTokenIsUsed() throws Exception {
    AtomicReference<String> current = new AtomicReference<>("first-t0ken");
    SecretResolver rotating =
        ref -> {
          assertEquals(TOKEN_REF, ref.uri());
          String t = current.get();
          if (t == null) {
            throw new IllegalStateException("synthetic: secret store unreachable");
          }
          return t;
        };
    try (FakeItineris it = readyFake();
        SinkWriter w = writer(it, TIMEOUT, rotating)) {
      it.expectedAuthorization = "Bearer first-t0ken";
      allWritten(w.write(twoPeople()), 2);
      current.set("second-t0ken");
      it.expectedAuthorization = "Bearer second-t0ken";
      allWritten(w.write(twoPeople()), 2);
      assertEquals("Bearer second-t0ken", it.gremlin.get(1).authorization());

      current.set(null);
      SinkBatchRefusedException ex =
          assertThrows(SinkBatchRefusedException.class, () -> w.write(twoPeople()));
      assertEquals("token_unresolvable", ex.reason());
      assertTrue(ex.getMessage().contains("secret store unreachable"));

      current.set("wrong");
      SinkBatchRefusedException wrong =
          assertThrows(SinkBatchRefusedException.class, () -> w.write(twoPeople()));
      assertEquals("http_401", wrong.reason());
    }
  }

  static final String CLIENT_SECRET_REF = "secret://itineris/client_secret";

  static SinkWriter clientCredentialsWriter(FakeItineris it, FakeTokenEndpoint idp)
      throws Exception {
    JsonNode cfg =
        ContractJson.write(
            clientSink(it.url(), idp.url(), FakeTokenEndpoint.CLIENT_ID, CLIENT_SECRET_REF));
    return new ItinerisSinkKind()
        .configure("EntityGraph", cfg)
        .open(SecretResolver.fromMap(Map.of(CLIENT_SECRET_REF, FakeTokenEndpoint.CLIENT_SECRET)));
  }

  @Test
  void withClientCredentialsTheSinkGetsItsOwnTokenAndUsesItForTheWholeBatch() throws Exception {
    try (FakeTokenEndpoint idp = new FakeTokenEndpoint();
        FakeItineris it = fake();
        SinkWriter w = clientCredentialsWriter(it, idp)) {
      it.expectedAuthorization = "Bearer issued-1";
      // The first batch creates the graph and applies its schema: every request has one token.
      allWritten(w.write(twoPeople()), 2);
      allWritten(w.write(twoPeople()), 2);
      assertEquals(1, idp.requests.size(), "the token is kept while it is valid");
      for (FakeItineris.Sent sent : it.gremlin) {
        assertEquals("Bearer issued-1", sent.authorization());
      }
    }
  }

  @Test
  void aTokenTheProviderCannotGiveNowRetriesTheBatchAndARefusalRefusesIt() throws Exception {
    try (FakeTokenEndpoint idp = new FakeTokenEndpoint();
        FakeItineris it = readyFake();
        SinkWriter w = clientCredentialsWriter(it, idp)) {
      idp.expiresIn = 0; // every batch asks for a token
      it.expectedAuthorization = null;
      idp.queued.add(
          new FakeTokenEndpoint.Answer(
              503, FakeTokenEndpoint.error("temporarily_unavailable", null)));
      BatchResult later = w.write(twoPeople());
      assertEquals(2, later.outcomes().size());
      for (RecordOutcome o : later.outcomes()) {
        assertEquals(RecordOutcome.Status.TRANSIENT, o.status(), () -> "outcome " + o);
        assertEquals("token_unavailable", o.reason());
      }
      assertTrue(it.gremlin.isEmpty(), "nothing is sent without a token");
      allWritten(w.write(twoPeople()), 2);
      assertEquals("Bearer issued-1", it.gremlin.get(0).authorization());
      idp.queued.add(
          new FakeTokenEndpoint.Answer(
              401, FakeTokenEndpoint.error("unauthorized_client", "disabled")));
      SinkBatchRefusedException refused =
          assertThrows(SinkBatchRefusedException.class, () -> w.write(twoPeople()));
      assertEquals("token_refused", refused.reason());
      assertTrue(
          refused.getMessage().contains("unauthorized_client (disabled)"), refused.getMessage());
      assertFalse(
          refused.getMessage().contains(FakeTokenEndpoint.CLIENT_SECRET), refused.getMessage());
    }
  }

  @Test
  void clientCredentialsAreCheckedWhenTheStepIsConfigured() {
    String url = "https://itineris.example:8443/";
    String tokenUrl = "secret://itineris/token_url";
    String clientId = "secret://itineris/client_id";
    clientSink(url, tokenUrl, clientId, CLIENT_SECRET_REF);
    clientSink(
        url,
        "https://keycloak.example/realms/t/protocol/openid-connect/token",
        "fdp-itineris",
        CLIENT_SECRET_REF);
    Map<java.util.function.Supplier<ItinerisSink>, String> refused = new LinkedHashMap<>();
    refused.put(
        () -> clientSink(url, tokenUrl, null, CLIENT_SECRET_REF),
        name(ItinerisSink::tokenUrl)
            + " "
            + name(ItinerisSink::clientId)
            + " and "
            + name(ItinerisSink::clientSecret)
            + " are given together");
    refused.put(
        () ->
            new ItinerisSink(
                url, GRAPH, TOKEN_REF, tokenUrl, clientId, CLIENT_SECRET_REF, null, TIMEOUT),
        name(ItinerisSink::token) + " is not given with client");
    refused.put(
        () -> clientSink(url, tokenUrl, clientId, "hunter2"),
        name(ItinerisSink::clientSecret) + " must be a secret:// reference");
    refused.put(
        () -> clientSink(url, "ftp://keycloak.example/token", clientId, CLIENT_SECRET_REF),
        name(ItinerisSink::tokenUrl) + " must be a secret:// reference or an http or https URL");
    for (var e : refused.entrySet()) {
      IllegalArgumentException ex =
          assertThrows(IllegalArgumentException.class, e.getKey()::get, e.getValue());
      assertTrue(ex.getMessage().contains(e.getValue()), ex.getMessage());
    }
  }

  // ------------------------------------------------------------------ configuration
  @Test
  void configurationIsCheckedWhenTheStepIsConfigured() {
    String url = "https://itineris.example:8443/";
    new ItinerisSinkKind().configure("Ok", ContractJson.write(sink(url, TIMEOUT)));
    new ItinerisSinkKind()
        .configure(
            "Ok",
            ContractJson.write(
                new ItinerisSink(
                    url,
                    GRAPH,
                    TOKEN_REF,
                    null,
                    null,
                    null,
                    "secret://tenant/itineris-ca",
                    "PT5M")));
    // Each as an author might write it: the sink's members, one of them wrong or left out.
    Map<ObjectNode, String> refused = new LinkedHashMap<>();
    refused.put(with(name(OpenSearchSink::index), "x"), name(OpenSearchSink::index));
    refused.put(
        with(name(ItinerisSink::token), "hunter2"),
        name(ItinerisSink::token) + " must be a secret:// reference");
    refused.put(
        with(name(ItinerisSink::caCertificate), "-----BEGIN CERTIFICATE-----"),
        name(ItinerisSink::caCertificate) + " must be a secret:// reference");
    for (String bad :
        List.of(
            "ftp://itineris.example",
            "https://user:pw@itineris.example",
            "https://itineris.example/?a=b"))
      refused.put(with(name(ItinerisSink::url), bad), name(ItinerisSink::url));
    refused.put(without(name(ItinerisSink::url)), name(ItinerisSink::url));
    refused.put(without(name(ItinerisSink::graph)), name(ItinerisSink::graph));
    refused.put(
        with(name(ItinerisSink::graph), "Ftm_Entities"),
        name(ItinerisSink::graph) + " is not an Itineris graph");
    refused.put(
        with(name(ItinerisSink::requestTimeout), "60s"),
        name(ItinerisSink::requestTimeout) + " is not an ISO-8601");
    refused.put(
        with(name(ItinerisSink::requestTimeout), "PT0S"),
        name(ItinerisSink::requestTimeout) + " must be at least");
    for (var e : refused.entrySet()) {
      IllegalArgumentException ex =
          assertThrows(
              IllegalArgumentException.class,
              () -> new ItinerisSinkKind().configure("Bad", e.getKey()),
              e.getKey()::toString);
      assertTrue(ex.getMessage().contains(e.getValue()), ex.getMessage());
      assertTrue(ex.getMessage().startsWith("WriteWithConstraints 'Bad': "), ex.getMessage());
    }
  }

  private static <T> String name(ContractJson.Member<T> member) {
    return ContractJson.name(member);
  }

  /** A good sink's members, with {@code member} given {@code value}. */
  private static ObjectNode with(String member, String value) {
    ObjectNode members = ContractJson.write(sink("https://itineris.example:8443/", TIMEOUT));
    members.put(member, value);
    return members;
  }

  /** A good sink's members, without {@code member}. */
  private static ObjectNode without(String member) {
    ObjectNode members = ContractJson.write(sink("https://itineris.example:8443/", TIMEOUT));
    members.remove(member);
    return members;
  }

  @Test
  void theRequestTimeoutIsTheQuerysTimeout() throws Exception {
    try (FakeItineris it = readyFake();
        SinkWriter w = writer(it, "PT2.5S", SECRETS)) {
      allWritten(w.write(twoPeople()), 2);
      assertEquals(2500L, it.gremlin.get(0).timeoutMs());
    }
  }

  // ------------------------------------------------------------------ the binding, on Beam

  /**
   * An entity row with no extensions and no issues. The record writes absent ones as empty, so they
   * are set to null by name: what the mapping gives an entity that has none.
   */
  static Row entityRow(String id, String schema, Map<String, List<String>> properties) {
    Row row =
        RecordRows.row(
            new FtmEntityRecord(
                id,
                schema,
                properties,
                List.of("synthetic-test"),
                new FtmEntityRecordProfile("thing", null),
                null,
                null,
                List.of(json(values("row", 1)))));
    return Row.fromRow(row)
        .withFieldValue(FtmEntityDocument.EXTENSIONS, null)
        .withFieldValue(FtmEntityDocument.ISSUES, null)
        .build();
  }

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

  @Test
  void theBindingRegistersTheKindAndWritesOnBeam() throws Exception {
    assertEquals(
        List.of("opensearch", "itineris", "http"), WriteWithConstraintsBinding.standardKinds());
    try (FakeItineris it = fake()) {
      JsonNode cfg =
          ContractJson.write(
              new WriteWithConstraintsConfig(
                  ContractJson.merge(
                      ContractJson.write(new SinkTarget(ItinerisSinkKind.KIND, "id")),
                      sink(it.url(), TIMEOUT)),
                  null,
                  new Batching(10, 1_000_000, "PT0.1S"),
                  new Concurrency(1, null),
                  new Rate(100_000, null),
                  null,
                  null,
                  null,
                  null,
                  new ErrorHandling("rejected_by_sink")));
      PlannedNode node =
          new PlannedNode(
              "EntityGraph",
              "EntityGraph",
              WriteWithConstraintsBinding.YAML_TYPE,
              WriteWithConstraintsBinding.DESCRIPTOR.bindingId(),
              WriteWithConstraintsBinding.DESCRIPTOR.version(),
              "EntityGraph",
              "",
              cfg,
              WindowContract.GLOBAL,
              List.of(),
              Map.of(
                  "rejected_by_sink",
                  new CollectionContract(
                      SchemaConverter.fromBeamSchema(SinkErrors.SCHEMA),
                      Boundedness.BOUNDED,
                      WindowContract.GLOBAL)),
              "rejected_by_sink",
              true,
              Origin.unknown(SourceId.programmatic("test"), "pipeline.transforms[1]"));
      NodeBinding binding =
          WriteWithConstraintsBinding.all(SECRETS).get(WriteWithConstraintsBinding.YAML_TYPE);

      PipelineOptions options = PipelineOptionsFactory.create();
      options.setRunner(DirectRunner.class);
      Pipeline p = Pipeline.create(options);
      String unknown = id("unknown-schema");
      PCollection<Row> input =
          p.apply(
              Create.of(
                      List.of(
                          entityRow(A, "Person", Map.of("name", List.of("Synthetic Person A"))),
                          entityRow(
                              O, "Ownership", Map.of("owner", List.of(A), "asset", List.of(B))),
                          entityRow(unknown, "Spaceship", Map.of())))
                  .withRowSchema(RecordRows.schema(FtmEntityRecord.class)));
      Map<String, PCollection<Row>> out = binding.apply(p, node, Map.of("input", input));
      String key = UUID.randomUUID().toString();
      COLLECTED.put(key, new ConcurrentLinkedQueue<>());
      out.get("rejected_by_sink").apply(ParDo.of(new CollectFn(key)));
      p.run().waitUntilFinish();

      List<Row> rejected = List.copyOf(COLLECTED.get(key));
      assertEquals(1, rejected.size());
      SinkRejection err = SinkErrors.read(rejected.get(0));
      assertEquals("EntityGraph", err.sink());
      assertEquals("itineris", err.sinkKind());
      assertEquals(FtmGraphElements.UNKNOWN_SCHEMA, err.reason());
      assertEquals(unknown, err.recordId());
      assertEquals(
          unknown,
          ContractJson.readKnown(
                  JsonTrees.read(err.document().getBytes(StandardCharsets.UTF_8)),
                  FtmEntityRecord.class)
              .id());

      Vertex a = vertex(it, FtmGraphElements.KEY_PREFIX + A);
      assertEquals("Synthetic Person A", a.value(FtmGraphElements.LABEL_TEXT));
      assertEquals(
          JsonTrees.read(ftm("name", "Synthetic Person A").getBytes(StandardCharsets.UTF_8)),
          JsonTrees.read(
              ((String) a.value(FtmGraphElements.PROPERTIES_JSON))
                  .getBytes(StandardCharsets.UTF_8)));
      assertNull(props(a).get(FtmGraphElements.EXTENSIONS_JSON));
      Edge o = edge(it, FtmGraphElements.KEY_PREFIX + O);
      assertEquals(a.id(), o.outVertex().id());
      assertEquals(
          true, vertex(it, FtmGraphElements.KEY_PREFIX + B).value(FtmGraphElements.PLACEHOLDER));
      assertFalse(it.gremlin.isEmpty());
      assertTrue(it.gremlin.stream().allMatch(s -> AUTH.equals(s.authorization())));
      assertEquals(new TreeSet<>(List.of(GRAPH)), new TreeSet<>(it.created));
    }
  }
}
