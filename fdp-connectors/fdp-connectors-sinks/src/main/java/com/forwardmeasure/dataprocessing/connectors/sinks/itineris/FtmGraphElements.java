package com.forwardmeasure.dataprocessing.connectors.sinks.itineris;

import com.forwardmeasure.core.followthemoney.FtmModel;
import com.forwardmeasure.core.followthemoney.FtmSchema;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkRecord;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * How one FollowTheMoney entity becomes graph elements, as FollowTheMoney's own graph export draws
 * it: an entity whose schema (or its nearest ancestor that has one) defines an {@code edge} is one
 * edge per distinct (source, target) pair of its edge properties, labelled with its schema; every
 * other entity is one vertex labelled {@value #VERTEX_LABEL}.
 *
 * <table>
 *   <caption>Properties stored</caption>
 *   <tr><th>Property</th><th>Vertex</th><th>Edge</th><th>Value</th></tr>
 *   <tr><td>{@code element_key}</td><td>yes</td><td>yes</td><td>{@code ftm:<id>}; an edge of an
 *       entity with several pairs {@code ftm:<id>:<n>}, n counting the pairs in order</td></tr>
 *   <tr><td>{@code ftm_id}</td><td>yes</td><td>yes</td><td>the entity id</td></tr>
 *   <tr><td>{@code schema}</td><td>yes</td><td>yes</td><td>the FtM schema</td></tr>
 *   <tr><td>{@code entity_kind}</td><td>yes</td><td>yes</td><td>{@code profile.kind}</td></tr>
 *   <tr><td>{@code entity_subtype}</td><td>when set</td><td>when set</td><td>{@code
 *       profile.subtype}</td></tr>
 *   <tr><td>{@code label_text}</td><td>when named</td><td>when named</td><td>the first {@code name}
 *       value</td></tr>
 *   <tr><td>{@code datasets}</td><td>yes</td><td>yes</td><td>exact JSON text</td></tr>
 *   <tr><td>{@code properties_json}</td><td>yes</td><td>yes</td><td>exact JSON text</td></tr>
 *   <tr><td>{@code extensions_json}</td><td>when present</td><td>when present</td><td>exact JSON
 *       text</td></tr>
 *   <tr><td>{@code issues_json}</td><td>when present</td><td>when present</td><td>exact JSON
 *       text</td></tr>
 *   <tr><td>{@code source_data_json}</td><td>yes</td><td>yes</td><td>exact JSON text</td></tr>
 *   <tr><td>{@code placeholder}</td><td>{@code false}</td><td>no</td><td>true only on a vertex an
 *       edge needed before its entity was written</td></tr>
 * </table>
 *
 * <p>A property shown "when ..." that a later write of the same entity lacks is removed, so a
 * stored element always says exactly what the last write of its entity said.
 */
final class FtmGraphElements {

  static final String VERTEX_LABEL = "ftm_entity";
  static final String KEY_PREFIX = "ftm:";

  static final String ELEMENT_KEY = "element_key";
  static final String FTM_ID = "ftm_id";
  static final String SCHEMA = "schema";
  static final String ENTITY_KIND = "entity_kind";
  static final String ENTITY_SUBTYPE = "entity_subtype";
  static final String LABEL_TEXT = "label_text";
  static final String DATASETS = "datasets";
  static final String PROPERTIES_JSON = "properties_json";
  static final String EXTENSIONS_JSON = "extensions_json";
  static final String ISSUES_JSON = "issues_json";
  static final String SOURCE_DATA_JSON = "source_data_json";
  static final String PLACEHOLDER = "placeholder";

  /** Every text property the sink writes, for the graph's schema. */
  static final List<String> TEXT_PROPERTIES =
      List.of(
          ELEMENT_KEY,
          FTM_ID,
          SCHEMA,
          ENTITY_KIND,
          ENTITY_SUBTYPE,
          LABEL_TEXT,
          DATASETS,
          PROPERTIES_JSON,
          EXTENSIONS_JSON,
          ISSUES_JSON,
          SOURCE_DATA_JSON);

  /** Reason codes of a record this mapping refuses; each reaches the step's error output. */
  static final String MALFORMED = "ftm_entity_malformed";

  static final String ID_MISMATCH = "ftm_id_mismatch";
  static final String UNKNOWN_SCHEMA = "ftm_unknown_schema";
  static final String ABSTRACT_SCHEMA = "ftm_abstract_schema";
  static final String EDGE_END_MISSING = "ftm_edge_end_missing";

  /** A record this mapping cannot write, with its reason code and the reason in words. */
  static final class RefusedException extends Exception {
    private static final long serialVersionUID = 1L;
    private final String reason;

    RefusedException(String reason, String detail) {
      super(detail);
      this.reason = reason;
    }

    String reason() {
      return reason;
    }
  }

  /** The graph elements of one entity. */
  sealed interface Element permits VertexWrite, EdgesWrite {}

  /**
   * An entity drawn as a vertex.
   *
   * @param key its element key
   * @param properties every property it has now, element key and {@code placeholder=false}
   *     included, in a fixed order
   * @param absent the optional properties it does not have now, removed from a stored vertex
   */
  record VertexWrite(String key, Map<String, Object> properties, List<String> absent)
      implements Element {}

  /**
   * An entity drawn as edges.
   *
   * @param ftmId the entity id
   * @param edges one per distinct (source, target) pair, in order
   * @param properties the entity's properties every one of its edges carries (no element key)
   * @param absent the optional properties it does not have now, removed from stored edges
   */
  record EdgesWrite(
      String ftmId, List<EdgeWrite> edges, Map<String, Object> properties, List<String> absent)
      implements Element {}

  /**
   * One edge.
   *
   * @param key its element key
   * @param label the entity's schema
   * @param sourceKey the element key of the vertex it goes out of
   * @param targetKey the element key of the vertex it goes into
   */
  record EdgeWrite(String key, String label, String sourceKey, String targetKey) {}

  private final FtmModel model;

  FtmGraphElements(FtmModel model) {
    this.model = Objects.requireNonNull(model, "model");
  }

  /** The element key of the entity {@code ftmId}. */
  static String key(String ftmId) {
    return KEY_PREFIX + ftmId;
  }

  /** Maps one record, or refuses it with a reason. */
  Element map(SinkRecord record) throws RefusedException {
    FtmEntityDocument doc;
    try {
      doc = FtmEntityDocument.read(record.document());
    } catch (FtmEntityDocument.MalformedException ex) {
      throw new RefusedException(
          MALFORMED, "Not an ftm-entity-v1 FollowTheMoney entity: " + ex.getMessage());
    }
    if (!doc.id().equals(record.id())) {
      throw new RefusedException(
          ID_MISMATCH,
          "The record's id '"
              + record.id()
              + "' is not its entity's id '"
              + doc.id()
              + "'; an itineris sink's sink.id must be the entity's 'id' field");
    }
    FtmSchema schema =
        model
            .schema(doc.schema())
            .orElseThrow(
                () ->
                    new RefusedException(
                        UNKNOWN_SCHEMA,
                        "'"
                            + doc.schema()
                            + "' is not a schema of FollowTheMoney "
                            + model.version()));
    if (schema.isAbstract()) {
      throw new RefusedException(
          ABSTRACT_SCHEMA,
          "'"
              + doc.schema()
              + "' is an abstract FollowTheMoney "
              + model.version()
              + " schema, which no entity may have");
    }
    Map<String, Object> props = new LinkedHashMap<>();
    List<String> absent = new ArrayList<>();
    props.put(FTM_ID, doc.id());
    props.put(SCHEMA, doc.schema());
    props.put(ENTITY_KIND, doc.profileKind());
    optional(props, absent, ENTITY_SUBTYPE, doc.profileSubtype());
    List<String> names = doc.values("name");
    optional(props, absent, LABEL_TEXT, names.isEmpty() ? null : names.get(0));
    props.put(DATASETS, doc.datasetsJson());
    props.put(PROPERTIES_JSON, doc.propertiesJson());
    optional(props, absent, EXTENSIONS_JSON, doc.extensionsJson());
    optional(props, absent, ISSUES_JSON, doc.issuesJson());
    props.put(SOURCE_DATA_JSON, doc.sourceDataJson());

    Optional<FtmSchema.Edge> edge = edgeOf(doc.schema());
    if (edge.isEmpty()) {
      Map<String, Object> vertex = new LinkedHashMap<>();
      vertex.put(ELEMENT_KEY, key(doc.id()));
      vertex.putAll(props);
      vertex.put(PLACEHOLDER, false);
      return new VertexWrite(key(doc.id()), vertex, List.copyOf(absent));
    }
    String sourceProperty = edge.get().source();
    String targetProperty = edge.get().target();
    List<String> sources = doc.values(sourceProperty);
    List<String> targets = doc.values(targetProperty);
    if (sources.isEmpty() || targets.isEmpty()) {
      throw new RefusedException(
          EDGE_END_MISSING,
          "A "
              + doc.schema()
              + " is drawn as an edge from its '"
              + sourceProperty
              + "' to its '"
              + targetProperty
              + "', and this one has "
              + sources.size()
              + " '"
              + sourceProperty
              + "' and "
              + targets.size()
              + " '"
              + targetProperty
              + "' value(s)");
    }
    for (String end : concat(sources, targets)) {
      if (end.isBlank()) {
        throw new RefusedException(
            EDGE_END_MISSING,
            "A "
                + doc.schema()
                + " edge end ('"
                + sourceProperty
                + "' or '"
                + targetProperty
                + "') is blank text, which names no entity");
      }
    }
    Set<List<String>> pairs = new LinkedHashSet<>();
    for (String s : sources) {
      for (String t : targets) {
        pairs.add(List.of(s, t));
      }
    }
    List<EdgeWrite> edges = new ArrayList<>(pairs.size());
    int n = 0;
    for (List<String> pair : pairs) {
      String edgeKey = pairs.size() == 1 ? key(doc.id()) : key(doc.id()) + ":" + n;
      edges.add(new EdgeWrite(edgeKey, doc.schema(), key(pair.get(0)), key(pair.get(1))));
      n++;
    }
    return new EdgesWrite(doc.id(), List.copyOf(edges), props, List.copyOf(absent));
  }

  /** The edge of {@code schema} or of its nearest ancestor that defines one. */
  Optional<FtmSchema.Edge> edgeOf(String schema) {
    for (String name : model.ancestors(schema)) {
      FtmSchema s = model.schema(name).orElseThrow();
      if (s.edge() != null) {
        return Optional.of(s.edge());
      }
    }
    return Optional.empty();
  }

  private static void optional(
      Map<String, Object> props, List<String> absent, String name, String value) {
    if (value == null) {
      absent.add(name);
    } else {
      props.put(name, value);
    }
  }

  private static List<String> concat(List<String> a, List<String> b) {
    List<String> all = new ArrayList<>(a);
    all.addAll(b);
    return all;
  }
}
