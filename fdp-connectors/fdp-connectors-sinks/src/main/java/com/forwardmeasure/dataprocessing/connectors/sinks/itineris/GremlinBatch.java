package com.forwardmeasure.dataprocessing.connectors.sinks.itineris;

import static com.forwardmeasure.dataprocessing.connectors.sinks.itineris.FtmGraphElements.ELEMENT_KEY;
import static com.forwardmeasure.dataprocessing.connectors.sinks.itineris.FtmGraphElements.FTM_ID;
import static com.forwardmeasure.dataprocessing.connectors.sinks.itineris.FtmGraphElements.PLACEHOLDER;
import static com.forwardmeasure.dataprocessing.connectors.sinks.itineris.FtmGraphElements.VERTEX_LABEL;

import com.forwardmeasure.dataprocessing.connectors.sinks.itineris.FtmGraphElements.EdgeWrite;
import com.forwardmeasure.dataprocessing.connectors.sinks.itineris.FtmGraphElements.EdgesWrite;
import com.forwardmeasure.dataprocessing.connectors.sinks.itineris.FtmGraphElements.Element;
import com.forwardmeasure.dataprocessing.connectors.sinks.itineris.FtmGraphElements.VertexWrite;
import com.forwardmeasure.dataprocessing.connectors.sinks.itineris.Graphson.Token;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * One batch as one Gremlin query: one request, one Itineris transaction, committed whole or not at
 * all. Every value is a binding; the query text is a fixed template, generated variable names and
 * the sink's own property names.
 *
 * <pre>
 * g.inject(0)
 *  // each vertex entity: create it, or replace what it says (optional properties it lacks now go)
 *  .sideEffect(__.mergeV(vm0).option(Merge.onCreate, vc0).option(Merge.onMatch, vu0)
 *                .properties('entity_subtype').drop())
 *  // each edge end no vertex of the batch is: a placeholder if absent, left as it is if present
 *  .sideEffect(__.mergeV(pm0).option(Merge.onCreate, pc0).option(Merge.onMatch, keep))
 *  // each edge entity: remove its stored edges this write no longer has ...
 *  .sideEffect(__.E().has('ftm_id', xf0).has('element_key', without(xk0)).drop())
 *  // ... and, per edge, a stored edge of its key with another label or other ends
 *  .sideEffect(__.E().has('element_key', ek0).not(__.hasLabel(el0)
 *                .where(__.outV().has('element_key', es0)).where(__.inV().has('element_key', et0)))
 *                .drop())
 *  // then merge the edge between the vertices of its two element keys
 *  .sideEffect(__.mergeE(em0).option(Merge.onCreate, ec0).option(Merge.onMatch, eu0)
 *                .option(Merge.outV, eo0).option(Merge.inV, ei0))
 *  .count()
 * </pre>
 *
 * <p>Each merge runs in its own {@code sideEffect}, so the query always ends with exactly one
 * traverser: the answer is {@code [1]}, and a merge that matched several stored elements cannot
 * multiply the work of the merges after it. Edge ends are resolved inside the transaction ({@code
 * Merge.outV}/{@code Merge.inV} search by element key, which the vertex index answers), after the
 * placeholders, so a link is never lost to a vertex that is not written yet; and a later write of
 * that entity fills the placeholder in (its {@code onMatch} sets {@code placeholder=false}).
 */
final class GremlinBatch {

  /**
   * The query and its bindings as Java values.
   *
   * @param gremlin the gremlin-lang text
   * @param bindings variable name to value (text, boolean, list, map, {@link Token})
   */
  record Query(String gremlin, Map<String, Object> bindings) {}

  /** The binding of the empty {@code onMatch} of a placeholder: a vertex present stays as it is. */
  static final String KEEP = "keep";

  // The bindings of the n-th element of each kind are named by a prefix and n, e.g. vc0: the same
  // name in the query's text and among its bindings, made by binding(prefix, n) for both.
  static final String VERTEX_MATCH = "vm";
  static final String VERTEX_CREATE = "vc";
  static final String VERTEX_UPDATE = "vu";
  static final String PLACEHOLDER_MATCH = "pm";
  static final String PLACEHOLDER_CREATE = "pc";
  static final String EDGES_ENTITY = "xf";
  static final String EDGES_KEPT = "xk";
  static final String EDGE_KEY = "ek";
  static final String EDGE_LABEL = "el";
  static final String EDGE_SOURCE = "es";
  static final String EDGE_TARGET = "et";
  static final String EDGE_MATCH = "em";
  static final String EDGE_CREATE = "ec";
  static final String EDGE_UPDATE = "eu";
  static final String EDGE_OUT = "eo";
  static final String EDGE_IN = "ei";

  /** The name of the {@code index}-th binding of the {@code prefix} kind. */
  static String binding(String prefix, int index) {
    return prefix + index;
  }

  private GremlinBatch() {}

  /** The query writing {@code elements}, in order; never empty. */
  static Query of(List<Element> elements) {
    if (elements.isEmpty()) {
      throw new IllegalArgumentException("A Gremlin batch needs at least one element");
    }
    StringBuilder q = new StringBuilder("g.inject(0)");
    Map<String, Object> b = new LinkedHashMap<>();

    Set<String> vertexKeys = new LinkedHashSet<>();
    int v = 0;
    for (Element e : elements) {
      if (e instanceof VertexWrite vertex) {
        vertexKeys.add(vertex.key());
        Map<Object, Object> match = new LinkedHashMap<>();
        match.put(ELEMENT_KEY, vertex.key());
        Map<Object, Object> create = new LinkedHashMap<>();
        create.put(Token.LABEL, VERTEX_LABEL);
        create.putAll(vertex.properties());
        Map<Object, Object> update = new LinkedHashMap<>(vertex.properties());
        update.remove(ELEMENT_KEY);
        String vm = binding(VERTEX_MATCH, v);
        String vc = binding(VERTEX_CREATE, v);
        String vu = binding(VERTEX_UPDATE, v);
        b.put(vm, match);
        b.put(vc, create);
        b.put(vu, update);
        q.append(".sideEffect(__.mergeV(")
            .append(vm)
            .append(").option(Merge.onCreate, ")
            .append(vc)
            .append(").option(Merge.onMatch, ")
            .append(vu)
            .append(')');
        dropAbsent(q, vertex.absent());
        q.append(')');
        v++;
      }
    }

    Set<String> placeholders = new LinkedHashSet<>();
    for (Element e : elements) {
      if (e instanceof EdgesWrite edges) {
        for (EdgeWrite edge : edges.edges()) {
          for (String end : List.of(edge.sourceKey(), edge.targetKey())) {
            if (!vertexKeys.contains(end)) {
              placeholders.add(end);
            }
          }
        }
      }
    }
    if (!placeholders.isEmpty()) {
      b.put(KEEP, Map.of());
    }
    int p = 0;
    for (String end : placeholders) {
      Map<Object, Object> match = new LinkedHashMap<>();
      match.put(ELEMENT_KEY, end);
      Map<Object, Object> create = new LinkedHashMap<>();
      create.put(Token.LABEL, VERTEX_LABEL);
      create.put(ELEMENT_KEY, end);
      create.put(FTM_ID, end.substring(FtmGraphElements.KEY_PREFIX.length()));
      create.put(PLACEHOLDER, true);
      String pm = binding(PLACEHOLDER_MATCH, p);
      String pc = binding(PLACEHOLDER_CREATE, p);
      b.put(pm, match);
      b.put(pc, create);
      q.append(".sideEffect(__.mergeV(")
          .append(pm)
          .append(").option(Merge.onCreate, ")
          .append(pc)
          .append(").option(Merge.onMatch, ")
          .append(KEEP)
          .append("))");
      p++;
    }

    int x = 0;
    int i = 0;
    for (Element e : elements) {
      if (!(e instanceof EdgesWrite entity)) {
        continue;
      }
      String xf = binding(EDGES_ENTITY, x);
      String xk = binding(EDGES_KEPT, x);
      b.put(xf, entity.ftmId());
      b.put(xk, entity.edges().stream().map(EdgeWrite::key).toList());
      q.append(".sideEffect(__.E().has('")
          .append(FTM_ID)
          .append("', ")
          .append(xf)
          .append(").has('")
          .append(ELEMENT_KEY)
          .append("', without(")
          .append(xk)
          .append(")).drop())");
      x++;
      for (EdgeWrite edge : entity.edges()) {
        String ek = binding(EDGE_KEY, i);
        String el = binding(EDGE_LABEL, i);
        String es = binding(EDGE_SOURCE, i);
        String et = binding(EDGE_TARGET, i);
        b.put(ek, edge.key());
        b.put(el, edge.label());
        b.put(es, edge.sourceKey());
        b.put(et, edge.targetKey());
        q.append(".sideEffect(__.E().has('")
            .append(ELEMENT_KEY)
            .append("', ")
            .append(ek)
            .append(").not(__.hasLabel(")
            .append(el)
            .append(").where(__.outV().has('")
            .append(ELEMENT_KEY)
            .append("', ")
            .append(es)
            .append(")).where(__.inV().has('")
            .append(ELEMENT_KEY)
            .append("', ")
            .append(et)
            .append("))).drop())");

        Map<Object, Object> match = new LinkedHashMap<>();
        match.put(Token.LABEL, edge.label());
        match.put(Token.OUT, Token.OUT_V);
        match.put(Token.IN, Token.IN_V);
        match.put(ELEMENT_KEY, edge.key());
        Map<Object, Object> create = new LinkedHashMap<>();
        create.put(ELEMENT_KEY, edge.key());
        create.putAll(entity.properties());
        Map<Object, Object> update = new LinkedHashMap<>(entity.properties());
        String em = binding(EDGE_MATCH, i);
        String ec = binding(EDGE_CREATE, i);
        String eu = binding(EDGE_UPDATE, i);
        String eo = binding(EDGE_OUT, i);
        String ei = binding(EDGE_IN, i);
        b.put(em, match);
        b.put(ec, create);
        b.put(eu, update);
        b.put(eo, Map.of(ELEMENT_KEY, edge.sourceKey()));
        b.put(ei, Map.of(ELEMENT_KEY, edge.targetKey()));
        q.append(".sideEffect(__.mergeE(")
            .append(em)
            .append(").option(Merge.onCreate, ")
            .append(ec)
            .append(").option(Merge.onMatch, ")
            .append(eu)
            .append(").option(Merge.outV, ")
            .append(eo)
            .append(").option(Merge.inV, ")
            .append(ei)
            .append(')');
        dropAbsent(q, entity.absent());
        q.append(')');
        i++;
      }
    }
    q.append(".count()");
    return new Query(q.toString(), b);
  }

  /** Removes, from the element just merged, the optional properties its entity lacks now. */
  private static void dropAbsent(StringBuilder q, List<String> absent) {
    if (absent.isEmpty()) {
      return;
    }
    q.append(".properties(");
    for (int k = 0; k < absent.size(); k++) {
      // The sink's own property names, never data.
      q.append(k == 0 ? "" : ", ").append('\'').append(absent.get(k)).append('\'');
    }
    q.append(").drop()");
  }
}
