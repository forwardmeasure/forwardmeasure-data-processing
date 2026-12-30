package com.forwardmeasure.dataprocessing.connectors.sinks.itineris;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.dataprocessing.connectors.sinks.itineris.Graphson.Token;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.tinkerpop.gremlin.process.traversal.Merge;
import org.apache.tinkerpop.gremlin.structure.Direction;
import org.apache.tinkerpop.gremlin.structure.T;
import org.junit.jupiter.api.Test;

/**
 * The sink's own GraphSON 3 encoding is, value by value, what TinkerPop's GraphSON 3 mapper (the
 * one Itineris reads bindings with) writes for the same Java value, and reads back as it.
 */
class GraphsonTest {

  /** The TinkerPop value the sink means by each of its values. */
  static Object tinkerpop(Object sinkValue) {
    if (sinkValue instanceof Token t) {
      return switch (t) {
        case LABEL -> T.label;
        case OUT -> Direction.OUT;
        case IN -> Direction.IN;
        case OUT_V -> Merge.outV;
        case IN_V -> Merge.inV;
      };
    }
    if (sinkValue instanceof List<?> list) {
      List<Object> out = new ArrayList<>();
      list.forEach(v -> out.add(tinkerpop(v)));
      return out;
    }
    if (sinkValue instanceof Map<?, ?> map) {
      Map<Object, Object> out = new LinkedHashMap<>();
      map.forEach((k, v) -> out.put(tinkerpop(k), tinkerpop(v)));
      return out;
    }
    return sinkValue;
  }

  static void same(Object sinkValue) throws Exception {
    Object expected = tinkerpop(sinkValue);
    JsonNode ours = Graphson.binding(sinkValue);
    // Compared as sent: the request body's text, read back (a tree built in code and one read from
    // text may hold the same number in different node classes).
    JsonNode sent = FakeItineris.JSON.readTree(FakeItineris.JSON.writeValueAsBytes(ours));
    JsonNode theirs = FakeItineris.JSON.readTree(FakeItineris.GRAPHSON.writeValueAsBytes(expected));
    assertEquals(theirs, sent, () -> "GraphSON of " + sinkValue);
    Object read =
        FakeItineris.GRAPHSON.readValue(FakeItineris.JSON.writeValueAsBytes(ours), Object.class);
    assertEquals(expected, read, () -> "TinkerPop's reading of " + ours);
  }

  @Test
  void everyValueTheSinkBindsIsTinkerPopsGraphson3() throws Exception {
    same("");
    same("text with \"quotes\", a \\ backslash, \u00e9, \u4e2d and an emoji \ud83d\ude00");
    same("{\"name\":[\"Synthetic Person\"]}");
    same(true);
    same(false);
    same(0L);
    same(Long.MAX_VALUE);
    same(Long.MIN_VALUE);
    same(42);
    for (Token t : Token.values()) {
      same(t);
    }
    same(List.of());
    same(List.of("ftm:a", "ftm:b"));
    same(Map.of());
    Map<Object, Object> create = new LinkedHashMap<>();
    create.put(Token.LABEL, "ftm_entity");
    create.put("element_key", "ftm:abc");
    create.put("placeholder", true);
    same(create);
    Map<Object, Object> edge = new LinkedHashMap<>();
    edge.put(Token.LABEL, "Ownership");
    edge.put(Token.OUT, Token.OUT_V);
    edge.put(Token.IN, Token.IN_V);
    edge.put("element_key", "ftm:abc");
    same(edge);
    same(List.of(Map.of("k", List.of(1L, true))));
  }

  @Test
  void anyOtherValueIsRefusedNotWrittenAsSomethingElse() {
    assertThrows(IllegalArgumentException.class, () -> Graphson.binding(null));
    assertThrows(IllegalArgumentException.class, () -> Graphson.binding(1.5d));
    assertThrows(IllegalArgumentException.class, () -> Graphson.binding(new Object()));
    assertThrows(IllegalArgumentException.class, () -> Graphson.binding(List.of(1.5f)));
  }

  @Test
  void aCountIsReadFromEitherWholeNumberType() throws Exception {
    assertEquals(
        1L,
        Graphson.wholeNumber(
            FakeItineris.JSON.readTree(FakeItineris.GRAPHSON.writeValueAsBytes(1L))));
    assertEquals(
        7L,
        Graphson.wholeNumber(
            FakeItineris.JSON.readTree(FakeItineris.GRAPHSON.writeValueAsBytes(7))));
    assertNull(Graphson.wholeNumber(FakeItineris.JSON.readTree("1")));
    assertNull(
        Graphson.wholeNumber(
            FakeItineris.JSON.readTree("{\"@type\":\"g:Double\",\"@value\":1.0}")));
    assertNull(Graphson.wholeNumber(null));
  }
}
