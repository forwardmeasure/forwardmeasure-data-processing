package com.forwardmeasure.dataprocessing.connectors.sinks.itineris;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import java.util.Map;

/**
 * Typed GraphSON 3, the Itineris Gremlin API's only format (gremlin.openapi.yaml, {@code
 * GraphsonValue}), for exactly the values this sink binds: text, booleans, whole numbers, lists,
 * maps, and the TinkerPop tokens of a merge ({@code T.label}, {@code Direction.OUT/IN}, {@code
 * Merge.outV/inV}).
 *
 * <p>Why not TinkerPop's own {@code GraphSONMapper}, as Nexograph uses: it is in {@code
 * gremlin-core}, whose Gremlin grammar needs ANTLR 4.9.1, and the sink runs on Spark 4 workers
 * whose SQL parser needs ANTLR 4.13 on the same class path (Itineris isolates its own copy of the
 * grammar for the same reason). The tests prove this encoding equal, value by value, to what
 * TinkerPop's GraphSON 3 mapper writes and reads ({@code GraphsonTest}).
 */
final class Graphson {

  private static final JsonNodeFactory NODES = JsonNodeFactory.instance;

  private Graphson() {}

  /** A TinkerPop token as GraphSON 3 types it. */
  enum Token {
    /** {@code T.label}. */
    LABEL("g:T", "label"),
    /** {@code Direction.OUT}. */
    OUT("g:Direction", "OUT"),
    /** {@code Direction.IN}. */
    IN("g:Direction", "IN"),
    /** {@code Merge.outV}. */
    OUT_V("g:Merge", "outV"),
    /** {@code Merge.inV}. */
    IN_V("g:Merge", "inV");

    final String type;
    final String value;

    Token(String type, String value) {
      this.type = type;
      this.value = value;
    }
  }

  /**
   * {@code value} as a typed GraphSON 3 binding.
   *
   * @throws IllegalArgumentException for a value of any other type: nothing is written as something
   *     else
   */
  static JsonNode binding(Object value) {
    if (value instanceof String s) {
      return NODES.textNode(s);
    }
    if (value instanceof Boolean b) {
      return NODES.booleanNode(b);
    }
    if (value instanceof Long l) {
      return typed("g:Int64", NODES.numberNode(l));
    }
    if (value instanceof Integer i) {
      return typed("g:Int32", NODES.numberNode(i));
    }
    if (value instanceof Token t) {
      return typed(t.type, NODES.textNode(t.value));
    }
    if (value instanceof List<?> list) {
      ArrayNode items = NODES.arrayNode(list.size());
      for (Object item : list) {
        items.add(binding(item));
      }
      return typed("g:List", items);
    }
    if (value instanceof Map<?, ?> map) {
      ArrayNode entries = NODES.arrayNode(map.size() * 2);
      for (Map.Entry<?, ?> e : map.entrySet()) {
        entries.add(binding(e.getKey()));
        entries.add(binding(e.getValue()));
      }
      return typed("g:Map", entries);
    }
    throw new IllegalArgumentException(
        "No GraphSON 3 binding for a "
            + (value == null ? "null" : value.getClass().getName())
            + "; the sink binds only text, booleans, whole numbers, lists, maps and merge tokens");
  }

  /** A whole number result ({@code g:Int64} or {@code g:Int32}), or null when it is not one. */
  static Long wholeNumber(JsonNode result) {
    if (result == null || !result.isObject()) {
      return null;
    }
    String type = result.path("@type").asText("");
    JsonNode value = result.get("@value");
    if ((type.equals("g:Int64") || type.equals("g:Int32"))
        && value != null
        && value.isIntegralNumber()) {
      return value.longValue();
    }
    return null;
  }

  private static ObjectNode typed(String type, JsonNode value) {
    ObjectNode node = NODES.objectNode();
    node.put("@type", type);
    node.set("@value", value);
    return node;
  }
}
