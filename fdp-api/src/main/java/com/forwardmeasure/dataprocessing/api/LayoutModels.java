package com.forwardmeasure.dataprocessing.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.dataprocessing.api.layouts.LayoutSchema;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Reading the layouts FDP takes ({@code fdp-layouts.yaml}) into their models. A member the model
 * does not name is refused when read, so a keyword FDP does not check is never silently ignored.
 */
public final class LayoutModels {
  private LayoutModels() {}

  /** The type names of JSON Schema a layout uses. */
  public static final String STRING = "string";

  public static final String INTEGER = "integer";
  public static final String NUMBER = "number";
  public static final String BOOLEAN = "boolean";
  public static final String ARRAY = "array";
  public static final String OBJECT = "object";
  public static final String NULL = "null";

  /** Reads {@code json} as a {@code type}; a member it does not name is refused, with the path. */
  public static <T> T read(JsonNode json, Class<T> type, String path) {
    try {
      return ContractJson.read(json, type);
    } catch (IllegalArgumentException notTheModel) {
      throw new IllegalArgumentException(
          path + ": " + notTheModel.getMessage() + " (a keyword FDP does not check is refused)",
          notTheModel);
    }
  }

  /** Reads a schema of a layout. */
  public static LayoutSchema schema(JsonNode json, String path) {
    return read(json, LayoutSchema.class, path);
  }

  /**
   * The members {@code model} sets, by their names in the layout. A member left out is null in the
   * model, so an empty list given ({@code oneOf: []}) is still a member given.
   */
  public static Set<String> given(Object model) {
    Set<String> keys = new LinkedHashSet<>();
    ContractJson.write(model).properties().forEach(m -> keys.add(m.getKey()));
    return keys;
  }

  /** {@code list}, or an empty list when the member was left out. */
  public static <T> List<T> listed(List<T> list) {
    return list == null ? List.of() : list;
  }

  /** {@code map}, or an empty map when the member was left out. */
  public static <V> Map<String, V> mapped(Map<String, V> map) {
    return map == null ? Map.of() : map;
  }
}
