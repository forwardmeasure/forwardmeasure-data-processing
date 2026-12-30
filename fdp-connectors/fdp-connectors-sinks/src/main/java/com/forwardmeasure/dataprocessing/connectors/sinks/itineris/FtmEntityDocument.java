package com.forwardmeasure.dataprocessing.connectors.sinks.itineris;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecord;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecordProfile;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * One FollowTheMoney entity record of the layout {@code ftm-entity-v1} (fdp-locations/platform/
 * layouts/ftm-entity-v1.json), as the sink engine hands it over: the record's lossless JSON ({@code
 * RowJson}).
 *
 * <p>The JSON-valued fields ({@code datasets}, {@code properties}, {@code extensions}, {@code
 * issues}, {@code source_data}) are kept as the exact bytes of the document, cut out by their
 * positions, never parsed and written again: what the graph stores is byte for byte what the
 * pipeline produced.
 *
 * @param id the entity id
 * @param schema the FollowTheMoney schema name
 * @param properties property name to values, in document order, duplicates kept
 * @param profileKind the catalogue kind ({@code profile.kind})
 * @param profileSubtype the catalogue subtype, or null
 * @param datasetsJson {@code datasets} as its exact JSON text
 * @param propertiesJson {@code properties} as its exact JSON text
 * @param extensionsJson {@code extensions} as its exact JSON text, or null when absent or JSON null
 * @param issuesJson {@code issues} as its exact JSON text, or null when absent or JSON null
 * @param sourceDataJson {@code source_data} as its exact JSON text
 */
record FtmEntityDocument(
    String id,
    String schema,
    Map<String, List<String>> properties,
    String profileKind,
    String profileSubtype,
    String datasetsJson,
    String propertiesJson,
    String extensionsJson,
    String issuesJson,
    String sourceDataJson) {

  /** The record is not an {@code ftm-entity-v1} entity; the message names the field. */
  static final class MalformedException extends Exception {
    private static final long serialVersionUID = 1L;

    MalformedException(String message) {
      super(message);
    }

    MalformedException(String message, Throwable cause) {
      super(message, cause);
    }
  }

  static final String ID = ContractJson.name(FtmEntityRecord::id);
  static final String SCHEMA = ContractJson.name(FtmEntityRecord::schema);
  static final String PROPERTIES = ContractJson.name(FtmEntityRecord::properties);
  static final String DATASETS = ContractJson.name(FtmEntityRecord::datasets);
  static final String PROFILE = ContractJson.name(FtmEntityRecord::profile);
  static final String EXTENSIONS = ContractJson.name(FtmEntityRecord::extensions);
  static final String ISSUES = ContractJson.name(FtmEntityRecord::issues);
  static final String SOURCE_DATA = ContractJson.name(FtmEntityRecord::sourceData);
  private static final String KIND = ContractJson.name(FtmEntityRecordProfile::kind);
  private static final String SUBTYPE = ContractJson.name(FtmEntityRecordProfile::subtype);

  /** The fields of the ftm-entity-v1 layout (fdp-locations/platform/layouts/ftm-entity-v1.json). */
  static final List<String> FIELDS =
      List.of(ID, SCHEMA, PROPERTIES, DATASETS, PROFILE, EXTENSIONS, ISSUES, SOURCE_DATA);

  /** The members of a profile; only these are stored. */
  private static final Set<String> PROFILE_FIELDS = Set.of(KIND, SUBTYPE);

  private static final JsonFactory FACTORY = JsonFactory.builder().build();

  /** Reads {@code document} (UTF-8 JSON). */
  static FtmEntityDocument read(byte[] document) throws MalformedException {
    Map<String, String> raw = new LinkedHashMap<>();
    try (JsonParser p = FACTORY.createParser(document)) {
      if (p.nextToken() != JsonToken.START_OBJECT) {
        throw new MalformedException("the record is not a JSON object");
      }
      for (JsonToken t = p.nextToken(); t != JsonToken.END_OBJECT; t = p.nextToken()) {
        if (t != JsonToken.FIELD_NAME) {
          throw new MalformedException("unexpected " + t + " in the record");
        }
        String name = p.currentName();
        JsonToken value = p.nextToken();
        long start = p.currentTokenLocation().getByteOffset();
        if (value == JsonToken.START_OBJECT || value == JsonToken.START_ARRAY) {
          p.skipChildren();
        } else {
          // A scalar's text is read lazily; finish it so the parser stands after it.
          p.finishToken();
        }
        long end = p.currentLocation().getByteOffset();
        if (start < 0 || end < start) {
          throw new IllegalStateException(
              "The JSON parser gave no byte positions for field '" + name + "'");
        }
        String text =
            new String(document, (int) start, (int) (end - start), StandardCharsets.UTF_8);
        if (!FIELDS.contains(name)) {
          // ftm-entity-v1 has no other field; storing the rest and dropping this would lose it.
          throw new MalformedException(
              "field '" + name + "' is not a field of ftm-entity-v1; its fields are " + FIELDS);
        }
        if (raw.put(name, text) != null) {
          throw new MalformedException("field '" + name + "' appears twice");
        }
      }
      if (p.nextToken() != null) {
        throw new MalformedException("text follows the record's JSON object");
      }
    } catch (IOException ex) {
      throw new MalformedException("the record is not valid JSON: " + ex.getMessage(), ex);
    }

    String id = text(raw, ID);
    String schema = text(raw, SCHEMA);
    String propertiesJson = required(raw, PROPERTIES);
    Map<String, List<String>> properties = textLists(propertiesJson, PROPERTIES);
    String datasetsJson = required(raw, DATASETS);
    textArray(tree(datasetsJson, DATASETS), DATASETS);
    String sourceDataJson = required(raw, SOURCE_DATA);
    textArray(tree(sourceDataJson, SOURCE_DATA), SOURCE_DATA);
    JsonNode profile = tree(required(raw, PROFILE), PROFILE);
    if (!profile.isObject()) {
      throw new MalformedException(PROFILE + " is not an object");
    }
    for (var it = profile.fieldNames(); it.hasNext(); ) {
      String key = it.next();
      if (!PROFILE_FIELDS.contains(key)) {
        // Only kind and subtype are stored; anything else would be lost.
        throw new MalformedException(
            PROFILE
                + "."
                + key
                + " is not a field of ftm-entity-v1's profile "
                + new TreeSet<>(PROFILE_FIELDS));
      }
    }
    JsonNode kind = profile.get(KIND);
    if (kind == null || !kind.isTextual() || kind.asText().isEmpty()) {
      throw new MalformedException(PROFILE + "." + KIND + " is not non-empty text");
    }
    JsonNode subtype = profile.get(SUBTYPE);
    if (subtype != null && !subtype.isNull() && !subtype.isTextual()) {
      throw new MalformedException(PROFILE + "." + SUBTYPE + " is neither text nor null");
    }
    String extensionsJson = optional(raw, EXTENSIONS);
    if (extensionsJson != null) {
      textLists(extensionsJson, EXTENSIONS);
    }
    String issuesJson = optional(raw, ISSUES);
    if (issuesJson != null && !tree(issuesJson, ISSUES).isArray()) {
      throw new MalformedException(ISSUES + " is not an array");
    }
    return new FtmEntityDocument(
        id,
        schema,
        properties,
        kind.asText(),
        subtype == null || subtype.isNull() ? null : subtype.asText(),
        datasetsJson,
        propertiesJson,
        extensionsJson,
        issuesJson,
        sourceDataJson);
  }

  /** The values of property {@code name}, empty when it has none. */
  List<String> values(String name) {
    return properties.getOrDefault(name, List.of());
  }

  private static String required(Map<String, String> raw, String field) throws MalformedException {
    String text = raw.get(field);
    if (text == null || text.equals("null")) {
      throw new MalformedException("required field '" + field + "' is absent or null");
    }
    return text;
  }

  private static String optional(Map<String, String> raw, String field) {
    String text = raw.get(field);
    return text == null || text.equals("null") ? null : text;
  }

  private static String text(Map<String, String> raw, String field) throws MalformedException {
    JsonNode node = tree(required(raw, field), field);
    if (!node.isTextual() || node.asText().isBlank()) {
      throw new MalformedException("field '" + field + "' is not non-blank text");
    }
    return node.asText();
  }

  private static JsonNode tree(String json, String field) throws MalformedException {
    try {
      return JsonTrees.read(json.getBytes(StandardCharsets.UTF_8));
    } catch (IllegalArgumentException ex) {
      throw new MalformedException("field '" + field + "' is not valid JSON", ex);
    }
  }

  private static List<String> textArray(JsonNode node, String field) throws MalformedException {
    if (!node.isArray()) {
      throw new MalformedException("field '" + field + "' is not an array");
    }
    List<String> out = new ArrayList<>(node.size());
    for (int i = 0; i < node.size(); i++) {
      if (!node.get(i).isTextual()) {
        throw new MalformedException(field + "[" + i + "] is not text");
      }
      out.add(node.get(i).asText());
    }
    return out;
  }

  private static Map<String, List<String>> textLists(String json, String field)
      throws MalformedException {
    JsonNode node = tree(json, field);
    if (!node.isObject()) {
      throw new MalformedException("field '" + field + "' is not an object");
    }
    Map<String, List<String>> out = new LinkedHashMap<>();
    for (var e : node.properties()) {
      out.put(e.getKey(), List.copyOf(textArray(e.getValue(), field + "." + e.getKey())));
    }
    return Collections.unmodifiableMap(out);
  }
}
