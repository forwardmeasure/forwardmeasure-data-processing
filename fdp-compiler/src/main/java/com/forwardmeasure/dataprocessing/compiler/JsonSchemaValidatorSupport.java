package com.forwardmeasure.dataprocessing.compiler;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.Error;
import com.networknt.schema.InputFormat;
import com.networknt.schema.Schema;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

/**
 * Validates JSON payloads against either:
 *
 * <ul>
 *   <li>Standard JSON Schema (Draft 2020-12 / Draft 7 via {@code com.networknt:json-schema-validator}), or
 *   <li>OpenSearch index mapping documents ({@code {"mappings": {"dynamic": "strict", "properties": ...}}})
 *       so mapping violations are caught before hitting {@code _bulk}.
 * </ul>
 */
public final class JsonSchemaValidatorSupport {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private JsonSchemaValidatorSupport() {}

  /** Returns a list of human-readable violation strings; empty when valid. */
  public static List<String> validate(String schemaJson, String payloadJson) {
    try {
      JsonNode schemaNode = MAPPER.readTree(schemaJson);
      JsonNode docNode = MAPPER.readTree(payloadJson);
      if (schemaNode.has("mappings") && schemaNode.get("mappings").isObject()) {
        return validateAgainstOpenSearchMapping(schemaNode.get("mappings"), docNode, "$");
      }
      SpecificationVersion version =
          SpecificationVersion.fromSchemaNode(schemaNode)
              .orElse(SpecificationVersion.DRAFT_2020_12);
      SchemaRegistry registry = SchemaRegistry.withDefaultDialect(version);
      Schema schema = registry.getSchema(schemaJson, InputFormat.JSON);
      List<Error> errors = schema.validate(docNode);
      if (errors.isEmpty()) {
        return List.of();
      }
      List<String> out = new ArrayList<>(errors.size());
      for (Error err : errors) {
        out.add(err.getInstanceLocation() + ": " + err.getMessage());
      }
      return out;
    } catch (Exception ex) {
      return List.of("SCHEMA_VALIDATION_ERROR: " + ex.getMessage());
    }
  }

  private static List<String> validateAgainstOpenSearchMapping(
      JsonNode mapping, JsonNode doc, String path) {
    if (!doc.isObject()) {
      return List.of(path + ": expected JSON object");
    }
    List<String> errors = new ArrayList<>();
    boolean strict = "strict".equalsIgnoreCase(mapping.path("dynamic").asText(""));
    JsonNode props = mapping.path("properties");
    Iterator<String> names = doc.fieldNames();
    while (names.hasNext()) {
      String field = names.next();
      String childPath = path + "." + field;
      if (!props.has(field)) {
        if (strict) {
          errors.add(childPath + ": undeclared field rejected by dynamic=strict mapping");
        }
        continue;
      }
      JsonNode propDef = props.get(field);
      JsonNode val = doc.get(field);
      if (val == null || val.isNull()) {
        continue;
      }
      String fieldType = propDef.path("type").asText("");
      if (("nested".equalsIgnoreCase(fieldType) || "object".equalsIgnoreCase(fieldType))
          && propDef.has("properties")) {
        if (val.isArray()) {
          for (int i = 0; i < val.size(); i++) {
            errors.addAll(
                validateAgainstOpenSearchMapping(
                    propDef.has("dynamic")
                        ? propDef
                        : MAPPER.createObjectNode()
                            .put("dynamic", strict ? "strict" : "true")
                            .set("properties", propDef.get("properties")),
                    val.get(i),
                    childPath + "[" + i + "]"));
          }
        } else if (val.isObject()) {
          errors.addAll(validateAgainstOpenSearchMapping(propDef, val, childPath));
        } else {
          errors.add(childPath + ": expected nested object or array of objects");
        }
      }
    }
    return errors;
  }
}
