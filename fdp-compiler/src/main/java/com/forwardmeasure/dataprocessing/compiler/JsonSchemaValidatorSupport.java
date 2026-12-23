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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Validates JSON payloads against either:
 *
 * <ul>
 *   <li>Standard JSON Schema (Draft 2020-12 / Draft 7 via {@code
 *       com.networknt:json-schema-validator}), or
 *   <li>OpenSearch index mapping documents ({@code {"mappings": {"dynamic": "strict", "properties":
 *       ...}}}) catching undeclared fields (with proper {@code strict} inheritance for BOTH arrays
 *       and single nested objects) AND primitive type mismatches before hitting {@code _bulk}.
 * </ul>
 *
 * <p>Compiled schemas are cached by raw JSON content so per-row validation avoids repeated parsing
 * and compilation. Call {@link #compileOrThrow(String)} at build/plan time so broken contracts fail
 * fast instead of routing an entire import to DLQ.
 */
public final class JsonSchemaValidatorSupport {

  private static final ObjectMapper MAPPER = com.forwardmeasure.platform.api.JsonTrees.mapper();
  private static final ConcurrentMap<String, CompiledValidator> CACHE = new ConcurrentHashMap<>();

  private JsonSchemaValidatorSupport() {}

  public sealed interface CompiledValidator permits JsonSchemaCompiled, OpenSearchMappingCompiled {
    List<String> validate(String payloadJson);
  }

  private record JsonSchemaCompiled(Schema schema) implements CompiledValidator {
    @Override
    public List<String> validate(String payloadJson) {
      JsonNode docNode;
      try {
        docNode = MAPPER.readTree(payloadJson);
      } catch (Exception ex) {
        return List.of("INVALID_JSON: " + ex.getMessage());
      }
      List<Error> errors = schema.validate(docNode);
      if (errors.isEmpty()) {
        return List.of();
      }
      List<String> out = new ArrayList<>(errors.size());
      for (Error err : errors) {
        out.add(err.getInstanceLocation() + ": " + err.getMessage());
      }
      return out;
    }
  }

  private record OpenSearchMappingCompiled(JsonNode mappings) implements CompiledValidator {
    @Override
    public List<String> validate(String payloadJson) {
      JsonNode docNode;
      try {
        docNode = MAPPER.readTree(payloadJson);
      } catch (Exception ex) {
        return List.of("INVALID_JSON: " + ex.getMessage());
      }
      boolean rootStrict = "strict".equalsIgnoreCase(mappings.path("dynamic").asText(""));
      return validateAgainstOpenSearchMapping(mappings, rootStrict, docNode, "$");
    }
  }

  /**
   * Parses and compiles a JSON Schema or OpenSearch mapping once, throwing immediately on error.
   */
  public static CompiledValidator compileOrThrow(String schemaJson) {
    return CACHE.computeIfAbsent(
        schemaJson,
        raw -> {
          try {
            JsonNode schemaNode = MAPPER.readTree(raw);
            if (schemaNode == null || !schemaNode.isObject()) {
              throw new IllegalArgumentException("Schema document must be a JSON object");
            }
            if (schemaNode.has("mappings") && schemaNode.get("mappings").isObject()) {
              return new OpenSearchMappingCompiled(schemaNode.get("mappings"));
            }
            SpecificationVersion version =
                SpecificationVersion.fromSchemaNode(schemaNode)
                    .orElse(SpecificationVersion.DRAFT_2020_12);
            SchemaRegistry registry = SchemaRegistry.withDefaultDialect(version);
            Schema schema = registry.getSchema(raw, InputFormat.JSON);
            return new JsonSchemaCompiled(schema);
          } catch (IllegalArgumentException ex) {
            throw ex;
          } catch (Exception ex) {
            throw new IllegalArgumentException("Invalid schema contract: " + ex.getMessage(), ex);
          }
        });
  }

  /** Returns a list of human-readable violation strings; empty when valid. */
  public static List<String> validate(String schemaJson, String payloadJson) {
    return compileOrThrow(schemaJson).validate(payloadJson);
  }

  private static List<String> validateAgainstOpenSearchMapping(
      JsonNode mapping, boolean inheritedStrict, JsonNode doc, String path) {
    if (!doc.isObject()) {
      return List.of(path + ": expected JSON object");
    }
    List<String> errors = new ArrayList<>();
    boolean strict =
        mapping.has("dynamic")
            ? "strict".equalsIgnoreCase(mapping.path("dynamic").asText(""))
            : inheritedStrict;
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
                    propDef, strict, val.get(i), childPath + "[" + i + "]"));
          }
        } else if (val.isObject()) {
          errors.addAll(validateAgainstOpenSearchMapping(propDef, strict, val, childPath));
        } else {
          errors.add(childPath + ": expected nested object or array of objects");
        }
      } else {
        validatePrimitiveType(fieldType, val, childPath, errors);
      }
    }
    return errors;
  }

  private static void validatePrimitiveType(
      String fieldType, JsonNode val, String path, List<String> errors) {
    if (fieldType.isEmpty() || val.isArray()) {
      // OpenSearch permits multi-valued arrays for scalar fields; validate elements individually
      if (val.isArray()) {
        for (int i = 0; i < val.size(); i++) {
          JsonNode el = val.get(i);
          if (el != null && !el.isNull()) {
            validatePrimitiveType(fieldType, el, path + "[" + i + "]", errors);
          }
        }
      }
      return;
    }
    switch (fieldType.toLowerCase()) {
      case "integer", "long", "short", "byte" -> {
        if (!val.isIntegralNumber()) {
          errors.add(path + ": expected integer for OpenSearch type '" + fieldType + "'");
        }
      }
      case "float", "double", "half_float", "scaled_float" -> {
        if (!val.isNumber()) {
          errors.add(path + ": expected number for OpenSearch type '" + fieldType + "'");
        }
      }
      case "boolean" -> {
        if (!val.isBoolean()) {
          errors.add(path + ": expected boolean for OpenSearch type 'boolean'");
        }
      }
      case "keyword", "text", "date" -> {
        if (!val.isTextual() && !("date".equalsIgnoreCase(fieldType) && val.isNumber())) {
          errors.add(path + ": expected string for OpenSearch type '" + fieldType + "'");
        }
      }
      default -> {
        // Other OpenSearch specialized types (geo_point, ip, etc.) left to OpenSearch
      }
    }
  }
}
