package com.forwardmeasure.dataprocessing.connectors.files.layout;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;

/**
 * The record part of a source layout: a JSON Schema 2020-12 object whose properties are the
 * record's fields, in declared order. A flat source (a delimited file) has scalar fields only:
 * {@code string}, {@code integer}, {@code number} and {@code boolean}, each nullable when its
 * {@code type} lists {@code "null"}.
 *
 * <p>Conversions lose nothing: integers are 64-bit and refused when out of range, numbers are
 * decimals, booleans are exactly {@code true} or {@code false}. Keywords this class does not apply
 * are refused when the layout is parsed, so no constraint in a layout is silently ignored; {@code
 * format}, {@code description}, {@code title}, {@code $comment} and {@code examples} are
 * annotations and are accepted.
 */
public final class RecordSchema implements Serializable {
  private static final long serialVersionUID = 1L;

  private static final Set<String> RECORD_KEYWORDS =
      Set.of(
          "$schema",
          "$id",
          "$comment",
          "type",
          "title",
          "description",
          "properties",
          "required",
          "additionalProperties");
  private static final Set<String> FIELD_KEYWORDS =
      Set.of(
          "type",
          "title",
          "description",
          "$comment",
          "examples",
          "format",
          "minLength",
          "maxLength",
          "pattern",
          "enum",
          "minimum",
          "maximum");

  /** The scalar kinds a flat record field can have. */
  public enum Kind {
    STRING,
    INTEGER,
    NUMBER,
    BOOLEAN
  }

  /** One field and its constraints. */
  public record Field(
      String name,
      Kind kind,
      boolean nullable,
      boolean required,
      Integer minLength,
      Integer maxLength,
      String pattern,
      List<String> enumValues,
      BigDecimal minimum,
      BigDecimal maximum)
      implements Serializable {

    FieldType beamType() {
      FieldType type =
          switch (kind) {
            case STRING -> FieldType.STRING;
            case INTEGER -> FieldType.INT64;
            case NUMBER -> FieldType.DECIMAL;
            case BOOLEAN -> FieldType.BOOLEAN;
          };
      return nullable || !required ? type.withNullable(true) : type;
    }
  }

  /** A value that does not meet its field's schema, with the reason code. */
  public static final class Refusal extends Exception {
    private static final long serialVersionUID = 1L;
    private final String reason;
    private final String field;

    Refusal(String reason, String field, String detail) {
      super(detail, null, false, false);
      this.reason = reason;
      this.field = field;
    }

    public String reason() {
      return reason;
    }

    public String field() {
      return field;
    }
  }

  private final List<Field> fields;
  private transient Map<String, Field> byName;
  private transient Map<String, Pattern> patterns;

  private RecordSchema(List<Field> fields) {
    this.fields = List.copyOf(fields);
  }

  /** Parses and checks the record's JSON Schema. */
  public static RecordSchema of(JsonNode schema) {
    if (!schema.isObject())
      throw new IllegalArgumentException("record must be a JSON Schema object");
    refuseUnknown(schema, RECORD_KEYWORDS, "record");
    if (!"object".equals(schema.path("type").asText(""))) {
      throw new IllegalArgumentException("record.type must be 'object'");
    }
    Set<String> required = new HashSet<>();
    schema.path("required").forEach(r -> required.add(r.asText()));
    JsonNode properties = schema.path("properties");
    if (!properties.isObject() || properties.isEmpty()) {
      throw new IllegalArgumentException("record.properties must list at least one field");
    }
    List<Field> fields = new ArrayList<>();
    for (Iterator<Map.Entry<String, JsonNode>> it = properties.fields(); it.hasNext(); ) {
      Map.Entry<String, JsonNode> entry = it.next();
      fields.add(field(entry.getKey(), entry.getValue(), required.contains(entry.getKey())));
    }
    for (String name : required) {
      if (!properties.has(name)) {
        throw new IllegalArgumentException(
            "record.required names '" + name + "', which is not a property");
      }
    }
    RecordSchema result = new RecordSchema(fields);
    result.patterns(); // compiles every pattern now, so a bad one is refused with the layout
    return result;
  }

  private static Field field(String name, JsonNode node, boolean required) {
    String path = "record.properties." + name;
    if (!node.isObject()) throw new IllegalArgumentException(path + " must be a schema object");
    refuseUnknown(node, FIELD_KEYWORDS, path);
    JsonNode type = node.get("type");
    if (type == null) throw new IllegalArgumentException(path + ".type is required");
    List<String> types = new ArrayList<>();
    if (type.isArray()) type.forEach(t -> types.add(t.asText()));
    else types.add(type.asText());
    boolean nullable = types.remove("null");
    if (types.size() != 1) {
      throw new IllegalArgumentException(
          path + ".type must be one scalar type, optionally with \"null\"");
    }
    Kind kind =
        switch (types.get(0)) {
          case "string" -> Kind.STRING;
          case "integer" -> Kind.INTEGER;
          case "number" -> Kind.NUMBER;
          case "boolean" -> Kind.BOOLEAN;
          default ->
              throw new IllegalArgumentException(
                  path
                      + ".type '"
                      + types.get(0)
                      + "' is not a flat field type"
                      + " (string, integer, number, boolean)");
        };
    List<String> enumValues = null;
    if (node.has("enum")) {
      enumValues = new ArrayList<>();
      for (JsonNode v : node.get("enum")) {
        if (!v.isNull()) enumValues.add(v.asText());
      }
    }
    if (kind != Kind.STRING
        && (node.has("minLength") || node.has("maxLength") || node.has("pattern"))) {
      throw new IllegalArgumentException(
          path + ": minLength, maxLength and pattern apply to strings only");
    }
    if ((kind == Kind.STRING || kind == Kind.BOOLEAN)
        && (node.has("minimum") || node.has("maximum"))) {
      throw new IllegalArgumentException(path + ": minimum and maximum apply to numbers only");
    }
    return new Field(
        name,
        kind,
        nullable,
        required,
        node.has("minLength") ? node.get("minLength").asInt() : null,
        node.has("maxLength") ? node.get("maxLength").asInt() : null,
        node.has("pattern") ? node.get("pattern").asText() : null,
        enumValues == null ? null : List.copyOf(enumValues),
        node.has("minimum") ? node.get("minimum").decimalValue() : null,
        node.has("maximum") ? node.get("maximum").decimalValue() : null);
  }

  private static void refuseUnknown(JsonNode node, Set<String> allowed, String path) {
    for (Iterator<String> it = node.fieldNames(); it.hasNext(); ) {
      String keyword = it.next();
      if (!allowed.contains(keyword)) {
        throw new IllegalArgumentException(
            path + ": keyword '" + keyword + "' is not supported in a source layout record");
      }
    }
  }

  public List<Field> fields() {
    return fields;
  }

  public boolean has(String name) {
    return byName().containsKey(name);
  }

  public Field field(String name) {
    return byName().get(name);
  }

  /** The Beam schema of the typed record: one field per property, in declared order. */
  public Schema beamSchema() {
    Schema.Builder builder = Schema.builder();
    for (Field f : fields) builder.addField(f.name(), f.beamType());
    return builder.build();
  }

  /**
   * Converts one raw value (null when absent or a null literal) to its field's type, or refuses it
   * with a reason code.
   */
  public Object convert(Field f, String raw) throws Refusal {
    if (raw == null) {
      if (f.required() && !f.nullable()) {
        throw new Refusal("missing_required", f.name(), "required field has no value");
      }
      return null;
    }
    if (f.enumValues() != null && !f.enumValues().contains(raw)) {
      throw new Refusal("not_in_enum", f.name(), "value is not one of " + f.enumValues());
    }
    return switch (f.kind()) {
      case STRING -> string(f, raw);
      case INTEGER -> {
        long value;
        try {
          value = Long.parseLong(raw);
        } catch (NumberFormatException ex) {
          throw new Refusal("invalid_integer", f.name(), "not a 64-bit integer");
        }
        range(f, BigDecimal.valueOf(value));
        yield value;
      }
      case NUMBER -> {
        BigDecimal value;
        try {
          value = new BigDecimal(raw);
        } catch (NumberFormatException ex) {
          throw new Refusal("invalid_number", f.name(), "not a decimal number");
        }
        range(f, value);
        yield value;
      }
      case BOOLEAN -> {
        if (raw.equals("true")) yield Boolean.TRUE;
        if (raw.equals("false")) yield Boolean.FALSE;
        throw new Refusal("invalid_boolean", f.name(), "not 'true' or 'false'");
      }
    };
  }

  private String string(Field f, String raw) throws Refusal {
    int length = raw.codePointCount(0, raw.length());
    if (f.minLength() != null && length < f.minLength()) {
      throw new Refusal("too_short", f.name(), "shorter than " + f.minLength() + " characters");
    }
    if (f.maxLength() != null && length > f.maxLength()) {
      throw new Refusal("too_long", f.name(), "longer than " + f.maxLength() + " characters");
    }
    if (f.pattern() != null && !patterns().get(f.name()).matcher(raw).find()) {
      throw new Refusal("pattern_mismatch", f.name(), "does not match " + f.pattern());
    }
    return raw;
  }

  private static void range(Field f, BigDecimal value) throws Refusal {
    if (f.minimum() != null && value.compareTo(f.minimum()) < 0) {
      throw new Refusal("below_minimum", f.name(), "below " + f.minimum());
    }
    if (f.maximum() != null && value.compareTo(f.maximum()) > 0) {
      throw new Refusal("above_maximum", f.name(), "above " + f.maximum());
    }
  }

  private Map<String, Field> byName() {
    if (byName == null) {
      Map<String, Field> map = new LinkedHashMap<>();
      for (Field f : fields) map.put(f.name(), f);
      byName = map;
    }
    return byName;
  }

  private Map<String, Pattern> patterns() {
    if (patterns == null) {
      Map<String, Pattern> map = new LinkedHashMap<>();
      for (Field f : fields) {
        if (f.pattern() != null) {
          try {
            map.put(f.name(), Pattern.compile(f.pattern()));
          } catch (RuntimeException ex) {
            throw new IllegalArgumentException(
                "record.properties." + f.name() + ".pattern is not a valid regular expression", ex);
          }
        }
      }
      patterns = map;
    }
    return patterns;
  }
}
