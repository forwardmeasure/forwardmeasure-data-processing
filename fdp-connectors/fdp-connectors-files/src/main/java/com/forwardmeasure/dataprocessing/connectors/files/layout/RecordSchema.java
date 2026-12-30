package com.forwardmeasure.dataprocessing.connectors.files.layout;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.dataprocessing.api.LayoutModels;
import com.forwardmeasure.dataprocessing.api.layouts.LayoutSchema;
import com.forwardmeasure.dataprocessing.api.layouts.LayoutXml;
import java.io.Serializable;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashSet;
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

  private static final String TYPE = ContractJson.name(LayoutSchema::type);
  private static final String ENUM = ContractJson.name(LayoutSchema::_enum);
  private static final String ITEMS = ContractJson.name(LayoutSchema::items);
  private static final String PROPERTIES = ContractJson.name(LayoutSchema::properties);
  private static final String ADDITIONAL = ContractJson.name(LayoutSchema::additionalProperties);
  private static final String REQUIRED = ContractJson.name(LayoutSchema::required);
  private static final String PATTERN = ContractJson.name(LayoutSchema::pattern);
  private static final String MIN_LENGTH = ContractJson.name(LayoutSchema::minLength);
  private static final String MAX_LENGTH = ContractJson.name(LayoutSchema::maxLength);
  private static final String MINIMUM = ContractJson.name(LayoutSchema::minimum);
  private static final String MAXIMUM = ContractJson.name(LayoutSchema::maximum);
  private static final String XML = ContractJson.name(LayoutSchema::xml);
  private static final String CONTENT_MEDIA_TYPE =
      ContractJson.name(LayoutSchema::contentMediaType);
  private static final String TITLE = ContractJson.name(LayoutSchema::title);
  private static final String DESCRIPTION = ContractJson.name(LayoutSchema::description);
  private static final String COMMENT = ContractJson.name(LayoutSchema::$comment);

  private static final Set<String> RECORD_KEYWORDS =
      Set.of(
          ContractJson.name(LayoutSchema::$schema),
          ContractJson.name(LayoutSchema::$id),
          COMMENT,
          TYPE,
          TITLE,
          DESCRIPTION,
          PROPERTIES,
          REQUIRED,
          ADDITIONAL);
  private static final Set<String> FIELD_KEYWORDS =
      Set.of(
          TYPE,
          TITLE,
          DESCRIPTION,
          COMMENT,
          ContractJson.name(LayoutSchema::examples),
          ContractJson.name(LayoutSchema::format),
          MIN_LENGTH,
          MAX_LENGTH,
          PATTERN,
          ENUM,
          MINIMUM,
          MAXIMUM,
          ITEMS,
          PROPERTIES,
          REQUIRED,
          ADDITIONAL,
          XML,
          CONTENT_MEDIA_TYPE);
  private static final List<String> STRUCTURAL = List.of(ITEMS, PROPERTIES, REQUIRED, ADDITIONAL);
  private static final List<String> SCALAR_ONLY =
      List.of(MIN_LENGTH, MAX_LENGTH, PATTERN, ENUM, MINIMUM, MAXIMUM);
  private static final List<String> OBJECT_ONLY = List.of(PROPERTIES, REQUIRED, ADDITIONAL);

  /** The one content media type a string field may declare: JSON text. */
  public static final String JSON_MEDIA_TYPE = "application/json";

  private static final Set<String> XML_KEYWORDS =
      Set.of(
          ContractJson.name(LayoutXml::name),
          ContractJson.name(LayoutXml::attribute),
          ContractJson.name(LayoutXml::wrapped));

  /**
   * The kinds a record field can have. A flat record (a delimited file) has the scalar kinds only;
   * a nested record (an XML file) may also have arrays, objects with properties (rows), and objects
   * of string values (maps).
   */
  public enum Kind {
    STRING,
    INTEGER,
    NUMBER,
    BOOLEAN,
    ARRAY,
    OBJECT,
    STRING_MAP;

    boolean scalar() {
      return this == STRING || this == INTEGER || this == NUMBER || this == BOOLEAN;
    }
  }

  /**
   * Where a field of a nested record is in an XML element, as OpenAPI's {@code xml} object says it:
   * the element or attribute {@code name} (default: the property's name), whether it is an {@code
   * attribute}, and, for an array, whether its items are {@code wrapped} in one element of the
   * property's name.
   */
  public record Xml(String name, boolean attribute, boolean wrapped) implements Serializable {}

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
      BigDecimal maximum,
      Field items,
      List<Field> properties,
      Xml xml,
      String contentMediaType)
      implements Serializable {

    /**
     * Whether this string field holds JSON text ({@code contentMediaType: application/json}). In an
     * XML record such a field, or list item, is the JSON object of its element's child elements;
     * Beam SQL passes lists of strings to functions, which it cannot do with lists of maps or rows.
     */
    public boolean json() {
      return JSON_MEDIA_TYPE.equals(contentMediaType);
    }

    FieldType beamType() {
      FieldType type =
          switch (kind) {
            case STRING -> FieldType.STRING;
            case INTEGER -> FieldType.INT64;
            case NUMBER -> FieldType.DECIMAL;
            case BOOLEAN -> FieldType.BOOLEAN;
            case ARRAY -> FieldType.array(items.beamType());
            case OBJECT -> FieldType.row(rowSchema(properties));
            case STRING_MAP -> FieldType.map(FieldType.STRING, FieldType.STRING);
          };
      return nullable || !required ? type.withNullable(true) : type;
    }

    /** The element or attribute name of this field in XML. */
    public String xmlName() {
      return xml != null && xml.name() != null ? xml.name() : name;
    }

    public boolean xmlAttribute() {
      return xml != null && xml.attribute();
    }

    public boolean xmlWrapped() {
      return xml != null && xml.wrapped();
    }
  }

  static Schema rowSchema(List<Field> properties) {
    Schema.Builder builder = Schema.builder();
    for (Field f : properties) builder.addField(f.name(), f.beamType());
    return builder.build();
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
    return of(LayoutModels.schema(schema, "record"));
  }

  /** Checks the record's JSON Schema. */
  public static RecordSchema of(LayoutSchema schema) {
    refuseUnknown(LayoutModels.given(schema), RECORD_KEYWORDS, "record");
    if (!isType(schema.type(), LayoutModels.OBJECT)) {
      throw new IllegalArgumentException("record." + TYPE + " must be 'object'");
    }
    Set<String> required = new HashSet<>(LayoutModels.listed(schema.required()));
    if (LayoutModels.mapped(schema.properties()).isEmpty()) {
      throw new IllegalArgumentException("record.properties must list at least one field");
    }
    List<Field> fields = new ArrayList<>();
    for (Map.Entry<String, LayoutSchema> entry :
        LayoutModels.mapped(schema.properties()).entrySet()) {
      fields.add(
          field(
              entry.getKey(),
              entry.getValue(),
              required.contains(entry.getKey()),
              "record." + PROPERTIES + "." + entry.getKey()));
    }
    for (String name : required) {
      if (!LayoutModels.mapped(schema.properties()).containsKey(name)) {
        throw new IllegalArgumentException(
            "record." + REQUIRED + " names '" + name + "', which is not a property");
      }
    }
    RecordSchema result = new RecordSchema(fields);
    result.patterns(); // compiles every pattern now, so a bad one is refused with the layout
    return result;
  }

  /** Whether a schema's {@code type} is the one type named (no list, no "null"). */
  private static boolean isType(JsonNode type, String name) {
    return type != null && type.isTextual() && type.asText().equals(name);
  }

  private static Field field(String name, LayoutSchema node, boolean required, String path) {
    Set<String> given = LayoutModels.given(node);
    refuseUnknown(given, FIELD_KEYWORDS, path);
    JsonNode type = node.type();
    if (type == null) throw new IllegalArgumentException(path + "." + TYPE + " is required");
    List<String> types = new ArrayList<>();
    if (type.isArray()) type.forEach(t -> types.add(t.asText()));
    else types.add(type.asText());
    boolean nullable = types.remove(LayoutModels.NULL);
    if (types.size() != 1) {
      throw new IllegalArgumentException(
          path + "." + TYPE + " must be one type, optionally with \"null\"");
    }
    Xml xml = xml(node.xml(), path);
    Kind kind =
        switch (types.get(0)) {
          case LayoutModels.STRING -> Kind.STRING;
          case LayoutModels.INTEGER -> Kind.INTEGER;
          case LayoutModels.NUMBER -> Kind.NUMBER;
          case LayoutModels.BOOLEAN -> Kind.BOOLEAN;
          case LayoutModels.ARRAY -> Kind.ARRAY;
          case LayoutModels.OBJECT -> given.contains(PROPERTIES) ? Kind.OBJECT : Kind.STRING_MAP;
          default ->
              throw new IllegalArgumentException(
                  path
                      + "."
                      + TYPE
                      + " '"
                      + types.get(0)
                      + "' is not a record field type"
                      + " (string, integer, number, boolean, array, object)");
        };
    if (!kind.scalar()) return nested(name, node, given, required, path, kind, nullable, xml);
    for (String structural : STRUCTURAL) {
      if (given.contains(structural)) {
        throw new IllegalArgumentException(
            path + ": '" + structural + "' applies to arrays and objects only");
      }
    }
    if (xml != null && xml.wrapped()) {
      throw new IllegalArgumentException(path + ".xml.wrapped applies to arrays only");
    }
    String contentMediaType = node.contentMediaType();
    if (contentMediaType != null) {
      if (kind != Kind.STRING || !JSON_MEDIA_TYPE.equals(contentMediaType)) {
        throw new IllegalArgumentException(
            path + ".contentMediaType: only a string may declare one, and only " + JSON_MEDIA_TYPE);
      }
      for (String k : List.of(ENUM, PATTERN, MIN_LENGTH, MAX_LENGTH)) {
        if (given.contains(k)) {
          throw new IllegalArgumentException(
              path + ": '" + k + "' does not apply to JSON text; describe it where it is read");
        }
      }
    }
    List<String> enumValues = null;
    if (given.contains(ENUM)) {
      enumValues = new ArrayList<>();
      for (JsonNode v : LayoutModels.listed(node._enum())) {
        if (!v.isNull()) enumValues.add(v.asText());
      }
    }
    if (kind != Kind.STRING
        && (node.minLength() != null || node.maxLength() != null || node.pattern() != null)) {
      throw new IllegalArgumentException(
          path + ": minLength, maxLength and pattern apply to strings only");
    }
    if ((kind == Kind.STRING || kind == Kind.BOOLEAN)
        && (node.minimum() != null || node.maximum() != null)) {
      throw new IllegalArgumentException(path + ": minimum and maximum apply to numbers only");
    }
    return new Field(
        name,
        kind,
        nullable,
        required,
        node.minLength(),
        node.maxLength(),
        node.pattern(),
        enumValues == null ? null : List.copyOf(enumValues),
        node.minimum(),
        node.maximum(),
        null,
        List.of(),
        xml,
        contentMediaType);
  }

  /** An array, an object with properties, or an object of string values. */
  private static Field nested(
      String name,
      LayoutSchema node,
      Set<String> given,
      boolean required,
      String path,
      Kind kind,
      boolean nullable,
      Xml xml) {
    for (String scalarOnly : SCALAR_ONLY) {
      if (given.contains(scalarOnly)) {
        throw new IllegalArgumentException(
            path + ": '" + scalarOnly + "' applies to scalar fields only");
      }
    }
    if (xml != null && xml.attribute()) {
      throw new IllegalArgumentException(path + ".xml.attribute applies to scalar fields only");
    }
    Field items = null;
    List<Field> properties = List.of();
    switch (kind) {
      case ARRAY -> {
        if (xml != null && xml.name() != null && !xml.wrapped()) {
          throw new IllegalArgumentException(
              path + ".xml.name on an array that is not wrapped: name its items in items.xml");
        }
        for (String k : OBJECT_ONLY) {
          if (given.contains(k))
            throw new IllegalArgumentException(path + ": '" + k + "' is for objects");
        }
        if (node.items() == null)
          throw new IllegalArgumentException(path + "." + ITEMS + " is required");
        items = field(name, node.items(), true, path + "." + ITEMS);
        if (items.kind() == Kind.ARRAY) {
          throw new IllegalArgumentException(path + ".items: an array of arrays is not supported");
        }
        if (items.xmlAttribute()) {
          throw new IllegalArgumentException(path + ".items cannot be an attribute");
        }
      }
      case OBJECT -> {
        if (node.items() != null)
          throw new IllegalArgumentException(path + ": 'items' is for arrays");
        JsonNode additional = node.additionalProperties();
        if (additional == null || !additional.isBoolean() || additional.booleanValue()) {
          throw new IllegalArgumentException(
              path
                  + ": an object with properties must say additionalProperties: false; elements"
                  + " it does not name follow the layout's unknown_fields");
        }
        if (node.properties().isEmpty()) {
          throw new IllegalArgumentException(
              path + "." + PROPERTIES + " must list at least one field");
        }
        Set<String> requiredNames = new HashSet<>(LayoutModels.listed(node.required()));
        List<Field> list = new ArrayList<>();
        for (Map.Entry<String, LayoutSchema> e :
            LayoutModels.mapped(node.properties()).entrySet()) {
          list.add(
              field(
                  e.getKey(),
                  e.getValue(),
                  requiredNames.contains(e.getKey()),
                  path + "." + PROPERTIES + "." + e.getKey()));
        }
        for (String r : requiredNames) {
          if (!LayoutModels.mapped(node.properties()).containsKey(r)) {
            throw new IllegalArgumentException(
                path + "." + REQUIRED + " names '" + r + "', which is not a property");
          }
        }
        properties = List.copyOf(list);
      }
      case STRING_MAP -> {
        JsonNode additional = node.additionalProperties();
        boolean stringValues = false;
        if (additional != null && additional.isObject()) {
          LayoutSchema values = LayoutModels.schema(additional, path + "." + ADDITIONAL);
          stringValues =
              LayoutModels.given(values).equals(Set.of(TYPE))
                  && isType(values.type(), LayoutModels.STRING);
        }
        if (!stringValues
            || !LayoutModels.listed(node.required()).isEmpty()
            || node.items() != null) {
          throw new IllegalArgumentException(
              path
                  + ": an object without properties must be"
                  + " {type: object, additionalProperties: {type: string}}");
        }
      }
      default -> throw new IllegalStateException(kind.name());
    }
    return new Field(
        name,
        kind,
        nullable,
        required,
        null,
        null,
        null,
        null,
        null,
        null,
        items,
        properties,
        xml,
        null);
  }

  private static Xml xml(LayoutXml node, String path) {
    if (node == null) return null;
    refuseUnknown(LayoutModels.given(node), XML_KEYWORDS, path + "." + XML);
    String name = node.name();
    if (name != null && name.isBlank())
      throw new IllegalArgumentException(path + ".xml.name must not be blank");
    return new Xml(
        name, Boolean.TRUE.equals(node.attribute()), Boolean.TRUE.equals(node.wrapped()));
  }

  /** True when every field is a scalar without XML placement: what a delimited file can carry. */
  public boolean flat() {
    for (Field f : fields) if (!f.kind().scalar() || f.xml() != null) return false;
    return true;
  }

  private static void refuseUnknown(Set<String> given, Set<String> allowed, String path) {
    for (String keyword : given) {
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
    return rowSchema(fields);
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
      case ARRAY, OBJECT, STRING_MAP ->
          throw new IllegalStateException(
              "field '" + f.name() + "' is " + f.kind() + "; only scalar values are converted");
    };
  }

  private String string(Field f, String raw) throws Refusal {
    if (f.json()) {
      try {
        JsonTrees.read(raw.getBytes(java.nio.charset.StandardCharsets.UTF_8));
      } catch (IllegalArgumentException ex) {
        throw new Refusal("invalid_json", f.name(), "not JSON text");
      }
      return raw;
    }
    int length = raw.codePointCount(0, raw.length());
    if (f.minLength() != null && length < f.minLength()) {
      throw new Refusal("too_short", f.name(), "shorter than " + f.minLength() + " characters");
    }
    if (f.maxLength() != null && length > f.maxLength()) {
      throw new Refusal("too_long", f.name(), "longer than " + f.maxLength() + " characters");
    }
    if (f.pattern() != null && !patterns().get(f.pattern()).matcher(raw).find()) {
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
      addPatterns(fields, "record.properties.", map);
      patterns = map;
    }
    return patterns;
  }

  private static void addPatterns(List<Field> fields, String path, Map<String, Pattern> map) {
    for (Field f : fields) {
      if (f.pattern() != null && !map.containsKey(f.pattern())) {
        try {
          map.put(f.pattern(), Pattern.compile(f.pattern()));
        } catch (RuntimeException ex) {
          throw new IllegalArgumentException(
              path + f.name() + ".pattern is not a valid regular expression", ex);
        }
      }
      if (f.items() != null) addPatterns(List.of(f.items()), path + f.name() + ".items.", map);
      addPatterns(f.properties(), path + f.name() + ".properties.", map);
    }
  }
}
