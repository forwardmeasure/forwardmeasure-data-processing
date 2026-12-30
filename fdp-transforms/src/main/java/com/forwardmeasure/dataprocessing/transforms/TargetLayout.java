package com.forwardmeasure.dataprocessing.transforms;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.dataprocessing.api.LayoutModels;
import com.forwardmeasure.dataprocessing.api.layouts.LayoutSchema;
import java.io.Serializable;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.values.Row;

/**
 * A target layout (design 3.2): a JSON Schema 2020-12 document describing an output record, and the
 * Beam schema FDP builds from it.
 *
 * <p>The checked subset:
 *
 * <ul>
 *   <li>an object with {@code properties} is a nested row; {@code required} names the properties
 *       that must be present, {@code minProperties} how many must have a value; {@code
 *       additionalProperties} may only be {@code false};
 *   <li>an object with only {@code additionalProperties: <schema>} is a map from strings to that
 *       schema; an object with only {@code additionalProperties: true} is a free-form object, which
 *       FDP holds as a map from strings to text or null (a source row's cells are text): any other
 *       value is refused;
 *   <li>an array has {@code items}, and may have {@code minItems} and {@code maxItems};
 *   <li>{@code string}, {@code integer} (64-bit), {@code number} (decimal) and {@code boolean},
 *       with {@code minLength}, {@code maxLength}, {@code pattern}, {@code enum}, {@code minimum}
 *       and {@code maximum};
 *   <li>a type that lists {@code "null"} is nullable; a schema with no {@code type} whose {@code
 *       enum} holds only strings is a string;
 *   <li>{@code const}, and {@code oneOf}: alternatives that each constrain the value further (with
 *       {@code properties}, {@code required}, {@code const}, {@code enum}, {@code pattern}, {@code
 *       minLength}, {@code maxLength}, {@code minimum} and {@code maximum}, no type of their own);
 *       exactly one must hold.
 * </ul>
 *
 * Any other keyword is refused when the layout is read, so no constraint is silently ignored.
 * {@code title}, {@code description}, {@code $comment}, {@code examples} and {@code format} are
 * annotations.
 *
 * <p>{@link #conform} turns values (strings, numbers, booleans, lists, maps, rows) into a typed
 * row, or refuses them with a reason code and the path of the value. Nothing is coerced: a number
 * is not made into a string, and a string is not parsed into a number.
 */
public final class TargetLayout implements Serializable {
  private static final long serialVersionUID = 1L;

  private static final String TYPE = ContractJson.name(LayoutSchema::type);
  private static final String ENUM = ContractJson.name(LayoutSchema::_enum);
  private static final String CONST = ContractJson.name(LayoutSchema::_const);
  private static final String ITEMS = ContractJson.name(LayoutSchema::items);
  private static final String PROPERTIES = ContractJson.name(LayoutSchema::properties);
  private static final String ADDITIONAL = ContractJson.name(LayoutSchema::additionalProperties);
  private static final String REQUIRED = ContractJson.name(LayoutSchema::required);
  private static final String MIN_PROPERTIES = ContractJson.name(LayoutSchema::minProperties);
  private static final String ONE_OF = ContractJson.name(LayoutSchema::oneOf);
  private static final String PATTERN = ContractJson.name(LayoutSchema::pattern);
  private static final String MIN_LENGTH = ContractJson.name(LayoutSchema::minLength);
  private static final String MAX_LENGTH = ContractJson.name(LayoutSchema::maxLength);
  private static final String MINIMUM = ContractJson.name(LayoutSchema::minimum);
  private static final String MAXIMUM = ContractJson.name(LayoutSchema::maximum);
  private static final String MIN_ITEMS = ContractJson.name(LayoutSchema::minItems);
  private static final String MAX_ITEMS = ContractJson.name(LayoutSchema::maxItems);

  private static final Set<String> ANNOTATIONS =
      Set.of(
          ContractJson.name(LayoutSchema::title),
          ContractJson.name(LayoutSchema::description),
          ContractJson.name(LayoutSchema::$comment),
          ContractJson.name(LayoutSchema::examples),
          ContractJson.name(LayoutSchema::format));
  private static final Set<String> ROOT_ONLY =
      Set.of(ContractJson.name(LayoutSchema::$schema), ContractJson.name(LayoutSchema::$id));
  private static final Set<String> KEYWORDS =
      Set.of(
          TYPE,
          PROPERTIES,
          REQUIRED,
          ADDITIONAL,
          ITEMS,
          MIN_ITEMS,
          MAX_ITEMS,
          MIN_LENGTH,
          MAX_LENGTH,
          PATTERN,
          ENUM,
          MINIMUM,
          MAXIMUM,
          MIN_PROPERTIES,
          CONST,
          ONE_OF);
  private static final Set<String> CONSTRAINT_KEYWORDS =
      Set.of(PROPERTIES, REQUIRED, CONST, ENUM, PATTERN, MIN_LENGTH, MAX_LENGTH, MINIMUM, MAXIMUM);

  /** A value that does not fit the layout. */
  public static final class Refusal extends Exception {
    private static final long serialVersionUID = 1L;
    private final String reason;
    private final String path;

    Refusal(String reason, String path, String detail) {
      super(detail, null, false, false);
      this.reason = reason;
      this.path = path;
    }

    /** The reason code, such as {@code wrong_type} or {@code missing_required}. */
    public String reason() {
      return reason;
    }

    /** Where the value is, such as {@code properties.birthDate[1]}. */
    public String path() {
      return path;
    }
  }

  private enum Kind {
    STRING,
    INTEGER,
    NUMBER,
    BOOLEAN,
    ARRAY,
    MAP,
    OBJECT
  }

  /** One schema node. */
  private static final class Node implements Serializable {
    private static final long serialVersionUID = 1L;

    Kind kind;
    boolean nullable;
    // scalars
    Integer minLength;
    Integer maxLength;
    String pattern;
    transient Pattern compiled;
    List<String> enumValues;
    BigDecimal minimum;
    BigDecimal maximum;
    // arrays
    Node items;
    Integer minItems;
    Integer maxItems;
    // maps
    Node values;
    // objects
    LinkedHashMap<String, Node> properties;
    Set<String> required;
    Integer minProperties;
    transient Schema beamSchema;
    // every kind
    String constValue;
    List<Constraint> oneOf;

    Pattern pattern() {
      if (compiled == null && pattern != null) compiled = Pattern.compile(pattern);
      return compiled;
    }

    Schema rowSchema() {
      if (beamSchema == null) {
        Schema.Builder b = Schema.builder();
        properties.forEach(
            (name, node) -> b.addField(name, node.beamType(!required.contains(name))));
        beamSchema = b.build();
      }
      return beamSchema;
    }

    Schema.FieldType beamType(boolean optional) {
      Schema.FieldType t =
          switch (kind) {
            case STRING -> Schema.FieldType.STRING;
            case INTEGER -> Schema.FieldType.INT64;
            case NUMBER -> Schema.FieldType.DECIMAL;
            case BOOLEAN -> Schema.FieldType.BOOLEAN;
            case ARRAY -> Schema.FieldType.array(items.beamType(false));
            case MAP -> Schema.FieldType.map(Schema.FieldType.STRING, values.beamType(false));
            case OBJECT -> Schema.FieldType.row(rowSchema());
          };
      return t.withNullable(nullable || optional);
    }
  }

  private final Node root;

  private TargetLayout(Node root) {
    this.root = root;
  }

  /** Reads and checks a target layout. */
  public static TargetLayout of(JsonNode schema) {
    if (schema == null || !schema.isObject()) {
      throw new IllegalArgumentException("A target layout must be a JSON Schema object");
    }
    Node root = node(LayoutModels.schema(schema, "layout"), "layout", true);
    if (root.kind != Kind.OBJECT) {
      throw new IllegalArgumentException(
          "A target layout's root must be an object with properties");
    }
    if (root.nullable) {
      throw new IllegalArgumentException("A target layout's root cannot be null");
    }
    return new TargetLayout(root);
  }

  /** The Beam schema of the layout's records. */
  public Schema beamSchema() {
    return root.rowSchema();
  }

  /** The layout's top-level property names, in order. */
  public List<String> propertyNames() {
    return List.copyOf(root.properties.keySet());
  }

  /** The top-level properties a record must have. */
  public Set<String> requiredProperties() {
    return Collections.unmodifiableSet(root.required);
  }

  /** Builds a record from top-level values by name; a name the layout lacks is refused. */
  public Row conform(Map<String, ?> values) throws Refusal {
    return conformObject(root, values, "");
  }

  private static Node node(LayoutSchema s, String path, boolean isRoot) {
    Set<String> given = LayoutModels.given(s);
    for (String key : given) {
      if (!KEYWORDS.contains(key)
          && !ANNOTATIONS.contains(key)
          && !(isRoot && ROOT_ONLY.contains(key))) {
        throw new IllegalArgumentException(
            path + ": keyword '" + key + "' is not supported in a target layout");
      }
    }
    JsonNode type = s.type();
    List<String> types = new ArrayList<>();
    if (type == null) {
      boolean textEnum = !LayoutModels.listed(s._enum()).isEmpty();
      for (JsonNode v : LayoutModels.listed(s._enum())) textEnum &= v.isTextual();
      if (!textEnum) {
        throw new IllegalArgumentException(
            path + "." + TYPE + " is required (only an enum of strings may leave it out)");
      }
      types.add(LayoutModels.STRING);
    } else if (type.isArray()) type.forEach(t -> types.add(t.asText()));
    else types.add(type.asText());
    Node n = new Node();
    n.nullable = types.remove(LayoutModels.NULL);
    if (types.size() != 1) {
      throw new IllegalArgumentException(
          path + "." + TYPE + " must be one type, optionally with \"null\"");
    }
    switch (types.get(0)) {
      case LayoutModels.STRING -> n.kind = Kind.STRING;
      case LayoutModels.INTEGER -> n.kind = Kind.INTEGER;
      case LayoutModels.NUMBER -> n.kind = Kind.NUMBER;
      case LayoutModels.BOOLEAN -> n.kind = Kind.BOOLEAN;
      case LayoutModels.ARRAY -> {
        n.kind = Kind.ARRAY;
        if (s.items() == null) throw new IllegalArgumentException(path + ": an array needs items");
        n.items = node(s.items(), path + "." + ITEMS, false);
        n.minItems = nonNegative(s.minItems(), MIN_ITEMS, path);
        n.maxItems = nonNegative(s.maxItems(), MAX_ITEMS, path);
      }
      case LayoutModels.OBJECT -> {
        JsonNode additional = s.additionalProperties();
        if (s.properties() != null) {
          if (s.properties().isEmpty()) {
            throw new IllegalArgumentException(
                path + "." + PROPERTIES + " must name at least one property");
          }
          if (additional != null && !(additional.isBoolean() && !additional.booleanValue())) {
            throw new IllegalArgumentException(
                path + ": an object with properties may only have additionalProperties: false");
          }
          n.kind = Kind.OBJECT;
          n.properties = new LinkedHashMap<>();
          for (Map.Entry<String, LayoutSchema> e : LayoutModels.mapped(s.properties()).entrySet()) {
            n.properties.put(
                e.getKey(), node(e.getValue(), path + "." + PROPERTIES + "." + e.getKey(), false));
          }
          n.required = new HashSet<>();
          for (String r : LayoutModels.listed(s.required())) {
            if (!n.properties.containsKey(r)) {
              throw new IllegalArgumentException(
                  path + "." + REQUIRED + " names '" + r + "', which is not a property");
            }
            n.required.add(r);
          }
          n.minProperties = nonNegative(s.minProperties(), MIN_PROPERTIES, path);
        } else if (additional != null && additional.isBoolean() && additional.booleanValue()) {
          if (!LayoutModels.listed(s.required()).isEmpty() || s.minProperties() != null) {
            throw new IllegalArgumentException(
                path + ": a free-form object cannot have required keys or minProperties");
          }
          n.kind = Kind.MAP;
          n.values = new Node();
          n.values.kind = Kind.STRING;
          n.values.nullable = true;
        } else {
          if (additional == null || !additional.isObject()) {
            throw new IllegalArgumentException(
                path
                    + ": an object needs properties, or additionalProperties with a schema (a"
                    + " map)");
          }
          if (!LayoutModels.listed(s.required()).isEmpty()) {
            throw new IllegalArgumentException(path + ": a map cannot have required keys");
          }
          n.kind = Kind.MAP;
          n.values =
              node(
                  LayoutModels.schema(additional, path + "." + ADDITIONAL),
                  path + "." + ADDITIONAL,
                  false);
        }
      }
      default ->
          throw new IllegalArgumentException(
              path + "." + TYPE + " '" + types.get(0) + "' is not supported");
    }
    boolean scalar = n.kind == Kind.STRING || n.kind == Kind.INTEGER || n.kind == Kind.NUMBER;
    if (n.kind != Kind.STRING
        && (s.minLength() != null || s.maxLength() != null || s.pattern() != null)) {
      throw new IllegalArgumentException(
          path + ": minLength, maxLength and pattern apply to strings");
    }
    if (!(n.kind == Kind.INTEGER || n.kind == Kind.NUMBER)
        && (s.minimum() != null || s.maximum() != null)) {
      throw new IllegalArgumentException(path + ": minimum and maximum apply to numbers");
    }
    if (n.kind != Kind.ARRAY && (s.minItems() != null || s.maxItems() != null)) {
      throw new IllegalArgumentException(path + ": minItems and maxItems apply to arrays");
    }
    if (n.kind != Kind.OBJECT && s.minProperties() != null) {
      throw new IllegalArgumentException(path + ": minProperties applies to objects");
    }
    if (s._const() != null) {
      if (!scalar(s._const())) {
        throw new IllegalArgumentException(
            path + "." + CONST + " must be a string, number or boolean");
      }
      n.constValue = s._const().asText();
    }
    if (given.contains(ONE_OF))
      n.oneOf = alternatives(LayoutModels.listed(s.oneOf()), path + "." + ONE_OF);
    if (given.contains(ENUM) && !scalar) {
      throw new IllegalArgumentException(path + ": enum applies to strings and numbers");
    }
    n.minLength = nonNegative(s.minLength(), MIN_LENGTH, path);
    n.maxLength = nonNegative(s.maxLength(), MAX_LENGTH, path);
    if (s.pattern() != null) {
      n.pattern = s.pattern();
      try {
        n.pattern();
      } catch (RuntimeException ex) {
        throw new IllegalArgumentException(
            path + "." + PATTERN + " is not a valid regular expression", ex);
      }
    }
    if (given.contains(ENUM)) n.enumValues = texts(LayoutModels.listed(s._enum()));
    n.minimum = s.minimum();
    n.maximum = s.maximum();
    return n;
  }

  /** The values of an enum, as text; a null value is the type's "null", not a value. */
  private static List<String> texts(List<JsonNode> values) {
    List<String> out = new ArrayList<>();
    for (JsonNode v : values) if (!v.isNull()) out.add(v.asText());
    return List.copyOf(out);
  }

  private static boolean scalar(JsonNode v) {
    return v.isTextual() || v.isNumber() || v.isBoolean();
  }

  private static List<Constraint> alternatives(List<LayoutSchema> list, String path) {
    if (list.isEmpty()) {
      throw new IllegalArgumentException(path + " must list at least one alternative");
    }
    List<Constraint> out = new ArrayList<>();
    int i = 0;
    for (LayoutSchema a : list) out.add(constraint(a, path + "[" + i++ + "]"));
    return List.copyOf(out);
  }

  /** An alternative of {@code oneOf}: keywords that constrain a value, with no type. */
  private static Constraint constraint(LayoutSchema s, String path) {
    for (String key : LayoutModels.given(s)) {
      if (!CONSTRAINT_KEYWORDS.contains(key) && !ANNOTATIONS.contains(key)) {
        throw new IllegalArgumentException(
            path + ": keyword '" + key + "' is not supported in an alternative of oneOf");
      }
    }
    Constraint c = new Constraint();
    if (s.properties() != null) {
      c.properties = new LinkedHashMap<>();
      for (Map.Entry<String, LayoutSchema> e : LayoutModels.mapped(s.properties()).entrySet()) {
        c.properties.put(
            e.getKey(), constraint(e.getValue(), path + "." + PROPERTIES + "." + e.getKey()));
      }
    }
    c.required.addAll(LayoutModels.listed(s.required()));
    if (s._const() != null) {
      if (!scalar(s._const())) {
        throw new IllegalArgumentException(
            path + "." + CONST + " must be a string, number or boolean");
      }
      c.constValue = s._const().asText();
    }
    if (!LayoutModels.listed(s._enum()).isEmpty())
      c.enumValues = texts(LayoutModels.listed(s._enum()));
    if (s.pattern() != null) {
      c.pattern = s.pattern();
      try {
        c.pattern();
      } catch (RuntimeException ex) {
        throw new IllegalArgumentException(
            path + "." + PATTERN + " is not a valid regular expression", ex);
      }
    }
    c.minLength = nonNegative(s.minLength(), MIN_LENGTH, path);
    c.maxLength = nonNegative(s.maxLength(), MAX_LENGTH, path);
    c.minimum = s.minimum();
    c.maximum = s.maximum();
    return c;
  }

  /** One alternative of {@code oneOf}; it holds or it does not. */
  private static final class Constraint implements Serializable {
    private static final long serialVersionUID = 1L;

    LinkedHashMap<String, Constraint> properties;
    Set<String> required = new HashSet<>();
    String constValue;
    List<String> enumValues;
    String pattern;
    transient Pattern compiled;
    Integer minLength;
    Integer maxLength;
    BigDecimal minimum;
    BigDecimal maximum;

    Pattern pattern() {
      if (compiled == null && pattern != null) compiled = Pattern.compile(pattern);
      return compiled;
    }

    /** Whether the converted value (text, number, boolean, list or row) satisfies this. */
    boolean holds(Object value) {
      if (value == null) return true;
      if (value instanceof Row row) {
        for (String r : required) {
          if (!row.getSchema().hasField(r) || row.getValue(r) == null) return false;
        }
        if (properties != null) {
          for (Map.Entry<String, Constraint> p : properties.entrySet()) {
            if (row.getSchema().hasField(p.getKey())
                && !p.getValue().holds(row.getValue(p.getKey()))) return false;
          }
        }
        return true;
      }
      if (value instanceof Map<?, ?> map) {
        for (String r : required) if (map.get(r) == null) return false;
        if (properties != null) {
          for (Map.Entry<String, Constraint> p : properties.entrySet()) {
            if (!p.getValue().holds(map.get(p.getKey()))) return false;
          }
        }
        return true;
      }
      String text = value instanceof BigDecimal d ? d.toPlainString() : String.valueOf(value);
      if (constValue != null && !constValue.equals(text)) return false;
      if (enumValues != null && !enumValues.contains(text)) return false;
      if (value instanceof String s) {
        int length = s.codePointCount(0, s.length());
        if (minLength != null && length < minLength) return false;
        if (maxLength != null && length > maxLength) return false;
        if (pattern != null && !pattern().matcher(s).find()) return false;
      }
      if (value instanceof Number && (minimum != null || maximum != null)) {
        BigDecimal v = new BigDecimal(text);
        if (minimum != null && v.compareTo(minimum) < 0) return false;
        if (maximum != null && v.compareTo(maximum) > 0) return false;
      }
      return true;
    }
  }

  private static Integer nonNegative(Integer value, String key, String path) {
    if (value != null && value < 0) {
      throw new IllegalArgumentException(path + "." + key + " must be a non-negative integer");
    }
    return value;
  }

  private static Row conformObject(Node n, Map<String, ?> values, String path) throws Refusal {
    for (String key : values.keySet()) {
      if (!n.properties.containsKey(key)) {
        throw new Refusal(
            "unknown_property", join(path, key), "the layout has no property '" + key + "'");
      }
    }
    Row.Builder row = Row.withSchema(n.rowSchema());
    for (Map.Entry<String, Node> p : n.properties.entrySet()) {
      String at = join(path, p.getKey());
      Object value = values.get(p.getKey());
      if (value == null) {
        if (n.required.contains(p.getKey()) && !p.getValue().nullable) {
          throw new Refusal("missing_required", at, "a required property has no value");
        }
        row.addValue(null);
      } else {
        row.addValue(convert(p.getValue(), value, at));
      }
    }
    Row built = row.build();
    if (n.minProperties != null) {
      int present = 0;
      for (Object v : built.getValues()) if (v != null) present++;
      if (present < n.minProperties) {
        throw new Refusal(
            "too_few_properties",
            path,
            "fewer than " + n.minProperties + " properties have a value");
      }
    }
    return built;
  }

  private static Object convert(Node n, Object value, String path) throws Refusal {
    if (value == null) {
      if (!n.nullable) throw new Refusal("null_not_allowed", path, "the value may not be null");
      return null;
    }
    Object out = convertValue(n, value, path);
    if (n.constValue != null) {
      String text = out instanceof BigDecimal d ? d.toPlainString() : String.valueOf(out);
      if (!n.constValue.equals(text)) {
        throw new Refusal("not_const", path, "is not " + n.constValue);
      }
    }
    if (n.oneOf != null) {
      int holding = 0;
      for (Constraint c : n.oneOf) if (c.holds(out)) holding++;
      if (holding != 1) {
        throw new Refusal(
            "one_of_mismatch",
            path,
            "satisfies " + holding + " of the " + n.oneOf.size() + " alternatives; one must hold");
      }
    }
    return out;
  }

  private static Object convertValue(Node n, Object value, String path) throws Refusal {
    return switch (n.kind) {
      case STRING -> {
        if (!(value instanceof String s)) throw wrongType(path, "a string", value);
        int length = s.codePointCount(0, s.length());
        if (n.minLength != null && length < n.minLength) {
          throw new Refusal("too_short", path, "shorter than " + n.minLength + " characters");
        }
        if (n.maxLength != null && length > n.maxLength) {
          throw new Refusal("too_long", path, "longer than " + n.maxLength + " characters");
        }
        if (n.pattern != null && !n.pattern().matcher(s).find()) {
          throw new Refusal("pattern_mismatch", path, "does not match " + n.pattern);
        }
        enumCheck(n, s, path);
        yield s;
      }
      case INTEGER -> {
        long v = integer(value, path);
        range(n, BigDecimal.valueOf(v), path);
        enumCheck(n, Long.toString(v), path);
        yield v;
      }
      case NUMBER -> {
        BigDecimal v = decimal(value, path);
        range(n, v, path);
        enumCheck(n, v.toPlainString(), path);
        yield v;
      }
      case BOOLEAN -> {
        if (!(value instanceof Boolean b)) throw wrongType(path, "a boolean", value);
        yield b;
      }
      case ARRAY -> {
        if (!(value instanceof Iterable<?> items)) throw wrongType(path, "a list", value);
        List<Object> out = new ArrayList<>();
        int i = 0;
        for (Object item : items) {
          out.add(convert(n.items, item, path + "[" + i++ + "]"));
        }
        if (n.minItems != null && out.size() < n.minItems) {
          throw new Refusal("too_few_items", path, "fewer than " + n.minItems + " items");
        }
        if (n.maxItems != null && out.size() > n.maxItems) {
          throw new Refusal("too_many_items", path, "more than " + n.maxItems + " items");
        }
        yield out;
      }
      case MAP -> {
        Map<String, Object> out = new LinkedHashMap<>();
        for (Map.Entry<String, ?> e : entries(value, path).entrySet()) {
          out.put(e.getKey(), convert(n.values, e.getValue(), join(path, e.getKey())));
        }
        yield out;
      }
      case OBJECT -> conformObject(n, entries(value, path), path);
    };
  }

  private static Map<String, ?> entries(Object value, String path) throws Refusal {
    if (value instanceof Row r) {
      Map<String, Object> m = new LinkedHashMap<>();
      for (Schema.Field f : r.getSchema().getFields()) m.put(f.getName(), r.getValue(f.getName()));
      return m;
    }
    if (value instanceof Map<?, ?> m) {
      Map<String, Object> out = new LinkedHashMap<>();
      for (Map.Entry<?, ?> e : m.entrySet()) {
        if (!(e.getKey() instanceof String key)) throw wrongType(path, "text keys", e.getKey());
        out.put(key, e.getValue());
      }
      return out;
    }
    throw wrongType(path, "an object", value);
  }

  private static long integer(Object value, String path) throws Refusal {
    if (value instanceof Long
        || value instanceof Integer
        || value instanceof Short
        || value instanceof Byte) {
      return ((Number) value).longValue();
    }
    if (value instanceof BigDecimal d) {
      try {
        return d.longValueExact();
      } catch (ArithmeticException ex) {
        throw new Refusal("wrong_type", path, "the decimal " + d + " is not a 64-bit integer");
      }
    }
    if (value instanceof BigInteger b) {
      try {
        return b.longValueExact();
      } catch (ArithmeticException ex) {
        throw new Refusal("wrong_type", path, b + " is not a 64-bit integer");
      }
    }
    throw wrongType(path, "an integer", value);
  }

  private static BigDecimal decimal(Object value, String path) throws Refusal {
    if (value instanceof BigDecimal d) return d;
    if (value instanceof Long
        || value instanceof Integer
        || value instanceof Short
        || value instanceof Byte) {
      return BigDecimal.valueOf(((Number) value).longValue());
    }
    if (value instanceof BigInteger b) return new BigDecimal(b);
    if (value instanceof Double || value instanceof Float) {
      double d = ((Number) value).doubleValue();
      if (!Double.isFinite(d)) throw new Refusal("wrong_type", path, d + " is not a number");
      return new BigDecimal(value.toString());
    }
    throw wrongType(path, "a number", value);
  }

  private static void range(Node n, BigDecimal v, String path) throws Refusal {
    if (n.minimum != null && v.compareTo(n.minimum) < 0) {
      throw new Refusal("below_minimum", path, "below " + n.minimum);
    }
    if (n.maximum != null && v.compareTo(n.maximum) > 0) {
      throw new Refusal("above_maximum", path, "above " + n.maximum);
    }
  }

  private static void enumCheck(Node n, String text, String path) throws Refusal {
    if (n.enumValues != null && !n.enumValues.contains(text)) {
      throw new Refusal("not_in_enum", path, "not one of " + n.enumValues);
    }
  }

  private static Refusal wrongType(String path, String expected, Object value) {
    return new Refusal(
        "wrong_type", path, "expected " + expected + ", found " + value.getClass().getSimpleName());
  }

  private static String join(String path, String key) {
    return path.isEmpty() ? key : path + "." + key;
  }
}
