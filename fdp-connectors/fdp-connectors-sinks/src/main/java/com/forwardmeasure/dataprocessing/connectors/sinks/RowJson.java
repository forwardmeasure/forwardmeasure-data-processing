package com.forwardmeasure.dataprocessing.connectors.sinks;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.temporal.TemporalAccessor;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.logicaltypes.EnumerationType;
import org.apache.beam.sdk.schemas.logicaltypes.OneOfType;
import org.apache.beam.sdk.values.Row;
import org.joda.time.ReadableInstant;

/**
 * Lossless conversion of a Beam {@link Row} to a JSON document.
 *
 * <ul>
 *   <li>Every field is written, in schema order; a null is written as JSON {@code null}, never left
 *       out.
 *   <li>Decimals are written as JSON numbers with their exact text ({@link BigDecimal#toString()}:
 *       scale kept, so {@code 1.10} stays {@code 1.10}).
 *   <li>Whole numbers stay exact; floats and doubles are written in their shortest round-trip form.
 *       NaN and infinities have no JSON form: the record is refused as {@code
 *       value_not_representable}.
 *   <li>Datetimes are ISO-8601 instants in UTC ({@code 2024-03-01T10:15:30.123Z}); {@code
 *       java.time} logical values ({@code DATE}, {@code TIME}, {@code DATETIME}) are their ISO-8601
 *       text.
 *   <li>Bytes are standard base64 text.
 *   <li>Rows are objects; arrays and iterables are arrays in order, duplicates kept; maps are
 *       objects. A map key that is not text is written as its exact text (numbers, booleans,
 *       datetimes, decimals); a key that has no text form (a row, an array) refuses the record.
 *   <li>Enumerations are their names; a one-of is {@code {"<case>": value}}; other logical types
 *       are written as their base type.
 * </ul>
 */
public final class RowJson {

  /** Reason code of a refusal by this converter. */
  public static final String NOT_REPRESENTABLE = "value_not_representable";

  private static final JsonFactory JSON = JsonFactory.builder().build();

  private RowJson() {}

  /** A value with no JSON form, and where it is. */
  public static final class NotRepresentableException extends Exception {
    private static final long serialVersionUID = 1L;
    private final String fieldPath;

    NotRepresentableException(String fieldPath, String detail) {
      super(detail);
      this.fieldPath = fieldPath;
    }

    /** Path of the value, such as {@code scores[2]}. */
    public String fieldPath() {
      return fieldPath;
    }
  }

  /** Converts {@code row} to UTF-8 JSON, refusing a value that has no JSON form. */
  public static byte[] toJson(Row row) throws NotRepresentableException {
    return write(row, true);
  }

  /**
   * Converts {@code row} to JSON text for an error record. Values that have no JSON form are
   * written as their Java text in a JSON string ({@code "NaN"}), so the error output still carries
   * the whole record.
   */
  public static String toJsonForError(Row row) {
    try {
      return new String(write(row, false), StandardCharsets.UTF_8);
    } catch (NotRepresentableException ex) {
      throw new IllegalStateException("Lenient JSON conversion refused a value", ex);
    }
  }

  private static byte[] write(Row row, boolean strict) throws NotRepresentableException {
    ByteArrayOutputStream out = new ByteArrayOutputStream(256);
    try (JsonGenerator gen = JSON.createGenerator(out)) {
      new Writer(gen, strict).row(row);
    } catch (IOException ex) {
      throw new UncheckedIOException("Writing JSON to memory failed", ex);
    }
    return out.toByteArray();
  }

  private static final class Writer {
    private final JsonGenerator gen;
    private final boolean strict;
    private final List<Object> path = new ArrayList<>();

    Writer(JsonGenerator gen, boolean strict) {
      this.gen = gen;
      this.strict = strict;
    }

    void row(Row row) throws IOException, NotRepresentableException {
      gen.writeStartObject();
      Schema schema = row.getSchema();
      for (int i = 0; i < schema.getFieldCount(); i++) {
        Schema.Field f = schema.getField(i);
        gen.writeFieldName(f.getName());
        path.add(f.getName());
        value(f.getType(), row.getValue(i));
        path.remove(path.size() - 1);
      }
      gen.writeEndObject();
    }

    @SuppressWarnings("unchecked")
    void value(FieldType type, Object v) throws IOException, NotRepresentableException {
      if (v == null) {
        gen.writeNull();
        return;
      }
      switch (type.getTypeName()) {
        case BYTE -> gen.writeNumber(((Byte) v).intValue());
        case INT16 -> gen.writeNumber((Short) v);
        case INT32 -> gen.writeNumber((Integer) v);
        case INT64 -> gen.writeNumber((Long) v);
        case DECIMAL -> gen.writeNumber(((BigDecimal) v).toString());
        case FLOAT -> {
          float f = (Float) v;
          if (!Float.isFinite(f)) {
            nonFinite(Float.toString(f), "FLOAT");
          } else {
            gen.writeNumber(f);
          }
        }
        case DOUBLE -> {
          double d = (Double) v;
          if (!Double.isFinite(d)) {
            nonFinite(Double.toString(d), "DOUBLE");
          } else {
            gen.writeNumber(d);
          }
        }
        case STRING -> gen.writeString((String) v);
        case BOOLEAN -> gen.writeBoolean((Boolean) v);
        case DATETIME -> gen.writeString(instantText((ReadableInstant) v));
        case BYTES -> gen.writeString(Base64.getEncoder().encodeToString((byte[]) v));
        case ARRAY, ITERABLE -> {
          gen.writeStartArray();
          int i = 0;
          for (Object item : (Iterable<Object>) v) {
            path.add(i++);
            value(type.getCollectionElementType(), item);
            path.remove(path.size() - 1);
          }
          gen.writeEndArray();
        }
        case MAP -> {
          gen.writeStartObject();
          for (Map.Entry<Object, Object> e : ((Map<Object, Object>) v).entrySet()) {
            String key = mapKey(type.getMapKeyType(), e.getKey());
            gen.writeFieldName(key);
            path.add("{" + key + "}");
            value(type.getMapValueType(), e.getValue());
            path.remove(path.size() - 1);
          }
          gen.writeEndObject();
        }
        case ROW -> row((Row) v);
        case LOGICAL_TYPE -> logical(type, v);
        default ->
            throw new IllegalStateException(
                "Unhandled Beam type " + type.getTypeName() + " at " + pathText());
      }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void logical(FieldType type, Object v) throws IOException, NotRepresentableException {
      Schema.LogicalType lt = type.getLogicalType();
      if (lt instanceof EnumerationType et) {
        gen.writeString(et.toString((EnumerationType.Value) v));
      } else if (lt instanceof OneOfType ot) {
        OneOfType.Value one = (OneOfType.Value) v;
        String caseName = ot.getCaseEnumType().toString(one.getCaseType());
        gen.writeStartObject();
        gen.writeFieldName(caseName);
        path.add(caseName);
        value(ot.getFieldType(one), one.getValue());
        path.remove(path.size() - 1);
        gen.writeEndObject();
      } else if (v instanceof TemporalAccessor || v instanceof UUID) {
        gen.writeString(v.toString());
      } else {
        value(lt.getBaseType(), ((Schema.LogicalType) lt).toBaseType(v));
      }
    }

    private String mapKey(FieldType keyType, Object key) throws NotRepresentableException {
      if (key == null) {
        return refuseKey(null, "a null map key");
      }
      return switch (keyType.getTypeName()) {
        case STRING -> (String) key;
        case BYTE, INT16, INT32, INT64, BOOLEAN -> key.toString();
        case DECIMAL -> ((BigDecimal) key).toString();
        case DATETIME -> instantText((ReadableInstant) key);
        case BYTES -> Base64.getEncoder().encodeToString((byte[]) key);
        case FLOAT, DOUBLE -> {
          double d = ((Number) key).doubleValue();
          if (!Double.isFinite(d)) {
            yield refuseKey(key, "a non-finite map key " + key);
          }
          yield key.toString();
        }
        case LOGICAL_TYPE ->
            (key instanceof TemporalAccessor || key instanceof UUID || key instanceof String)
                ? key.toString()
                : refuseKey(key, "a " + keyType.getLogicalType().getIdentifier() + " map key");
        default -> refuseKey(key, "a " + keyType.getTypeName() + " map key");
      };
    }

    private String refuseKey(Object key, String what) throws NotRepresentableException {
      if (strict) {
        throw new NotRepresentableException(pathText(), "JSON has no object key for " + what);
      }
      return String.valueOf(key);
    }

    private void nonFinite(String text, String typeName)
        throws IOException, NotRepresentableException {
      if (strict) {
        throw new NotRepresentableException(
            pathText(), typeName + " value " + text + " has no JSON representation");
      }
      gen.writeString(text);
    }

    private String pathText() {
      StringBuilder s = new StringBuilder();
      for (Object seg : path) {
        if (seg instanceof Integer i) {
          s.append('[').append(i).append(']');
        } else {
          String name = seg.toString();
          if (name.startsWith("{")) {
            s.append(name);
          } else {
            if (!s.isEmpty()) {
              s.append('.');
            }
            s.append(name);
          }
        }
      }
      return s.toString();
    }
  }

  private static String instantText(ReadableInstant instant) {
    return java.time.Instant.ofEpochMilli(instant.getMillis()).toString();
  }
}
