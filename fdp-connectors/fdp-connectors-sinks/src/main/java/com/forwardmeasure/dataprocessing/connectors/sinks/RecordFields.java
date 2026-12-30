package com.forwardmeasure.dataprocessing.connectors.sinks;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.Schema.TypeName;
import org.apache.beam.sdk.values.Row;

/**
 * Field paths into the input row, checked against its schema when the step is compiled: the
 * record's id ({@code sink.id}) and the payload's field limits ({@code payload.field_limits}).
 *
 * <p>Paths are field names joined by dots through nested rows; {@code []} after a name means every
 * element of that array, as in {@code names[].value}. A violation names the concrete element, as in
 * {@code names[3].value}.
 */
public final class RecordFields {

  private RecordFields() {}

  /** One segment of a compiled path. */
  private record Segment(String name, boolean each) implements Serializable {}

  private static List<Segment> segments(String sinkName, String what, String path) {
    if (path == null || path.isBlank()) {
      throw new IllegalArgumentException(
          "WriteWithConstraints '" + sinkName + "': " + what + " path is blank");
    }
    List<Segment> out = new ArrayList<>();
    for (String raw : path.split("\\.", -1)) {
      boolean each = raw.endsWith("[]");
      String name = each ? raw.substring(0, raw.length() - 2) : raw;
      if (name.isEmpty() || name.contains("[") || name.contains("]")) {
        throw new IllegalArgumentException(
            "WriteWithConstraints '"
                + sinkName
                + "': "
                + what
                + " path '"
                + path
                + "' is not of the form a.b[].c");
      }
      out.add(new Segment(name, each));
    }
    return out;
  }

  /** Resolves the type at the end of {@code segs}, or fails naming the path. */
  private static FieldType resolve(
      String sinkName, String what, String path, Schema schema, List<Segment> segs) {
    Schema current = schema;
    FieldType type = null;
    for (int i = 0; i < segs.size(); i++) {
      Segment seg = segs.get(i);
      if (current == null) {
        throw new IllegalArgumentException(
            "WriteWithConstraints '"
                + sinkName
                + "': "
                + what
                + " path '"
                + path
                + "' goes into '"
                + seg.name()
                + "' but the value before it is not a row");
      }
      if (!current.hasField(seg.name())) {
        throw new IllegalArgumentException(
            "WriteWithConstraints '"
                + sinkName
                + "': "
                + what
                + " path '"
                + path
                + "' names field '"
                + seg.name()
                + "', which the input does not have (fields: "
                + current.getFieldNames()
                + ")");
      }
      type = current.getField(seg.name()).getType();
      if (seg.each()) {
        if (type.getTypeName() != TypeName.ARRAY && type.getTypeName() != TypeName.ITERABLE) {
          throw new IllegalArgumentException(
              "WriteWithConstraints '"
                  + sinkName
                  + "': "
                  + what
                  + " path '"
                  + path
                  + "' uses [] on '"
                  + seg.name()
                  + "', which is "
                  + type.getTypeName()
                  + ", not an array");
        }
        type = type.getCollectionElementType();
      }
      current = type.getTypeName() == TypeName.ROW ? type.getRowSchema() : null;
    }
    return type;
  }

  private static FieldType baseOf(FieldType type) {
    FieldType t = type;
    while (t.getTypeName() == TypeName.LOGICAL_TYPE) {
      t = t.getLogicalType().getBaseType();
    }
    return t;
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  private static Object baseValue(FieldType type, Object value) {
    FieldType t = type;
    Object v = value;
    while (v != null && t.getTypeName() == TypeName.LOGICAL_TYPE) {
      Schema.LogicalType lt = t.getLogicalType();
      v = lt.toBaseType(v);
      t = lt.getBaseType();
    }
    return v;
  }

  /** The record's identity: a text or whole-number field, reached through rows only. */
  public static final class IdField implements Serializable {
    private static final long serialVersionUID = 1L;
    private final String path;
    private final List<Segment> segments;

    private IdField(String path, List<Segment> segments) {
      this.path = path;
      this.segments = segments;
    }

    /** Compiles {@code path} against {@code schema}. */
    public static IdField compile(String sinkName, String path, Schema schema) {
      List<Segment> segs = segments(sinkName, "sink.id", path);
      if (segs.stream().anyMatch(Segment::each)) {
        throw new IllegalArgumentException(
            "WriteWithConstraints '" + sinkName + "': sink.id path '" + path + "' cannot use []");
      }
      FieldType type = baseOf(resolve(sinkName, "sink.id", path, schema, segs));
      switch (type.getTypeName()) {
        case STRING, BYTE, INT16, INT32, INT64 -> {}
        default ->
            throw new IllegalArgumentException(
                "WriteWithConstraints '"
                    + sinkName
                    + "': sink.id '"
                    + path
                    + "' is "
                    + type.getTypeName()
                    + "; an id must be text or a whole number");
      }
      return new IdField(path, List.copyOf(segs));
    }

    public String path() {
      return path;
    }

    /** The id as text, or empty when it is null or blank. */
    public Optional<String> read(Row row) {
      Row current = row;
      Object value = null;
      FieldType type = null;
      for (int i = 0; i < segments.size(); i++) {
        if (current == null) {
          return Optional.empty();
        }
        Schema.Field f = current.getSchema().getField(segments.get(i).name());
        value = current.getValue(segments.get(i).name());
        type = f.getType();
        current = (i < segments.size() - 1) ? (Row) value : null;
      }
      Object base = baseValue(type, value);
      if (base == null) {
        return Optional.empty();
      }
      String text = base.toString();
      return text.isBlank() ? Optional.empty() : Optional.of(text);
    }
  }

  /** A field limit that a record broke. */
  public record Violation(String fieldPath, String detail) {}

  /** The compiled {@code payload.field_limits}. */
  public static final class FieldLimits implements Serializable {
    private static final long serialVersionUID = 1L;

    private record Compiled(
        String path, List<Segment> segments, Integer maxLength, Integer maxBytes)
        implements Serializable {}

    private final List<Compiled> limits;

    private FieldLimits(List<Compiled> limits) {
      this.limits = limits;
    }

    /** Compiles {@code limits} against {@code schema}. Each must end at text or bytes. */
    public static FieldLimits compile(
        String sinkName, List<SinkConstraints.FieldLimit> limits, Schema schema) {
      List<Compiled> out = new ArrayList<>();
      for (SinkConstraints.FieldLimit l : limits) {
        String what = "payload.field_limits";
        List<Segment> segs = segments(sinkName, what, l.path());
        FieldType type = baseOf(resolve(sinkName, what, l.path(), schema, segs));
        if (type.getTypeName() != TypeName.STRING && type.getTypeName() != TypeName.BYTES) {
          throw new IllegalArgumentException(
              "WriteWithConstraints '"
                  + sinkName
                  + "': payload.field_limits path '"
                  + l.path()
                  + "' ends at "
                  + type.getTypeName()
                  + "; limits apply to text or bytes");
        }
        out.add(new Compiled(l.path(), List.copyOf(segs), l.maxLength(), l.maxBytes()));
      }
      return new FieldLimits(List.copyOf(out));
    }

    public boolean isEmpty() {
      return limits.isEmpty();
    }

    /** The first limit {@code row} breaks, if any. */
    public Optional<Violation> check(Row row) {
      for (Compiled c : limits) {
        Optional<Violation> v = walk(c, row, 0, new StringBuilder());
        if (v.isPresent()) {
          return v;
        }
      }
      return Optional.empty();
    }

    private Optional<Violation> walk(Compiled c, Row row, int depth, StringBuilder at) {
      if (row == null) {
        return Optional.empty();
      }
      Segment seg = c.segments().get(depth);
      Schema.Field field = row.getSchema().getField(seg.name());
      Object value = row.getValue(seg.name());
      int mark = at.length();
      if (!at.isEmpty()) {
        at.append('.');
      }
      at.append(seg.name());
      try {
        if (value == null) {
          return Optional.empty();
        }
        boolean last = depth == c.segments().size() - 1;
        if (seg.each()) {
          FieldType element = field.getType().getCollectionElementType();
          int i = 0;
          for (Object item : (Iterable<?>) value) {
            int itemMark = at.length();
            at.append('[').append(i++).append(']');
            Optional<Violation> v =
                last ? measure(c, element, item, at) : walk(c, (Row) item, depth + 1, at);
            at.setLength(itemMark);
            if (v.isPresent()) {
              return v;
            }
          }
          return Optional.empty();
        }
        return last ? measure(c, field.getType(), value, at) : walk(c, (Row) value, depth + 1, at);
      } finally {
        at.setLength(mark);
      }
    }

    private static Optional<Violation> measure(
        Compiled c, FieldType type, Object value, StringBuilder at) {
      Object base = baseValue(type, value);
      if (base == null) {
        return Optional.empty();
      }
      if (base instanceof String s) {
        if (c.maxLength() != null) {
          int chars = s.codePointCount(0, s.length());
          if (chars > c.maxLength()) {
            return Optional.of(
                new Violation(
                    at.toString(),
                    "value has " + chars + " characters; the limit is " + c.maxLength()));
          }
        }
        if (c.maxBytes() != null) {
          int bytes = s.getBytes(StandardCharsets.UTF_8).length;
          if (bytes > c.maxBytes()) {
            return Optional.of(
                new Violation(
                    at.toString(),
                    "value has " + bytes + " UTF-8 bytes; the limit is " + c.maxBytes()));
          }
        }
        return Optional.empty();
      }
      byte[] bytes = (byte[]) base;
      Integer limit =
          c.maxBytes() == null
              ? c.maxLength()
              : (c.maxLength() == null ? c.maxBytes() : Math.min(c.maxLength(), c.maxBytes()));
      if (bytes.length > limit) {
        return Optional.of(
            new Violation(
                at.toString(), "value has " + bytes.length + " bytes; the limit is " + limit));
      }
      return Optional.empty();
    }
  }
}
