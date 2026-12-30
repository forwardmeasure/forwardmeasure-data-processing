package com.forwardmeasure.dataprocessing.connectors.files.layout;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * A source layout: how a file is physically laid out (encoding, framing) and what each record is (a
 * JSON Schema 2020-12 object). Parsed from YAML or JSON with {@link #parse(String)}; every setting
 * is checked when parsed, so a layout that is read is a layout that can be applied.
 *
 * <p>Only the {@code delimited} framing is implemented. Any other framing is refused when the
 * layout is parsed, by name, never read as something else.
 */
public record SourceLayout(
    String name,
    int version,
    Encoding encoding,
    Delimited delimited,
    List<String> identity,
    UnknownFields unknownFields,
    RecordSchema record)
    implements Serializable {

  private static final ObjectMapper YAML = new ObjectMapper(new YAMLFactory());

  /**
   * Charsets in which a line feed, a carriage return and an ASCII quote or delimiter byte can only
   * mean those characters, so records can be found in the raw bytes before decoding.
   */
  private static final Set<String> BYTE_FRAMEABLE =
      Set.of(
          "UTF-8",
          "US-ASCII",
          "ISO-8859-1",
          "ISO-8859-2",
          "ISO-8859-15",
          "windows-1250",
          "windows-1251",
          "windows-1252");

  /** How bytes become text. */
  public record Encoding(String charset, Compression compression, Bom bom) implements Serializable {
    public Charset javaCharset() {
      return Charset.forName(charset);
    }
  }

  /** Compression of the file. A compressed file is read by one reader. */
  public enum Compression {
    NONE,
    GZIP
  }

  /** What to do with a UTF-8 byte order mark at the start of the file. */
  public enum Bom {
    STRIP,
    KEEP,
    REFUSE
  }

  /** Where a record ends. */
  public enum Terminator {
    /** A line feed. A carriage return before it is data. */
    LF,
    /** A carriage return and line feed. A record ending in a bare line feed is refused. */
    CRLF,
    /** A line feed, with an optional carriage return before it. */
    ANY
  }

  /** How a column name or value is trimmed. */
  public enum Trim {
    NONE,
    BOTH,
    LEADING,
    TRAILING
  }

  /** What to do with two columns of the same name. */
  public enum DuplicateHeaders {
    REFUSE,
    FIRST_WINS,
    SUFFIX_INDEX
  }

  /** The delimited framing. */
  public record Delimited(
      String fieldDelimiter,
      Terminator terminator,
      HeaderKind header,
      List<String> columns,
      DuplicateHeaders duplicateHeaders,
      Character quote,
      boolean multiLineRecords,
      List<String> nullLiterals,
      Trim trim)
      implements Serializable {}

  /** Where column names come from. */
  public enum HeaderKind {
    /** The first record of the file. */
    FIRST_RECORD,
    /** The layout's {@code columns}, or the record schema's property order. */
    NONE
  }

  /** What to do with columns the record schema does not name. */
  public record UnknownFields(Policy policy, String keepIn) implements Serializable {
    /** The policy. */
    public enum Policy {
      KEEP_IN,
      DROP,
      REFUSE
    }
  }

  /** Whether the file can be split into byte ranges read in parallel. */
  public boolean splittable() {
    return encoding.compression() == Compression.NONE && !delimited.multiLineRecords();
  }

  /** Parses and checks a layout written in YAML or JSON. */
  public static SourceLayout parse(String text) {
    JsonNode root;
    try {
      root = YAML.readTree(text);
    } catch (IOException ex) {
      throw new IllegalArgumentException(
          "Source layout is not valid YAML or JSON: " + ex.getMessage(), ex);
    }
    if (root == null || !root.isObject()) {
      throw new IllegalArgumentException("Source layout must be a mapping");
    }
    expect(root, "kind", "SourceLayout");
    JsonNode metadata = required(root, "metadata");
    String name = text(required(metadata, "name"), "metadata.name");
    int version = required(metadata, "version").asInt(-1);
    if (version < 1)
      throw new IllegalArgumentException("metadata.version must be a positive integer");

    JsonNode enc = required(root, "encoding");
    String charsetName = text(required(enc, "charset"), "encoding.charset");
    Charset charset;
    try {
      charset = Charset.forName(charsetName);
    } catch (RuntimeException ex) {
      throw new IllegalArgumentException(
          "encoding.charset '" + charsetName + "' is not a known charset", ex);
    }
    if (!BYTE_FRAMEABLE.contains(charset.name())) {
      throw new IllegalArgumentException(
          "encoding.charset '"
              + charset.name()
              + "' is not supported: records are found in the raw bytes, which needs one of "
              + BYTE_FRAMEABLE);
    }
    Encoding encoding =
        new Encoding(
            charset.name(),
            enumOf(
                Compression.class, enc.path("compression").asText("none"), "encoding.compression"),
            enumOf(Bom.class, enc.path("bom").asText("refuse"), "encoding.bom"));

    JsonNode framing = required(root, "framing");
    String kind = text(required(framing, "kind"), "framing.kind");
    if (!kind.equals("delimited")) {
      throw new IllegalArgumentException(
          "framing.kind '" + kind + "' is not implemented; only 'delimited' is");
    }
    Delimited delimited = delimited(required(framing, "delimited"));

    List<String> identity = new ArrayList<>();
    root.path("identity").path("fields").forEach(f -> identity.add(f.asText()));

    UnknownFields unknown = unknownFields(root.get("unknown_fields"));
    RecordSchema record = RecordSchema.of(required(root, "record"));
    for (String field : identity) {
      if (!record.has(field)) {
        throw new IllegalArgumentException(
            "identity field '" + field + "' is not in the record schema");
      }
    }
    if (unknown.policy() == UnknownFields.Policy.KEEP_IN && record.has(unknown.keepIn())) {
      throw new IllegalArgumentException(
          "unknown_fields.keep_in '" + unknown.keepIn() + "' is also a record property");
    }
    return new SourceLayout(
        name, version, encoding, delimited, List.copyOf(identity), unknown, record);
  }

  private static Delimited delimited(JsonNode d) {
    String delimiter = text(required(d, "field_delimiter"), "framing.delimited.field_delimiter");
    if (delimiter.isEmpty())
      throw new IllegalArgumentException("field_delimiter must not be empty");
    for (char c : delimiter.toCharArray()) {
      if (c > 0x7F) throw new IllegalArgumentException("field_delimiter must be ASCII");
    }
    Terminator terminator =
        switch (d.path("record_terminator").asText("\n")) {
          case "\n" -> Terminator.LF;
          case "\r\n" -> Terminator.CRLF;
          case "any" -> Terminator.ANY;
          default ->
              throw new IllegalArgumentException(
                  "record_terminator must be \"\\n\", \"\\r\\n\" or \"any\"");
        };
    JsonNode header = d.path("header");
    HeaderKind headerKind;
    List<String> columns = new ArrayList<>();
    if (header.isObject()) {
      headerKind = HeaderKind.NONE;
      required(header, "columns").forEach(c -> columns.add(c.asText()));
      if (columns.isEmpty()) throw new IllegalArgumentException("header.columns must not be empty");
    } else {
      headerKind = enumOf(HeaderKind.class, header.asText("first_record"), "header");
    }
    String quoteText = d.path("quote").isNull() ? "none" : d.path("quote").asText("none");
    Character quote;
    if (quoteText.equals("none")) {
      quote = null;
    } else if (quoteText.length() == 1 && quoteText.charAt(0) <= 0x7F) {
      quote = quoteText.charAt(0);
    } else {
      throw new IllegalArgumentException("quote must be 'none' or one ASCII character");
    }
    boolean multiLine = d.path("multi_line_records").asBoolean(false);
    if (multiLine && quote == null) {
      throw new IllegalArgumentException("multi_line_records needs a quote character");
    }
    List<String> nulls = new ArrayList<>();
    JsonNode nullLiterals = d.get("null_literals");
    if (nullLiterals == null) nulls.add("");
    else nullLiterals.forEach(n -> nulls.add(n.asText()));
    return new Delimited(
        delimiter,
        terminator,
        headerKind,
        List.copyOf(columns),
        enumOf(
            DuplicateHeaders.class,
            d.path("duplicate_headers").asText("refuse"),
            "duplicate_headers"),
        quote,
        multiLine,
        List.copyOf(nulls),
        enumOf(Trim.class, d.path("trim").asText("none"), "trim"));
  }

  private static UnknownFields unknownFields(JsonNode node) {
    if (node == null || node.isNull()) return new UnknownFields(UnknownFields.Policy.REFUSE, null);
    if (node.isObject() && node.has("keep_in")) {
      return new UnknownFields(
          UnknownFields.Policy.KEEP_IN, text(node.get("keep_in"), "unknown_fields.keep_in"));
    }
    return switch (node.asText()) {
      case "drop" -> new UnknownFields(UnknownFields.Policy.DROP, null);
      case "refuse" -> new UnknownFields(UnknownFields.Policy.REFUSE, null);
      default ->
          throw new IllegalArgumentException(
              "unknown_fields must be {keep_in: <field>}, 'drop' or 'refuse'");
    };
  }

  private static void expect(JsonNode node, String field, String value) {
    String actual = node.path(field).asText("");
    if (!actual.equals(value)) {
      throw new IllegalArgumentException(field + " must be '" + value + "', not '" + actual + "'");
    }
  }

  private static JsonNode required(JsonNode node, String field) {
    JsonNode value = node.get(field);
    if (value == null || value.isNull())
      throw new IllegalArgumentException("'" + field + "' is required");
    return value;
  }

  private static String text(JsonNode node, String path) {
    if (!node.isTextual()) throw new IllegalArgumentException(path + " must be a string");
    return node.asText();
  }

  private static <E extends Enum<E>> E enumOf(Class<E> type, String value, String path) {
    try {
      return Enum.valueOf(type, value.toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException ex) {
      throw new IllegalArgumentException(
          path
              + " '"
              + value
              + "' is not one of "
              + List.of(type.getEnumConstants()).toString().toLowerCase(Locale.ROOT),
          ex);
    }
  }
}
