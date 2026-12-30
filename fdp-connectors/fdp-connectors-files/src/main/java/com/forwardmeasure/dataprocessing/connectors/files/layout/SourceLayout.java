package com.forwardmeasure.dataprocessing.connectors.files.layout;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.LinearYamlFactory;
import com.forwardmeasure.dataprocessing.api.LayoutModels;
import com.forwardmeasure.dataprocessing.api.layouts.DelimitedFraming;
import com.forwardmeasure.dataprocessing.api.layouts.HeaderColumns;
import com.forwardmeasure.dataprocessing.api.layouts.KeepUnknownFieldsIn;
import com.forwardmeasure.dataprocessing.api.layouts.SourceLayoutDocument;
import com.forwardmeasure.dataprocessing.api.layouts.SourceLayoutEncoding;
import com.forwardmeasure.dataprocessing.api.layouts.SourceLayoutFraming;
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
 * <p>Two framings are implemented: {@code delimited} (records end with a terminator; fields are
 * split by a delimiter; flat records) and {@code xml} (each record is one element; nested records,
 * placed by OpenAPI's {@code xml} keyword). Any other framing is refused when the layout is parsed,
 * by name, never read as something else.
 */
public record SourceLayout(
    String name,
    int version,
    Encoding encoding,
    Delimited delimited,
    XmlFraming xml,
    List<String> identity,
    UnknownFields unknownFields,
    RecordSchema record)
    implements Serializable {

  /** The document kind a source layout names. */
  public static final String KIND = "SourceLayout";

  /** The framings implemented, by the name a layout gives them. */
  public static final String DELIMITED = ContractJson.name(SourceLayoutFraming::delimited);

  public static final String XML = ContractJson.name(SourceLayoutFraming::xml);

  /** The record terminators, as a layout writes them. */
  private static final String LF = "\n";

  private static final String CRLF = "\r\n";
  private static final String ANY_TERMINATOR = "any";

  /** A quote setting that means no quote character. */
  private static final String NO_QUOTE = "none";

  private static final String DROP = "drop";
  private static final String REFUSE = "refuse";

  private static final String KEEP_IN = ContractJson.name(KeepUnknownFieldsIn::keepIn);
  private static final String UNKNOWN_FIELDS =
      ContractJson.name(SourceLayoutDocument::unknownFields);
  private static final String HEADER = ContractJson.name(DelimitedFraming::header);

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
    /** The file is refused. */
    REFUSE,
    /**
     * The columns are one field written more than once: a record whose later columns do not hold
     * the first column's value is refused ({@code duplicate_column_differs}), so no value is lost.
     */
    SAME_VALUE,
    /** The second column of a name is {@code name_2}, the third {@code name_3}, and so on. */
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
      Trim trim,
      boolean trailingDelimiter,
      Byte endOfFileMarker)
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
    return delimited != null
        && encoding.compression() == Compression.NONE
        && !delimited.multiLineRecords();
  }

  /**
   * The xml framing: every element named {@code recordElement} (in {@code namespace} when given) is
   * one record. An XML file is read by one reader, then redistributed.
   */
  public record XmlFraming(String recordElement, String namespace) implements Serializable {}

  /** Parses and checks a layout written in YAML or JSON. */
  public static SourceLayout parse(String text) {
    JsonNode root;
    try {
      root = LinearYamlFactory.mapper().readTree(text);
    } catch (IOException ex) {
      throw new IllegalArgumentException(
          "Source layout is not valid YAML or JSON: " + ex.getMessage(), ex);
    }
    if (root == null || !root.isObject()) {
      throw new IllegalArgumentException("Source layout must be a mapping");
    }
    SourceLayoutDocument layout =
        LayoutModels.read(root, SourceLayoutDocument.class, "source layout");
    if (!KIND.equals(layout.kind())) {
      throw new IllegalArgumentException(
          "kind must be '" + KIND + "', not '" + layout.kind() + "'");
    }
    String name = layout.metadata().name();
    int version = layout.metadata().version();
    if (version < 1)
      throw new IllegalArgumentException("metadata.version must be a positive integer");

    SourceLayoutEncoding enc = layout.encoding();
    String charsetName = enc.charset();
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
            enumOf(Compression.class, enc.compression(), Compression.NONE, "encoding.compression"),
            enumOf(Bom.class, enc.bom(), Bom.REFUSE, "encoding.bom"));

    SourceLayoutFraming framing = layout.framing();
    String kind = framing.kind();
    Delimited delimited = null;
    XmlFraming xml = null;
    if (kind.equals(DELIMITED)) {
      if (framing.xml() != null)
        throw new IllegalArgumentException("framing.xml is for framing.kind 'xml'");
      if (framing.delimited() == null)
        throw new IllegalArgumentException("'" + DELIMITED + "' is required");
      delimited = delimited(framing.delimited());
    } else if (kind.equals(XML)) {
      if (framing.delimited() != null)
        throw new IllegalArgumentException("framing.delimited is for framing.kind 'delimited'");
      if (framing.xml() == null) throw new IllegalArgumentException("'" + XML + "' is required");
      xml = xmlFraming(framing.xml());
    } else {
      throw new IllegalArgumentException(
          "framing.kind '" + kind + "' is not implemented; 'delimited' and 'xml' are");
    }

    List<String> identity =
        layout.identity() == null
            ? List.of()
            : List.copyOf(LayoutModels.listed(layout.identity().fields()));

    UnknownFields unknown = unknownFields(layout.unknownFields());
    RecordSchema record = RecordSchema.of(layout.record());
    if (delimited != null && !record.flat()) {
      throw new IllegalArgumentException(
          "a delimited record is flat: every field is a string, integer, number or boolean,"
              + " without xml placement");
    }
    for (String field : identity) {
      if (!record.has(field)) {
        throw new IllegalArgumentException(
            "identity field '" + field + "' is not in the record schema");
      }
    }
    if (unknown.policy() == UnknownFields.Policy.KEEP_IN && record.has(unknown.keepIn())) {
      throw new IllegalArgumentException(
          UNKNOWN_FIELDS + "." + KEEP_IN + " '" + unknown.keepIn() + "' is also a record property");
    }
    return new SourceLayout(name, version, encoding, delimited, xml, identity, unknown, record);
  }

  private static XmlFraming xmlFraming(com.forwardmeasure.dataprocessing.api.layouts.XmlFraming x) {
    String element = x.recordElement();
    if (element.isBlank() || element.contains(":")) {
      throw new IllegalArgumentException(
          "framing.xml.record_element must be an element's local name, without a prefix");
    }
    return new XmlFraming(element, x.namespace());
  }

  private static Delimited delimited(DelimitedFraming d) {
    String delimiter = d.fieldDelimiter();
    if (delimiter.isEmpty())
      throw new IllegalArgumentException("field_delimiter must not be empty");
    for (char c : delimiter.toCharArray()) {
      if (c > 0x7F) throw new IllegalArgumentException("field_delimiter must be ASCII");
    }
    String terminatorText = d.recordTerminator() == null ? LF : d.recordTerminator();
    Terminator terminator =
        switch (terminatorText) {
          case LF -> Terminator.LF;
          case CRLF -> Terminator.CRLF;
          case ANY_TERMINATOR -> Terminator.ANY;
          default ->
              throw new IllegalArgumentException(
                  "record_terminator must be \"\\n\", \"\\r\\n\" or \"any\"");
        };
    JsonNode header = d.header();
    HeaderKind headerKind;
    List<String> columns = new ArrayList<>();
    if (header != null && header.isObject()) {
      headerKind = HeaderKind.NONE;
      columns.addAll(LayoutModels.read(header, HeaderColumns.class, HEADER).columns());
      if (columns.isEmpty()) throw new IllegalArgumentException("header.columns must not be empty");
    } else {
      if (header != null && !header.isTextual()) {
        throw new IllegalArgumentException(HEADER + " must be a name or {columns: [...]}");
      }
      headerKind =
          enumOf(
              HeaderKind.class,
              header == null ? null : header.asText(),
              HeaderKind.FIRST_RECORD,
              HEADER);
    }
    String quoteText = d.quote() == null ? NO_QUOTE : d.quote();
    Character quote;
    if (quoteText.equals(NO_QUOTE)) {
      quote = null;
    } else if (quoteText.length() == 1 && quoteText.charAt(0) <= 0x7F) {
      quote = quoteText.charAt(0);
    } else {
      throw new IllegalArgumentException("quote must be 'none' or one ASCII character");
    }
    boolean multiLine = Boolean.TRUE.equals(d.multiLineRecords());
    if (multiLine && quote == null) {
      throw new IllegalArgumentException("multi_line_records needs a quote character");
    }
    return new Delimited(
        delimiter,
        terminator,
        headerKind,
        List.copyOf(columns),
        enumOf(
            DuplicateHeaders.class,
            d.duplicateHeaders(),
            DuplicateHeaders.REFUSE,
            "duplicate_headers"),
        quote,
        multiLine,
        // Left out, an empty cell is no value; a layout that has none says [].
        d.nullLiterals() == null ? List.of("") : List.copyOf(d.nullLiterals()),
        enumOf(Trim.class, d.trim(), Trim.NONE, "trim"),
        Boolean.TRUE.equals(d.trailingDelimiter()),
        endOfFileMarker(d.endOfFileMarker()));
  }

  /**
   * An optional end-of-file marker: one ASCII control character (such as DOS's 0x1A) that may be
   * the last byte of the file, after the last record's terminator. It is framing, not a record.
   */
  private static Byte endOfFileMarker(String text) {
    if (text == null) return null;
    if (text.length() != 1 || text.charAt(0) >= 0x20) {
      throw new IllegalArgumentException(
          "end_of_file_marker must be one ASCII control character, such as \"\\u001A\"");
    }
    if (text.charAt(0) == '\n' || text.charAt(0) == '\r') {
      throw new IllegalArgumentException("end_of_file_marker cannot be a line terminator");
    }
    return (byte) text.charAt(0);
  }

  private static UnknownFields unknownFields(JsonNode node) {
    if (node == null || node.isNull()) return new UnknownFields(UnknownFields.Policy.REFUSE, null);
    if (node.isObject()) {
      return new UnknownFields(
          UnknownFields.Policy.KEEP_IN,
          LayoutModels.read(node, KeepUnknownFieldsIn.class, UNKNOWN_FIELDS).keepIn());
    }
    return switch (node.isTextual() ? node.asText() : "") {
      case DROP -> new UnknownFields(UnknownFields.Policy.DROP, null);
      case REFUSE -> new UnknownFields(UnknownFields.Policy.REFUSE, null);
      default ->
          throw new IllegalArgumentException(
              UNKNOWN_FIELDS + " must be {keep_in: <field>}, 'drop' or 'refuse'");
    };
  }

  /** A setting named by a lower-case constant of {@code type}; {@code absent} when not given. */
  private static <E extends Enum<E>> E enumOf(Class<E> type, String value, E absent, String path) {
    return value == null ? absent : enumOf(type, value, path);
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
