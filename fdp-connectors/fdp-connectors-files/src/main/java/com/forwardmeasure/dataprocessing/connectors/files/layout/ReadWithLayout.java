package com.forwardmeasure.dataprocessing.connectors.files.layout;

import com.forwardmeasure.dataprocessing.connectors.files.layout.DelimitedRecords.MalformedQuote;
import com.forwardmeasure.dataprocessing.connectors.files.layout.DelimitedRecords.RawField;
import com.forwardmeasure.dataprocessing.connectors.files.layout.DelimitedRecords.RawRecord;
import com.forwardmeasure.dataprocessing.connectors.files.layout.DelimitedRecords.Scanner;
import com.forwardmeasure.dataprocessing.connectors.files.layout.SourceLayout.Bom;
import com.forwardmeasure.dataprocessing.connectors.files.layout.SourceLayout.Compression;
import com.forwardmeasure.dataprocessing.connectors.files.layout.SourceLayout.DuplicateHeaders;
import com.forwardmeasure.dataprocessing.connectors.files.layout.SourceLayout.HeaderKind;
import com.forwardmeasure.dataprocessing.connectors.files.layout.SourceLayout.UnknownFields;
import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.ReadableByteChannel;
import java.nio.channels.SeekableByteChannel;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.zip.GZIPInputStream;
import org.apache.beam.sdk.coders.SerializableCoder;
import org.apache.beam.sdk.io.FileSystems;
import org.apache.beam.sdk.io.fs.ResourceId;
import org.apache.beam.sdk.io.range.OffsetRange;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Redistribute;
import org.apache.beam.sdk.transforms.splittabledofn.OffsetRangeTracker;
import org.apache.beam.sdk.transforms.splittabledofn.RestrictionTracker;
import org.apache.beam.sdk.values.PBegin;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;

/**
 * Reads a file as typed rows by its {@link SourceLayout}.
 *
 * <ul>
 *   <li><b>Pinned.</b> The file's SHA-256 is checked before any record is read; a different file
 *       fails the run, and no record of it is emitted.
 *   <li><b>Parallel.</b> An uncompressed file without multi-line records is split into byte ranges.
 *       Each range reads the records that start inside it, realigned to the byte after a line feed,
 *       as Beam's own text source does. A compressed file, or one whose quoted fields may hold line
 *       breaks, is read by one reader and then redistributed, so everything after the read is
 *       parallel.
 *   <li><b>Accounted for.</b> Every record is either a typed row on {@link #RECORDS} or a refused
 *       record on {@link #REFUSED} with its reason code, field, position and raw text. Nothing is
 *       dropped and nothing is coerced.
 * </ul>
 *
 * <p>Each typed row carries {@value #SOURCE_FIELD} (the file) and {@value #OFFSET_FIELD} (the
 * record's byte offset), so any later outcome can name the record it came from.
 */
public final class ReadWithLayout extends PTransform<PBegin, PCollectionTuple> {
  private static final long serialVersionUID = 1L;

  public static final TupleTag<Row> RECORDS = new TupleTag<>("main") {};
  public static final TupleTag<Row> REFUSED = new TupleTag<>("refused") {};

  public static final String SOURCE_FIELD = "_source";
  public static final String OFFSET_FIELD = "_offset";

  /** The refused output: one row per record that could not be read as the layout says. */
  public static final Schema REFUSED_SCHEMA =
      Schema.builder()
          .addStringField("source")
          .addInt64Field("offset")
          .addStringField("reason")
          .addNullableField("field", FieldType.STRING)
          .addStringField("detail")
          .addStringField("raw")
          .build();

  /** Default byte range per reader: 64 MiB. */
  public static final long DEFAULT_SPLIT_BYTES = 64L << 20;

  private static final byte[] UTF8_BOM = {(byte) 0xEF, (byte) 0xBB, (byte) 0xBF};

  private final SourceLayout layout;
  private final String input;
  private final String sha256;
  private final long splitBytes;

  private ReadWithLayout(SourceLayout layout, String input, String sha256, long splitBytes) {
    this.layout = layout;
    this.input = input;
    this.sha256 = sha256 == null ? null : sha256.toLowerCase(Locale.ROOT);
    this.splitBytes = splitBytes;
  }

  /**
   * Reads {@code input} (any address Beam's {@link FileSystems} can open) by {@code layout}. The
   * file must have the SHA-256 given.
   */
  public static ReadWithLayout of(SourceLayout layout, String input, String sha256) {
    if (sha256 == null || !sha256.matches("(?i)[0-9a-f]{64}")) {
      throw new IllegalArgumentException("input sha256 must be 64 hexadecimal digits");
    }
    return new ReadWithLayout(layout, input, sha256, DEFAULT_SPLIT_BYTES);
  }

  /** Sets the byte range each parallel reader starts with. */
  public ReadWithLayout withSplitBytes(long bytes) {
    if (bytes < 1) throw new IllegalArgumentException("split bytes must be positive");
    return new ReadWithLayout(layout, input, sha256, bytes);
  }

  /** The schema of the typed rows this read produces. */
  public Schema recordSchema() {
    return Columns.resolve(layout, input).outputSchema;
  }

  @Override
  public PCollectionTuple expand(PBegin begin) {
    Columns columns = Columns.resolve(layout, input);
    Converter converter = new Converter(layout, columns);
    PCollection<InputFile> verified =
        begin
            .apply(
                "Input",
                Create.of(new InputFile(input, sha256, -1))
                    .withCoder(SerializableCoder.of(InputFile.class)))
            .apply("VerifyDigest", ParDo.of(new VerifyDigestFn()))
            .setCoder(SerializableCoder.of(InputFile.class));
    DoFn<InputFile, Row> reader =
        layout.splittable() ? new ReadRangesFn(converter, splitBytes) : new ReadWholeFn(converter);
    PCollectionTuple read =
        verified.apply(
            "ReadRecords", ParDo.of(reader).withOutputTags(RECORDS, TupleTagList.of(REFUSED)));
    PCollection<Row> records = read.get(RECORDS).setRowSchema(columns.outputSchema);
    PCollection<Row> refused = read.get(REFUSED).setRowSchema(REFUSED_SCHEMA);
    if (!layout.splittable()) {
      records = records.apply("Redistribute", Redistribute.arbitrarily());
      refused = refused.apply("RedistributeRefused", Redistribute.arbitrarily());
    }
    return PCollectionTuple.of(RECORDS, records).and(REFUSED, refused);
  }

  // ------------------------------------------------------------------ file and digest

  /** The input file: its address, its expected SHA-256, and its size once verified. */
  record InputFile(String spec, String sha256, long size) implements Serializable {}

  static final class VerifyDigestFn extends DoFn<InputFile, InputFile> {
    private static final long serialVersionUID = 1L;

    @ProcessElement
    public void process(@Element InputFile file, OutputReceiver<InputFile> out) throws IOException {
      MessageDigest digest = sha256Digest();
      long size = 0;
      try (ReadableByteChannel channel = open(file.spec())) {
        ByteBuffer buffer = ByteBuffer.allocate(1 << 20);
        int n;
        while ((n = channel.read(buffer)) != -1) {
          if (n == 0) continue;
          buffer.flip();
          digest.update(buffer);
          buffer.clear();
          size += n;
        }
      }
      String actual = HexFormat.of().formatHex(digest.digest());
      if (!actual.equals(file.sha256())) {
        throw new IllegalStateException(
            "Source "
                + file.spec()
                + " does not have the pinned SHA-256: expected "
                + file.sha256()
                + ", found "
                + actual
                + ". No record of it was read.");
      }
      out.output(new InputFile(file.spec(), file.sha256(), size));
    }
  }

  private static MessageDigest sha256Digest() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException ex) {
      throw new IllegalStateException("SHA-256 is not available", ex);
    }
  }

  static ReadableByteChannel open(String spec) throws IOException {
    ResourceId id = FileSystems.matchNewResource(spec, false);
    return FileSystems.open(id);
  }

  // ------------------------------------------------------------------ readers

  /** Reads the records that start inside its byte range. */
  @DoFn.BoundedPerElement
  static final class ReadRangesFn extends DoFn<InputFile, Row> {
    private static final long serialVersionUID = 1L;
    private final Converter converter;
    private final long splitBytes;

    ReadRangesFn(Converter converter, long splitBytes) {
      this.converter = converter;
      this.splitBytes = splitBytes;
    }

    @Setup
    public void setup() {
      converter.setup();
    }

    @GetInitialRestriction
    public OffsetRange initialRestriction(@Element InputFile file) {
      return new OffsetRange(0, file.size());
    }

    @SplitRestriction
    public void splitRestriction(@Restriction OffsetRange range, OutputReceiver<OffsetRange> out) {
      for (long from = range.getFrom(); from < range.getTo(); from += splitBytes) {
        out.output(new OffsetRange(from, Math.min(range.getTo(), from + splitBytes)));
      }
    }

    @NewTracker
    public OffsetRangeTracker newTracker(@Restriction OffsetRange range) {
      return new OffsetRangeTracker(range);
    }

    @GetRestrictionCoder
    public org.apache.beam.sdk.coders.Coder<OffsetRange> restrictionCoder() {
      return OffsetRange.Coder.of();
    }

    @GetSize
    public double size(@Restriction OffsetRange range) {
      return range.getTo() - range.getFrom();
    }

    @ProcessElement
    public void process(
        @Element InputFile file,
        RestrictionTracker<OffsetRange, Long> tracker,
        MultiOutputReceiver out)
        throws IOException {
      long from = tracker.currentRestriction().getFrom();
      try (ReadableByteChannel channel = open(file.spec())) {
        if (!(channel instanceof SeekableByteChannel seekable)) {
          throw new IllegalStateException(
              "Source "
                  + file.spec()
                  + " cannot be read by byte range: its channel is not seekable");
        }
        long position = from == 0 ? 0 : from - 1;
        seekable.position(position);
        Scanner scanner =
            new Scanner(Channels.newInputStream(seekable), position, converter.layout.delimited());
        if (from > 0) scanner.skipPastNextLineFeed();
        while (true) {
          long start = scanner.position();
          if (!tracker.tryClaim(start)) return;
          RawRecord record = scanner.next();
          if (record == null) {
            tracker.tryClaim(Long.MAX_VALUE);
            return;
          }
          converter.handle(file.spec(), record, out);
        }
      }
    }
  }

  /** Reads the whole file with one reader: compressed files, and multi-line records. */
  static final class ReadWholeFn extends DoFn<InputFile, Row> {
    private static final long serialVersionUID = 1L;
    private final Converter converter;

    ReadWholeFn(Converter converter) {
      this.converter = converter;
    }

    @Setup
    public void setup() {
      converter.setup();
    }

    @ProcessElement
    public void process(@Element InputFile file, MultiOutputReceiver out) throws IOException {
      try (InputStream in = Columns.openStream(file.spec(), converter.layout)) {
        Scanner scanner = new Scanner(in, 0, converter.layout.delimited());
        RawRecord record;
        while ((record = scanner.next()) != null) converter.handle(file.spec(), record, out);
      }
    }
  }

  // ------------------------------------------------------------------ columns

  /** Column names and where each property and unknown column is in a record. */
  static final class Columns implements Serializable {
    private static final long serialVersionUID = 1L;
    final int count;
    final int[] propertyColumn; // per record property: its column index, or -1 if absent
    final List<String> unknownNames;
    final int[] unknownColumn;
    final Schema outputSchema;

    private Columns(
        int count,
        int[] propertyColumn,
        List<String> unknownNames,
        int[] unknownColumn,
        Schema outputSchema) {
      this.count = count;
      this.propertyColumn = propertyColumn;
      this.unknownNames = unknownNames;
      this.unknownColumn = unknownColumn;
      this.outputSchema = outputSchema;
    }

    static Columns resolve(SourceLayout layout, String input) {
      List<String> names = headerNames(layout, input);
      List<Integer> kept = new ArrayList<>();
      List<String> keptNames = new ArrayList<>();
      Map<String, Integer> occurrences = new HashMap<>();
      for (int i = 0; i < names.size(); i++) {
        String name = names.get(i);
        int seen = occurrences.merge(name, 1, Integer::sum);
        if (seen > 1) {
          DuplicateHeaders rule = layout.delimited().duplicateHeaders();
          if (rule == DuplicateHeaders.REFUSE) {
            throw new IllegalArgumentException(
                "Column '" + name + "' appears more than once in " + input);
          }
          if (rule == DuplicateHeaders.FIRST_WINS) continue;
          name = name + "_" + seen;
        }
        kept.add(i);
        keptNames.add(name);
      }
      RecordSchema record = layout.record();
      Map<String, Integer> columnOf = new LinkedHashMap<>();
      for (int k = 0; k < keptNames.size(); k++) columnOf.put(keptNames.get(k), kept.get(k));

      int[] propertyColumn = new int[record.fields().size()];
      for (int f = 0; f < record.fields().size(); f++) {
        RecordSchema.Field field = record.fields().get(f);
        Integer column = columnOf.get(field.name());
        if (column == null && field.required()) {
          throw new IllegalArgumentException(
              "Required field '"
                  + field.name()
                  + "' is not a column of "
                  + input
                  + " (columns: "
                  + keptNames
                  + ")");
        }
        propertyColumn[f] = column == null ? -1 : column;
      }
      List<String> unknownNames = new ArrayList<>();
      List<Integer> unknownColumns = new ArrayList<>();
      for (Map.Entry<String, Integer> e : columnOf.entrySet()) {
        if (!record.has(e.getKey())) {
          unknownNames.add(e.getKey());
          unknownColumns.add(e.getValue());
        }
      }
      UnknownFields unknown = layout.unknownFields();
      if (!unknownNames.isEmpty() && unknown.policy() == UnknownFields.Policy.REFUSE) {
        throw new IllegalArgumentException(
            input
                + " has columns the layout does not name, and unknown_fields is 'refuse': "
                + unknownNames);
      }
      Schema.Builder schema = Schema.builder();
      for (Schema.Field f : record.beamSchema().getFields()) schema.addField(f);
      if (unknown.policy() == UnknownFields.Policy.KEEP_IN) {
        schema.addField(
            unknown.keepIn(), FieldType.map(FieldType.STRING, FieldType.STRING.withNullable(true)));
      } else {
        unknownNames.clear();
        unknownColumns.clear();
      }
      if (record.has(SOURCE_FIELD) || record.has(OFFSET_FIELD)) {
        throw new IllegalArgumentException(
            "Record fields '"
                + SOURCE_FIELD
                + "' and '"
                + OFFSET_FIELD
                + "' are reserved for the record's origin");
      }
      schema.addStringField(SOURCE_FIELD).addInt64Field(OFFSET_FIELD);
      return new Columns(
          names.size(),
          propertyColumn,
          List.copyOf(unknownNames),
          unknownColumns.stream().mapToInt(Integer::intValue).toArray(),
          schema.build());
    }

    private static List<String> headerNames(SourceLayout layout, String input) {
      SourceLayout.Delimited d = layout.delimited();
      if (d.header() == HeaderKind.NONE) {
        if (!d.columns().isEmpty()) return d.columns();
        return layout.record().fields().stream().map(RecordSchema.Field::name).toList();
      }
      try (InputStream in = openStream(input, layout)) {
        RawRecord header = new Scanner(in, 0, d).next();
        if (header == null)
          throw new IllegalArgumentException(input + " is empty: it has no header record");
        byte[] bytes = header.bytes();
        if (startsWithBom(bytes, layout)) {
          if (layout.encoding().bom() == Bom.REFUSE) {
            throw new IllegalArgumentException(
                input + " starts with a byte order mark, and encoding.bom is 'refuse'");
          }
          if (layout.encoding().bom() == Bom.STRIP)
            bytes = java.util.Arrays.copyOfRange(bytes, 3, bytes.length);
        }
        String text = strictDecoder(layout).decode(ByteBuffer.wrap(bytes)).toString();
        List<String> names = new ArrayList<>();
        for (RawField f : DelimitedRecords.split(text, d))
          names.add(DelimitedRecords.trim(f.value(), d.trim()));
        return names;
      } catch (IOException ex) {
        throw new IllegalArgumentException(
            "Cannot read the header of " + input + ": " + ex.getMessage(), ex);
      } catch (MalformedQuote ex) {
        throw new IllegalArgumentException(
            "The header of " + input + " is not well quoted: " + ex.getMessage(), ex);
      }
    }

    static InputStream openStream(String spec, SourceLayout layout) throws IOException {
      InputStream in = Channels.newInputStream(open(spec));
      return layout.encoding().compression() == Compression.GZIP
          ? new GZIPInputStream(in, 1 << 16)
          : in;
    }
  }

  static boolean startsWithBom(byte[] bytes, SourceLayout layout) {
    return layout.encoding().javaCharset().equals(StandardCharsets.UTF_8)
        && bytes.length >= 3
        && bytes[0] == UTF8_BOM[0]
        && bytes[1] == UTF8_BOM[1]
        && bytes[2] == UTF8_BOM[2];
  }

  static CharsetDecoder strictDecoder(SourceLayout layout) {
    return layout
        .encoding()
        .javaCharset()
        .newDecoder()
        .onMalformedInput(CodingErrorAction.REPORT)
        .onUnmappableCharacter(CodingErrorAction.REPORT);
  }

  // ------------------------------------------------------------------ conversion

  /** Turns one raw record into a typed row or a refused record. */
  static final class Converter implements Serializable {
    private static final long serialVersionUID = 1L;
    final SourceLayout layout;
    final Columns columns;
    private final Set<String> nullLiterals;
    private transient CharsetDecoder decoder;

    Converter(SourceLayout layout, Columns columns) {
      this.layout = layout;
      this.columns = columns;
      this.nullLiterals = new HashSet<>(layout.delimited().nullLiterals());
    }

    void setup() {
      decoder = strictDecoder(layout);
    }

    void handle(String source, RawRecord record, DoFn.MultiOutputReceiver out) {
      byte[] bytes = record.bytes();
      boolean first = record.offset() == 0;
      if (first && layout.delimited().header() == HeaderKind.FIRST_RECORD) return; // the header
      if (first && startsWithBom(bytes, layout)) {
        switch (layout.encoding().bom()) {
          case STRIP -> bytes = java.util.Arrays.copyOfRange(bytes, 3, bytes.length);
          case KEEP -> {}
          case REFUSE -> {
            refuse(
                out,
                source,
                record.offset(),
                "byte_order_mark",
                null,
                "the file starts with a byte order mark",
                latin1(bytes));
            return;
          }
        }
      }
      String text;
      try {
        text = decoder.reset().decode(ByteBuffer.wrap(bytes)).toString();
      } catch (CharacterCodingException ex) {
        refuse(
            out,
            source,
            record.offset(),
            "undecodable_bytes",
            null,
            "bytes are not valid " + layout.encoding().charset() + "; raw shows them as ISO-8859-1",
            latin1(bytes));
        return;
      }
      if (record.terminatorMissingCr()) {
        refuse(
            out,
            source,
            record.offset(),
            "missing_carriage_return",
            null,
            "record ends in a line feed without a carriage return",
            text);
        return;
      }
      if (text.isEmpty()) {
        refuse(
            out,
            source,
            record.offset(),
            "empty_record",
            null,
            "the record has no characters",
            text);
        return;
      }
      List<RawField> fields;
      try {
        fields = DelimitedRecords.split(text, layout.delimited());
      } catch (MalformedQuote ex) {
        refuse(out, source, record.offset(), "malformed_quote", null, ex.getMessage(), text);
        return;
      }
      if (fields.size() != columns.count) {
        refuse(
            out,
            source,
            record.offset(),
            "field_count_mismatch",
            null,
            "expected " + columns.count + " fields, found " + fields.size(),
            text);
        return;
      }
      RecordSchema schema = layout.record();
      Row.Builder row = Row.withSchema(columns.outputSchema);
      List<RecordSchema.Field> properties = schema.fields();
      for (int f = 0; f < properties.size(); f++) {
        int column = columns.propertyColumn[f];
        String raw = column < 0 ? null : value(fields.get(column));
        try {
          row.addValue(schema.convert(properties.get(f), raw));
        } catch (RecordSchema.Refusal refusal) {
          refuse(
              out,
              source,
              record.offset(),
              refusal.reason(),
              refusal.field(),
              refusal.getMessage(),
              text);
          return;
        }
      }
      if (layout.unknownFields().policy() == UnknownFields.Policy.KEEP_IN) {
        Map<String, String> unknown = new LinkedHashMap<>();
        for (int u = 0; u < columns.unknownNames.size(); u++) {
          unknown.put(columns.unknownNames.get(u), value(fields.get(columns.unknownColumn[u])));
        }
        row.addValue(unknown);
      }
      row.addValue(source).addValue(record.offset());
      out.get(RECORDS).output(row.build());
    }

    private String value(RawField field) {
      String value = DelimitedRecords.trim(field.value(), layout.delimited().trim());
      return !field.quoted() && nullLiterals.contains(value) ? null : value;
    }

    private static void refuse(
        DoFn.MultiOutputReceiver out,
        String source,
        long offset,
        String reason,
        String field,
        String detail,
        String raw) {
      out.get(REFUSED)
          .output(
              Row.withSchema(REFUSED_SCHEMA)
                  .addValues(source, offset, reason, field, detail, raw)
                  .build());
    }

    private static String latin1(byte[] bytes) {
      return new String(bytes, StandardCharsets.ISO_8859_1);
    }
  }
}
