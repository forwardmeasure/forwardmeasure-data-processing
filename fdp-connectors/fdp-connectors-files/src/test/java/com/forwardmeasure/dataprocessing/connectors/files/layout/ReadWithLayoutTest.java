package com.forwardmeasure.dataprocessing.connectors.files.layout;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.dataprocessing.api.steps.ReaderRefusal;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.zip.GZIPOutputStream;
import org.apache.beam.runners.direct.DirectRunner;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.RecordRows;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

/** {@link ReadWithLayout} on Beam's direct runner, over synthetic files written under target/. */
class ReadWithLayoutTest {

  static final String TAB_LAYOUT =
      """
      apiVersion: fdp.forwardmeasure.com/v1
      kind: SourceLayout
      metadata: {name: synthetic-screening, version: 1}
      encoding: {charset: ISO-8859-1, compression: %s}
      framing:
        kind: delimited
        delimited:
          field_delimiter: "\\t"
          record_terminator: "\\n"
          header: first_record
          quote: none
          null_literals: [""]
      identity: {fields: [UID]}
      unknown_fields: {keep_in: extra}
      record:
        type: object
        required: [UID, CATEGORY]
        properties:
          UID: {type: string, minLength: 1}
          "LAST NAME": {type: [string, "null"]}
          "E/I": {type: [string, "null"], enum: [E, I]}
          CATEGORY: {type: string}
          AGE: {type: [integer, "null"], minimum: 0}
      """;

  static final String OFAC_LAYOUT =
      """
      apiVersion: fdp.forwardmeasure.com/v1
      kind: SourceLayout
      metadata: {name: synthetic-sdn, version: 1}
      encoding: {charset: windows-1252}
      framing:
        kind: delimited
        delimited:
          field_delimiter: ","
          record_terminator: any
          header: {columns: [ent_num, name, type, remarks]}
          quote: '"'
          multi_line_records: true
          null_literals: ["-0-"]
      identity: {fields: [ent_num]}
      record:
        type: object
        required: [ent_num, name]
        properties:
          ent_num: {type: integer}
          name: {type: string}
          type: {type: [string, "null"]}
          remarks: {type: [string, "null"]}
      """;

  @Test
  void typedRowsAndEveryRefusalWithItsReason(TestInfo test) throws Exception {
    Path dir = dir(test);
    Path file = dir.resolve("screening.tsv");
    write(
        file,
        StandardCharsets.ISO_8859_1,
        "UID\tLAST NAME\tE/I\tCATEGORY\tAGE\tNOTES\n"
            + "1\tMüller\tI\tCRIME\t42\tfirst\n"
            + "2\t\tE\tTERROR\t\t\n"
            + "3\tShort\tI\tCRIME\n"
            + "4\tNoCategory\tI\t\t5\tx\n"
            + "5\tBadAge\tI\tCRIME\tforty\tx\n"
            + "6\tBadIndicator\tX\tCRIME\t1\tx\n"
            + "\n"
            + "7\tLast\tI\tPEP\t0\tend");
    Result result = run(dir, layout(TAB_LAYOUT, "none"), file, 1L << 20);
    assertEquals(
        List.of(
            "_offset="
                + offsetOf(file, "1\t")
                + " UID=1 LAST NAME=Müller E/I=I CATEGORY=CRIME AGE=42 extra={NOTES=first}",
            "_offset="
                + offsetOf(file, "2\t")
                + " UID=2 LAST NAME=null E/I=E CATEGORY=TERROR AGE=null extra={NOTES=null}",
            "_offset="
                + offsetOf(file, "7\t")
                + " UID=7 LAST NAME=Last E/I=I CATEGORY=PEP AGE=0 extra={NOTES=end}"),
        result.records);
    assertEquals(
        List.of(
            "empty_record field=null",
            "field_count_mismatch field=null",
            "invalid_integer field=AGE",
            "missing_required field=CATEGORY",
            "not_in_enum field=E/I"),
        result.refusedReasons);
  }

  /** Synthetic, in the shape of a customer master export: repeated columns, a trailing '|'. */
  static final String REPEATED_COLUMNS_LAYOUT =
      """
      apiVersion: fdp.forwardmeasure.com/v1
      kind: SourceLayout
      metadata: {name: synthetic-customers, version: 1}
      encoding: {charset: UTF-8, compression: %s}
      framing:
        kind: delimited
        delimited:
          field_delimiter: "|"
          header: first_record
          duplicate_headers: same_value
          trailing_delimiter: true
          quote: none
      identity: {fields: [ID]}
      record:
        type: object
        required: [ID, FULL_NAME]
        properties:
          ID: {type: integer}
          FULL_NAME: {type: string}
          COUNTRY: {type: [string, "null"]}
      """;

  @Test
  void repeatedColumnsMustAgreeAndATrailingDelimiterIsRequired(TestInfo test) throws Exception {
    Path dir = dir(test);
    Path file = dir.resolve("customers.psv");
    write(
        file,
        StandardCharsets.UTF_8,
        "ID|FULL_NAME|COUNTRY|FULL_NAME|COUNTRY|\n"
            + "1|Jane Roe|gb|Jane Roe|gb|\n"
            + "2|John Doe|fr|Jon Doe|fr|\n"
            + "3|Ann Lee|de|Ann Lee|de\n"
            + "4|Bo Chan||Bo Chan||\n"
            + "5|Cy Ode|nl|Cy Ode|be|\n");
    Result result = run(dir, layout(REPEATED_COLUMNS_LAYOUT, "none"), file, 1L << 20);
    assertEquals(
        List.of(
            "_offset=" + offsetOf(file, "1|") + " ID=1 FULL_NAME=Jane Roe COUNTRY=gb",
            "_offset=" + offsetOf(file, "4|") + " ID=4 FULL_NAME=Bo Chan COUNTRY=null"),
        result.records);
    assertEquals(
        List.of(
            "duplicate_column_differs field=COUNTRY",
            "duplicate_column_differs field=FULL_NAME",
            "no_trailing_delimiter field=null"),
        result.refusedReasons);
  }

  @Test
  void splitReadsEveryRecordExactlyOnce(TestInfo test) throws Exception {
    Path dir = dir(test);
    Path file = dir.resolve("many.tsv");
    StringBuilder text = new StringBuilder("UID\tLAST NAME\tE/I\tCATEGORY\tAGE\tNOTES\n");
    int n = 20_000;
    for (int i = 1; i <= n; i++) {
      text.append(i)
          .append("\tName")
          .append("x".repeat(i % 37))
          .append("\tI\tCRIME\t")
          .append(i % 90)
          .append("\tn\n");
    }
    write(file, StandardCharsets.ISO_8859_1, text.toString());
    Result split = run(dir.resolve("split"), layout(TAB_LAYOUT, "none"), file, 997);
    Result whole = run(dir.resolve("whole"), layout(TAB_LAYOUT, "none"), file, 1L << 30);
    assertEquals(n, split.records.size());
    assertEquals(0, split.refusedReasons.size());
    assertEquals(whole.records, split.records);
  }

  @Test
  void gzipFileIsReadWhole(TestInfo test) throws Exception {
    Path dir = dir(test);
    Path file = dir.resolve("screening.tsv.gz");
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (OutputStream gz = new GZIPOutputStream(bytes)) {
      gz.write(
          "UID\tLAST NAME\tE/I\tCATEGORY\tAGE\tNOTES\n1\tA\tI\tCRIME\t1\tn\n2\tB\tE\tPEP\t2\tn\n"
              .getBytes(StandardCharsets.ISO_8859_1));
    }
    Files.write(file, bytes.toByteArray());
    Result result = run(dir, layout(TAB_LAYOUT, "gzip"), file, 10);
    assertEquals(2, result.records.size());
    assertEquals(0, result.refusedReasons.size());
  }

  @Test
  void quotedMultiLineRecordsWithoutHeader(TestInfo test) throws Exception {
    Path dir = dir(test);
    Path file = dir.resolve("sdn.csv");
    write(
        file,
        Charset.forName("windows-1252"),
        "10,\"ACME, LTD\",-0-,\"line one\r\nline \"\"two\"\"\"\r\n"
            + "11,BETA,vessel,-0-\r\n"
            + "12,\"GAMMA\" x,-0-,-0-\r\n"
            + "13,DELTA,\"-0-\",€\r\n");
    Result result = run(dir, SourceLayout.parse(OFAC_LAYOUT), file, 4);
    assertEquals(
        List.of(
            "_offset=0 ent_num=10 name=ACME, LTD type=null remarks=line one\r\nline \"two\"",
            "_offset=" + offsetOf(file, "11,") + " ent_num=11 name=BETA type=vessel remarks=null",
            "_offset=" + offsetOf(file, "13,") + " ent_num=13 name=DELTA type=-0- remarks=€"),
        result.records);
    assertEquals(List.of("malformed_quote field=null"), result.refusedReasons);
  }

  @Test
  void anEndOfFileMarkerAfterTheLastRecordIsFramingAndNowhereElse(TestInfo test) throws Exception {
    Path dir = dir(test);
    Path file = dir.resolve("sdn.csv");
    String layout =
        OFAC_LAYOUT.replace(
            "null_literals: [\"-0-\"]",
            "null_literals: [\"-0- \"]\n    end_of_file_marker: \"\\u001A\"");
    write(
        file,
        StandardCharsets.US_ASCII,
        "10,\"ACME\",-0- ,-0- \r\n" + "\u001A\r\n" + "11,\"BETA\",vessel,-0- \r\n" + "\u001A");
    Result result = run(dir, SourceLayout.parse(layout), file, 1 << 20);
    assertEquals(
        List.of(
            "_offset=0 ent_num=10 name=ACME type=null remarks=null",
            "_offset=" + offsetOf(file, "11,") + " ent_num=11 name=BETA type=vessel remarks=null"),
        result.records);
    // the marker in the middle of the file, ended by a terminator, is a record and is refused
    assertEquals(List.of("field_count_mismatch field=null"), result.refusedReasons);
    assertThrows(
        IllegalArgumentException.class,
        () ->
            SourceLayout.parse(
                OFAC_LAYOUT.replace("null_literals: [\"-0-\"]", "end_of_file_marker: x")));
  }

  static final String XML_LAYOUT =
      """
      apiVersion: fdp.forwardmeasure.com/v1
      kind: SourceLayout
      metadata: {name: synthetic-list-xml, version: 1}
      encoding: {charset: UTF-8}
      framing:
        kind: xml
        xml: {record_element: entry, namespace: "urn:example:list"}
      identity: {fields: [uid]}
      record:
        type: object
        required: [uid, lastName]
        properties:
          uid: {type: integer}
          lastName: {type: string}
          firstName: {type: [string, "null"]}
          status: {type: [string, "null"], xml: {attribute: true}}
          programs:
            type: [array, "null"]
            xml: {name: programList, wrapped: true}
            items: {type: string, xml: {name: program}}
          akas:
            type: [array, "null"]
            xml: {name: akaList, wrapped: true}
            items:
              type: object
              additionalProperties: {type: string}
          ids:
            type: [array, "null"]
            xml: {name: idList, wrapped: true}
            items: {type: string, contentMediaType: application/json}
          vessel:
            type: [object, "null"]
            xml: {name: vesselInfo}
            additionalProperties: false
            properties:
              callSign: {type: [string, "null"]}
              tonnage: {type: [integer, "null"]}
          remark:
            type: [array, "null"]
            items: {type: string}
      unknown_fields: refuse
      """;

  @Test
  void xmlRecordsBecomeNestedRowsAndEveryRefusalHasItsPath(TestInfo test) throws Exception {
    Path dir = dir(test);
    Path file = dir.resolve("list.xml");
    write(
        file,
        StandardCharsets.UTF_8,
        """
        <?xml version="1.0" standalone="yes"?>
        <list xmlns="urn:example:list">
          <info><count>4</count></info>
          <entry status="active">
            <uid>1</uid>
            <lastName>Exämple &amp; Co</lastName>
            <programList><program>P1</program><program>P2</program></programList>
            <akaList>
              <aka><category>strong</category><lastName>EXCO</lastName></aka>
              <aka><category>weak</category><lastName><![CDATA[E&C]]></lastName></aka>
            </akaList>
            <idList>
              <id><idType>Passport</idType><idNumber>P1</idNumber></id>
              <id><idType>Gender</idType><idNumber>Male</idNumber></id>
            </idList>
            <vesselInfo><callSign>ABC1</callSign><tonnage>900</tonnage></vesselInfo>
            <remark>one</remark>
            <remark>two</remark>
          </entry>
          <entry><uid>2</uid><lastName>Second</lastName><firstName>A</firstName></entry>
          <entry><uid>3</uid><lastName>Third</lastName><vesselInfo><tonnage>lots</tonnage></vesselInfo></entry>
          <entry><uid>4</uid><lastName>Fourth</lastName><colour>blue</colour></entry>
          <entry><uid>5</uid></entry>
          <entry><uid>6</uid><lastName>A</lastName><lastName>B</lastName></entry>
        </list>
        """);
    Result result = run(dir, SourceLayout.parse(XML_LAYOUT), file, 1 << 20);
    assertEquals(2, result.records.size(), () -> String.valueOf(result.records));
    String first = result.records.get(0);
    assertTrue(first.contains(" uid=1 lastName=Exämple & Co firstName=null status=active"), first);
    assertTrue(first.contains(" programs=[P1, P2]"), first);
    assertTrue(
        first.contains(" akas=[{category=strong, lastName=EXCO}, {category=weak, lastName=E&C}]"),
        first);
    assertTrue(
        first.contains(
            " ids=[{\"idType\":\"Passport\",\"idNumber\":\"P1\"},"
                + " {\"idType\":\"Gender\",\"idNumber\":\"Male\"}]"),
        first);
    assertTrue(first.contains("callSign: \"ABC1\""), first);
    assertTrue(first.contains(" remark=[one, two]"), first);
    assertTrue(
        result
            .records
            .get(1)
            .contains(" uid=2 lastName=Second firstName=A status=null programs=null"),
        result.records.get(1));
    assertEquals(
        List.of(
            "invalid_integer field=vessel.tonnage",
            "missing_required field=lastName",
            "repeated_element field=lastName",
            "unknown_element field=colour"),
        result.refusedReasons.stream().sorted().toList());
  }

  @Test
  void xmlLayoutsAreCheckedWhenParsed() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            SourceLayout.parse(
                XML_LAYOUT.replace("record_element: entry", "record_element: x:entry")));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            SourceLayout.parse(
                XML_LAYOUT.replace(
                    "xml: {name: vesselInfo}\n      additionalProperties: false",
                    "xml: {name: vesselInfo}")));
    // nested fields are for XML: a delimited record stays flat
    assertThrows(
        IllegalArgumentException.class,
        () ->
            SourceLayout.parse(
                OFAC_LAYOUT.replace(
                    "remarks: {type: [string, \"null\"]}",
                    "remarks: {type: array, items: {type: string}}")));
    // JSON text is a string, and the only content media type
    for (String bad :
        List.of(
            "{type: integer, contentMediaType: application/json}",
            "{type: string, contentMediaType: text/csv}",
            "{type: string, contentMediaType: application/json, pattern: x}")) {
      assertThrows(
          IllegalArgumentException.class,
          () ->
              SourceLayout.parse(
                  XML_LAYOUT.replace(
                      "items: {type: string, contentMediaType: application/json}",
                      "items: " + bad)),
          bad);
    }
  }

  @Test
  void aDifferentFileFailsTheRunBeforeAnyRecord(TestInfo test) throws Exception {
    Path dir = dir(test);
    Path file = dir.resolve("screening.tsv");
    write(
        file,
        StandardCharsets.ISO_8859_1,
        "UID\tLAST NAME\tE/I\tCATEGORY\tAGE\tNOTES\n1\tA\tI\tCRIME\t1\tn\n");
    Pipeline p = Pipeline.create(options());
    p.apply(ReadWithLayout.of(layout(TAB_LAYOUT, "none"), file.toString(), "0".repeat(64)));
    Exception failure = assertThrows(Exception.class, () -> p.run().waitUntilFinish());
    assertTrue(
        Stream.iterate((Throwable) failure, t -> t != null, Throwable::getCause)
            .anyMatch(
                t -> String.valueOf(t.getMessage()).contains("does not have the pinned SHA-256")),
        () -> String.valueOf(failure));
  }

  @Test
  void aDuplicateRuleThatDropsValuesDoesNotExist() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            layout(
                REPEATED_COLUMNS_LAYOUT.replace(
                    "duplicate_headers: same_value", "duplicate_headers: first_wins"),
                "none"));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            layout(
                REPEATED_COLUMNS_LAYOUT.replace(
                    "trailing_delimiter: true", "trailing_delimiter: \"yes\""),
                "none"));
  }

  @Test
  void layoutsAreCheckedWhenParsed() {
    assertThrows(
        IllegalArgumentException.class,
        () -> SourceLayout.parse(TAB_LAYOUT.formatted("none").replace("ISO-8859-1", "UTF-16")));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            SourceLayout.parse(
                TAB_LAYOUT.formatted("none").replace("kind: delimited", "kind: fixed_width")));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            SourceLayout.parse(
                TAB_LAYOUT.formatted("none").replace("minLength: 1", "minLength: 1, oneOf: []")));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            SourceLayout.parse(
                TAB_LAYOUT
                    .formatted("none")
                    .replace(
                        "AGE: {type: [integer, \"null\"], minimum: 0}",
                        "AGE: {type: [integer, \"null\"], minimum: 0, pattern: x}")));
  }

  // ------------------------------------------------------------------ harness

  record Result(List<String> records, List<String> refusedReasons) {}

  static SourceLayout layout(String template, String compression) {
    return SourceLayout.parse(template.formatted(compression));
  }

  static PipelineOptions options() {
    PipelineOptions options = PipelineOptionsFactory.create();
    options.setRunner(DirectRunner.class);
    return options;
  }

  static Result run(Path dir, SourceLayout layout, Path file, long splitBytes) throws Exception {
    Files.createDirectories(dir);
    Pipeline p = Pipeline.create(options());
    PCollectionTuple read =
        p.apply(
            ReadWithLayout.of(layout, file.toString(), sha256(file)).withSplitBytes(splitBytes));
    write(
        read.get(ReadWithLayout.RECORDS),
        dir.resolve("records").toString(),
        ReadWithLayoutTest::formatRecord);
    write(
        read.get(ReadWithLayout.REFUSED),
        dir.resolve("refused").toString(),
        r -> {
          ReaderRefusal refusal = RecordRows.read(r, ReaderRefusal.class);
          return refusal.reason() + " field=" + refusal.field();
        });
    p.run().waitUntilFinish();
    return new Result(lines(dir, "records"), lines(dir, "refused"));
  }

  static String formatRecord(Row row) {
    StringBuilder s =
        new StringBuilder("_offset=").append(row.getInt64(ReadWithLayout.OFFSET_FIELD));
    for (org.apache.beam.sdk.schemas.Schema.Field f : row.getSchema().getFields()) {
      if (f.getName().startsWith("_")) continue;
      Object v = row.getValue(f.getName());
      s.append(' ')
          .append(f.getName())
          .append('=')
          .append(v instanceof java.util.Map<?, ?> m ? new java.util.TreeMap<>(m) : v);
    }
    return s.toString();
  }

  static void write(
      PCollection<Row> rows,
      String prefix,
      org.apache.beam.sdk.transforms.SerializableFunction<Row, String> format) {
    rows.apply(
            "Format" + prefix.hashCode(), MapElements.into(TypeDescriptors.strings()).via(format))
        .apply("Write" + prefix.hashCode(), TextIO.write().to(prefix).withSuffix(".txt"));
  }

  static List<String> lines(Path dir, String prefix) throws IOException {
    List<String> out = new ArrayList<>();
    try (Stream<Path> files = Files.list(dir)) {
      for (Path f :
          files.filter(f -> f.getFileName().toString().startsWith(prefix + "-")).toList()) {
        out.addAll(Files.readAllLines(f, StandardCharsets.UTF_8));
      }
    }
    // a record's text may itself hold line breaks; rejoin by the record marker
    List<String> joined = new ArrayList<>();
    for (String line : out) {
      if (prefix.equals("records") && !line.startsWith("_offset=") && !joined.isEmpty()) {
        joined.set(joined.size() - 1, joined.get(joined.size() - 1) + "\r\n" + line);
      } else {
        joined.add(line);
      }
    }
    joined.sort(
        Comparator.comparingLong(ReadWithLayoutTest::offsetKey)
            .thenComparing(Comparator.naturalOrder()));
    return joined;
  }

  private static long offsetKey(String line) {
    if (!line.startsWith("_offset=")) return 0;
    int end = line.indexOf(' ');
    return Long.parseLong(line.substring("_offset=".length(), end < 0 ? line.length() : end));
  }

  static Path dir(TestInfo test) throws IOException {
    Path dir =
        Path.of("target", "layout-tests", test.getTestMethod().orElseThrow().getName())
            .toAbsolutePath();
    if (Files.exists(dir)) {
      try (Stream<Path> walk = Files.walk(dir)) {
        for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) Files.delete(p);
      }
    }
    Files.createDirectories(dir);
    return dir;
  }

  static void write(Path file, Charset charset, String text) throws IOException {
    Files.write(file, text.getBytes(charset));
  }

  static long offsetOf(Path file, String marker) throws IOException {
    String text = new String(Files.readAllBytes(file), StandardCharsets.ISO_8859_1);
    int at = text.indexOf("\n" + marker);
    return at + 1;
  }

  static String sha256(Path file) throws Exception {
    MessageDigest digest = MessageDigest.getInstance("SHA-256");
    try (var in = Files.newInputStream(file)) {
      byte[] buffer = new byte[1 << 20];
      int n;
      while ((n = in.read(buffer)) > 0) digest.update(buffer, 0, n);
    }
    return HexFormat.of().formatHex(digest.digest());
  }

  @SuppressWarnings("unused")
  private static String joinLines(List<String> lines) {
    return lines.stream().collect(Collectors.joining("\n"));
  }
}
