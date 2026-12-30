package com.forwardmeasure.dataprocessing.transforms;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.dataprocessing.api.RecordOrigin;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecordProfile;
import com.forwardmeasure.dataprocessing.api.steps.ReaderRefusal;
import com.forwardmeasure.dataprocessing.api.steps.RefusedRecordRow;
import com.forwardmeasure.dataprocessing.api.steps.SinkRejection;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.RecordRows;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.junit.jupiter.api.Test;

/** The refused outputs of a reader, a mapping step and a sink, as one set of refused records. */
class RefusedRecordsTest {

  /** A reader's refused output, as ReadWithLayout makes it. */
  static final Schema READER = RecordRows.schema(ReaderRefusal.class);

  /** A sink's refused output, as WriteWithConstraints makes it. */
  static final Schema SINK = RecordRows.schema(SinkRejection.class);

  /** A record of the synthetic source at {@code offset}, with one cell. */
  static String record(long offset, String cell, Object value) {
    Map<String, Object> cells = new LinkedHashMap<>();
    cells.put(RecordOrigin.SOURCE, "gs://synthetic/source.tsv");
    cells.put(RecordOrigin.OFFSET, offset);
    if (cell != null) cells.put(cell, value);
    return ContractJson.object(cells).toString();
  }

  static RefusedRecordRow refused(Row row) {
    return RecordRows.read(row, RefusedRecordRow.class);
  }

  @Test
  void everyRefusalBecomesOneRecordNamingItsStepItsPlaceAndTheRecord() {
    Pipeline p = Pipeline.create(PipelineOptionsFactory.create());
    Map<String, PCollection<Row>> inputs = new LinkedHashMap<>();
    inputs.put(
        "ReadSource",
        p.apply(
            "Reader",
            Create.of(
                    RecordRows.row(
                        new ReaderRefusal(
                            "gs://synthetic/source.tsv",
                            4096L,
                            "unterminated_quote",
                            null,
                            "the quote opened at column 3 is never closed",
                            "synthetic-1\t\"open")))
                .withRowSchema(READER)));
    inputs.put(
        "Entities",
        p.apply(
            "Mapping",
            Create.of(
                    Refusals.row(
                        record(8192, "dob", "31/02/1970"),
                        "date_unparsable",
                        "dob",
                        "'31/02/1970' is not a date"))
                .withRowSchema(Refusals.SCHEMA)));
    inputs.put(
        "Graph",
        p.apply(
            "Sink",
            Create.of(
                    RecordRows.row(
                        new SinkRejection(
                            "Graph",
                            "itineris",
                            "mapper-parsing exception",
                            "e-1",
                            null,
                            null,
                            record(12288, null, null),
                            3)),
                    RecordRows.row(
                        new SinkRejection(
                            "Graph", "itineris", "missing_id", null, null, "no id", null, 0)))
                .withRowSchema(SINK)));
    PCollection<Row> refused = RefusedRecords.expand("Refused", inputs);
    PAssert.that(refused)
        .satisfies(
            rows -> {
              Map<String, RefusedRecordRow> byStep = new LinkedHashMap<>();
              List<RefusedRecordRow> graph = new ArrayList<>();
              for (Row row : rows) {
                RefusedRecordRow r = refused(row);
                if (r.step().equals("Graph")) graph.add(r);
                else byStep.put(r.step(), r);
              }
              RefusedRecordRow read = byStep.get("ReadSource");
              assertTrue(read.recordKey().matches("ReadSource/4096/[0-9a-f]{16}"));
              assertEquals("unterminated_quote", read.reasonCode());
              assertEquals(RefusedRecords.AsRefusedRecord.TEXT, read.rawFormat());
              assertEquals("synthetic-1\t\"open", read.rawText());
              RefusedRecordRow mapped = byStep.get("Entities");
              assertTrue(mapped.recordKey().matches("Entities/8192/[0-9a-f]{16}"));
              assertEquals("dob", mapped.field());
              assertEquals(RefusedRecords.AsRefusedRecord.JSON, mapped.rawFormat());
              assertEquals("'31/02/1970' is not a date", mapped.detail());
              assertEquals(2, graph.size());
              RefusedRecordRow rejected =
                  graph.stream()
                      .filter(r -> r.rawFormat().equals(RefusedRecords.AsRefusedRecord.JSON))
                      .findFirst()
                      .orElseThrow();
              assertTrue(rejected.recordKey().matches("Graph/12288/[0-9a-f]{16}"));
              assertEquals("mapper_parsing_exception", rejected.reasonCode());
              assertEquals("mapper-parsing exception", rejected.detail());
              RefusedRecordRow unkept =
                  graph.stream()
                      .filter(r -> r.rawFormat().equals(RefusedRecords.AsRefusedRecord.TEXT))
                      .findFirst()
                      .orElseThrow();
              assertTrue(unkept.recordKey().startsWith("Graph/-/"));
              assertEquals("", unkept.rawText());
              assertNull(unkept.field());
              return null;
            });
    p.run().waitUntilFinish();
  }

  @Test
  void theSameRefusalAlwaysHasTheSameKey() {
    var first =
        new RefusedRecords.AsRefusedRecord("Entities", RefusedRecords.Kind.STEP)
            .apply(Refusals.row(record(1, null, null), "r", null, "d"));
    var again =
        new RefusedRecords.AsRefusedRecord("Entities", RefusedRecords.Kind.STEP)
            .apply(Refusals.row(record(1, null, null), "r", null, "d"));
    var other =
        new RefusedRecords.AsRefusedRecord("Entities", RefusedRecords.Kind.STEP)
            .apply(Refusals.row(record(1, "x", 2), "r", null, "d"));
    assertEquals(refused(first).recordKey(), refused(again).recordKey());
    assertTrue(!refused(first).recordKey().equals(refused(other).recordKey()));
  }

  @Test
  void anInputThatIsNotARefusedOutputOrIsBadlyNamedIsRefusedWhenPlanned() {
    Schema rows = RecordRows.schema(FtmEntityRecordProfile.class);
    assertThrows(
        IllegalArgumentException.class,
        () -> RefusedRecords.Kind.of("Documents", rows.getFieldNames()));
    Pipeline p = Pipeline.create(PipelineOptionsFactory.create());
    PCollection<Row> refusals =
        p.apply(Create.empty(org.apache.beam.sdk.coders.RowCoder.of(Refusals.SCHEMA)));
    assertThrows(
        IllegalArgumentException.class,
        () -> RefusedRecords.expand("Refused", Map.of("not a step", refusals)));
  }
}
