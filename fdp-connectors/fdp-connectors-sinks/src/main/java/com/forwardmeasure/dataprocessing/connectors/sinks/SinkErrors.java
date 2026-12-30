package com.forwardmeasure.dataprocessing.connectors.sinks;

import com.forwardmeasure.dataprocessing.api.steps.SinkRejection;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.RecordRows;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.values.Row;

/**
 * The error output of a sink step: one row per refused record, with a fixed schema.
 *
 * <table>
 *   <caption>Error row</caption>
 *   <tr><th>Field</th><th>Type</th><th>Meaning</th></tr>
 *   <tr><td>sink</td><td>STRING</td><td>the step's name</td></tr>
 *   <tr><td>sink_kind</td><td>STRING</td><td>{@code sink.kind}, such as {@code opensearch}</td></tr>
 *   <tr><td>reason</td><td>STRING</td><td>reason code: {@code missing_id}, {@code
 *       record_too_large}, {@code field_too_long}, {@code value_not_representable}, or the sink's
 *       own error type (OpenSearch: {@code mapper_parsing_exception}, ...)</td></tr>
 *   <tr><td>record_id</td><td>STRING, nullable</td><td>the record's id; null only for {@code
 *       missing_id}</td></tr>
 *   <tr><td>field</td><td>STRING, nullable</td><td>path of the offending value ({@code
 *       names[3].value}); null when the whole record is at fault</td></tr>
 *   <tr><td>detail</td><td>STRING, nullable</td><td>the limit broken, or the sink's message</td></tr>
 *   <tr><td>document</td><td>STRING, nullable</td><td>the whole record as JSON: the raw value is
 *       here, never truncated</td></tr>
 *   <tr><td>attempts</td><td>INT32</td><td>writes attempted for the record; 0 when the engine
 *       refused it before writing</td></tr>
 * </table>
 */
public final class SinkErrors {

  /** The rows of {@link SinkRejection}. */
  public static final Schema SCHEMA = RecordRows.schema(SinkRejection.class);

  public static final String MISSING_ID = "missing_id";
  public static final String RECORD_TOO_LARGE = "record_too_large";
  public static final String FIELD_TOO_LONG = "field_too_long";

  private SinkErrors() {}

  public static Row row(
      String sink,
      String sinkKind,
      String reason,
      String recordId,
      String field,
      String detail,
      String document,
      int attempts) {
    return RecordRows.row(
        new SinkRejection(sink, sinkKind, reason, recordId, field, detail, document, attempts));
  }

  /** The rejection a row of {@link #SCHEMA} holds. */
  public static SinkRejection read(Row row) {
    return RecordRows.read(row, SinkRejection.class);
  }
}
