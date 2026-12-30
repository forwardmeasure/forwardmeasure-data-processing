package com.forwardmeasure.dataprocessing.connectors.sinks;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.forwardmeasure.core.api.ContractJson;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.RecordRows;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.values.Row;

/**
 * One record handed to a {@link SinkWriter}: its identity and its document as UTF-8 JSON bytes,
 * produced losslessly from the input row by {@link RowJson}.
 *
 * @param id the record's identity (the configured {@code sink.id} field); writes are idempotent by
 *     it
 * @param document the full document, UTF-8 JSON; a writer may ignore it (for example a delete)
 */
public record SinkRecord(
    @JsonProperty(value = "id", required = true) String id,
    @JsonProperty(value = "document", required = true) byte[] document) {

  /** The rows of prepared records between the sink's steps. */
  public static final Schema SCHEMA = RecordRows.schema(SinkRecord.class);

  private static final String ID = ContractJson.name(SinkRecord::id);
  private static final String DOCUMENT = ContractJson.name(SinkRecord::document);

  /** The record as a row of {@link #SCHEMA}. */
  public Row row() {
    return Row.withSchema(SCHEMA).withFieldValue(ID, id).withFieldValue(DOCUMENT, document).build();
  }

  /** The record a row of {@link #SCHEMA} holds. */
  public static SinkRecord of(Row row) {
    return new SinkRecord(row.getString(ID), row.getBytes(DOCUMENT));
  }

  /** The document bytes of a row of {@link #SCHEMA}. */
  public static int sizeBytes(Row row) {
    return row.getBytes(DOCUMENT).length;
  }

  public SinkRecord {
    Objects.requireNonNull(id, "id");
    Objects.requireNonNull(document, "document");
  }

  /** The document size in bytes, the quantity that the byte budget and the batch limit count. */
  public int sizeBytes() {
    return document.length;
  }

  /** The document as text. */
  public String documentText() {
    return new String(document, StandardCharsets.UTF_8);
  }
}
