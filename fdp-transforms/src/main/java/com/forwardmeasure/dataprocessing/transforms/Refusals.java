package com.forwardmeasure.dataprocessing.transforms;

import com.forwardmeasure.dataprocessing.api.steps.StepRefusal;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.RecordRows;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.values.Row;

/**
 * The refused output of FDP's transformation steps: the whole input record as lossless JSON, the
 * reason code, where in the record the problem is, and a sentence saying what it is.
 */
public final class Refusals {

  /** The rows of {@link StepRefusal}. */
  public static final Schema SCHEMA = RecordRows.schema(StepRefusal.class);

  private Refusals() {}

  public static Row row(String failedRecord, String reason, String field, String detail) {
    return RecordRows.row(
        new StepRefusal(failedRecord, reason, field, detail == null ? reason : detail));
  }

  /** The refusal a row of {@link #SCHEMA} holds. */
  public static StepRefusal read(Row row) {
    return RecordRows.read(row, StepRefusal.class);
  }
}
