package com.forwardmeasure.dataprocessing.transforms;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.dataprocessing.api.RecordOrigin;
import com.forwardmeasure.dataprocessing.api.StepTypes;
import com.forwardmeasure.dataprocessing.api.steps.ReaderRefusal;
import com.forwardmeasure.dataprocessing.api.steps.RefusedRecordRow;
import com.forwardmeasure.dataprocessing.api.steps.SinkRejection;
import com.forwardmeasure.dataprocessing.api.steps.StepRefusal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.RecordRows;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.SchemaConverter;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingDescriptor;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.Boundedness;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.CollectionContract;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.OutputInference;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.RowContract;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.SimpleFunction;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.Row;

/**
 * {@code RefusedRecords}: the refused outputs of a pipeline's steps as one collection of refused
 * records, each saying which record it is, which step refused it, why, and what the record was, so
 * a sink can keep every one where the run's owner looks for them.
 *
 * <pre>{@code
 * - type: RefusedRecords
 *   name: Refused
 *   input: {ReadWorldCheck: ReadWorldCheck.refused, Entities: Entities.refused, Graph: Graph.rejected_by_sink}
 * }</pre>
 *
 * <p>Each input is named for the step it reports, and is one of FDP's three refused outputs: a
 * reader's ({@code source, offset, reason, field, detail, raw}), a transformation step's ({@code
 * failed_record, reason, field, detail}) or a sink's ({@code sink, sink_kind, reason, record_id,
 * field, detail, document, attempts}). Each refused record becomes one row:
 *
 * <table>
 *   <caption>A refused record</caption>
 *   <tr><td>record_key</td><td>{@code <step>/<offset>/<digest>}: the step, the record's byte offset
 *       in its source ({@code -} when the record does not carry one), and the first 16 hex digits
 *       of the SHA-256 of the refusal (its reason, field, detail, the sink's record id and the
 *       record as refused). The same refusal always has the same key; two refusals share one only
 *       when they are the same in every part.</td></tr>
 *   <tr><td>step</td><td>the input's name</td></tr>
 *   <tr><td>reason_code</td><td>the step's reason, with any character but letters, digits, '_' and
 *       '.' as '_'</td></tr>
 *   <tr><td>field, detail</td><td>the step's; detail is the reason when the step gave none</td></tr>
 *   <tr><td>raw_format, raw_text</td><td>{@code text} and the reader's raw text, or {@code json}
 *       and the record as JSON (empty text when a sink refused a record it did not keep)</td></tr>
 * </table>
 */
public final class RefusedRecords {

  public static final String YAML_TYPE = StepTypes.REFUSED_RECORDS;

  public static final BindingDescriptor DESCRIPTOR =
      new BindingDescriptor(YAML_TYPE, "fdp.refused.records", "1.0.0", false, false, false, "sdk");

  /** The rows of {@link RefusedRecordRow}. */
  public static final Schema SCHEMA = RecordRows.schema(RefusedRecordRow.class);

  /** The refused outputs it takes, each known by its model's members. */
  enum Kind {
    READER(ReaderRefusal.class),
    STEP(StepRefusal.class),
    SINK(SinkRejection.class);

    final Class<?> model;
    final Set<String> fields;

    Kind(Class<?> model) {
      this.model = model;
      this.fields = ContractJson.names(model);
    }

    static Kind of(String input, List<String> fields) {
      for (Kind kind : values()) if (fields.containsAll(kind.fields)) return kind;
      throw new IllegalArgumentException(
          "RefusedRecords input '"
              + input
              + "' is not the refused output of a reader, a transformation step or a sink; its"
              + " fields are "
              + fields);
    }
  }

  private static final java.util.regex.Pattern STEP_NAME =
      java.util.regex.Pattern.compile("[A-Za-z][A-Za-z0-9_-]*");

  private RefusedRecords() {}

  /** The planner's view: any number of refused outputs in, the refused records out. */
  public static OutputInference inference() {
    return context -> {
      if (context.config() != null && context.config().size() > 0)
        throw new IllegalArgumentException(
            "RefusedRecords takes no config; it has " + context.config());
      Map<String, CollectionContract> inputs = context.inputs();
      if (inputs.isEmpty())
        throw new IllegalArgumentException(
            "RefusedRecords takes the refused outputs to report, each named for its step");
      Boundedness boundedness = Boundedness.BOUNDED;
      CollectionContract first = null;
      for (var input : inputs.entrySet()) {
        step(input.getKey());
        Kind.of(input.getKey(), input.getValue().schema().fieldNames());
        if (input.getValue().boundedness() == Boundedness.UNBOUNDED)
          boundedness = Boundedness.UNBOUNDED;
        if (first == null) first = input.getValue();
      }
      RowContract schema = SchemaConverter.fromBeamSchema(SCHEMA);
      return Map.of("main", new CollectionContract(schema, boundedness, first.window()));
    };
  }

  /** The runtime binding. */
  public static NodeBinding binding() {
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return DESCRIPTOR;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        return Map.of("main", expand(node.beamLabel(), inputs));
      }
    };
  }

  /** The inputs, named for their steps, as refused records. */
  public static PCollection<Row> expand(String label, Map<String, PCollection<Row>> inputs) {
    List<PCollection<Row>> rows = new ArrayList<>();
    for (var input : new LinkedHashMap<>(inputs).entrySet()) {
      String step = step(input.getKey());
      Kind kind = Kind.of(step, input.getValue().getSchema().getFieldNames());
      rows.add(
          input
              .getValue()
              .apply(label + "/" + step, MapElements.via(new AsRefusedRecord(step, kind)))
              .setRowSchema(SCHEMA));
    }
    return PCollectionList.of(rows)
        .apply(label + "/All", Flatten.pCollections())
        .setRowSchema(SCHEMA);
  }

  private static String step(String name) {
    if (!STEP_NAME.matcher(name).matches())
      throw new IllegalArgumentException(
          "A RefusedRecords input is named for its step (a letter, then letters, digits, '_' and"
              + " '-'): "
              + name);
    return name;
  }

  /** One refused output's row as a refused record. */
  static final class AsRefusedRecord extends SimpleFunction<Row, Row> {
    private static final long serialVersionUID = 1L;
    private final String step;
    private final Kind kind;

    AsRefusedRecord(String step, Kind kind) {
      this.step = step;
      this.kind = kind;
    }

    @Override
    public Row apply(Row refusal) {
      String reason;
      String field;
      String detail;
      String offset;
      String format;
      String raw;
      String recordId = null;
      switch (kind) {
        case READER -> {
          ReaderRefusal r = RecordRows.read(refusal, ReaderRefusal.class);
          reason = r.reason();
          field = r.field();
          detail = r.detail();
          offset = Long.toString(r.offset());
          format = TEXT;
          raw = r.raw();
        }
        case STEP -> {
          StepRefusal r = RecordRows.read(refusal, StepRefusal.class);
          reason = r.reason();
          field = r.field();
          detail = r.detail();
          raw = r.failedRecord();
          format = JSON;
          offset = offsetIn(raw);
        }
        default -> {
          SinkRejection r = RecordRows.read(refusal, SinkRejection.class);
          reason = r.reason();
          field = r.field();
          detail = r.detail();
          recordId = r.recordId();
          String document = r.document();
          raw = document == null ? "" : document;
          format = document == null ? TEXT : JSON;
          offset = document == null ? "-" : offsetIn(document);
        }
      }
      String key = step + "/" + offset + "/" + digest(reason, field, detail, recordId, raw);
      return RecordRows.row(
          new RefusedRecordRow(
              key,
              step,
              reasonCode(reason),
              field,
              detail == null || detail.isBlank() ? reason : detail,
              format,
              raw));
    }

    /** The raw formats of a refused record: the reader's text, or the record as JSON. */
    static final String TEXT = "text";

    static final String JSON = "json";

    /** The record's {@code _offset}, every source row's position in its source, when it has one. */
    private static String offsetIn(String json) {
      try {
        JsonNode record = JsonTrees.read(json.getBytes(StandardCharsets.UTF_8));
        JsonNode offset = record.get(RecordOrigin.OFFSET);
        if (offset != null && offset.canConvertToLong()) return Long.toString(offset.asLong());
      } catch (IllegalArgumentException notJson) {
        // a record that is not JSON carries no offset; its digest still names it
      }
      return "-";
    }

    private static String reasonCode(String reason) {
      String code = reason == null || reason.isBlank() ? "refused" : reason;
      return code.replaceAll("[^A-Za-z0-9_.]", "_");
    }

    /** The refusal's digest: what was refused, why, where and, for a sink, the record's id. */
    private static String digest(String... parts) {
      try {
        MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
        for (String part : parts) {
          // Each part marked present or absent and led by its length, so no two different
          // refusals give the same bytes.
          byte[] bytes = part == null ? new byte[0] : part.getBytes(StandardCharsets.UTF_8);
          sha256.update(
              java.nio.ByteBuffer.allocate(5)
                  .put((byte) (part == null ? 0 : 1))
                  .putInt(bytes.length)
                  .array());
          sha256.update(bytes);
        }
        byte[] sha = sha256.digest();
        return HexFormat.of().formatHex(sha, 0, 8);
      } catch (NoSuchAlgorithmException impossible) {
        throw new IllegalStateException("SHA-256 is part of every JVM", impossible);
      }
    }
  }
}
