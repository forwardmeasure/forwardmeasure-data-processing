package com.forwardmeasure.dataprocessing.compiler;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.forwardmeasure.dataprocessing.api.ErrorRecord;
import com.forwardmeasure.dataprocessing.api.ResolvedSchema;
import com.forwardmeasure.dataprocessing.api.SchemaResolver;
import java.io.Serializable;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CoreBindings;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.SchemaConverter;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingDescriptor;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;

/**
 * Pure-Java FDS-NG bindings layered on {@link CoreBindings#standard()}:
 *
 * <ul>
 *   <li>{@code NormalizeFields}: deterministic pure-Java string transforms ({@code trim}, {@code
 *       upper}, {@code lower}, {@code default_if_blank}) — zero Python, zero Groovy.
 *   <li>{@code ValidateContract}: enforces required non-blank fields and allowed enum sets, routing
 *       failures as structured JSON {@code ErrorRecord} payloads (with field path + offending value
 *       + reason code) to the declared error output port instead of silently dropping rows.
 * </ul>
 */
public final class FdpCoreBindings {

  private FdpCoreBindings() {}

  public static Map<String, NodeBinding> all() {
    return all(null);
  }

  public static Map<String, NodeBinding> all(SchemaResolver schemaResolver) {
    return all(schemaResolver, 1.0);
  }

  public static Map<String, NodeBinding> all(SchemaResolver schemaResolver, double maxErrorRatio) {
    Map<String, NodeBinding> bindings = new LinkedHashMap<>(CoreBindings.standard());
    add(bindings, normalizeFields());
    add(bindings, validateContract(maxErrorRatio));
    add(bindings, transformPayload(maxErrorRatio));
    add(bindings, validateJsonSchema(schemaResolver, maxErrorRatio));
    return bindings;
  }

  /** Creates a Jackson {@link ObjectMapper} configured for generated {@link ErrorRecord} JSON. */
  public static ObjectMapper errorObjectMapper() {
    return new ObjectMapper()
        .registerModule(new JavaTimeModule())
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
  }

  /** Serializes a canonical generated {@link ErrorRecord} honoring {@code includeOffending}. */
  public static String serializeErrorRecord(
      ObjectMapper mapper,
      String stage,
      String reasonCode,
      String fieldPath,
      String offendingValue,
      String rawRecord,
      boolean includeOffending) {
    ErrorRecord rec =
        new ErrorRecord(
            stage,
            reasonCode,
            fieldPath,
            includeOffending ? offendingValue : null,
            includeOffending ? rawRecord : null,
            OffsetDateTime.now(ZoneOffset.UTC));
    try {
      return mapper.writeValueAsString(rec);
    } catch (Exception ex) {
      throw new IllegalStateException("Failed to serialize ErrorRecord", ex);
    }
  }

  static void checkErrorRatio(
      String stage, long total, long errors, double maxErrorRatio, boolean finalCheck) {
    if (maxErrorRatio >= 1.0 || total == 0 || errors == 0) {
      return;
    }
    if (!finalCheck && total < 20) {
      return;
    }
    double ratio = (double) errors / (double) total;
    if (ratio > maxErrorRatio) {
      throw new IllegalStateException(
          String.format(
              Locale.ROOT,
              "ErrorPolicy max_error_ratio exceeded at '%s': %.4f (%d/%d) > %.4f",
              stage,
              ratio,
              errors,
              total,
              maxErrorRatio));
    }
  }

  private static void add(Map<String, NodeBinding> map, NodeBinding binding) {
    map.put(binding.descriptor().yamlType(), binding);
  }

  public static NodeBinding normalizeFields() {
    BindingDescriptor desc =
        new BindingDescriptor(
            "NormalizeFields", "fdp.fields.normalize", "1.0.0", false, false, true, "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        PCollection<Row> in = inputs.values().iterator().next();
        Map<String, String> rules = new LinkedHashMap<>();
        node.config()
            .path("rules")
            .properties()
            .forEach(
                e -> {
                  String rawRule = e.getValue().asText("").trim();
                  String check = rawRule.toLowerCase(Locale.ROOT);
                  if (!"trim".equals(check)
                      && !"upper".equals(check)
                      && !"lower".equals(check)
                      && !check.startsWith("default_if_blank:")) {
                    throw new IllegalArgumentException(
                        "Unsupported normalize rule '"
                            + rawRule
                            + "' at "
                            + node.nodeId()
                            + " (supported: trim, upper, lower, default_if_blank:<value>)");
                  }
                  rules.put(e.getKey(), rawRule);
                });
        PCollection<Row> out =
            in.apply(node.beamLabel(), ParDo.of(new NormalizeDoFn(rules)))
                .setRowSchema(in.getSchema());
        return Map.of("main", out);
      }
    };
  }

  public static NodeBinding validateContract() {
    return validateContract(1.0);
  }

  public static NodeBinding validateContract(double defaultMaxErrorRatio) {
    BindingDescriptor desc =
        new BindingDescriptor(
            "ValidateContract", "fdp.contract.validate", "1.0.0", false, false, true, "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        PCollection<Row> in = inputs.values().iterator().next();
        JsonNode cfg = node.config();
        List<String> requiredFields = new ArrayList<>();
        cfg.path("required").forEach(f -> requiredFields.add(f.asText()));
        Map<String, Set<String>> enums = new LinkedHashMap<>();
        cfg.path("enums")
            .properties()
            .forEach(
                e -> {
                  Set<String> allowed = new LinkedHashSet<>();
                  e.getValue().forEach(v -> allowed.add(v.asText()));
                  enums.put(e.getKey(), allowed);
                });
        boolean includeOffending = cfg.path("include_offending_value").asBoolean(true);
        double maxErrorRatio = cfg.path("max_error_ratio").asDouble(defaultMaxErrorRatio);
        String errPort = node.declaredErrorOutput();

        if (errPort == null) {
          PCollection<Row> valid =
              in.apply(
                      node.beamLabel(),
                      ParDo.of(
                          new StrictValidateDoFn(
                              node.nodeId(), requiredFields, enums, includeOffending)))
                  .setRowSchema(in.getSchema());
          return Map.of("main", valid);
        }

        Schema errSchema = SchemaConverter.toBeamSchema(node.outputs().get(errPort).schema());
        TupleTag<Row> mainTag = new TupleTag<>("main");
        TupleTag<Row> errTag = new TupleTag<>(errPort);
        PCollectionTuple tuple =
            in.apply(
                node.beamLabel(),
                ParDo.of(
                        new RoutingValidateDoFn(
                            node.nodeId(),
                            requiredFields,
                            enums,
                            includeOffending,
                            maxErrorRatio,
                            mainTag,
                            errTag,
                            errSchema))
                    .withOutputTags(mainTag, TupleTagList.of(errTag)));

        Map<String, PCollection<Row>> result = new LinkedHashMap<>();
        result.put("main", tuple.get(mainTag).setRowSchema(in.getSchema()));
        result.put(errPort, tuple.get(errTag).setRowSchema(errSchema));
        return result;
      }
    };
  }

  public static NodeBinding transformPayload() {
    return transformPayload(1.0);
  }

  public static NodeBinding transformPayload(double defaultMaxErrorRatio) {
    BindingDescriptor desc =
        new BindingDescriptor(
            "TransformPayload", "fdp.payload.transform", "1.0.0", false, false, true, "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        PCollection<Row> in = inputs.values().iterator().next();
        JsonNode cfg = node.config();
        List<PayloadTransformStep> steps = PayloadTransformStep.parseAndValidate(cfg.get("steps"));
        if (steps.isEmpty()) {
          throw new IllegalArgumentException(
              "TransformPayload at " + node.nodeId() + " requires a non-empty 'steps' list");
        }
        String payloadField = cfg.path("payload_field").asText("");
        boolean expandArrays = cfg.path("expand_arrays").asBoolean(true);
        boolean includeOffending = cfg.path("include_offending_value").asBoolean(true);
        double maxErrorRatio = cfg.path("max_error_ratio").asDouble(defaultMaxErrorRatio);
        Schema outSchema = resolveOutputSchema(node, cfg);
        String errPort = node.declaredErrorOutput();

        if (errPort == null) {
          PCollection<Row> out =
              in.apply(
                      node.beamLabel(),
                      ParDo.of(
                          new StrictTransformPayloadDoFn(
                              node.nodeId(), steps, payloadField, expandArrays, outSchema)))
                  .setRowSchema(outSchema);
          return Map.of("main", out);
        }

        Schema errSchema = SchemaConverter.toBeamSchema(node.outputs().get(errPort).schema());
        TupleTag<Row> mainTag = new TupleTag<>("main");
        TupleTag<Row> errTag = new TupleTag<>(errPort);
        PCollectionTuple tuple =
            in.apply(
                node.beamLabel(),
                ParDo.of(
                        new TransformPayloadDoFn(
                            node.nodeId(),
                            steps,
                            payloadField,
                            expandArrays,
                            includeOffending,
                            maxErrorRatio,
                            outSchema,
                            mainTag,
                            errTag,
                            errSchema))
                    .withOutputTags(mainTag, TupleTagList.of(errTag)));
        Map<String, PCollection<Row>> result = new LinkedHashMap<>();
        result.put("main", tuple.get(mainTag).setRowSchema(outSchema));
        result.put(errPort, tuple.get(errTag).setRowSchema(errSchema));
        return result;
      }
    };
  }

  public static NodeBinding validateJsonSchema(SchemaResolver schemaResolver) {
    return validateJsonSchema(schemaResolver, 1.0);
  }

  public static NodeBinding validateJsonSchema(
      SchemaResolver schemaResolver, double defaultMaxErrorRatio) {
    BindingDescriptor desc =
        new BindingDescriptor(
            "ValidateJsonSchema", "fdp.schema.validate", "1.0.0", false, false, true, "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        PCollection<Row> in = inputs.values().iterator().next();
        JsonNode cfg = node.config();
        String schemaJson = resolveValidationSchema(cfg, schemaResolver, node.nodeId());
        // Fail fast at compile time if schema document itself is invalid
        JsonSchemaValidatorSupport.compileOrThrow(schemaJson);
        String payloadField = cfg.path("payload_field").asText("");
        boolean includeOffending = cfg.path("include_offending_value").asBoolean(true);
        double maxErrorRatio = cfg.path("max_error_ratio").asDouble(defaultMaxErrorRatio);
        String errPort = node.declaredErrorOutput();

        if (errPort == null) {
          PCollection<Row> valid =
              in.apply(
                      node.beamLabel(),
                      ParDo.of(
                          new StrictValidateJsonSchemaDoFn(
                              node.nodeId(), schemaJson, payloadField)))
                  .setRowSchema(in.getSchema());
          return Map.of("main", valid);
        }

        Schema errSchema = SchemaConverter.toBeamSchema(node.outputs().get(errPort).schema());
        TupleTag<Row> mainTag = new TupleTag<>("main");
        TupleTag<Row> errTag = new TupleTag<>(errPort);
        PCollectionTuple tuple =
            in.apply(
                node.beamLabel(),
                ParDo.of(
                        new ValidateJsonSchemaDoFn(
                            node.nodeId(),
                            schemaJson,
                            payloadField,
                            includeOffending,
                            maxErrorRatio,
                            mainTag,
                            errTag,
                            errSchema))
                    .withOutputTags(mainTag, TupleTagList.of(errTag)));
        Map<String, PCollection<Row>> result = new LinkedHashMap<>();
        result.put("main", tuple.get(mainTag).setRowSchema(in.getSchema()));
        result.put(errPort, tuple.get(errTag).setRowSchema(errSchema));
        return result;
      }
    };
  }

  /**
   * Extracts a payload string from {@code row}: honors explicit {@code payloadField}, auto-unwraps
   * a single {@code payload}/{@code json} STRING column, or serializes all row fields to JSON.
   */
  public static String rowToPayload(Row row, String payloadField, ObjectMapper mapper)
      throws Exception {
    if (payloadField != null && !payloadField.isBlank()) {
      if (!row.getSchema().hasField(payloadField)) {
        throw new IllegalArgumentException(
            "Configured payload_field '" + payloadField + "' not found in row schema");
      }
      Object val = row.getValue(payloadField);
      return val == null ? "" : String.valueOf(val);
    }
    if (row.getSchema().getFieldCount() == 1) {
      Schema.Field only = row.getSchema().getField(0);
      String name = only.getName();
      if (("payload".equals(name) || "json".equals(name))
          && only.getType().getTypeName() == Schema.TypeName.STRING) {
        Object val = row.getValue(name);
        return val == null ? "" : String.valueOf(val);
      }
    }
    Map<String, Object> obj = new LinkedHashMap<>();
    for (Schema.Field f : row.getSchema().getFields()) {
      obj.put(f.getName(), row.getValue(f.getName()));
    }
    return mapper.writeValueAsString(obj);
  }

  /**
   * Converts a transformed JSON (or raw single-column XML/TSV) string into a typed Beam {@link
   * Row}.
   */
  public static Row payloadToRow(String payload, Schema schema, ObjectMapper mapper)
      throws Exception {
    if (schema.getFieldCount() == 1) {
      Schema.Field only = schema.getField(0);
      if ("payload".equals(only.getName()) || "json".equals(only.getName())) {
        return Row.withSchema(schema).addValue(payload).build();
      }
    }
    JsonNode json = mapper.readTree(payload);
    Row.Builder rb = Row.withSchema(schema);
    for (Schema.Field field : schema.getFields()) {
      JsonNode val = json.path(field.getName());
      if (val.isMissingNode() || val.isNull()) {
        if ("payload".equals(field.getName())) {
          rb.addValue(payload);
        } else if (field.getType().getNullable()) {
          rb.addValue(null);
        } else {
          throw new IllegalArgumentException(
              "Missing required non-nullable field '" + field.getName() + "'");
        }
      } else {
        rb.addValue(
            switch (field.getType().getTypeName()) {
              case INT64 -> {
                if (val.isIntegralNumber()) yield val.longValue();
                yield Long.parseLong(val.asText().trim());
              }
              case INT32 -> {
                if (val.isIntegralNumber()) yield val.intValue();
                yield Integer.parseInt(val.asText().trim());
              }
              case DOUBLE -> {
                if (val.isNumber()) yield val.doubleValue();
                yield Double.parseDouble(val.asText().trim());
              }
              case BOOLEAN -> {
                if (val.isBoolean()) yield val.booleanValue();
                String text = val.asText().trim().toLowerCase(Locale.ROOT);
                if ("true".equals(text)) yield true;
                if ("false".equals(text)) yield false;
                throw new IllegalArgumentException(
                    "Invalid boolean for field '" + field.getName() + "': " + val.asText());
              }
              default -> val.isTextual() ? val.asText() : val.toString();
            });
      }
    }
    return rb.build();
  }

  private static Schema resolveOutputSchema(PlannedNode node, JsonNode cfg) {
    if (node.outputs().containsKey("main") && node.outputs().get("main").schema() != null) {
      Schema declared = SchemaConverter.toBeamSchema(node.outputs().get("main").schema());
      if (declared.getFieldCount() > 0) {
        return declared;
      }
    }
    if (cfg.has("schema") && cfg.get("schema").isObject()) {
      Schema.Builder sb = Schema.builder();
      cfg.get("schema")
          .properties()
          .forEach(
              e -> {
                String t = e.getValue().asText("STRING").toUpperCase(Locale.ROOT);
                Schema.FieldType ft =
                    switch (t) {
                      case "INT64", "LONG" -> Schema.FieldType.INT64;
                      case "INT32", "INT", "INTEGER" -> Schema.FieldType.INT32;
                      case "DOUBLE", "FLOAT" -> Schema.FieldType.DOUBLE;
                      case "BOOLEAN", "BOOL" -> Schema.FieldType.BOOLEAN;
                      default -> Schema.FieldType.STRING;
                    };
                sb.addNullableField(e.getKey(), ft);
              });
      return sb.build();
    }
    return Schema.builder().addStringField("payload").build();
  }

  private static String resolveValidationSchema(
      JsonNode cfg, SchemaResolver schemaResolver, String nodeId) {
    String inline = cfg.path("schema_json").asText("");
    if (!inline.isBlank()) {
      return inline;
    }
    String url = cfg.path("schema_url").asText("");
    if (url.isBlank()) {
      url = cfg.path("output_schema_url").asText("");
    }
    if (url.isBlank()) {
      url = cfg.path("input_schema_url").asText("");
    }
    if (url.isBlank()) {
      throw new IllegalArgumentException(
          "ValidateJsonSchema at "
              + nodeId
              + " requires 'schema_json', 'schema_url', 'output_schema_url', or"
              + " 'input_schema_url'");
    }
    if (schemaResolver == null) {
      throw new IllegalStateException(
          "ValidateJsonSchema at "
              + nodeId
              + " references schema URL '"
              + url
              + "' but no SchemaResolver was configured");
    }
    String authSecret = cfg.path("schema_auth_secret").asText(null);
    ResolvedSchema resolved = schemaResolver.resolve(url, authSecret);
    return resolved.content();
  }

  private static Row buildErrorRow(Row row, Schema errSchema, String detail) {
    return buildErrorRow(row, errSchema, detail, true);
  }

  private static Row buildErrorRow(
      Row row, Schema errSchema, String detail, boolean includeOffending) {
    Row.Builder err = Row.withSchema(errSchema);
    for (Schema.Field field : errSchema.getFields()) {
      if ("error_message".equals(field.getName())
          || "error".equals(field.getName())
          || "reason".equals(field.getName())) {
        err.addValue(detail);
      } else if ("failed_record".equals(field.getName()) || "raw_record".equals(field.getName())) {
        err.addValue(includeOffending ? row.toString() : null);
      } else if (row.getSchema().hasField(field.getName())) {
        err.addValue(row.getValue(field.getName()));
      } else {
        err.addValue(null);
      }
    }
    return err.build();
  }

  private static final class StrictTransformPayloadDoFn extends DoFn<Row, Row>
      implements Serializable {
    private final String stage;
    private final List<PayloadTransformStep> steps;
    private final String payloadField;
    private final boolean expandArrays;
    private final Schema outSchema;

    private transient ObjectMapper mapper;

    StrictTransformPayloadDoFn(
        String stage,
        List<PayloadTransformStep> steps,
        String payloadField,
        boolean expandArrays,
        Schema outSchema) {
      this.stage = stage;
      this.steps = new ArrayList<>(steps);
      this.payloadField = payloadField;
      this.expandArrays = expandArrays;
      this.outSchema = outSchema;
    }

    @Setup
    public void setup() {
      this.mapper = com.forwardmeasure.platform.api.JsonTrees.mapper();
    }

    @ProcessElement
    public void process(@Element Row row, OutputReceiver<Row> out) {
      try {
        String input = rowToPayload(row, payloadField, mapper);
        List<String> results = PayloadTransformStep.applyAllExpanding(input, steps, expandArrays);
        for (String item : results) {
          out.output(payloadToRow(item, outSchema, mapper));
        }
      } catch (Exception ex) {
        throw new IllegalStateException(
            "TransformPayload failed at " + stage + ": " + ex.getMessage(), ex);
      }
    }
  }

  private static final class TransformPayloadDoFn extends DoFn<Row, Row> implements Serializable {
    private final String stage;
    private final List<PayloadTransformStep> steps;
    private final String payloadField;
    private final boolean expandArrays;
    private final boolean includeOffending;
    private final double maxErrorRatio;
    private final Schema outSchema;
    private final TupleTag<Row> mainTag;
    private final TupleTag<Row> errTag;
    private final Schema errSchema;

    private transient ObjectMapper mapper;
    private transient long totalCount;
    private transient long errorCount;

    TransformPayloadDoFn(
        String stage,
        List<PayloadTransformStep> steps,
        String payloadField,
        boolean expandArrays,
        boolean includeOffending,
        double maxErrorRatio,
        Schema outSchema,
        TupleTag<Row> mainTag,
        TupleTag<Row> errTag,
        Schema errSchema) {
      this.stage = stage;
      this.steps = new ArrayList<>(steps);
      this.payloadField = payloadField;
      this.expandArrays = expandArrays;
      this.includeOffending = includeOffending;
      this.maxErrorRatio = maxErrorRatio;
      this.outSchema = outSchema;
      this.mainTag = mainTag;
      this.errTag = errTag;
      this.errSchema = errSchema;
    }

    @Setup
    public void setup() {
      this.mapper = errorObjectMapper();
      this.totalCount = 0L;
      this.errorCount = 0L;
    }

    @ProcessElement
    public void process(@Element Row row, MultiOutputReceiver out) {
      totalCount++;
      try {
        String input = rowToPayload(row, payloadField, mapper);
        List<String> results = PayloadTransformStep.applyAllExpanding(input, steps, expandArrays);
        // Convert ALL expanded rows before emitting any so failures never emit partial output
        List<Row> converted = new ArrayList<>(results.size());
        for (String item : results) {
          converted.add(payloadToRow(item, outSchema, mapper));
        }
        for (Row r : converted) {
          out.get(mainTag).output(r);
        }
      } catch (Exception ex) {
        errorCount++;
        String msg = ex.getMessage() == null ? ex.getClass().getSimpleName() : ex.getMessage();
        String json =
            serializeErrorRecord(
                mapper,
                stage,
                "PAYLOAD_TRANSFORM_FAILED",
                null,
                msg,
                row.toString(),
                includeOffending);
        out.get(errTag).output(buildErrorRow(row, errSchema, json, includeOffending));
        checkErrorRatio(stage, totalCount, errorCount, maxErrorRatio, false);
      }
    }

    @FinishBundle
    public void finishBundle() {
      checkErrorRatio(stage, totalCount, errorCount, maxErrorRatio, true);
    }
  }

  private static final class StrictValidateJsonSchemaDoFn extends DoFn<Row, Row>
      implements Serializable {
    private final String stage;
    private final String schemaJson;
    private final String payloadField;

    private transient ObjectMapper mapper;

    StrictValidateJsonSchemaDoFn(String stage, String schemaJson, String payloadField) {
      this.stage = stage;
      this.schemaJson = schemaJson;
      this.payloadField = payloadField;
    }

    @Setup
    public void setup() {
      this.mapper = com.forwardmeasure.platform.api.JsonTrees.mapper();
    }

    @ProcessElement
    public void process(@Element Row row, OutputReceiver<Row> out) throws Exception {
      String payload = rowToPayload(row, payloadField, mapper);
      List<String> violations = JsonSchemaValidatorSupport.validate(schemaJson, payload);
      if (!violations.isEmpty()) {
        throw new IllegalArgumentException(
            "Schema validation failed at " + stage + ": " + mapper.writeValueAsString(violations));
      }
      out.output(row);
    }
  }

  private static final class ValidateJsonSchemaDoFn extends DoFn<Row, Row> implements Serializable {
    private final String stage;
    private final String schemaJson;
    private final String payloadField;
    private final boolean includeOffending;
    private final double maxErrorRatio;
    private final TupleTag<Row> mainTag;
    private final TupleTag<Row> errTag;
    private final Schema errSchema;

    private transient ObjectMapper mapper;
    private transient JsonSchemaValidatorSupport.CompiledValidator validator;
    private transient long totalCount;
    private transient long errorCount;

    ValidateJsonSchemaDoFn(
        String stage,
        String schemaJson,
        String payloadField,
        boolean includeOffending,
        double maxErrorRatio,
        TupleTag<Row> mainTag,
        TupleTag<Row> errTag,
        Schema errSchema) {
      this.stage = stage;
      this.schemaJson = schemaJson;
      this.payloadField = payloadField;
      this.includeOffending = includeOffending;
      this.maxErrorRatio = maxErrorRatio;
      this.mainTag = mainTag;
      this.errTag = errTag;
      this.errSchema = errSchema;
    }

    @Setup
    public void setup() {
      this.mapper = errorObjectMapper();
      this.validator = JsonSchemaValidatorSupport.compileOrThrow(schemaJson);
      this.totalCount = 0L;
      this.errorCount = 0L;
    }

    @ProcessElement
    public void process(@Element Row row, MultiOutputReceiver out) {
      totalCount++;
      try {
        String payload = rowToPayload(row, payloadField, mapper);
        List<String> violations = validator.validate(payload);
        if (violations.isEmpty()) {
          out.get(mainTag).output(row);
          return;
        }
        errorCount++;
        String json =
            serializeErrorRecord(
                mapper,
                stage,
                "JSON_SCHEMA_INVALID",
                null,
                String.join("; ", violations),
                payload,
                includeOffending);
        out.get(errTag).output(buildErrorRow(row, errSchema, json, includeOffending));
        checkErrorRatio(stage, totalCount, errorCount, maxErrorRatio, false);
      } catch (Exception ex) {
        errorCount++;
        String msg = ex.getMessage() == null ? ex.getClass().getSimpleName() : ex.getMessage();
        String json =
            serializeErrorRecord(
                mapper,
                stage,
                "SCHEMA_VALIDATION_ERROR",
                null,
                msg,
                row.toString(),
                includeOffending);
        out.get(errTag).output(buildErrorRow(row, errSchema, json, includeOffending));
        checkErrorRatio(stage, totalCount, errorCount, maxErrorRatio, false);
      }
    }

    @FinishBundle
    public void finishBundle() {
      checkErrorRatio(stage, totalCount, errorCount, maxErrorRatio, true);
    }
  }

  private static String firstViolation(
      Row row, List<String> requiredFields, Map<String, Set<String>> enums) {
    for (String field : requiredFields) {
      if (!row.getSchema().hasField(field)) {
        return field + "|REQUIRED_FIELD_MISSING|<absent>";
      }
      Object val = row.getValue(field);
      if (val == null || val.toString().isBlank()) {
        return field + "|REQUIRED_FIELD_BLANK|" + (val == null ? "<null>" : val);
      }
    }
    for (Map.Entry<String, Set<String>> e : enums.entrySet()) {
      String field = e.getKey();
      if (!row.getSchema().hasField(field)) {
        return field + "|ENUM_FIELD_MISSING|<absent>";
      }
      Object val = row.getValue(field);
      String text = val == null ? null : val.toString();
      if (text == null || !e.getValue().contains(text)) {
        return field + "|ENUM_VALUE_INVALID|" + (text == null ? "<null>" : text);
      }
    }
    return null;
  }

  private static final class NormalizeDoFn extends DoFn<Row, Row> {
    private final Map<String, String> rules;

    NormalizeDoFn(Map<String, String> rules) {
      this.rules = new LinkedHashMap<>(rules);
    }

    @ProcessElement
    public void process(@Element Row row, OutputReceiver<Row> out) {
      Schema schema = row.getSchema();
      Row.Builder builder = Row.withSchema(schema);
      for (Schema.Field field : schema.getFields()) {
        Object val = row.getValue(field.getName());
        String rule = rules.get(field.getName());
        if (rule != null) {
          String lower = rule.toLowerCase(Locale.ROOT);
          if (lower.startsWith("default_if_blank:")) {
            if (val == null || val.toString().isBlank()) {
              val = rule.substring("default_if_blank:".length());
            }
          } else if (val instanceof String s) {
            val =
                switch (lower) {
                  case "trim" -> s.trim();
                  case "upper" -> s.trim().toUpperCase(Locale.ROOT);
                  case "lower" -> s.trim().toLowerCase(Locale.ROOT);
                  default ->
                      throw new IllegalArgumentException("Unsupported normalize rule: " + rule);
                };
          }
        }
        builder.addValue(val);
      }
      out.output(builder.build());
    }
  }

  private static final class StrictValidateDoFn extends DoFn<Row, Row> {
    private final String stage;
    private final List<String> required;
    private final Map<String, Set<String>> enums;
    private final boolean includeOffending;

    StrictValidateDoFn(
        String stage,
        List<String> required,
        Map<String, Set<String>> enums,
        boolean includeOffending) {
      this.stage = stage;
      this.required = List.copyOf(required);
      this.enums = new LinkedHashMap<>(enums);
      this.includeOffending = includeOffending;
    }

    @ProcessElement
    public void process(@Element Row row, OutputReceiver<Row> out) {
      String violation = firstViolation(row, required, enums);
      if (violation != null) {
        String[] parts = violation.split("\\|", 3);
        String msg =
            "Contract violation at "
                + stage
                + " field="
                + parts[0]
                + " reason="
                + parts[1]
                + (includeOffending ? " value=" + parts[2] : "");
        throw new IllegalArgumentException(msg);
      }
      out.output(row);
    }
  }

  private static final class RoutingValidateDoFn extends DoFn<Row, Row> implements Serializable {
    private final String stage;
    private final List<String> required;
    private final Map<String, Set<String>> enums;
    private final boolean includeOffending;
    private final double maxErrorRatio;
    private final TupleTag<Row> mainTag;
    private final TupleTag<Row> errTag;
    private final Schema errSchema;

    private transient ObjectMapper mapper;
    private transient long totalCount;
    private transient long errorCount;

    RoutingValidateDoFn(
        String stage,
        List<String> required,
        Map<String, Set<String>> enums,
        boolean includeOffending,
        double maxErrorRatio,
        TupleTag<Row> mainTag,
        TupleTag<Row> errTag,
        Schema errSchema) {
      this.stage = stage;
      this.required = List.copyOf(required);
      this.enums = new LinkedHashMap<>(enums);
      this.includeOffending = includeOffending;
      this.maxErrorRatio = maxErrorRatio;
      this.mainTag = mainTag;
      this.errTag = errTag;
      this.errSchema = errSchema;
    }

    @Setup
    public void setup() {
      this.mapper = errorObjectMapper();
      this.totalCount = 0L;
      this.errorCount = 0L;
    }

    @ProcessElement
    public void process(@Element Row row, MultiOutputReceiver out) {
      totalCount++;
      String violation = firstViolation(row, required, enums);
      if (violation == null) {
        out.get(mainTag).output(row);
        return;
      }
      errorCount++;
      String[] parts = violation.split("\\|", 3);
      String json =
          serializeErrorRecord(
              mapper, stage, parts[1], parts[0], parts[2], row.toString(), includeOffending);
      out.get(errTag).output(buildErrorRow(row, errSchema, json, includeOffending));
      checkErrorRatio(stage, totalCount, errorCount, maxErrorRatio, false);
    }

    @FinishBundle
    public void finishBundle() {
      checkErrorRatio(stage, totalCount, errorCount, maxErrorRatio, true);
    }
  }
}
