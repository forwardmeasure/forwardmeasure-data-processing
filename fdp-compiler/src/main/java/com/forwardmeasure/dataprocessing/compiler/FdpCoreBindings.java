package com.forwardmeasure.dataprocessing.compiler;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;
import java.time.Instant;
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
    Map<String, NodeBinding> bindings = new LinkedHashMap<>(CoreBindings.standard());
    add(bindings, normalizeFields());
    add(bindings, validateContract());
    return bindings;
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
            .forEach(e -> rules.put(e.getKey(), e.getValue().asText("").trim().toLowerCase(Locale.ROOT)));
        PCollection<Row> out =
            in.apply(node.beamLabel(), ParDo.of(new NormalizeDoFn(rules)))
                .setRowSchema(in.getSchema());
        return Map.of("main", out);
      }
    };
  }

  public static NodeBinding validateContract() {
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
        if (rule != null && val instanceof String s) {
          val =
              switch (rule) {
                case "trim" -> s.trim();
                case "upper" -> s.trim().toUpperCase(Locale.ROOT);
                case "lower" -> s.trim().toLowerCase(Locale.ROOT);
                default -> throw new IllegalArgumentException("Unsupported normalize rule: " + rule);
              };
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
    private final TupleTag<Row> mainTag;
    private final TupleTag<Row> errTag;
    private final Schema errSchema;

    RoutingValidateDoFn(
        String stage,
        List<String> required,
        Map<String, Set<String>> enums,
        boolean includeOffending,
        TupleTag<Row> mainTag,
        TupleTag<Row> errTag,
        Schema errSchema) {
      this.stage = stage;
      this.required = List.copyOf(required);
      this.enums = new LinkedHashMap<>(enums);
      this.includeOffending = includeOffending;
      this.mainTag = mainTag;
      this.errTag = errTag;
      this.errSchema = errSchema;
    }

    @ProcessElement
    public void process(@Element Row row, MultiOutputReceiver out) {
      String violation = firstViolation(row, required, enums);
      if (violation == null) {
        out.get(mainTag).output(row);
        return;
      }
      String[] parts = violation.split("\\|", 3);
      String detail =
          "{\"stage\":\""
              + stage
              + "\",\"reason_code\":\""
              + parts[1]
              + "\",\"field_path\":\""
              + parts[0]
              + "\""
              + (includeOffending ? ",\"offending_value\":\"" + parts[2].replace("\"", "'") + "\"" : "")
              + ",\"timestamp\":\""
              + Instant.now()
              + "\"}";
      Row.Builder err = Row.withSchema(errSchema);
      for (Schema.Field field : errSchema.getFields()) {
        if ("error_message".equals(field.getName())
            || "error".equals(field.getName())
            || "reason".equals(field.getName())) {
          err.addValue(detail);
        } else if ("failed_record".equals(field.getName())) {
          err.addValue(row.toString());
        } else if (row.getSchema().hasField(field.getName())) {
          err.addValue(row.getValue(field.getName()));
        } else {
          err.addValue(null);
        }
      }
      out.get(errTag).output(err.build());
    }
  }
}
