package com.forwardmeasure.dataprocessing.transforms;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.forwardmeasure.dataprocessing.api.Locations;
import com.forwardmeasure.dataprocessing.api.RunCounter;
import com.forwardmeasure.dataprocessing.api.RunCounterReason;
import com.forwardmeasure.dataprocessing.api.RunCounters;
import com.forwardmeasure.dataprocessing.api.StepSettings;
import com.forwardmeasure.dataprocessing.api.StepTypes;
import com.forwardmeasure.dataprocessing.api.steps.ConformToLayoutConfig;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.RowsAsJson;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.SchemaConverter;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingDescriptor;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.CollectionContract;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.OutputInference;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;

/**
 * Turns each input row into a record of a target layout (design 3.3): maps become nested records,
 * lists of maps become lists of records, and every value is checked against the layout's JSON
 * Schema. A row that does not fit goes to the refused output with a reason code, the path of the
 * value and the whole row as JSON. Nothing is dropped and nothing is coerced.
 *
 * <pre>{@code
 * - type: ConformToLayout
 *   input: ToEntities
 *   config:
 *     layout: {uri: "location://platform/layouts/ftm-entity-v1.json", sha256: "..."}
 *     error_handling: {output: refused}
 * }</pre>
 *
 * <p>Each input field fills the layout property of the same name. At planning, an input field the
 * layout lacks, or a required property no input field fills, is refused. The refused output is
 * required, so every record is accounted for.
 */
public final class ConformToLayout extends PTransform<PCollection<Row>, PCollectionTuple> {
  private static final long serialVersionUID = 1L;

  public static final String YAML_TYPE = StepTypes.CONFORM_TO_LAYOUT;

  public static final BindingDescriptor DESCRIPTOR =
      new BindingDescriptor(YAML_TYPE, "fdp.layout.conform", "1.0.0", false, false, true, "sdk");

  public static final TupleTag<Row> RECORDS = new TupleTag<>(OutputRef.MAIN) {};
  public static final TupleTag<Row> REFUSED = new TupleTag<>("refused") {};

  private static final ObjectMapper JSON = new ObjectMapper();

  private final TargetLayout layout;
  private final String step;

  private ConformToLayout(TargetLayout layout, String step) {
    this.layout = layout;
    this.step = step;
  }

  public static ConformToLayout of(TargetLayout layout, String step) {
    return new ConformToLayout(layout, step);
  }

  /** Loads the layout a step's config references, after checking its SHA-256. */
  public static TargetLayout load(JsonNode config, Locations.ForTenant locations) {
    if (config == null)
      throw new IllegalArgumentException("ConformToLayout needs a config with a layout");
    Locations.Reference ref =
        Locations.Reference.of(StepSettings.read(config, ConformToLayoutConfig.class).layout());
    try {
      return TargetLayout.of(JSON.readTree(locations.read(ref)));
    } catch (IOException ex) {
      throw new IllegalArgumentException(ref.uri() + " is not valid JSON", ex);
    }
  }

  /** Checks at planning that the input's fields and the layout's properties agree. */
  public static void checkInput(TargetLayout layout, List<String> inputFields) {
    List<String> unknown = new ArrayList<>();
    for (String f : inputFields) if (!layout.propertyNames().contains(f)) unknown.add(f);
    if (!unknown.isEmpty()) {
      throw new IllegalArgumentException(
          "input fields "
              + unknown
              + " are not properties of the layout "
              + layout.propertyNames());
    }
    List<String> missing = new ArrayList<>();
    for (String r : layout.requiredProperties()) if (!inputFields.contains(r)) missing.add(r);
    if (!missing.isEmpty()) {
      throw new IllegalArgumentException("no input field fills the required properties " + missing);
    }
  }

  /** The planner's view of the step's outputs. */
  public static OutputInference inference(Locations.ForTenant locations) {
    return context -> {
      if (context.inputs().size() != 1) {
        throw new IllegalArgumentException("ConformToLayout takes exactly one input");
      }
      if (context.errorOutput() == null) {
        throw new IllegalArgumentException(
            "error_handling.output is required: every refused record must be kept");
      }
      TargetLayout layout = load(context.config(), locations);
      CollectionContract input = context.inputs().values().iterator().next();
      checkInput(layout, input.schema().fieldNames());
      Map<String, CollectionContract> out = new LinkedHashMap<>();
      out.put(
          OutputRef.MAIN,
          new CollectionContract(
              SchemaConverter.fromBeamSchema(layout.beamSchema()),
              input.boundedness(),
              input.window()));
      out.put(
          context.errorOutput(),
          new CollectionContract(
              SchemaConverter.fromBeamSchema(Refusals.SCHEMA),
              input.boundedness(),
              input.window()));
      return out;
    };
  }

  /** The runtime binding. */
  public static NodeBinding binding(Locations.ForTenant locations) {
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return DESCRIPTOR;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        if (inputs.size() != 1) {
          throw new IllegalArgumentException("ConformToLayout takes exactly one input");
        }
        if (node.declaredErrorOutput() == null) {
          throw new IllegalArgumentException("ConformToLayout needs error_handling.output");
        }
        TargetLayout layout = load(node.config(), locations);
        PCollection<Row> input = inputs.values().iterator().next();
        checkInput(layout, input.getSchema().getFieldNames());
        PCollectionTuple out = input.apply(node.beamLabel(), of(layout, node.nodeId()));
        Map<String, PCollection<Row>> outputs = new LinkedHashMap<>();
        outputs.put(OutputRef.MAIN, out.get(RECORDS));
        outputs.put(node.declaredErrorOutput(), out.get(REFUSED));
        return outputs;
      }
    };
  }

  @Override
  public PCollectionTuple expand(PCollection<Row> input) {
    PCollectionTuple out =
        input.apply(
            "Conform",
            ParDo.of(new ConformFn(layout, step))
                .withOutputTags(RECORDS, TupleTagList.of(REFUSED)));
    out.get(RECORDS).setRowSchema(layout.beamSchema());
    out.get(REFUSED).setRowSchema(Refusals.SCHEMA);
    return out;
  }

  private static final class ConformFn extends DoFn<Row, Row> {
    private static final long serialVersionUID = 1L;

    private final TargetLayout layout;
    private final String namespace;
    private final Counter conformed;
    private final Counter refused;

    ConformFn(TargetLayout layout, String step) {
      this.layout = layout;
      this.namespace = RunCounters.step(step);
      this.conformed = Metrics.counter(namespace, RunCounter.CONFORMED.getValue());
      this.refused = Metrics.counter(namespace, RunCounter.REFUSED.getValue());
    }

    @ProcessElement
    public void process(@Element Row row, MultiOutputReceiver out) {
      Map<String, Object> values = new LinkedHashMap<>();
      for (Schema.Field f : row.getSchema().getFields()) {
        values.put(f.getName(), row.getValue(f.getName()));
      }
      try {
        out.get(RECORDS).output(layout.conform(values));
        conformed.inc();
      } catch (TargetLayout.Refusal r) {
        refused.inc();
        Metrics.counter(namespace, RunCounters.reason(RunCounterReason.REFUSED, r.reason())).inc();
        out.get(REFUSED)
            .output(Refusals.row(RowsAsJson.toJsonText(row), r.reason(), r.path(), r.getMessage()));
      }
    }
  }
}
