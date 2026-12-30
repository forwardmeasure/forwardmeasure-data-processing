package com.forwardmeasure.dataprocessing.connectors.sinks;

import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.api.StepTypes;
import com.forwardmeasure.dataprocessing.connectors.sinks.itineris.ItinerisSinkKind;
import com.forwardmeasure.dataprocessing.connectors.sinks.opensearch.OpenSearchSinkKind;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingDescriptor;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.CollectionContract;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;

/**
 * The Beam YAML binding of {@code type: WriteWithConstraints}: a sink step whose {@code sink.kind}
 * picks the {@link SinkKind}, under the constraints of {@link SinkConstraints}. Its only output is
 * the error output named by {@code error_handling.output}, with the {@link SinkErrors#SCHEMA}.
 */
public final class WriteWithConstraintsBinding {

  public static final String YAML_TYPE = StepTypes.WRITE_WITH_CONSTRAINTS;

  public static final BindingDescriptor DESCRIPTOR =
      new BindingDescriptor(
          YAML_TYPE, "fdp.sink.write-with-constraints", "1.0.0", false, true, true, "sdk");

  private WriteWithConstraintsBinding() {}

  /** The binding with every sink kind FDP has: OpenSearch and Itineris. */
  public static Map<String, NodeBinding> all(SecretResolver secrets) {
    return Map.of(YAML_TYPE, binding(secrets, standardKindsList()));
  }

  private static List<SinkKind> standardKindsList() {
    return List.of(
        new OpenSearchSinkKind(),
        new ItinerisSinkKind(),
        new com.forwardmeasure.dataprocessing.connectors.sinks.http.HttpSinkKind());
  }

  /**
   * The planner's view: the configuration is checked, the step takes one input, and the error
   * output, when declared, carries {@link SinkErrors#SCHEMA}.
   */
  public static org.apache.beam.sdk.extensions.yaml.frontend.planning.OutputInference inference(
      List<String> kinds) {
    return context -> {
      if (context.inputs().size() != 1) {
        throw new IllegalArgumentException(
            "WriteWithConstraints needs exactly one input, got " + context.inputs().size());
      }
      SinkConstraints constraints = SinkConstraints.parse(context.nodeId(), context.config());
      if (!kinds.contains(constraints.kind())) {
        throw new IllegalArgumentException(
            "unknown sink.kind '" + constraints.kind() + "'; known kinds are " + kinds);
      }
      if (!java.util.Objects.equals(context.errorOutput(), constraints.errorOutput())) {
        throw new IllegalArgumentException(
            "the step's error output '"
                + context.errorOutput()
                + "' differs from error_handling.output '"
                + constraints.errorOutput()
                + "'");
      }
      Map<String, org.apache.beam.sdk.extensions.yaml.frontend.planning.CollectionContract> out =
          new LinkedHashMap<>();
      if (context.errorOutput() != null) {
        var input = context.inputs().values().iterator().next();
        out.put(
            context.errorOutput(),
            new org.apache.beam.sdk.extensions.yaml.frontend.planning.CollectionContract(
                org.apache.beam.sdk.extensions.yaml.frontend.compiler.SchemaConverter
                    .fromBeamSchema(SinkErrors.SCHEMA),
                input.boundedness(),
                input.window()));
      }
      return out;
    };
  }

  /** The sink kinds {@link #all} registers. */
  public static List<String> standardKinds() {
    return standardKindsList().stream().map(SinkKind::kind).toList();
  }

  /** The binding with the given sink kinds. */
  public static NodeBinding binding(SecretResolver secrets, List<? extends SinkKind> kinds) {
    Map<String, SinkKind> byKind = new LinkedHashMap<>();
    for (SinkKind k : kinds) {
      if (byKind.put(k.kind(), k) != null) {
        throw new IllegalArgumentException("Two sink kinds named '" + k.kind() + "'");
      }
    }
    Map<String, SinkKind> registered = Map.copyOf(byKind);
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return DESCRIPTOR;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        String name = node.nodeId();
        if (inputs.size() != 1) {
          throw new IllegalArgumentException(
              "WriteWithConstraints '" + name + "' needs exactly one input, got " + inputs.size());
        }
        SinkConstraints constraints = SinkConstraints.parse(name, node.config());
        String declared = node.declaredErrorOutput();
        if (!java.util.Objects.equals(declared, constraints.errorOutput())) {
          throw new IllegalStateException(
              "WriteWithConstraints '"
                  + name
                  + "': the plan's error output '"
                  + declared
                  + "' differs from error_handling.output '"
                  + constraints.errorOutput()
                  + "'");
        }
        SinkKind kind = registered.get(constraints.kind());
        if (kind == null) {
          throw new IllegalArgumentException(
              "WriteWithConstraints '"
                  + name
                  + "': unknown sink.kind '"
                  + constraints.kind()
                  + "'; known kinds are "
                  + registered.keySet());
        }
        SinkWriterFactory factory = kind.configure(name, SinkConstraints.kindConfig(node.config()));
        if (declared != null) {
          CollectionContract contract = node.outputs().get(declared);
          List<String> expected = SinkErrors.SCHEMA.getFieldNames();
          if (contract == null || !contract.schema().fieldNames().equals(expected)) {
            throw new IllegalStateException(
                "WriteWithConstraints '"
                    + name
                    + "': the plan gives error output '"
                    + declared
                    + "' the fields "
                    + (contract == null ? "(none)" : contract.schema().fieldNames())
                    + ", but this step's error rows have the fields "
                    + expected
                    + ". The planner must declare SinkErrors.SCHEMA for WriteWithConstraints.");
          }
        }
        PCollection<Row> input = inputs.values().iterator().next();
        PCollection<Row> rejected =
            input.apply(
                node.beamLabel(), WriteWithConstraints.of(name, constraints, factory, secrets));
        return declared == null ? Map.of() : Map.of(declared, rejected);
      }
    };
  }
}
