package com.forwardmeasure.dataprocessing.connectors.files.layout;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.dataprocessing.api.Locations;
import com.forwardmeasure.dataprocessing.api.RunCounter;
import com.forwardmeasure.dataprocessing.api.RunCounterReason;
import com.forwardmeasure.dataprocessing.api.RunCounters;
import com.forwardmeasure.dataprocessing.api.StepSettings;
import com.forwardmeasure.dataprocessing.api.StepTypes;
import com.forwardmeasure.dataprocessing.api.steps.ReadWithLayoutConfig;
import com.forwardmeasure.dataprocessing.api.steps.SourceInput;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.SchemaConverter;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingDescriptor;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.Boundedness;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.CollectionContract;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.OutputInference;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PBegin;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.Row;

/**
 * The {@code ReadWithLayout} step: reads one pinned file by a source layout (design 3.1).
 *
 * <pre>{@code
 * - type: ReadWithLayout
 *   name: ReadWorldCheck
 *   config:
 *     layout: {uri: "location://platform/layouts/worldcheck-premium-v1.yaml", sha256: "..."}
 *     input: {uri: "gs://ingestion-bucket/tenant-a/worldcheck/premium-world-check.csv", sha256: "...",
 *             size_bytes: 1234567890}   # optional; checked, and used by the planner to pick the runner
 *     split_bytes: 67108864           # optional
 *     error_handling: {output: refused}
 * }</pre>
 *
 * <p>The main output is the layout's typed rows. The error output is required and carries each
 * refused record with the reader's own fields ({@link ReadWithLayout#REFUSED_SCHEMA}: the file, the
 * byte offset, the reason code, the field, a detail and the raw text), so nothing about a refusal
 * is lost.
 */
public final class ReadWithLayoutBinding {

  public static final String YAML_TYPE = StepTypes.READ_WITH_LAYOUT;

  public static final BindingDescriptor DESCRIPTOR =
      new BindingDescriptor(YAML_TYPE, "fdp.files.layout.read", "1.0.0", true, false, true, "sdk");

  /**
   * Where a tenant's input files may be: object-store prefixes ({@code gs://}, {@code s3://}), each
   * of which may contain {@code {tenant}}, and any file inside a location the tenant may use.
   */
  public record InputPolicy(List<String> objectPrefixes) implements Serializable {
    public InputPolicy {
      objectPrefixes = List.copyOf(objectPrefixes);
      for (String p : objectPrefixes) {
        if (!(p.startsWith("gs://") || p.startsWith("s3://")) || !p.endsWith("/")) {
          throw new IllegalArgumentException(
              "Input prefix '" + p + "' must be gs:// or s3:// and end with '/'");
        }
      }
    }

    /** The address Beam opens for {@code uri}, after checking the tenant may read it. */
    String resolve(String uri, Locations.ForTenant locations) {
      if (uri.startsWith("location://") || uri.startsWith("file://")) {
        return locations.resolve(uri).toString();
      }
      if (uri.contains("/../") || uri.endsWith("/..")) {
        throw new SecurityException("Input " + uri + " may not contain '..'");
      }
      for (String p : objectPrefixes) {
        if (uri.startsWith(p.replace("{tenant}", locations.tenant()))) return uri;
      }
      throw new SecurityException(
          "Input " + uri + " is not under a prefix tenant " + locations.tenant() + " may read");
    }
  }

  private ReadWithLayoutBinding() {}

  /**
   * Counts the rows passing through, in the step's metrics namespace: {@code records}, or {@code
   * refused} and {@code refused.<reason>} when {@code reasonField} names the reason.
   */
  static final class CountFn extends DoFn<Row, Row> {
    private static final long serialVersionUID = 1L;
    private final String namespace;
    private final String reasonField;

    CountFn(String namespace, String reasonField) {
      this.namespace = namespace;
      this.reasonField = reasonField;
    }

    @ProcessElement
    public void process(@Element Row row, OutputReceiver<Row> out) {
      if (reasonField == null) {
        Metrics.counter(namespace, RunCounter.RECORDS.getValue()).inc();
      } else {
        Metrics.counter(namespace, RunCounter.REFUSED.getValue()).inc();
        Metrics.counter(
                namespace, RunCounters.reason(RunCounterReason.REFUSED, row.getString(reasonField)))
            .inc();
      }
      out.output(row);
    }
  }

  /**
   * The input a step reads: its address and SHA-256, and its size in bytes when the step declares
   * one ({@code config.input.size_bytes}). The planner chooses the runner from declared sizes; the
   * reader fails the run when the file's size is not the declared one.
   */
  /**
   * The step's input: its address, and its pin, either a SHA-256 or ({@code checksum}) the
   * whole-object checksum its object store keeps; exactly one is given.
   */
  public record Input(String uri, String sha256, String checksum, Long sizeBytes)
      implements Serializable {

    /** The input a step's settings give; the settings have checked it already. */
    public static Input of(SourceInput input) {
      return new Input(
          input.uri(),
          input.sha256() == null ? null : input.sha256().toLowerCase(java.util.Locale.ROOT),
          input.checksum(),
          input.sizeBytes());
    }
  }

  /** The step's settings, as fdp-steps.yaml's ReadWithLayoutConfig describes them. */
  public static ReadWithLayoutConfig settings(JsonNode config) {
    if (config == null)
      throw new IllegalArgumentException("ReadWithLayout needs a config with layout and input");
    return StepSettings.read(config, ReadWithLayoutConfig.class);
  }

  /** The layout a step's settings reference, after checking its SHA-256. */
  static SourceLayout layout(ReadWithLayoutConfig settings, Locations.ForTenant locations) {
    Locations.Reference ref = Locations.Reference.of(settings.layout());
    return SourceLayout.parse(new String(locations.read(ref), StandardCharsets.UTF_8));
  }

  /** The planner's view: the layout's rows and the reader's refused records. */
  public static OutputInference inference(Locations.ForTenant locations, InputPolicy inputs) {
    return context -> {
      if (!context.inputs().isEmpty()) {
        throw new IllegalArgumentException("ReadWithLayout is a source and takes no input");
      }
      if (context.errorOutput() == null) {
        throw new IllegalArgumentException(
            "error_handling.output is required: every refused record must be kept");
      }
      ReadWithLayoutConfig settings = settings(context.config());
      SourceLayout layout = layout(settings, locations);
      Input input = Input.of(settings.input());
      inputs.resolve(input.uri(), locations);
      Map<String, CollectionContract> out = new LinkedHashMap<>();
      out.put(
          "main",
          new CollectionContract(
              SchemaConverter.fromBeamSchema(ReadWithLayout.outputSchema(layout)),
              Boundedness.BOUNDED,
              context.windowing()));
      out.put(
          context.errorOutput(),
          new CollectionContract(
              SchemaConverter.fromBeamSchema(ReadWithLayout.REFUSED_SCHEMA),
              Boundedness.BOUNDED,
              context.windowing()));
      return out;
    };
  }

  /** The runtime binding. */
  public static NodeBinding binding(Locations.ForTenant locations, InputPolicy inputs) {
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return DESCRIPTOR;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> unused) {
        if (node.declaredErrorOutput() == null) {
          throw new IllegalArgumentException("ReadWithLayout needs error_handling.output");
        }
        ReadWithLayoutConfig settings = settings(node.config());
        SourceLayout layout = layout(settings, locations);
        Input input = Input.of(settings.input());
        String resolved = inputs.resolve(input.uri(), locations);
        ReadWithLayout read =
            input.checksum() != null
                ? ReadWithLayout.ofChecksum(layout, resolved, input.checksum())
                : ReadWithLayout.of(layout, resolved, input.sha256());
        if (input.sizeBytes() != null) read = read.withSizeBytes(input.sizeBytes());
        if (settings.splitBytes() != null) read = read.withSplitBytes(settings.splitBytes());
        PCollectionTuple out = PBegin.in(pipeline).apply(node.beamLabel(), read);
        String namespace = RunCounters.step(node.nodeId());
        Map<String, PCollection<Row>> outputs = new LinkedHashMap<>();
        outputs.put(
            "main",
            out.get(ReadWithLayout.RECORDS)
                .apply(node.beamLabel() + "/CountRecords", ParDo.of(new CountFn(namespace, null)))
                .setRowSchema(out.get(ReadWithLayout.RECORDS).getSchema()));
        outputs.put(
            node.declaredErrorOutput(),
            out.get(ReadWithLayout.REFUSED)
                .apply(
                    node.beamLabel() + "/CountRefused", ParDo.of(new CountFn(namespace, "reason")))
                .setRowSchema(ReadWithLayout.REFUSED_SCHEMA));
        return outputs;
      }
    };
  }
}
