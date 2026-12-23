package com.forwardmeasure.dataprocessing.compiler;

import com.forwardmeasure.dataprocessing.api.ResolvedSchema;
import com.forwardmeasure.dataprocessing.api.SchemaResolver;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CompiledPipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.PipelineCompiler;
import org.apache.beam.sdk.options.PipelineOptions;

/**
 * Compiles an {@link FdpExecutionPlan} onto Apache Beam using pure-Java bindings only.
 *
 * <p>Uses a pinned {@link SchemaResolver} backed exclusively by {@link
 * FdpExecutionPlan#resolvedSchemas()} so compiled pipelines never re-fetch mutable remote schemas
 * after admission.
 */
public final class FdpCompiler {
  private final Map<String, NodeBinding> bindings;

  public FdpCompiler(Map<String, NodeBinding> bindings) {
    this.bindings = new LinkedHashMap<>(bindings);
  }

  public static FdpCompiler withBindings(Map<String, NodeBinding> extra) {
    Map<String, NodeBinding> merged = new LinkedHashMap<>(FdpCoreBindings.all());
    merged.putAll(extra);
    return new FdpCompiler(merged);
  }

  /** Creates a read-only {@link SchemaResolver} serving only schemas pinned at plan time. */
  public static SchemaResolver pinnedResolverFor(FdpExecutionPlan plan) {
    Map<String, ResolvedSchema> snapshot = Map.copyOf(plan.resolvedSchemas());
    return url -> {
      ResolvedSchema found = snapshot.get(url);
      if (found == null) {
        throw new IllegalStateException(
            "Schema URL '" + url + "' was not resolved and pinned at plan time");
      }
      return found;
    };
  }

  public CompiledPipeline compile(FdpExecutionPlan plan, PipelineOptions options) {
    if (plan.containsCep()) {
      throw new IllegalStateException(
          "Plan contains DetectPattern CEP nodes "
              + plan.cepNodeNames()
              + "; lower with fdp-cep (FdpCepYamlBridge) instead of Beam FlinkRunner");
    }
    Map<String, NodeBinding> effective = new LinkedHashMap<>(bindings);
    double maxErrorRatio =
        plan.spec() != null && plan.spec().errors() != null
            ? plan.spec().errors().maxErrorRatio()
            : 1.0;
    // Enforce plan-level ErrorPolicy.max_error_ratio on core validating/transforming bindings
    effective.put("ValidateContract", FdpCoreBindings.validateContract(maxErrorRatio));
    effective.put("TransformPayload", FdpCoreBindings.transformPayload(maxErrorRatio));
    // If plan resolved schemas at admission, ensure ValidateJsonSchema serves ONLY pinned bytes
    if (!plan.resolvedSchemas().isEmpty()) {
      SchemaResolver pinned = pinnedResolverFor(plan);
      effective.put(
          "ValidateJsonSchema", FdpCoreBindings.validateJsonSchema(pinned, maxErrorRatio));
    } else if (effective.containsKey("ValidateJsonSchema")) {
      effective.put("ValidateJsonSchema", FdpCoreBindings.validateJsonSchema(null, maxErrorRatio));
    }
    return new PipelineCompiler(effective).compile(plan.beamPlan(), options).orThrow();
  }
}
