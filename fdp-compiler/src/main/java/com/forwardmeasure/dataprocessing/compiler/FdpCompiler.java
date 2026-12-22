package com.forwardmeasure.dataprocessing.compiler;

import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CompiledPipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.PipelineCompiler;
import org.apache.beam.sdk.options.PipelineOptions;

/** Compiles an {@link FdpExecutionPlan} onto Apache Beam using pure-Java bindings only. */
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

  public CompiledPipeline compile(FdpExecutionPlan plan, PipelineOptions options) {
    if (plan.containsCep()) {
      throw new IllegalStateException(
          "Plan contains DetectPattern CEP nodes "
              + plan.cepNodeNames()
              + "; lower with fdp-cep instead of Beam FlinkRunner");
    }
    return new PipelineCompiler(bindings).compile(plan.beamPlan(), options).orThrow();
  }
}
