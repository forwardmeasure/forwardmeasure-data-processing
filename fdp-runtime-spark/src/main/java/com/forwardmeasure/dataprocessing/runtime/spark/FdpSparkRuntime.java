package com.forwardmeasure.dataprocessing.runtime.spark;

import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.compiler.FdpCompiler;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import java.util.Map;
import java.util.Objects;
import org.apache.beam.runners.spark.SparkPipelineOptions;
import org.apache.beam.runners.spark.SparkRunner;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CompiledPipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BeamRunner;
import org.apache.beam.sdk.options.PipelineOptionsFactory;

/**
 * Optional Apache Spark 4.2 runtime host for {@link ExecutionMode#BOUNDED} batch pipelines compiled
 * through {@link FdpCompiler} onto Beam's classic {@link SparkRunner}.
 *
 * <p>Streaming/CEP runs target {@code FdpFlinkRuntime} ({@code beam-runners-flink-2.2}) to avoid
 * upstream Beam 2.78.0 + Spark 4.2.1 {@code SparkStructuredStreamingRunner} Catalyst {@code
 * Combine.perKey} codegen bugs.
 */
public final class FdpSparkRuntime {

  private FdpSparkRuntime() {}

  public static SparkPipelineOptions optionsFor(FdpExecutionPlan plan, String sparkMaster) {
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(sparkMaster, "sparkMaster");
    if (plan.executionMode() != ExecutionMode.BOUNDED) {
      throw new IllegalArgumentException(
          "FdpSparkRuntime supports BOUNDED mode only; use FdpFlinkRuntime for CONTINUOUS mode");
    }
    if (plan.containsCep()) {
      throw new IllegalArgumentException(
          "FdpSparkRuntime does not support CEP DetectPattern nodes; use FdpFlinkRuntime");
    }
    FdpPlanner.validateRunnerCompatibility(BeamRunner.SPARK, plan);
    SparkPipelineOptions opts = PipelineOptionsFactory.as(SparkPipelineOptions.class);
    opts.setRunner(SparkRunner.class);
    opts.setSparkMaster(sparkMaster);
    opts.setJobName("fdp-" + plan.spec().tenantId() + "-" + plan.spec().name());
    opts.setStreaming(false);
    return opts;
  }

  public static PipelineResult run(
      FdpExecutionPlan plan, Map<String, NodeBinding> connectorBindings, String sparkMaster) {
    SparkPipelineOptions options = optionsFor(plan, sparkMaster);
    CompiledPipeline compiled = FdpCompiler.withBindings(connectorBindings).compile(plan, options);
    return compiled.pipeline().run();
  }
}
