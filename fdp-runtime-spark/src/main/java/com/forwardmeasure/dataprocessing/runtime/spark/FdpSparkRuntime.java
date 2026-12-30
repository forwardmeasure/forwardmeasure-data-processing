package com.forwardmeasure.dataprocessing.runtime.spark;

import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.compiler.FdpCompiler;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import java.util.Map;
import java.util.Objects;
import org.apache.beam.runners.spark.SparkContextOptions;
import org.apache.beam.runners.spark.SparkPipelineOptions;
import org.apache.beam.runners.spark.SparkRunner;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CompiledPipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BeamRunner;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.spark.api.java.JavaSparkContext;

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
    opts.setJobName(applicationName(plan));
    opts.setStreaming(false);
    return opts;
  }

  public static PipelineResult run(
      FdpExecutionPlan plan, Map<String, NodeBinding> connectorBindings, String sparkMaster) {
    SparkPipelineOptions options = optionsFor(plan, sparkMaster);
    CompiledPipeline compiled = FdpCompiler.withBindings(connectorBindings).compile(plan, options);
    return compiled.pipeline().run();
  }

  /**
   * Runs {@code plan} on a Spark context the caller created ({@link SparkOnKubernetes} for a driver
   * on Kubernetes), which must have {@code sparkMaster} as its master. Beam uses that context and
   * does not stop it: the caller stops it once it has read the run's outcome.
   */
  public static PipelineResult run(
      FdpExecutionPlan plan,
      Map<String, NodeBinding> connectorBindings,
      String sparkMaster,
      JavaSparkContext context) {
    Objects.requireNonNull(context, "context");
    if (!sparkMaster.equals(context.master())) {
      throw new IllegalArgumentException(
          "The Spark context's master is " + context.master() + ", not the run's " + sparkMaster);
    }
    SparkContextOptions options = optionsFor(plan, sparkMaster).as(SparkContextOptions.class);
    options.setUsesProvidedSparkContext(true);
    options.setProvidedSparkContext(context);
    CompiledPipeline compiled = FdpCompiler.withBindings(connectorBindings).compile(plan, options);
    return compiled.pipeline().run();
  }

  /** The application name a run's Spark context carries: {@code fdp-<tenant>-<pipeline>}. */
  public static String applicationName(FdpExecutionPlan plan) {
    return "fdp-" + plan.spec().tenantId() + "-" + plan.spec().name();
  }
}
