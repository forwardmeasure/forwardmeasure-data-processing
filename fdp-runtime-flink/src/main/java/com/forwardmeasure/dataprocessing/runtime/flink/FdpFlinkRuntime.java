package com.forwardmeasure.dataprocessing.runtime.flink;

import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.compiler.FdpCompiler;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import java.util.Map;
import java.util.Objects;
import org.apache.beam.runners.flink.FlinkPipelineOptions;
import org.apache.beam.runners.flink.FlinkRunner;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CompiledPipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BeamRunner;
import org.apache.beam.sdk.options.PipelineOptionsFactory;

/**
 * Single unified Apache Flink 2.2 runtime host for {@code forwardmeasure-data-processing}.
 * Eliminates legacy FDS's 2×2×2 Pekko/KafkaStreams/Spark matrix: both {@link ExecutionMode#BOUNDED}
 * and {@link ExecutionMode#CONTINUOUS} compile through the same {@link FdpCompiler} onto {@link
 * FlinkRunner}.
 */
public final class FdpFlinkRuntime {

  private FdpFlinkRuntime() {}

  public static FlinkPipelineOptions optionsFor(
      FdpExecutionPlan plan, String flinkMaster, long checkpointIntervalMs) {
    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(flinkMaster, "flinkMaster");
    FdpPlanner.validateRunnerCompatibility(BeamRunner.FLINK, plan);
    FlinkPipelineOptions opts = PipelineOptionsFactory.as(FlinkPipelineOptions.class);
    opts.setRunner(FlinkRunner.class);
    opts.setFlinkMaster(flinkMaster);
    opts.setParallelism(plan.spec().parallelism());
    opts.setJobName("fdp-" + plan.spec().tenantId() + "-" + plan.spec().name());
    if (plan.executionMode() == ExecutionMode.CONTINUOUS) {
      opts.setStreaming(true);
      opts.setCheckpointingInterval(Math.max(1_000L, checkpointIntervalMs));
      opts.setCheckpointingMode(
          plan.spec().delivery() == DeliverySemantics.EXACTLY_ONCE
              ? "EXACTLY_ONCE"
              : "AT_LEAST_ONCE");
    } else {
      opts.setStreaming(false);
    }
    return opts;
  }

  public static PipelineResult run(
      FdpExecutionPlan plan,
      Map<String, NodeBinding> connectorBindings,
      String flinkMaster,
      long checkpointIntervalMs) {
    FlinkPipelineOptions options = optionsFor(plan, flinkMaster, checkpointIntervalMs);
    CompiledPipeline compiled = FdpCompiler.withBindings(connectorBindings).compile(plan, options);
    return compiled.pipeline().run();
  }
}
