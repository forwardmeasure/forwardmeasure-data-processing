package com.forwardmeasure.dataprocessing.planner;

import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import java.util.List;
import java.util.Objects;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ExecutionPlan;

/**
 * Planned execution descriptor produced by {@link FdpPlanner}. Indicates whether the pipeline
 * lowers directly onto Beam FlinkRunner or onto the native Flink 2.2 CEP backend (Phase 2).
 */
public record FdpExecutionPlan(
    PipelineSpec spec,
    String specDigest,
    ExecutionMode executionMode,
    ExecutionPlan beamPlan,
    boolean containsCep,
    List<String> cepNodeNames) {

  public FdpExecutionPlan {
    Objects.requireNonNull(spec, "spec");
    Objects.requireNonNull(specDigest, "specDigest");
    Objects.requireNonNull(executionMode, "executionMode");
    Objects.requireNonNull(beamPlan, "beamPlan");
    cepNodeNames = List.copyOf(cepNodeNames);
  }

  public String loweringBackend() {
    return containsCep ? "flink-2.2-cep" : "beam-flink-2.2";
  }
}
