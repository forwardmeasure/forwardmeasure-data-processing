package com.forwardmeasure.dataprocessing.planner;

import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.api.ResolvedSchema;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ExecutionPlan;

/**
 * Planned execution descriptor produced by {@link FdpPlanner}. Pins resolved external schema
 * digests ({@code input_schema_url}, {@code output_schema_url}, {@code schema_url}) into {@link
 * #specDigest()} so schema drift triggers explicit operator reconciliation.
 */
public record FdpExecutionPlan(
    PipelineSpec spec,
    String specDigest,
    ExecutionMode executionMode,
    ExecutionPlan beamPlan,
    boolean containsCep,
    List<String> cepNodeNames,
    Map<String, ResolvedSchema> resolvedSchemas) {

  public FdpExecutionPlan(
      PipelineSpec spec,
      String specDigest,
      ExecutionMode executionMode,
      ExecutionPlan beamPlan,
      boolean containsCep,
      List<String> cepNodeNames) {
    this(spec, specDigest, executionMode, beamPlan, containsCep, cepNodeNames, Map.of());
  }

  public FdpExecutionPlan {
    Objects.requireNonNull(spec, "spec");
    Objects.requireNonNull(specDigest, "specDigest");
    Objects.requireNonNull(executionMode, "executionMode");
    Objects.requireNonNull(beamPlan, "beamPlan");
    cepNodeNames = List.copyOf(cepNodeNames);
    resolvedSchemas = resolvedSchemas == null ? Map.of() : Map.copyOf(resolvedSchemas);
  }

  public String loweringBackend() {
    return containsCep ? "flink-2.2-cep" : "beam-flink-2.2";
  }
}
