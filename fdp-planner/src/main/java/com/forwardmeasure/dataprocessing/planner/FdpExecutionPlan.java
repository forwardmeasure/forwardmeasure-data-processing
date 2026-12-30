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
 * #specDigest()} so schema drift triggers explicit operator reconciliation, and records the runner
 * the pipeline runs on ({@link #backend()}) with the reason it was chosen ({@link
 * #backendReason()}).
 */
public record FdpExecutionPlan(
    PipelineSpec spec,
    String specDigest,
    ExecutionMode executionMode,
    ExecutionPlan beamPlan,
    boolean containsCep,
    List<String> cepNodeNames,
    Map<String, ResolvedSchema> resolvedSchemas,
    RunnerBackend backend,
    String backendReason) {

  public FdpExecutionPlan {
    Objects.requireNonNull(spec, "spec");
    Objects.requireNonNull(specDigest, "specDigest");
    Objects.requireNonNull(executionMode, "executionMode");
    Objects.requireNonNull(beamPlan, "beamPlan");
    Objects.requireNonNull(backend, "backend");
    Objects.requireNonNull(backendReason, "backendReason");
    cepNodeNames = List.copyOf(cepNodeNames);
    resolvedSchemas = resolvedSchemas == null ? Map.of() : Map.copyOf(resolvedSchemas);
  }

  /** The recorded name of {@link #backend()}: beam-flink-2.2, flink-2.2-cep or beam-spark-4.2. */
  public String loweringBackend() {
    return backend.id();
  }

  /**
   * This plan on the backend recorded for its run at admission, {@code recorded}: the operator and
   * the runner plan the run again and must run it where the launcher recorded it, whatever their
   * own Spark threshold. A recorded backend the plan cannot run on (Spark for a continuous run or
   * complex event processing) is refused with the reason.
   */
  public FdpExecutionPlan onRecordedBackend(RunnerBackend recorded) {
    Objects.requireNonNull(recorded, "recorded");
    if (recorded == backend) {
      return this;
    }
    BackendRule.requireRunnable(recorded, executionMode, containsCep, beamPlan, spec.name());
    return new FdpExecutionPlan(
        spec,
        specDigest,
        executionMode,
        beamPlan,
        containsCep,
        cepNodeNames,
        resolvedSchemas,
        recorded,
        "recorded for the run at admission ("
            + recorded.id()
            + "); planning here alone would choose "
            + backend.id()
            + " because "
            + backendReason);
  }
}
