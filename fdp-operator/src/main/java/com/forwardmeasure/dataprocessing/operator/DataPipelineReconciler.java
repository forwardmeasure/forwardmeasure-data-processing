package com.forwardmeasure.dataprocessing.operator;

import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ErrorPolicy;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import io.javaoperatorsdk.operator.api.reconciler.Context;
import io.javaoperatorsdk.operator.api.reconciler.Reconciler;
import io.javaoperatorsdk.operator.api.reconciler.UpdateControl;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Pure-Java Kubernetes reconciler for {@link DataPipeline} resources. Validates the embedded Beam
 * YAML via {@link FdpPlanner}, computes canonical digest drift, produces the desired target
 * manifest descriptor ({@code Job} vs. {@code FlinkDeployment}), and writes observed status.
 */
public final class DataPipelineReconciler implements Reconciler<DataPipeline> {

  @FunctionalInterface
  public interface WorkloadApplier {
    void apply(String namespace, String targetKind, String targetName, Map<String, Object> manifest);
  }

  private final FdpPlanner planner;
  private final WorkloadApplier applier;

  public DataPipelineReconciler(FdpPlanner planner, WorkloadApplier applier) {
    this.planner = Objects.requireNonNull(planner, "planner");
    this.applier = Objects.requireNonNull(applier, "applier");
  }

  @Override
  public UpdateControl<DataPipeline> reconcile(
      DataPipeline resource, Context<DataPipeline> context) {
    DataPipelineStatus status =
        resource.getStatus() == null ? new DataPipelineStatus() : resource.getStatus();
    try {
      DataPipelineSpec crSpec = Objects.requireNonNull(resource.getSpec(), "spec");
      String name = resource.getMetadata().getName();
      String namespace = resource.getMetadata().getNamespace();

      PipelineSpec apiSpec =
          new PipelineSpec(
              FdpPlanner.API_VERSION,
              name,
              crSpec.getTenantId(),
              ExecutionMode.valueOf(crSpec.getExecutionMode()),
              DeliverySemantics.valueOf(crSpec.getDelivery()),
              new ErrorPolicy(crSpec.getDlqOutput(), crSpec.getMaxErrorRatio(), true),
              crSpec.getParallelism(),
              crSpec.getPipelineYaml());

      FdpExecutionPlan plan = planner.plan(apiSpec);
      String targetKind =
          plan.executionMode() == ExecutionMode.CONTINUOUS ? "FlinkDeployment" : "Job";
      String targetName = "fdp-" + name + "-" + plan.specDigest().substring(0, 8);

      boolean drifted = !plan.specDigest().equals(status.getObservedDigest());
      if (drifted) {
        applier.apply(namespace, targetKind, targetName, buildManifest(namespace, targetKind, targetName, crSpec, plan));
      }

      status.setPhase("Ready");
      status.setObservedDigest(plan.specDigest());
      status.setTargetKind(targetKind);
      status.setTargetName(targetName);
      status.setLoweringBackend(plan.loweringBackend());
      status.setMessage(drifted ? "Reconciled " + targetKind + " " + targetName : "Up to date");
      resource.setStatus(status);
      return UpdateControl.patchStatus(resource);
    } catch (RuntimeException ex) {
      status.setPhase("Invalid");
      status.setMessage(ex.getMessage());
      resource.setStatus(status);
      return UpdateControl.patchStatus(resource);
    }
  }

  static Map<String, Object> buildManifest(
      String namespace,
      String targetKind,
      String targetName,
      DataPipelineSpec spec,
      FdpExecutionPlan plan) {
    Map<String, Object> manifest = new LinkedHashMap<>();
    manifest.put(
        "apiVersion",
        "FlinkDeployment".equals(targetKind) ? "flink.apache.org/v1beta1" : "batch/v1");
    manifest.put("kind", targetKind);
    manifest.put(
        "metadata",
        Map.of(
            "name",
            targetName,
            "namespace",
            namespace == null ? "default" : namespace,
            "labels",
            Map.of(
                "app.kubernetes.io/managed-by",
                "fdp-operator",
                "fdp.forwardmeasure.com/tenant",
                spec.getTenantId(),
                "fdp.forwardmeasure.com/digest",
                plan.specDigest().substring(0, 16))));
    manifest.put("image", spec.getImageRef() == null ? "" : spec.getImageRef());
    manifest.put("parallelism", spec.getParallelism());
    manifest.put("backend", plan.loweringBackend());
    return manifest;
  }
}
