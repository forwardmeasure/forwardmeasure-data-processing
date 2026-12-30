package com.forwardmeasure.dataprocessing.operator;

import com.forwardmeasure.dataprocessing.api.Backend;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ErrorPolicy;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.api.ResolvedSchema;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import com.forwardmeasure.dataprocessing.planner.RunnerBackend;
import io.javaoperatorsdk.operator.api.reconciler.Context;
import io.javaoperatorsdk.operator.api.reconciler.Reconciler;
import io.javaoperatorsdk.operator.api.reconciler.UpdateControl;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;

/**
 * Honest Kubernetes reconciler for {@link DataPipeline} resources:
 *
 * <ul>
 *   <li>Carries immutable plan YAML, expected SHA-256 digest, run ID, and pinned resolved schemas
 *       into the target workload.
 *   <li>Separates {@code deploymentRevision} (image/parallelism/resources/plan) from {@code
 *       observedDigest} so image-only bumps still reconcile.
 *   <li>Retires superseded child workloads on drift (never leaves duplicate {@code CONTINUOUS}
 *       writers running).
 *   <li>Never sets {@code Ready} right after apply: observes actual child {@code Job} / {@code
 *       FlinkDeployment} status ({@code Pending}, {@code Running}, {@code Succeeded}, {@code
 *       Failed}).
 *   <li>Never silently reruns a terminal bounded {@code Job}.
 *   <li>Marks only specification errors ({@link IllegalArgumentException}, {@link
 *       SecurityException}) as {@code Invalid}; lets transient Kubernetes API errors retry via
 *       JOSDK.
 * </ul>
 */
public final class DataPipelineReconciler implements Reconciler<DataPipeline> {

  @FunctionalInterface
  public interface WorkloadApplier {
    void apply(String namespace, String targetKind, String targetName, RunManifest manifest);

    default ObservedChild observe(String namespace, String targetKind, String targetName) {
      return new ObservedChild("Pending", null, null, "Submitted; awaiting child status");
    }

    default void delete(String namespace, String targetKind, String targetName) {}
  }

  public record ObservedChild(String phase, String uid, String externalJobId, String message) {}

  private final FdpPlanner planner;
  private final WorkloadApplier applier;
  private final boolean enforceNamespaceTenant;

  public DataPipelineReconciler(FdpPlanner planner, WorkloadApplier applier) {
    this(planner, applier, false);
  }

  public DataPipelineReconciler(
      FdpPlanner planner, WorkloadApplier applier, boolean enforceNamespaceTenant) {
    this.planner = Objects.requireNonNull(planner, "planner");
    this.applier = Objects.requireNonNull(applier, "applier");
    this.enforceNamespaceTenant = enforceNamespaceTenant;
  }

  @Override
  public UpdateControl<DataPipeline> reconcile(
      DataPipeline resource, Context<DataPipeline> context) {
    DataPipelineStatus status =
        resource.getStatus() == null ? new DataPipelineStatus() : resource.getStatus();
    String previousPhase = status.getPhase();
    try {
      DataPipelineSpec crSpec = Objects.requireNonNull(resource.getSpec(), "spec");
      String name = resource.getMetadata().getName();
      String namespace =
          resource.getMetadata().getNamespace() == null
              ? "default"
              : resource.getMetadata().getNamespace();

      if (enforceNamespaceTenant
          && crSpec.getTenantId() != null
          && !crSpec.getTenantId().equals(namespace)
          && !("fdp-" + crSpec.getTenantId()).equals(namespace)) {
        throw new SecurityException(
            "DataPipeline tenantId '"
                + crSpec.getTenantId()
                + "' is not permitted in namespace '"
                + namespace
                + "'");
      }

      String specName =
          (crSpec.getPipelineName() != null && !crSpec.getPipelineName().isBlank())
              ? crSpec.getPipelineName()
              : name;
      PipelineSpec apiSpec =
          new PipelineSpec(
              FdpPlanner.API_VERSION,
              specName,
              crSpec.getTenantId(),
              ExecutionMode.valueOf(crSpec.getExecutionMode()),
              DeliverySemantics.valueOf(crSpec.getDelivery()),
              new ErrorPolicy(
                  crSpec.getDlqOutput(),
                  crSpec.getMaxErrorRatio(),
                  crSpec.isIncludeOffendingValue()),
              crSpec.getParallelism(),
              crSpec.getPipelineYaml(),
              crSpec.getRequestedBackend() == null || crSpec.getRequestedBackend().isBlank()
                  ? Backend.AUTO
                  : Backend.valueOf(crSpec.getRequestedBackend()));

      FdpExecutionPlan plan = planner.plan(apiSpec);
      if (crSpec.getLoweringBackend() != null && !crSpec.getLoweringBackend().isBlank()) {
        // the launcher recorded the run's runner at admission; run it there
        plan = plan.onRecordedBackend(RunnerBackend.fromId(crSpec.getLoweringBackend()));
      }
      if (crSpec.getExpectedDigest() != null
          && !crSpec.getExpectedDigest().isBlank()
          && !crSpec.getExpectedDigest().equals(plan.specDigest())) {
        throw new IllegalArgumentException(
            "Plan digest mismatch: expected "
                + crSpec.getExpectedDigest()
                + " but computed "
                + plan.specDigest());
      }

      String targetKind =
          plan.executionMode() == ExecutionMode.CONTINUOUS ? "FlinkDeployment" : "Job";
      String stableRun =
          (crSpec.getRunId() != null && !crSpec.getRunId().isBlank())
              ? crSpec.getRunId()
              : plan.specDigest().substring(0, 8);
      String shortKey = stableRun.length() > 12 ? stableRun.substring(0, 12) : stableRun;
      String targetName = sanitizeK8sName("fdp-" + name + "-" + shortKey);

      String deploymentRevision =
          ResolvedSchema.sha256Hex(
              plan.specDigest()
                  + "|"
                  + Objects.toString(crSpec.getImageRef(), "")
                  + "|"
                  + Objects.toString(crSpec.getJarUri(), "")
                  + "|"
                  + crSpec.getParallelism()
                  + "|"
                  + Objects.toString(crSpec.getJobManagerMemory(), "")
                  + "|"
                  + Objects.toString(crSpec.getTaskManagerMemory(), "")
                  + "|"
                  + Objects.toString(crSpec.getUpgradeMode(), "")
                  + "|"
                  + plan.loweringBackend());

      boolean isBoundedTerminal =
          plan.executionMode() == ExecutionMode.BOUNDED
              && ("Succeeded".equals(previousPhase) || "Failed".equals(previousPhase))
              && deploymentRevision.equals(status.getDeploymentRevision());

      boolean drifted = !deploymentRevision.equals(status.getDeploymentRevision());
      if (drifted && !isBoundedTerminal) {
        // Retire superseded child workload before/during drift replacement
        String prevTarget = status.getTargetName();
        String prevKind = status.getTargetKind();
        if (prevTarget != null && prevKind != null && !prevTarget.equals(targetName)) {
          applier.delete(namespace, prevKind, prevTarget);
        }
        RunManifest manifest =
            buildManifest(namespace, targetKind, targetName, resource, crSpec, plan, specName);
        applier.apply(namespace, targetKind, targetName, manifest);
      }

      ObservedChild observed =
          isBoundedTerminal
              ? new ObservedChild(
                  previousPhase,
                  status.getChildUid(),
                  status.getExternalJobId(),
                  status.getMessage())
              : applier.observe(namespace, targetKind, targetName);

      String newPhase = observed.phase() == null ? "Pending" : observed.phase();
      status.setPhase(newPhase);
      status.setObservedDigest(plan.specDigest());
      status.setDeploymentRevision(deploymentRevision);
      status.setObservedGeneration(
          resource.getMetadata() == null ? null : resource.getMetadata().getGeneration());
      status.setTargetKind(targetKind);
      status.setTargetName(targetName);
      status.setChildUid(observed.uid());
      status.setExternalJobId(observed.externalJobId());
      status.setLoweringBackend(plan.loweringBackend());
      status.setMessage(observed.message());
      if (!Objects.equals(previousPhase, newPhase)) {
        status.setLastTransitionAt(Instant.now().toString());
      }
      resource.setStatus(status);
      boolean active =
          "Pending".equals(newPhase)
              || "Running".equals(newPhase)
              || "Reconciling".equals(newPhase);
      return active
          ? UpdateControl.patchStatus(resource).rescheduleAfter(Duration.ofSeconds(15))
          : UpdateControl.patchStatus(resource);
    } catch (IllegalArgumentException | SecurityException specError) {
      status.setPhase("Invalid");
      status.setMessage(specError.getMessage());
      if (!Objects.equals(previousPhase, "Invalid")) {
        status.setLastTransitionAt(Instant.now().toString());
      }
      resource.setStatus(status);
      return UpdateControl.patchStatus(resource);
    }
    // Transient Kubernetes API / network exceptions propagate so JOSDK retries with backoff
  }

  private static String sanitizeK8sName(String raw) {
    String lower = raw.toLowerCase().replaceAll("[^a-z0-9-]", "-");
    return lower.length() > 63 ? lower.substring(0, 63).replaceAll("-+$", "") : lower;
  }

  static RunManifest buildManifest(
      String namespace,
      String targetKind,
      String targetName,
      DataPipeline resource,
      DataPipelineSpec spec,
      FdpExecutionPlan plan,
      String pipelineName) {
    Objects.requireNonNull(namespace, "a DataPipeline's namespace");
    Objects.requireNonNull(targetName, "a DataPipeline's workload name");
    boolean owned = resource.getMetadata() != null && resource.getMetadata().getUid() != null;
    return new RunManifest(
        targetKind,
        Map.of(
            "app.kubernetes.io/managed-by",
            "fdp-operator",
            "fdp.forwardmeasure.com/tenant",
            spec.getTenantId(),
            "fdp.forwardmeasure.com/digest",
            plan.specDigest().substring(0, 16)),
        owned ? resource.getMetadata().getName() : null,
        owned ? resource.getMetadata().getUid() : null,
        spec.getImageRef() == null ? "" : spec.getImageRef(),
        spec.getJarUri() == null ? "" : spec.getJarUri(),
        spec.getEntryClass() == null
            ? Fabric8ClusterDispatchPort.entryClassFor(plan.backend())
            : spec.getEntryClass(),
        spec.getParallelism(),
        plan.loweringBackend(),
        plan.spec().backend().name(),
        spec.getTenantId(),
        pipelineName,
        spec.getDlqOutput(),
        spec.getMaxErrorRatio(),
        spec.isIncludeOffendingValue(),
        // A DataPipeline made without the launcher is its own run: its name is the run's id.
        spec.getRunId() != null && !spec.getRunId().isBlank()
            ? spec.getRunId()
            : resource.getMetadata().getName(),
        plan.specDigest(),
        spec.getPipelineYaml(),
        spec.getResolvedSchemasJson() == null ? "{}" : spec.getResolvedSchemasJson(),
        spec.getCheckpointDir() == null ? "" : spec.getCheckpointDir(),
        // Given by the DataPipeline or, when it does not, by the operator's settings (the
        // applier's FlinkDeploymentSettings): never guessed here.
        spec.getJobManagerMemory(),
        spec.getTaskManagerMemory(),
        spec.getUpgradeMode(),
        plan.executionMode().name(),
        spec.getDelivery());
  }
}
