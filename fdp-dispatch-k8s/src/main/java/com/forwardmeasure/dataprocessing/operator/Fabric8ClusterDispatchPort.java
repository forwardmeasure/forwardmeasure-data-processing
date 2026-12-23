package com.forwardmeasure.dataprocessing.operator;

import com.forwardmeasure.dataprocessing.api.RunState;
import com.forwardmeasure.dataprocessing.launcher.PipelineRunDispatcher;
import com.forwardmeasure.dataprocessing.launcher.jpa.entity.PipelineRunEntity;
import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Real Fabric8 Kubernetes implementation of {@link PipelineRunDispatcher.ClusterDispatchPort}:
 * creates {@code DataPipeline} custom resources ({@code fdp.forwardmeasure.com/v1alpha1}) from
 * immutable durable {@link PipelineRunEntity} snapshots and deletes them on cancellation,
 * confirming stop only once the CR is completely gone from the API server.
 */
public final class Fabric8ClusterDispatchPort implements PipelineRunDispatcher.ClusterDispatchPort {

  private final KubernetesClient client;
  private final String defaultNamespace;
  private final String runnerImage;
  private final String jarUri;

  public Fabric8ClusterDispatchPort(
      KubernetesClient client, String defaultNamespace, String runnerImage, String jarUri) {
    this.client = Objects.requireNonNull(client, "client");
    this.defaultNamespace = Objects.requireNonNull(defaultNamespace, "defaultNamespace");
    this.runnerImage = Objects.requireNonNull(runnerImage, "runnerImage");
    this.jarUri = Objects.requireNonNull(jarUri, "jarUri");
  }

  @Override
  public PipelineRunDispatcher.DispatchReceipt dispatch(PipelineRunEntity run) {
    Objects.requireNonNull(run, "run");
    String namespace = resolveNamespace(run.getTenantId());
    String crName = crNameFor(run);

    DataPipelineSpec spec = new DataPipelineSpec();
    spec.setRunId(run.getUuid().toString());
    spec.setPipelineName(run.getPipelineName());
    spec.setTenantId(run.getTenantId());
    spec.setExecutionMode(run.getExecutionMode().name());
    spec.setDelivery(run.getDelivery() == null ? "AT_LEAST_ONCE" : run.getDelivery().name());
    spec.setParallelism(run.getParallelism() == null ? 1 : run.getParallelism());
    spec.setImageRef(runnerImage);
    spec.setJarUri(jarUri);
    spec.setExpectedDigest(run.getSpecDigest());
    spec.setPipelineYaml(run.getPipelineYaml());
    spec.setResolvedSchemasJson(
        run.getResolvedSchemasJson() == null ? "{}" : run.getResolvedSchemasJson());
    spec.setDlqOutput(run.getErrorOutput() == null ? "dlq" : run.getErrorOutput());
    spec.setMaxErrorRatio(run.getMaxErrorRatio() == null ? 0.0 : run.getMaxErrorRatio());
    spec.setIncludeOffendingValue(Boolean.TRUE.equals(run.getIncludeOffendingValue()));

    DataPipeline cr = new DataPipeline();
    cr.setMetadata(
        new ObjectMetaBuilder()
            .withName(crName)
            .withNamespace(namespace)
            .withLabels(
                Map.of(
                    "app.kubernetes.io/managed-by", "fdp-launcher",
                    "fdp.forwardmeasure.com/tenant", run.getTenantId(),
                    "fdp.forwardmeasure.com/run-id", run.getUuid().toString()))
            .build());
    cr.setSpec(spec);

    DataPipeline applied =
        client.resources(DataPipeline.class).inNamespace(namespace).resource(cr).serverSideApply();
    String uid =
        applied != null && applied.getMetadata() != null ? applied.getMetadata().getUid() : null;
    return new PipelineRunDispatcher.DispatchReceipt(
        "DataPipeline", crName, uid, run.getSpecDigest());
  }

  @Override
  public boolean requestStop(PipelineRunEntity run) {
    Objects.requireNonNull(run, "run");
    String namespace = resolveNamespace(run.getTenantId());
    String crName = run.getChildName() != null ? run.getChildName() : crNameFor(run);
    var ref = client.resources(DataPipeline.class).inNamespace(namespace).withName(crName);
    DataPipeline existing = ref.get();
    if (existing == null) {
      return true;
    }
    ref.delete();
    // Confirm stopped only after the CR is actually removed from the API server
    return ref.get() == null;
  }

  @Override
  public Optional<PipelineRunDispatcher.ObservedStatus> observe(PipelineRunEntity run) {
    Objects.requireNonNull(run, "run");
    String namespace = resolveNamespace(run.getTenantId());
    String crName = run.getChildName() != null ? run.getChildName() : crNameFor(run);
    DataPipeline existing =
        client.resources(DataPipeline.class).inNamespace(namespace).withName(crName).get();
    if (existing == null || existing.getStatus() == null) {
      return Optional.empty();
    }
    DataPipelineStatus status = existing.getStatus();
    RunState mapped = mapPhase(status.getPhase());
    if (mapped == null) {
      return Optional.empty();
    }
    return Optional.of(
        new PipelineRunDispatcher.ObservedStatus(
            mapped, status.getMessage(), status.getExternalJobId()));
  }

  private static RunState mapPhase(String phase) {
    if (phase == null || phase.isBlank()) {
      return null;
    }
    return switch (phase.trim().toUpperCase(Locale.ROOT)) {
      case "PENDING", "ACCEPTED" -> RunState.ACCEPTED;
      case "RUNNING", "RECONCILING" -> RunState.RUNNING;
      case "SUCCEEDED", "COMPLETED", "FINISHED" -> RunState.SUCCEEDED;
      case "FAILED", "ERROR", "INVALID" -> RunState.FAILED;
      case "CANCELLED", "CANCELED" -> RunState.CANCELLED;
      default -> null;
    };
  }

  private String resolveNamespace(String tenantId) {
    return (defaultNamespace == null || defaultNamespace.isBlank()) ? tenantId : defaultNamespace;
  }

  private static String crNameFor(PipelineRunEntity run) {
    String raw =
        ("fdp-" + run.getPipelineName() + "-" + run.getUuid())
            .toLowerCase()
            .replaceAll("[^a-z0-9-]", "-");
    return raw.length() > 63 ? raw.substring(0, 63).replaceAll("-+$", "") : raw;
  }
}
