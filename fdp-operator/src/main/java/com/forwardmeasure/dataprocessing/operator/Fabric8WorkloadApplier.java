package com.forwardmeasure.dataprocessing.operator;

import io.fabric8.kubernetes.api.model.ContainerBuilder;
import io.fabric8.kubernetes.api.model.EnvVarBuilder;
import io.fabric8.kubernetes.api.model.GenericKubernetesResource;
import io.fabric8.kubernetes.api.model.GenericKubernetesResourceBuilder;
import io.fabric8.kubernetes.api.model.PodSecurityContextBuilder;
import io.fabric8.kubernetes.api.model.SecurityContextBuilder;
import io.fabric8.kubernetes.api.model.batch.v1.Job;
import io.fabric8.kubernetes.api.model.batch.v1.JobBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.base.ResourceDefinitionContext;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Production {@link DataPipelineReconciler.WorkloadApplier} backed by Fabric8 server-side apply.
 * Dispatches {@code BOUNDED} pipelines as {@code batch/v1 Job} resources and {@code CONTINUOUS}
 * pipelines as Flink Kubernetes Operator {@code flink.apache.org/v1beta1 FlinkDeployment}
 * resources.
 */
public final class Fabric8WorkloadApplier implements DataPipelineReconciler.WorkloadApplier {

  public static final ResourceDefinitionContext FLINK_DEPLOYMENT_CONTEXT =
      new ResourceDefinitionContext.Builder()
          .withGroup("flink.apache.org")
          .withVersion("v1beta1")
          .withPlural("flinkdeployments")
          .withNamespaced(true)
          .build();

  private final KubernetesClient client;
  private final String defaultFlinkImage;
  private final String flinkVersion;
  private final String runnerServiceAccount;
  private final String pulsarServiceUrl;

  public Fabric8WorkloadApplier(
      KubernetesClient client,
      String defaultFlinkImage,
      String flinkVersion,
      String runnerServiceAccount,
      String pulsarServiceUrl) {
    this.client = Objects.requireNonNull(client, "client");
    this.defaultFlinkImage =
        Objects.requireNonNull(defaultFlinkImage, "defaultFlinkImage");
    this.flinkVersion = Objects.requireNonNull(flinkVersion, "flinkVersion");
    this.runnerServiceAccount =
        Objects.requireNonNull(runnerServiceAccount, "runnerServiceAccount");
    this.pulsarServiceUrl = Objects.requireNonNull(pulsarServiceUrl, "pulsarServiceUrl");
  }

  @Override
  public void apply(
      String namespace, String targetKind, String targetName, Map<String, Object> manifest) {
    String ns = (namespace == null || namespace.isBlank()) ? "default" : namespace;
    if ("FlinkDeployment".equals(targetKind)) {
      applyFlinkDeployment(ns, targetName, manifest);
    } else if ("Job".equals(targetKind)) {
      applyBatchJob(ns, targetName, manifest);
    } else {
      throw new IllegalArgumentException("Unsupported DataPipeline targetKind: " + targetKind);
    }
  }

  private void applyBatchJob(String namespace, String name, Map<String, Object> manifest) {
    String image = resolveImage(manifest);
    Map<String, String> labels = extractLabels(manifest);
    Job job =
        new JobBuilder()
            .withNewMetadata()
            .withName(name)
            .withNamespace(namespace)
            .withLabels(labels)
            .endMetadata()
            .withNewSpec()
            .withBackoffLimit(1)
            .withNewTemplate()
            .withNewMetadata()
            .withLabels(labels)
            .endMetadata()
            .withNewSpec()
            .withRestartPolicy("Never")
            .withServiceAccountName(runnerServiceAccount)
            .withSecurityContext(
                new PodSecurityContextBuilder()
                    .withRunAsNonRoot(true)
                    .withNewSeccompProfile()
                    .withType("RuntimeDefault")
                    .endSeccompProfile()
                    .build())
            .withContainers(
                new ContainerBuilder()
                    .withName("fdp-runner")
                    .withImage(image)
                    .withSecurityContext(
                        new SecurityContextBuilder()
                            .withAllowPrivilegeEscalation(false)
                            .withReadOnlyRootFilesystem(true)
                            .withNewCapabilities()
                            .withDrop("ALL")
                            .endCapabilities()
                            .build())
                    .withEnv(
                        new EnvVarBuilder()
                            .withName("FDP_PULSAR_SERVICE_URL")
                            .withValue(pulsarServiceUrl)
                            .build(),
                        new EnvVarBuilder()
                            .withName("FDP_PARALLELISM")
                            .withValue(String.valueOf(manifest.getOrDefault("parallelism", 1)))
                            .build(),
                        new EnvVarBuilder()
                            .withName("FDP_LOWERING_BACKEND")
                            .withValue(String.valueOf(manifest.getOrDefault("backend", "flink")))
                            .build())
                    .build())
            .endSpec()
            .endTemplate()
            .endSpec()
            .build();
    client.batch().v1().jobs().inNamespace(namespace).resource(job).forceConflicts().serverSideApply();
  }

  private void applyFlinkDeployment(String namespace, String name, Map<String, Object> manifest) {
    String image = resolveImage(manifest);
    Map<String, String> labels = extractLabels(manifest);
    int parallelism =
        manifest.get("parallelism") instanceof Number n ? n.intValue() : 1;

    Map<String, Object> spec = new LinkedHashMap<>();
    spec.put("image", image);
    spec.put("flinkVersion", flinkVersion);
    spec.put("serviceAccount", runnerServiceAccount);
    spec.put(
        "flinkConfiguration",
        Map.of(
            "taskmanager.numberOfTaskSlots", String.valueOf(Math.max(1, parallelism)),
            "fdp.pulsar.serviceUrl", pulsarServiceUrl));
    spec.put("jobManager", Map.of("resource", Map.of("memory", "1024m", "cpu", 1)));
    spec.put("taskManager", Map.of("resource", Map.of("memory", "2048m", "cpu", 1)));
    spec.put("job", Map.of("parallelism", parallelism, "state", "running"));

    GenericKubernetesResource resource =
        new GenericKubernetesResourceBuilder()
            .withApiVersion("flink.apache.org/v1beta1")
            .withKind("FlinkDeployment")
            .withNewMetadata()
            .withName(name)
            .withNamespace(namespace)
            .withLabels(labels)
            .endMetadata()
            .withAdditionalProperties(Map.of("spec", spec))
            .build();

    client
        .genericKubernetesResources(FLINK_DEPLOYMENT_CONTEXT)
        .inNamespace(namespace)
        .resource(resource)
        .forceConflicts()
        .serverSideApply();
  }

  private String resolveImage(Map<String, Object> manifest) {
    Object raw = manifest.get("image");
    if (raw instanceof String s && !s.isBlank()) {
      return s;
    }
    return defaultFlinkImage;
  }

  @SuppressWarnings("unchecked")
  private static Map<String, String> extractLabels(Map<String, Object> manifest) {
    Object meta = manifest.get("metadata");
    if (meta instanceof Map<?, ?> m && m.get("labels") instanceof Map<?, ?> l) {
      Map<String, String> out = new LinkedHashMap<>();
      for (Map.Entry<?, ?> e : l.entrySet()) {
        out.put(String.valueOf(e.getKey()), String.valueOf(e.getValue()));
      }
      return out;
    }
    return Map.of("app.kubernetes.io/managed-by", "fdp-operator");
  }
}
