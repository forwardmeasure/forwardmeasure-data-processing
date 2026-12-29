package com.forwardmeasure.dataprocessing.operator;

import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import io.fabric8.kubernetes.api.model.ConfigMap;
import io.fabric8.kubernetes.api.model.ConfigMapBuilder;
import io.fabric8.kubernetes.api.model.ContainerBuilder;
import io.fabric8.kubernetes.api.model.EmptyDirVolumeSource;
import io.fabric8.kubernetes.api.model.EnvVarBuilder;
import io.fabric8.kubernetes.api.model.GenericKubernetesResource;
import io.fabric8.kubernetes.api.model.GenericKubernetesResourceBuilder;
import io.fabric8.kubernetes.api.model.OwnerReference;
import io.fabric8.kubernetes.api.model.OwnerReferenceBuilder;
import io.fabric8.kubernetes.api.model.PodSecurityContextBuilder;
import io.fabric8.kubernetes.api.model.SecurityContextBuilder;
import io.fabric8.kubernetes.api.model.VolumeBuilder;
import io.fabric8.kubernetes.api.model.VolumeMountBuilder;
import io.fabric8.kubernetes.api.model.batch.v1.Job;
import io.fabric8.kubernetes.api.model.batch.v1.JobBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.base.ResourceDefinitionContext;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Production {@link DataPipelineReconciler.WorkloadApplier} backed by Fabric8 server-side apply:
 *
 * <ul>
 *   <li>Persists an immutable owned {@code ConfigMap} carrying {@code pipeline.yaml} and pinned
 *       {@code resolved-schemas.json} mounted into the runner.
 *   <li>Dispatches {@code BOUNDED} pipelines as hardened {@code batch/v1 Job} resources with a
 *       writable {@code emptyDir} mounted at {@code /tmp} (for Netty/Beam/Flink native libs).
 *   <li>Dispatches {@code CONTINUOUS} pipelines as Flink Kubernetes Operator {@code
 *       flink.apache.org/v1beta1 FlinkDeployment} resources with {@code jarURI}, {@code
 *       entryClass}, configurable JM/TM resources, {@code upgradeMode}, and optional checkpoint
 *       storage.
 *   <li>Attaches {@code ownerReferences} pointing to the parent {@code DataPipeline}, observes real
 *       child status, and deletes superseded children cleanly on drift.
 * </ul>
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
  private final String defaultJarUri;
  private final String flinkVersion;
  private final String runnerServiceAccount;
  private final String pulsarServiceUrl;
  private final String pulsarAuthSecretName;

  public Fabric8WorkloadApplier(
      KubernetesClient client,
      String defaultFlinkImage,
      String flinkVersion,
      String runnerServiceAccount,
      String pulsarServiceUrl) {
    this(
        client,
        defaultFlinkImage,
        "local:///opt/fdp/fdp-runner.jar",
        flinkVersion,
        runnerServiceAccount,
        pulsarServiceUrl,
        null);
  }

  public Fabric8WorkloadApplier(
      KubernetesClient client,
      String defaultFlinkImage,
      String defaultJarUri,
      String flinkVersion,
      String runnerServiceAccount,
      String pulsarServiceUrl) {
    this(
        client,
        defaultFlinkImage,
        defaultJarUri,
        flinkVersion,
        runnerServiceAccount,
        pulsarServiceUrl,
        null);
  }

  public Fabric8WorkloadApplier(
      KubernetesClient client,
      String defaultFlinkImage,
      String defaultJarUri,
      String flinkVersion,
      String runnerServiceAccount,
      String pulsarServiceUrl,
      String pulsarAuthSecretName) {
    this.client = Objects.requireNonNull(client, "client");
    this.defaultFlinkImage = Objects.requireNonNull(defaultFlinkImage, "defaultFlinkImage");
    this.defaultJarUri = Objects.requireNonNull(defaultJarUri, "defaultJarUri");
    this.flinkVersion = Objects.requireNonNull(flinkVersion, "flinkVersion");
    this.runnerServiceAccount =
        Objects.requireNonNull(runnerServiceAccount, "runnerServiceAccount");
    this.pulsarServiceUrl = Objects.requireNonNull(pulsarServiceUrl, "pulsarServiceUrl");
    this.pulsarAuthSecretName =
        pulsarAuthSecretName == null || pulsarAuthSecretName.isBlank()
            ? null
            : pulsarAuthSecretName.trim();
  }

  @Override
  public void apply(
      String namespace, String targetKind, String targetName, Map<String, Object> manifest) {
    String ns = (namespace == null || namespace.isBlank()) ? "default" : namespace;
    String configMapName = targetName + "-plan";
    applyPlanConfigMap(ns, configMapName, manifest);
    if ("FlinkDeployment".equals(targetKind)) {
      applyFlinkDeployment(ns, targetName, configMapName, manifest);
    } else if ("Job".equals(targetKind)) {
      applyBatchJob(ns, targetName, configMapName, manifest);
    } else {
      throw new IllegalArgumentException("Unsupported DataPipeline targetKind: " + targetKind);
    }
  }

  @Override
  public DataPipelineReconciler.ObservedChild observe(
      String namespace, String targetKind, String targetName) {
    String ns = (namespace == null || namespace.isBlank()) ? "default" : namespace;
    if ("Job".equals(targetKind)) {
      Job job = client.batch().v1().jobs().inNamespace(ns).withName(targetName).get();
      if (job == null) {
        return new DataPipelineReconciler.ObservedChild(
            "Pending", null, null, "Job not yet visible in API server");
      }
      String uid = job.getMetadata() == null ? null : job.getMetadata().getUid();
      var st = job.getStatus();
      if (st != null && st.getSucceeded() != null && st.getSucceeded() > 0) {
        return new DataPipelineReconciler.ObservedChild(
            "Succeeded", uid, targetName, "Job completed successfully");
      }
      if (st != null && st.getFailed() != null && st.getFailed() > 0) {
        return new DataPipelineReconciler.ObservedChild(
            "Failed", uid, targetName, "Job failed (" + st.getFailed() + " attempt(s))");
      }
      if (st != null && st.getActive() != null && st.getActive() > 0) {
        return new DataPipelineReconciler.ObservedChild(
            "Running", uid, targetName, "Job active (" + st.getActive() + " pod(s))");
      }
      return new DataPipelineReconciler.ObservedChild("Pending", uid, targetName, "Job pending");
    }
    GenericKubernetesResource fd =
        client
            .genericKubernetesResources(FLINK_DEPLOYMENT_CONTEXT)
            .inNamespace(ns)
            .withName(targetName)
            .get();
    if (fd == null) {
      return new DataPipelineReconciler.ObservedChild(
          "Pending", null, null, "FlinkDeployment not yet visible");
    }
    String uid = fd.getMetadata() == null ? null : fd.getMetadata().getUid();
    Object rawStatus = fd.getAdditionalProperties().get("status");
    if (rawStatus instanceof Map<?, ?> statusMap) {
      Object jobStatusObj = statusMap.get("jobStatus");
      if (jobStatusObj instanceof Map<?, ?> js) {
        String state = Objects.toString(js.get("state"), "");
        String jobId = Objects.toString(js.get("jobId"), null);
        return switch (state.toUpperCase()) {
          case "RUNNING" ->
              new DataPipelineReconciler.ObservedChild("Running", uid, jobId, "Flink job RUNNING");
          case "FINISHED" ->
              new DataPipelineReconciler.ObservedChild(
                  "Succeeded", uid, jobId, "Flink job FINISHED");
          case "FAILED", "FAILING" ->
              new DataPipelineReconciler.ObservedChild("Failed", uid, jobId, "Flink job " + state);
          case "CANCELED", "CANCELLING" ->
              new DataPipelineReconciler.ObservedChild(
                  "Cancelled", uid, jobId, "Flink job " + state);
          default ->
              new DataPipelineReconciler.ObservedChild(
                  "Pending", uid, jobId, "Flink job state: " + state);
        };
      }
    }
    return new DataPipelineReconciler.ObservedChild(
        "Pending", uid, null, "FlinkDeployment awaiting status");
  }

  @Override
  public void delete(String namespace, String targetKind, String targetName) {
    String ns = (namespace == null || namespace.isBlank()) ? "default" : namespace;
    if ("Job".equals(targetKind)) {
      client.batch().v1().jobs().inNamespace(ns).withName(targetName).delete();
    } else if ("FlinkDeployment".equals(targetKind)) {
      client
          .genericKubernetesResources(FLINK_DEPLOYMENT_CONTEXT)
          .inNamespace(ns)
          .withName(targetName)
          .delete();
    }
    client.configMaps().inNamespace(ns).withName(targetName + "-plan").delete();
  }

  private void applyPlanConfigMap(
      String namespace, String configMapName, Map<String, Object> manifest) {
    Map<String, String> labels = extractLabels(manifest);
    List<OwnerReference> owners = extractOwnerRefs(manifest);
    ConfigMap cm =
        new ConfigMapBuilder()
            .withNewMetadata()
            .withName(configMapName)
            .withNamespace(namespace)
            .withLabels(labels)
            .withOwnerReferences(owners)
            .endMetadata()
            .withImmutable(false)
            .addToData("pipeline.yaml", Objects.toString(manifest.get("pipelineYaml"), ""))
            .addToData(
                "resolved-schemas.json",
                Objects.toString(manifest.get("resolvedSchemasJson"), "{}"))
            .build();
    client.configMaps().inNamespace(namespace).resource(cm).forceConflicts().serverSideApply();
  }

  private void applyBatchJob(
      String namespace, String name, String configMapName, Map<String, Object> manifest) {
    String image = resolveImage(manifest);
    Map<String, String> labels = extractLabels(manifest);
    List<OwnerReference> owners = extractOwnerRefs(manifest);
    java.util.List<io.fabric8.kubernetes.api.model.Volume> jobVolumes =
        new java.util.ArrayList<>(
            List.of(
                new VolumeBuilder()
                    .withName("plan")
                    .withNewConfigMap()
                    .withName(configMapName)
                    .endConfigMap()
                    .build(),
                new VolumeBuilder()
                    .withName("tmp")
                    .withEmptyDir(new EmptyDirVolumeSource())
                    .build()));
    java.util.List<io.fabric8.kubernetes.api.model.VolumeMount> jobMounts =
        new java.util.ArrayList<>(
            List.of(
                new VolumeMountBuilder()
                    .withName("plan")
                    .withMountPath("/etc/fdp/plan")
                    .withReadOnly(true)
                    .build(),
                new VolumeMountBuilder().withName("tmp").withMountPath("/tmp").build()));
    java.util.List<io.fabric8.kubernetes.api.model.EnvVar> jobEnv =
        new java.util.ArrayList<>(
            List.of(
                new EnvVarBuilder()
                    .withName("FDP_RUN_ID")
                    .withValue(Objects.toString(manifest.get("runId"), ""))
                    .build(),
                new EnvVarBuilder()
                    .withName("FDP_EXPECTED_DIGEST")
                    .withValue(Objects.toString(manifest.get("expectedDigest"), ""))
                    .build(),
                new EnvVarBuilder()
                    .withName("FDP_EXECUTION_MODE")
                    .withValue(Objects.toString(manifest.get("executionMode"), "BOUNDED"))
                    .build(),
                new EnvVarBuilder()
                    .withName("FDP_DELIVERY")
                    .withValue(Objects.toString(manifest.get("delivery"), "AT_LEAST_ONCE"))
                    .build(),
                new EnvVarBuilder()
                    .withName("FDP_PIPELINE_YAML_PATH")
                    .withValue("/etc/fdp/plan/pipeline.yaml")
                    .build(),
                new EnvVarBuilder()
                    .withName("FDP_RESOLVED_SCHEMAS_PATH")
                    .withValue("/etc/fdp/plan/resolved-schemas.json")
                    .build(),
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
                    .build()));
    if (pulsarAuthSecretName != null) {
      jobVolumes.add(
          new VolumeBuilder()
              .withName("pulsar-client")
              .withNewSecret()
              .withSecretName(pulsarAuthSecretName)
              .endSecret()
              .build());
      jobMounts.add(
          new VolumeMountBuilder()
              .withName("pulsar-client")
              .withMountPath("/var/run/secrets/pulsar")
              .withReadOnly(true)
              .build());
      jobEnv.add(
          new EnvVarBuilder()
              .withName("FDP_PULSAR_AUTH_TOKEN_FILE")
              .withValue("/var/run/secrets/pulsar/token")
              .build());
    }
    Job job =
        new JobBuilder()
            .withNewMetadata()
            .withName(name)
            .withNamespace(namespace)
            .withLabels(labels)
            .withOwnerReferences(owners)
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
            .withVolumes(jobVolumes)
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
                    .withVolumeMounts(jobMounts)
                    .withEnv(jobEnv)
                    .build())
            .endSpec()
            .endTemplate()
            .endSpec()
            .build();
    client
        .batch()
        .v1()
        .jobs()
        .inNamespace(namespace)
        .resource(job)
        .forceConflicts()
        .serverSideApply();
  }

  private void applyFlinkDeployment(
      String namespace, String name, String configMapName, Map<String, Object> manifest) {
    GenericKubernetesResource resource =
        buildFlinkDeploymentResource(namespace, name, configMapName, manifest);
    client
        .genericKubernetesResources(FLINK_DEPLOYMENT_CONTEXT)
        .inNamespace(namespace)
        .resource(resource)
        .forceConflicts()
        .serverSideApply();
  }

  GenericKubernetesResource buildFlinkDeploymentResource(
      String namespace, String name, String configMapName, Map<String, Object> manifest) {
    String image = resolveImage(manifest);
    String jarUri = Objects.toString(manifest.get("jarUri"), "");
    if (jarUri.isBlank()) {
      jarUri = defaultJarUri;
    }
    String entryClass =
        Objects.toString(
            manifest.get("entryClass"),
            "com.forwardmeasure.dataprocessing.runtime.flink.FdpRunnerMain");
    Map<String, String> labels = extractLabels(manifest);
    List<OwnerReference> owners = extractOwnerRefs(manifest);
    int parallelism = manifest.get("parallelism") instanceof Number n ? n.intValue() : 1;
    String jmMem = Objects.toString(manifest.get("jobManagerMemory"), "1024m");
    String tmMem = Objects.toString(manifest.get("taskManagerMemory"), "2048m");
    String upgradeMode = Objects.toString(manifest.get("upgradeMode"), "last-state");
    String checkpointDir = Objects.toString(manifest.get("checkpointDir"), "");

    Map<String, String> flinkConf = new LinkedHashMap<>();
    flinkConf.put("taskmanager.numberOfTaskSlots", String.valueOf(Math.max(1, parallelism)));
    flinkConf.put("fdp.pulsar.serviceUrl", pulsarServiceUrl);
    if (!checkpointDir.isBlank()) {
      flinkConf.put("state.checkpoints.dir", checkpointDir);
      flinkConf.put(
          "execution.checkpointing.externalized-checkpoint-retention", "RETAIN_ON_CANCELLATION");
    }

    Map<String, Object> spec = new LinkedHashMap<>();
    spec.put("image", image);
    spec.put("flinkVersion", flinkVersion);
    spec.put("serviceAccount", runnerServiceAccount);
    spec.put("flinkConfiguration", flinkConf);
    spec.put("jobManager", Map.of("resource", Map.of("memory", jmMem, "cpu", 1)));
    spec.put("taskManager", Map.of("resource", Map.of("memory", tmMem, "cpu", 1)));
    spec.put(
        "job",
        Map.of(
            "jarURI", jarUri,
            "entryClass", entryClass,
            "parallelism", parallelism,
            "upgradeMode", upgradeMode,
            "state", "running",
            "args",
                List.of(
                    "--run-id",
                    Objects.toString(manifest.get("runId"), ""),
                    "--expected-digest",
                    Objects.toString(manifest.get("expectedDigest"), ""),
                    "--pipeline-yaml",
                    "/etc/fdp/plan/pipeline.yaml",
                    "--resolved-schemas",
                    "/etc/fdp/plan/resolved-schemas.json")));
    java.util.List<Map<String, Object>> flinkVolumes =
        new java.util.ArrayList<>(
            List.of(
                Map.of("name", "plan", "configMap", Map.of("name", configMapName)),
                Map.of("name", "tmp", "emptyDir", Map.of())));
    java.util.List<Map<String, Object>> flinkMounts =
        new java.util.ArrayList<>(
            List.of(
                Map.of("name", "plan", "mountPath", "/etc/fdp/plan", "readOnly", true),
                Map.of("name", "tmp", "mountPath", "/tmp")));
    Map<String, Object> flinkMainContainer = new LinkedHashMap<>();
    flinkMainContainer.put("name", "flink-main-container");
    // Codex V1: expose FDP_PULSAR_SERVICE_URL on flink-main-container in podTemplate so both
    // JobManager and TaskManager enforce host-scoped platform JWT attachment (fail-closed).
    java.util.List<Map<String, Object>> flinkEnv =
        new java.util.ArrayList<>(
            List.of(Map.of("name", "FDP_PULSAR_SERVICE_URL", "value", pulsarServiceUrl)));
    if (pulsarAuthSecretName != null) {
      flinkVolumes.add(
          Map.of("name", "pulsar-client", "secret", Map.of("secretName", pulsarAuthSecretName)));
      flinkMounts.add(
          Map.of(
              "name", "pulsar-client", "mountPath", "/var/run/secrets/pulsar", "readOnly", true));
      flinkEnv.add(
          Map.of("name", "FDP_PULSAR_AUTH_TOKEN_FILE", "value", "/var/run/secrets/pulsar/token"));
      if (pulsarServiceUrl != null && pulsarServiceUrl.startsWith("pulsar+ssl://")) {
        flinkEnv.add(
            Map.of(
                "name",
                "FDP_PULSAR_TLS_TRUST_CERTS_FILE_PATH",
                "value",
                "/var/run/secrets/pulsar/ca.crt"));
      }
    }
    flinkMainContainer.put("env", flinkEnv);
    flinkMainContainer.put("volumeMounts", flinkMounts);
    spec.put(
        "podTemplate",
        Map.of(
            "spec",
            Map.of(
                "securityContext",
                Map.of("runAsNonRoot", true, "seccompProfile", Map.of("type", "RuntimeDefault")),
                "volumes",
                flinkVolumes,
                "containers",
                List.of(flinkMainContainer))));

    return new GenericKubernetesResourceBuilder()
        .withApiVersion("flink.apache.org/v1beta1")
        .withKind("FlinkDeployment")
        .withNewMetadata()
        .withName(name)
        .withNamespace(namespace)
        .withLabels(labels)
        .withOwnerReferences(owners)
        .endMetadata()
        .withAdditionalProperties(Map.of("spec", spec))
        .build();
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

  private static List<OwnerReference> extractOwnerRefs(Map<String, Object> manifest) {
    Object meta = manifest.get("metadata");
    if (meta instanceof Map<?, ?> m
        && m.get("ownerName") instanceof String ownerName
        && m.get("ownerUid") instanceof String ownerUid
        && !ownerUid.isBlank()) {
      return List.of(
          new OwnerReferenceBuilder()
              .withApiVersion(FdpPlanner.API_VERSION)
              .withKind("DataPipeline")
              .withName(ownerName)
              .withUid(ownerUid)
              .withController(true)
              .withBlockOwnerDeletion(true)
              .build());
    }
    return List.of();
  }
}
