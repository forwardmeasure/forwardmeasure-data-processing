package com.forwardmeasure.dataprocessing.operator;

import com.forwardmeasure.dataprocessing.api.RunnerEnvironment;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import com.forwardmeasure.dataprocessing.planner.RunnerBackend;
import io.fabric8.kubernetes.api.model.ConfigMap;
import io.fabric8.kubernetes.api.model.ConfigMapBuilder;
import io.fabric8.kubernetes.api.model.Container;
import io.fabric8.kubernetes.api.model.ContainerBuilder;
import io.fabric8.kubernetes.api.model.EmptyDirVolumeSource;
import io.fabric8.kubernetes.api.model.EnvVar;
import io.fabric8.kubernetes.api.model.EnvVarBuilder;
import io.fabric8.kubernetes.api.model.GenericKubernetesResource;
import io.fabric8.kubernetes.api.model.GenericKubernetesResourceBuilder;
import io.fabric8.kubernetes.api.model.OwnerReference;
import io.fabric8.kubernetes.api.model.OwnerReferenceBuilder;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.PodSecurityContext;
import io.fabric8.kubernetes.api.model.PodSecurityContextBuilder;
import io.fabric8.kubernetes.api.model.PodTemplateSpec;
import io.fabric8.kubernetes.api.model.PodTemplateSpecBuilder;
import io.fabric8.kubernetes.api.model.SecurityContext;
import io.fabric8.kubernetes.api.model.SecurityContextBuilder;
import io.fabric8.kubernetes.api.model.Service;
import io.fabric8.kubernetes.api.model.ServiceBuilder;
import io.fabric8.kubernetes.api.model.Volume;
import io.fabric8.kubernetes.api.model.VolumeBuilder;
import io.fabric8.kubernetes.api.model.VolumeMount;
import io.fabric8.kubernetes.api.model.VolumeMountBuilder;
import io.fabric8.kubernetes.api.model.batch.v1.Job;
import io.fabric8.kubernetes.api.model.batch.v1.JobBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.base.ResourceDefinitionContext;
import io.fabric8.kubernetes.client.utils.KubernetesSerialization;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Production {@link DataPipelineReconciler.WorkloadApplier} backed by Fabric8 server-side apply:
 *
 * <ul>
 *   <li>Persists an immutable owned {@code ConfigMap} carrying {@code pipeline.yaml} and pinned
 *       {@code resolved-schemas.json} mounted into the runner.
 *   <li>Dispatches {@code BOUNDED} pipelines as hardened {@code batch/v1 Job} resources with a
 *       writable {@code emptyDir} mounted at {@code /tmp} (for Netty/Beam/Flink native libs).
 *   <li>A bounded run resolved to Spark ({@code beam-spark-4.2}) runs its Job pod as the Spark
 *       driver in client mode on Kubernetes: a per-run headless {@code Service} owned by the Job
 *       gives the driver a stable address, the downward API gives the driver its pod name (so the
 *       executor pods are owned by the driver pod and go with it) and address, and the executor
 *       pods start from a pod template carrying the Job pod's own volumes, mounts and environment.
 *   <li>The runner container keeps its termination message in a file ({@code
 *       terminationMessagePolicy: File}): the runner writes its run outcome there.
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

  /** The runner container's termination message file, where the runner writes its outcome. */
  public static final String TERMINATION_MESSAGE_PATH = "/dev/termination-log";

  /** The port the Spark driver listens on for executors, exposed by its headless Service. */
  public static final int SPARK_DRIVER_PORT = 7078;

  /** The Spark driver's block manager port, exposed by its headless Service. */
  public static final int SPARK_BLOCK_MANAGER_PORT = 7079;

  /** The executor container's name in the executor pod template. */
  public static final String SPARK_EXECUTOR_CONTAINER = "fdp-spark-executor";

  /** The plan ConfigMap key holding the driver's Spark configuration (Java properties). */
  public static final String SPARK_PROPERTIES_KEY = "spark.properties";

  /** The plan ConfigMap key holding the executor pod template. */
  public static final String SPARK_EXECUTOR_TEMPLATE_KEY = "spark-executor-pod-template.yaml";

  /** The pod label the Spark driver's headless Service selects the driver (Job) pod by. */
  public static final String SPARK_DRIVER_LABEL = "fdp.forwardmeasure.com/spark-driver";

  private static final String PLAN_DIR = "/etc/fdp/plan";

  /** The container of a FlinkDeployment's pods that the Flink operator runs Flink in. */
  static final String FLINK_MAIN_CONTAINER = "flink-main-container";

  /** The FlinkDeployment spec member that holds its pods' template. */
  static final String POD_TEMPLATE = "podTemplate";

  /**
   * The sizing and behaviour of a continuous run's FlinkDeployment that its DataPipeline does not
   * give: the job and task managers' memory and CPU, the upgrade mode, and how often a checkpoint
   * is taken (chart values {@code runners.flink.deployment.*}). Without them, a continuous run is
   * refused rather than sized by a guess.
   */
  public record FlinkDeploymentSettings(
      String jobManagerMemory,
      String jobManagerCpu,
      String taskManagerMemory,
      String taskManagerCpu,
      String upgradeMode,
      java.time.Duration checkpointInterval) {
    // The operator's settings these come from, as FDP's chart sets them.
    static final String JOB_MANAGER_MEMORY = "FDP_RUNNER_JOB_MANAGER_MEMORY";
    static final String JOB_MANAGER_CPU = "FDP_RUNNER_JOB_MANAGER_CPU";
    static final String TASK_MANAGER_MEMORY = "FDP_RUNNER_TASK_MANAGER_MEMORY";
    static final String TASK_MANAGER_CPU = "FDP_RUNNER_TASK_MANAGER_CPU";
    static final String UPGRADE_MODE = "FDP_RUNNER_UPGRADE_MODE";
    static final String CHECKPOINT_INTERVAL = "FDP_RUNNER_CHECKPOINT_INTERVAL";

    public FlinkDeploymentSettings {
      for (var entry :
          Map.of(
                  JOB_MANAGER_MEMORY, String.valueOf(jobManagerMemory),
                  JOB_MANAGER_CPU, String.valueOf(jobManagerCpu),
                  TASK_MANAGER_MEMORY, String.valueOf(taskManagerMemory),
                  TASK_MANAGER_CPU, String.valueOf(taskManagerCpu),
                  UPGRADE_MODE, String.valueOf(upgradeMode))
              .entrySet())
        if (entry.getValue().isBlank() || "null".equals(entry.getValue()))
          throw new IllegalArgumentException(entry.getKey() + " is required");
      Objects.requireNonNull(checkpointInterval, CHECKPOINT_INTERVAL);
      if (checkpointInterval.toMillis() < 1)
        throw new IllegalArgumentException(CHECKPOINT_INTERVAL + " must be positive");
    }

    /** From the operator's settings; empty when the chart gives none of them. */
    static java.util.Optional<FlinkDeploymentSettings> from(
        com.forwardmeasure.dataprocessing.api.RunnerEnvironment settings) {
      if (settings.optional(UPGRADE_MODE).isEmpty()) return java.util.Optional.empty();
      return java.util.Optional.of(
          new FlinkDeploymentSettings(
              settings.required(JOB_MANAGER_MEMORY),
              settings.required(JOB_MANAGER_CPU),
              settings.required(TASK_MANAGER_MEMORY),
              settings.required(TASK_MANAGER_CPU),
              settings.required(UPGRADE_MODE),
              java.time.Duration.parse(settings.required(CHECKPOINT_INTERVAL))));
    }
  }

  /**
   * How a bounded run resolved to Spark runs on Kubernetes: the master URL the driver uses, and
   * each executor's cores and memory. The run's parallelism decides how many executors it asks for.
   */
  public record SparkSettings(String master, int executorCores, String executorMemory) {
    public SparkSettings {
      Objects.requireNonNull(master, "master");
      Objects.requireNonNull(executorMemory, "executorMemory");
      if (!master.startsWith("k8s://")) {
        throw new IllegalArgumentException(
            "The Spark master for dispatched runs must be k8s://...; it is '" + master + "'");
      }
      if (executorCores < 1) {
        throw new IllegalArgumentException(
            "Spark executor cores must be 1 or more; it is " + executorCores);
      }
      if (!executorMemory.matches("[0-9]+[kKmMgGtT]")) {
        throw new IllegalArgumentException(
            "Spark executor memory must be a size such as 4g; it is '" + executorMemory + "'");
      }
    }

    /** The executors a run of {@code parallelism} asks for: enough cores for every slot. */
    public int executorsFor(int parallelism) {
      int slots = Math.max(1, parallelism);
      return (slots + executorCores - 1) / executorCores;
    }
  }

  private final KubernetesClient client;
  private final String defaultFlinkImage;
  private final String defaultJarUri;
  private final String flinkVersion;
  private final String runnerServiceAccount;
  private final String pulsarServiceUrl;
  private final String pulsarAuthSecretName;
  private final SparkSettings spark;
  private final RunLocations locations;
  private final RunSecrets secrets;
  private final FlinkDeploymentSettings flinkDeployments;
  private final KubernetesSerialization serialization = new KubernetesSerialization();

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
    this(
        client,
        defaultFlinkImage,
        defaultJarUri,
        flinkVersion,
        runnerServiceAccount,
        pulsarServiceUrl,
        pulsarAuthSecretName,
        null,
        RunLocations.none());
  }

  /**
   * @param spark how runs resolved to Spark run on Kubernetes; {@code null} when this operator runs
   *     no Spark runs, and a run resolved to Spark is then refused with that reason
   * @param locations the deployment's named locations and input prefixes, given to every pod a run
   *     starts
   */
  public Fabric8WorkloadApplier(
      KubernetesClient client,
      String defaultFlinkImage,
      String defaultJarUri,
      String flinkVersion,
      String runnerServiceAccount,
      String pulsarServiceUrl,
      String pulsarAuthSecretName,
      SparkSettings spark,
      RunLocations locations) {
    this(
        client,
        defaultFlinkImage,
        defaultJarUri,
        flinkVersion,
        runnerServiceAccount,
        pulsarServiceUrl,
        pulsarAuthSecretName,
        spark,
        locations,
        RunSecrets.none(),
        null);
  }

  /**
   * @param secrets each tenant's run Secrets, mounted in every pod of that tenant's runs only
   */
  public Fabric8WorkloadApplier(
      KubernetesClient client,
      String defaultFlinkImage,
      String defaultJarUri,
      String flinkVersion,
      String runnerServiceAccount,
      String pulsarServiceUrl,
      String pulsarAuthSecretName,
      SparkSettings spark,
      RunLocations locations,
      RunSecrets secrets) {
    this(
        client,
        defaultFlinkImage,
        defaultJarUri,
        flinkVersion,
        runnerServiceAccount,
        pulsarServiceUrl,
        pulsarAuthSecretName,
        spark,
        locations,
        secrets,
        null);
  }

  /**
   * @param flinkDeployments how a continuous run's FlinkDeployment is sized; null when continuous
   *     runs are not configured, and each is refused
   */
  public Fabric8WorkloadApplier(
      KubernetesClient client,
      String defaultFlinkImage,
      String defaultJarUri,
      String flinkVersion,
      String runnerServiceAccount,
      String pulsarServiceUrl,
      String pulsarAuthSecretName,
      SparkSettings spark,
      RunLocations locations,
      RunSecrets secrets,
      FlinkDeploymentSettings flinkDeployments) {
    this.flinkDeployments = flinkDeployments;
    this.spark = spark;
    this.locations = Objects.requireNonNull(locations, "locations");
    this.secrets = Objects.requireNonNull(secrets, "secrets");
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
  public void apply(String namespace, String targetKind, String targetName, RunManifest manifest) {
    String ns = (namespace == null || namespace.isBlank()) ? "default" : namespace;
    String configMapName = targetName + "-plan";
    if ("FlinkDeployment".equals(targetKind)) {
      applyPlanConfigMap(buildPlanConfigMap(ns, configMapName, manifest, Map.of()));
      applyFlinkDeployment(ns, targetName, configMapName, manifest);
    } else if ("Job".equals(targetKind)) {
      if (isSpark(manifest)) {
        Map<String, String> sparkFiles = sparkPlanFiles(ns, targetName, configMapName, manifest);
        applyPlanConfigMap(buildPlanConfigMap(ns, configMapName, manifest, sparkFiles));
        Job applied = applyJob(ns, buildBatchJob(ns, targetName, configMapName, manifest));
        client
            .services()
            .inNamespace(ns)
            .resource(buildSparkDriverService(ns, targetName, applied))
            .forceConflicts()
            .serverSideApply();
      } else {
        applyPlanConfigMap(buildPlanConfigMap(ns, configMapName, manifest, Map.of()));
        applyJob(ns, buildBatchJob(ns, targetName, configMapName, manifest));
      }
    } else {
      throw new IllegalArgumentException("Unsupported DataPipeline targetKind: " + targetKind);
    }
  }

  /** Whether a manifest's run was resolved to Spark. */
  static boolean isSpark(RunManifest manifest) {
    Object backend = manifest.backend();
    return backend != null
        && RunnerBackend.fromId(String.valueOf(backend)).family() == RunnerBackend.Family.SPARK;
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

  private void applyPlanConfigMap(ConfigMap cm) {
    client
        .configMaps()
        .inNamespace(cm.getMetadata().getNamespace())
        .resource(cm)
        .forceConflicts()
        .serverSideApply();
  }

  /** The run's plan ConfigMap: its pipeline, pinned schemas and any runner files. */
  ConfigMap buildPlanConfigMap(
      String namespace,
      String configMapName,
      RunManifest manifest,
      Map<String, String> runnerFiles) {
    Map<String, String> labels = extractLabels(manifest);
    List<OwnerReference> owners = extractOwnerRefs(manifest);
    return new ConfigMapBuilder()
        .withNewMetadata()
        .withName(configMapName)
        .withNamespace(namespace)
        .withLabels(labels)
        .withOwnerReferences(owners)
        .endMetadata()
        .withImmutable(false)
        .addToData("pipeline.yaml", required(manifest.pipelineYaml(), "pipelineYaml"))
        .addToData("resolved-schemas.json", Objects.toString(manifest.resolvedSchemasJson(), "{}"))
        .addToData(runnerFiles)
        .build();
  }

  private Job applyJob(String namespace, Job job) {
    return client
        .batch()
        .v1()
        .jobs()
        .inNamespace(namespace)
        .resource(job)
        .forceConflicts()
        .serverSideApply();
  }

  /**
   * What every pod of a bounded run gets, the Job pod and (for Spark) each executor pod alike: the
   * plan and pinned schemas, a writable {@code /tmp}, the Pulsar client secret when there is one,
   * and the run's environment.
   */
  record RunPod(List<Volume> volumes, List<VolumeMount> mounts, List<EnvVar> env) {}

  RunPod runPod(String configMapName, RunManifest manifest) {
    List<Volume> volumes =
        new ArrayList<>(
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
    List<VolumeMount> mounts =
        new ArrayList<>(
            List.of(
                new VolumeMountBuilder()
                    .withName("plan")
                    .withMountPath(PLAN_DIR)
                    .withReadOnly(true)
                    .build(),
                new VolumeMountBuilder().withName("tmp").withMountPath("/tmp").build()));
    List<EnvVar> env = new ArrayList<>(runEnv(manifest));
    if (pulsarAuthSecretName != null) {
      volumes.add(
          new VolumeBuilder()
              .withName("pulsar-client")
              .withNewSecret()
              .withSecretName(pulsarAuthSecretName)
              .endSecret()
              .build());
      mounts.add(
          new VolumeMountBuilder()
              .withName("pulsar-client")
              .withMountPath("/var/run/secrets/pulsar")
              .withReadOnly(true)
              .build());
      env.add(env(RunnerEnvironment.PULSAR_AUTH_TOKEN_FILE, "/var/run/secrets/pulsar/token"));
    }
    volumes.addAll(locations.volumes());
    mounts.addAll(locations.mounts());
    env.addAll(locations.env());
    if (!secrets.folders().isEmpty()) {
      String tenant = Objects.toString(manifest.tenantId(), "");
      volumes.addAll(secrets.volumes(tenant));
      mounts.addAll(secrets.mounts());
      env.add(env(RunnerEnvironment.SECRETS_DIR, secrets.directory()));
    }
    return new RunPod(List.copyOf(volumes), List.copyOf(mounts), List.copyOf(env));
  }

  /**
   * The run's own settings, the same in every pod of the run, bounded or continuous: who it is, for
   * which tenant, what it runs and how. Each comes from the run's manifest; one that is missing
   * refuses the run rather than letting the runner guess.
   */
  List<EnvVar> runEnv(RunManifest manifest) {
    List<EnvVar> env = new ArrayList<>();
    env.add(env(RunnerEnvironment.RUN_ID, required(manifest.runId(), "runId")));
    env.add(
        env(
            RunnerEnvironment.EXPECTED_DIGEST,
            required(manifest.expectedDigest(), "expectedDigest")));
    env.add(env(RunnerEnvironment.TENANT_ID, required(manifest.tenantId(), "tenantId")));
    env.add(
        env(RunnerEnvironment.PIPELINE_NAME, required(manifest.pipelineName(), "pipelineName")));
    String mode = required(manifest.executionMode(), "executionMode");
    env.add(env(RunnerEnvironment.EXECUTION_MODE, mode));
    env.add(env(RunnerEnvironment.DELIVERY, required(manifest.delivery(), "delivery")));
    env.add(env(RunnerEnvironment.ERROR_OUTPUT, required(manifest.errorOutput(), "errorOutput")));
    env.add(
        env(
            RunnerEnvironment.MAX_ERROR_RATIO,
            required(manifest.maxErrorRatio(), "maxErrorRatio")));
    env.add(
        env(
            RunnerEnvironment.INCLUDE_OFFENDING_VALUE,
            required(manifest.includeOffendingValue(), "includeOffendingValue")));
    env.add(env(RunnerEnvironment.PIPELINE_YAML_PATH, PLAN_DIR + "/pipeline.yaml"));
    env.add(env(RunnerEnvironment.RESOLVED_SCHEMAS_PATH, PLAN_DIR + "/resolved-schemas.json"));
    // The plan's own directory is the only place index settings files are read from.
    env.add(env(RunnerEnvironment.ALLOWED_SETTINGS_ROOT, PLAN_DIR));
    env.add(env(RunnerEnvironment.PULSAR_SERVICE_URL, pulsarServiceUrl));
    env.add(env(RunnerEnvironment.PARALLELISM, required(manifest.parallelism(), "parallelism")));
    env.add(
        env(
            RunnerEnvironment.REQUESTED_BACKEND,
            required(manifest.requestedBackend(), "requestedBackend")));
    env.add(env(RunnerEnvironment.LOWERING_BACKEND, required(manifest.backend(), "backend")));
    if (com.forwardmeasure.dataprocessing.api.ExecutionMode.CONTINUOUS.name().equals(mode))
      env.add(
          env(
              RunnerEnvironment.CHECKPOINT_INTERVAL_MS,
              String.valueOf(flinkDeployments().checkpointInterval().toMillis())));
    return List.copyOf(env);
  }

  private FlinkDeploymentSettings flinkDeployments() {
    if (flinkDeployments == null)
      throw new IllegalStateException(
          "A continuous run needs the operator's FlinkDeployment settings"
              + " (runners.flink.deployment.*: "
              + FlinkDeploymentSettings.JOB_MANAGER_MEMORY
              + ", ... "
              + FlinkDeploymentSettings.CHECKPOINT_INTERVAL
              + "), and none are set");
    return flinkDeployments;
  }

  /** What the DataPipeline gives, or else the operator's {@code setting}. */
  private static String given(String value, String setting) {
    return value == null || value.isBlank() ? setting : value;
  }

  /** A setting of the run the runner needs; a run without it is refused, never guessed. */
  private static String required(Object value, String what) {
    if (value == null || value.toString().isBlank())
      throw new IllegalArgumentException("The run's manifest has no " + what);
    return value.toString();
  }

  private static EnvVar env(String name, String value) {
    return new EnvVarBuilder().withName(name).withValue(value).build();
  }

  private static EnvVar fieldEnv(String name, String fieldPath) {
    return new EnvVarBuilder()
        .withName(name)
        .withNewValueFrom()
        .withNewFieldRef()
        .withFieldPath(fieldPath)
        .endFieldRef()
        .endValueFrom()
        .build();
  }

  private static PodSecurityContext podSecurity() {
    return new PodSecurityContextBuilder()
        .withRunAsNonRoot(true)
        .withNewSeccompProfile()
        .withType("RuntimeDefault")
        .endSeccompProfile()
        .build();
  }

  private static SecurityContext containerSecurity() {
    return new SecurityContextBuilder()
        .withAllowPrivilegeEscalation(false)
        .withReadOnlyRootFilesystem(true)
        .withNewCapabilities()
        .withDrop("ALL")
        .endCapabilities()
        .build();
  }

  /**
   * The bounded run's Job. Its runner container keeps a termination message file, where the runner
   * writes the run outcome. For a run resolved to Spark the pod is the Spark driver: it is labelled
   * for its headless Service, and knows its own pod name and address (downward API) and where its
   * Spark configuration is.
   */
  Job buildBatchJob(String namespace, String name, String configMapName, RunManifest manifest) {
    String image = resolveImage(manifest);
    Map<String, String> labels = extractLabels(manifest);
    List<OwnerReference> owners = extractOwnerRefs(manifest);
    RunPod pod = runPod(configMapName, manifest);
    Map<String, String> podLabels = new LinkedHashMap<>(labels);
    List<EnvVar> env = new ArrayList<>(pod.env());
    if (isSpark(manifest)) {
      requireSpark(name);
      podLabels.put(SPARK_DRIVER_LABEL, name);
      env.add(env(RunnerEnvironment.SPARK_MASTER, spark.master()));
      env.add(env(RunnerEnvironment.SPARK_CONF_PATH, PLAN_DIR + "/" + SPARK_PROPERTIES_KEY));
      env.add(fieldEnv(RunnerEnvironment.POD_NAME, "metadata.name"));
      env.add(fieldEnv(RunnerEnvironment.POD_IP, "status.podIP"));
    }
    return new JobBuilder()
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
        .withLabels(podLabels)
        .endMetadata()
        .withNewSpec()
        .withRestartPolicy("Never")
        .withServiceAccountName(runnerServiceAccount)
        .withSecurityContext(podSecurity())
        .withVolumes(pod.volumes())
        .withContainers(
            new ContainerBuilder()
                .withName(RunnerTermination.RUNNER_CONTAINER)
                .withImage(image)
                .withSecurityContext(containerSecurity())
                .withTerminationMessagePath(TERMINATION_MESSAGE_PATH)
                .withTerminationMessagePolicy("File")
                .withVolumeMounts(pod.mounts())
                .withEnv(env)
                .build())
        .endSpec()
        .endTemplate()
        .endSpec()
        .build();
  }

  private void requireSpark(String name) {
    if (spark == null) {
      throw new IllegalArgumentException(
          "Run "
              + name
              + " was resolved to "
              + RunnerBackend.BEAM_SPARK.id()
              + ", but this operator has no Spark settings (FDP_SPARK_ENABLED with"
              + " FDP_SPARK_MASTER); enable runners.spark in the FDP release");
    }
  }

  /** The Spark driver's headless Service: {@code <job>-driver}, owned by the Job. */
  static String sparkDriverServiceName(String jobName) {
    String base = jobName.length() > 56 ? jobName.substring(0, 56) : jobName;
    return base.replaceAll("-+$", "") + "-driver";
  }

  /**
   * The headless Service that gives the Spark driver (the Job's pod) a stable address for its
   * executors. It is owned by the Job, so it goes when the Job goes. It publishes the pod before it
   * is ready: the driver is reached as soon as it listens.
   */
  Service buildSparkDriverService(String namespace, String jobName, Job job) {
    if (job == null || job.getMetadata() == null || job.getMetadata().getUid() == null) {
      throw new IllegalStateException(
          "Job " + jobName + " has no UID after apply; its driver Service cannot be owned by it");
    }
    return new ServiceBuilder()
        .withNewMetadata()
        .withName(sparkDriverServiceName(jobName))
        .withNamespace(namespace)
        .withLabels(job.getMetadata().getLabels())
        .withOwnerReferences(
            new OwnerReferenceBuilder()
                .withApiVersion("batch/v1")
                .withKind("Job")
                .withName(jobName)
                .withUid(job.getMetadata().getUid())
                .withController(true)
                .withBlockOwnerDeletion(true)
                .build())
        .endMetadata()
        .withNewSpec()
        .withClusterIP("None")
        .withPublishNotReadyAddresses(true)
        .withSelector(Map.of(SPARK_DRIVER_LABEL, jobName))
        .addNewPort()
        .withName("driver-rpc")
        .withPort(SPARK_DRIVER_PORT)
        .withNewTargetPort(SPARK_DRIVER_PORT)
        .withProtocol("TCP")
        .endPort()
        .addNewPort()
        .withName("block-manager")
        .withPort(SPARK_BLOCK_MANAGER_PORT)
        .withNewTargetPort(SPARK_BLOCK_MANAGER_PORT)
        .withProtocol("TCP")
        .endPort()
        .endSpec()
        .build();
  }

  /**
   * The Spark driver's files in the run's plan ConfigMap: its Spark configuration ({@value
   * #SPARK_PROPERTIES_KEY}) and the executor pod template ({@value #SPARK_EXECUTOR_TEMPLATE_KEY}).
   * The driver adds its own pod name and address, which only its pod knows, at start.
   */
  Map<String, String> sparkPlanFiles(
      String namespace, String jobName, String configMapName, RunManifest manifest) {
    requireSpark(jobName);
    String image = resolveImage(manifest);
    int parallelism = manifest.parallelism();
    Map<String, String> conf = new TreeMap<>();
    conf.put("spark.master", spark.master());
    conf.put("spark.submit.deployMode", "client");
    conf.put("spark.kubernetes.namespace", namespace);
    conf.put("spark.kubernetes.container.image", image);
    conf.put("spark.kubernetes.authenticate.executor.serviceAccountName", runnerServiceAccount);
    conf.put(
        "spark.kubernetes.executor.podTemplateFile", PLAN_DIR + "/" + SPARK_EXECUTOR_TEMPLATE_KEY);
    conf.put("spark.kubernetes.executor.podTemplateContainerName", SPARK_EXECUTOR_CONTAINER);
    conf.put("spark.kubernetes.executor.podNamePrefix", executorPodNamePrefix(jobName));
    conf.put("spark.kubernetes.executor.deleteOnTermination", "true");
    conf.put("spark.driver.host", sparkDriverServiceName(jobName) + "." + namespace + ".svc");
    conf.put("spark.driver.port", String.valueOf(SPARK_DRIVER_PORT));
    conf.put("spark.driver.blockManager.port", String.valueOf(SPARK_BLOCK_MANAGER_PORT));
    conf.put("spark.executor.instances", String.valueOf(spark.executorsFor(parallelism)));
    conf.put("spark.executor.cores", String.valueOf(spark.executorCores()));
    conf.put("spark.executor.memory", spark.executorMemory());
    conf.put("spark.default.parallelism", String.valueOf(Math.max(1, parallelism)));
    StringBuilder properties = new StringBuilder();
    conf.forEach((k, v) -> properties.append(k).append('=').append(propertyValue(v)).append('\n'));
    Map<String, String> files = new LinkedHashMap<>();
    files.put(SPARK_PROPERTIES_KEY, properties.toString());
    files.put(
        SPARK_EXECUTOR_TEMPLATE_KEY,
        new KubernetesSerialization().asYaml(sparkExecutorPodTemplate(configMapName, manifest)));
    return files;
  }

  /**
   * The executor pod template: the Job pod's own volumes, mounts and run environment (the same
   * {@link RunPod}), the runner service account, and the same pod and container hardening. Spark
   * adds the image, resources, its own environment and the owner reference to the driver pod.
   */
  Pod sparkExecutorPodTemplate(String configMapName, RunManifest manifest) {
    RunPod pod = runPod(configMapName, manifest);
    Map<String, String> labels = new LinkedHashMap<>(extractLabels(manifest));
    labels.remove(SPARK_DRIVER_LABEL);
    Container executor =
        new ContainerBuilder()
            .withName(SPARK_EXECUTOR_CONTAINER)
            .withSecurityContext(containerSecurity())
            .withVolumeMounts(pod.mounts())
            .withEnv(pod.env())
            .build();
    return new PodBuilder()
        .withNewMetadata()
        .withLabels(labels)
        .endMetadata()
        .withNewSpec()
        .withServiceAccountName(runnerServiceAccount)
        .withSecurityContext(podSecurity())
        .withVolumes(pod.volumes())
        .withContainers(executor)
        .endSpec()
        .build();
  }

  /** At most 47 characters, as Spark requires of an executor pod name prefix. */
  static String executorPodNamePrefix(String jobName) {
    String prefix = jobName.length() > 47 ? jobName.substring(0, 47) : jobName;
    return prefix.replaceAll("-+$", "");
  }

  private static String propertyValue(String value) {
    if (value.indexOf('\n') >= 0 || value.indexOf('\r') >= 0) {
      throw new IllegalArgumentException("A Spark setting may not hold a line break: " + value);
    }
    return value.replace("\\", "\\\\");
  }

  private void applyFlinkDeployment(
      String namespace, String name, String configMapName, RunManifest manifest) {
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
      String namespace, String name, String configMapName, RunManifest manifest) {
    String image = resolveImage(manifest);
    String jarUri = Objects.toString(manifest.jarUri(), "");
    if (jarUri.isBlank()) {
      jarUri = defaultJarUri;
    }
    String entryClass =
        Objects.toString(
            manifest.entryClass(), "com.forwardmeasure.dataprocessing.runtime.flink.FdpRunnerMain");
    Map<String, String> labels = extractLabels(manifest);
    List<OwnerReference> owners = extractOwnerRefs(manifest);
    int parallelism = Integer.parseInt(required(manifest.parallelism(), "parallelism"));
    // What the DataPipeline gives, otherwise the operator's settings: never a guess.
    FlinkDeploymentSettings sizing = flinkDeployments();
    String jmMem = given(manifest.jobManagerMemory(), sizing.jobManagerMemory());
    String tmMem = given(manifest.taskManagerMemory(), sizing.taskManagerMemory());
    String upgradeMode = given(manifest.upgradeMode(), sizing.upgradeMode());
    String checkpointDir = Objects.toString(manifest.checkpointDir(), "");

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
    spec.put(
        "jobManager",
        Map.of(
            "resource",
            Map.of("memory", jmMem, "cpu", Double.parseDouble(sizing.jobManagerCpu()))));
    spec.put(
        "taskManager",
        Map.of(
            "resource",
            Map.of("memory", tmMem, "cpu", Double.parseDouble(sizing.taskManagerCpu()))));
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
                    required(manifest.runId(), "runId"),
                    "--expected-digest",
                    required(manifest.expectedDigest(), "expectedDigest"),
                    "--pipeline-yaml",
                    PLAN_DIR + "/pipeline.yaml",
                    "--resolved-schemas",
                    PLAN_DIR + "/resolved-schemas.json")));
    // The job and task managers' pods get what every pod of a run gets (runPod): the plan, /tmp,
    // the Pulsar client secret, the deployment's locations, the tenant's run secrets, and the run's
    // own settings, FDP_PULSAR_SERVICE_URL among them.
    RunPod pod = runPod(configMapName, manifest);
    PodTemplateSpec podTemplate =
        new PodTemplateSpecBuilder()
            .withNewSpec()
            .withSecurityContext(podSecurity())
            .withVolumes(pod.volumes())
            .addNewContainer()
            .withName(FLINK_MAIN_CONTAINER)
            .withEnv(pod.env())
            .withVolumeMounts(pod.mounts())
            .endContainer()
            .endSpec()
            .build();
    spec.put(POD_TEMPLATE, asMap(podTemplate));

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

  @SuppressWarnings("unchecked")
  private Map<String, Object> asMap(Object resource) {
    return serialization.convertValue(resource, Map.class);
  }

  private String resolveImage(RunManifest manifest) {
    Object raw = manifest.image();
    if (raw instanceof String s && !s.isBlank()) {
      return s;
    }
    if (isSpark(manifest)) {
      // the Flink image cannot run a Spark run; the launcher names the Spark image on the resource
      throw new IllegalArgumentException(
          "Run resolved to "
              + RunnerBackend.BEAM_SPARK.id()
              + " names no runner image (DataPipeline spec.imageRef)");
    }
    return defaultFlinkImage;
  }

  private static Map<String, String> extractLabels(RunManifest manifest) {
    if (!manifest.labels().isEmpty()) return new LinkedHashMap<>(manifest.labels());
    return Map.of("app.kubernetes.io/managed-by", "fdp-operator");
  }

  private static List<OwnerReference> extractOwnerRefs(RunManifest manifest) {
    if (manifest.ownerName() != null
        && manifest.ownerUid() != null
        && !manifest.ownerUid().isBlank()) {
      return List.of(
          new OwnerReferenceBuilder()
              .withApiVersion(FdpPlanner.API_VERSION)
              .withKind("DataPipeline")
              .withName(manifest.ownerName())
              .withUid(manifest.ownerUid())
              .withController(true)
              .withBlockOwnerDeletion(true)
              .build());
    }
    return List.of();
  }
}
