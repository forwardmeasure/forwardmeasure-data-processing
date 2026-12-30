package com.forwardmeasure.dataprocessing.operator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.dataprocessing.api.Locations;
import com.forwardmeasure.dataprocessing.api.RunnerEnvironment;
import io.fabric8.kubernetes.api.model.ConfigMap;
import io.fabric8.kubernetes.api.model.Container;
import io.fabric8.kubernetes.api.model.EnvVar;
import io.fabric8.kubernetes.api.model.OwnerReference;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodSpec;
import io.fabric8.kubernetes.api.model.PodTemplateSpec;
import io.fabric8.kubernetes.api.model.Service;
import io.fabric8.kubernetes.api.model.Volume;
import io.fabric8.kubernetes.api.model.VolumeBuilder;
import io.fabric8.kubernetes.api.model.VolumeMount;
import io.fabric8.kubernetes.api.model.batch.v1.Job;
import io.fabric8.kubernetes.api.model.batch.v1.JobBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.utils.KubernetesSerialization;
import java.io.IOException;
import java.io.StringReader;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/**
 * The workloads of a bounded run: a Spark run's Job pod is the Spark driver in client mode, with a
 * headless Service owned by the Job and an executor pod template carrying the Job pod's own
 * volumes, mounts and environment; a Flink run's Job is as before, with its termination message
 * file. The rendered Spark Job, Service and plan ConfigMap are written to {@code
 * target/spark-run-manifests.yaml} for review.
 */
final class SparkBatchJobManifestTest {

  private static final String NS = "forwardmeasure-data-processing";
  private static final String JOB = "fdp-worldcheck-7f3c";
  private static final String PLAN = JOB + "-plan";
  private static final String SPARK_IMAGE = "docker.io/forwardmeasure/fdp-spark-runner@sha256:5";
  private static final String FLINK_IMAGE = "docker.io/forwardmeasure/fdp-flink-runner@sha256:9";
  private static final Locations.Location PLATFORM =
      new Locations.Location("platform", "/opt/fdp/locations/platform", Set.of("*"));

  private static final String LOCATIONS =
      declared(
          PLATFORM,
          source(
              new VolumeBuilder()
                  .withNewPersistentVolumeClaim("fdp-platform-packs", true)
                  .build()));

  /** A volume source as the deployment gives it: the volume without its name. */
  private static JsonNode source(Volume volume) {
    return JsonTrees.read(
        new io.fabric8.kubernetes.client.utils.KubernetesSerialization()
            .asJson(volume)
            .getBytes(java.nio.charset.StandardCharsets.UTF_8));
  }

  /**
   * {@value RunLocations#LOCATIONS_VARIABLE} declaring {@code location}, mounted from {@code
   * volume}.
   */
  private static String declared(Locations.Location location, JsonNode volume) {
    return JsonNodeFactory.instance
        .arrayNode()
        .add(
            ContractJson.write(
                new RunLocations.Declared(
                    location.name(), location.path(), location.tenants(), volume)))
        .toString();
  }

  /** A member no declared location has. */
  private static final String NOT_A_MEMBER = "y";

  private static KubernetesClient unusedClient() {
    return (KubernetesClient)
        Proxy.newProxyInstance(
            KubernetesClient.class.getClassLoader(),
            new Class<?>[] {KubernetesClient.class},
            (proxy, method, args) -> {
              throw new UnsupportedOperationException("No K8s API call expected: " + method);
            });
  }

  private static Fabric8WorkloadApplier applier(Fabric8WorkloadApplier.SparkSettings spark) {
    return new Fabric8WorkloadApplier(
        unusedClient(),
        FLINK_IMAGE,
        "local:///opt/fdp/fdp-runner.jar",
        "v2_2",
        "fdp-runner",
        "pulsar://pulsar:6650",
        "fdp-pulsar-client",
        spark,
        RunLocations.parse(LOCATIONS, "gs://fdp-inputs/{tenant}/"),
        RunSecrets.parse("fdp-run-", "opensearch,itineris", "/etc/fdp/run-secrets"),
        FLINK_DEPLOYMENTS);
  }

  static final Fabric8WorkloadApplier.FlinkDeploymentSettings FLINK_DEPLOYMENTS =
      new Fabric8WorkloadApplier.FlinkDeploymentSettings(
          "1536m", "0.5", "3072m", "2", "savepoint", java.time.Duration.ofSeconds(45));

  private static final Fabric8WorkloadApplier.SparkSettings SPARK =
      new Fabric8WorkloadApplier.SparkSettings("k8s://https://kubernetes.default.svc", 2, "4g");

  /** A run's manifest with what a test changes: the rest is a bounded World-Check run's. */
  private static final class Manifest {
    String backend;
    String image;
    String tenantId = "tenant-a";
    String executionMode = "BOUNDED";
    String runId = "7f3c0d2e-0000-4000-8000-000000000001";
    String taskManagerMemory;

    RunManifest build() {
      return new RunManifest(
          "Job",
          Map.of(
              "app.kubernetes.io/managed-by", "fdp-operator", "fdp.forwardmeasure.com/run", "7f3c"),
          null,
          null,
          image,
          null,
          null,
          5,
          backend,
          "AUTO",
          tenantId,
          "worldcheck",
          "dlq",
          0.01,
          false,
          runId,
          "c".repeat(64),
          "pipeline:\n  transforms: []\n",
          "{}",
          null,
          null,
          taskManagerMemory,
          null,
          executionMode,
          "AT_LEAST_ONCE");
    }
  }

  private static RunManifest manifest(String backend, String image) {
    return manifest(backend, image, m -> {});
  }

  private static RunManifest manifest(
      String backend, String image, java.util.function.Consumer<Manifest> change) {
    Manifest m = new Manifest();
    m.backend = backend;
    m.image = image;
    change.accept(m);
    return m.build();
  }

  /** The pod template of a FlinkDeployment's spec, read as the Kubernetes type it is. */
  static PodTemplateSpec podTemplate(Map<String, Object> spec) {
    return new KubernetesSerialization()
        .convertValue(spec.get(Fabric8WorkloadApplier.POD_TEMPLATE), PodTemplateSpec.class);
  }

  private static Map<String, EnvVar> env(Container c) {
    return c.getEnv().stream()
        .collect(Collectors.toMap(EnvVar::getName, e -> e, (a, b) -> b, LinkedHashMap::new));
  }

  private static Job applied(Job job) {
    return new JobBuilder(job).editMetadata().withUid("job-uid-1").endMetadata().build();
  }

  @Test
  void sparkDriverJobKnowsItsPodNameAndAddressAndKeepsItsTerminationMessage() {
    Fabric8WorkloadApplier applier = applier(SPARK);
    Job job = applier.buildBatchJob(NS, JOB, PLAN, manifest("beam-spark-4.2", SPARK_IMAGE));
    PodSpec pod = job.getSpec().getTemplate().getSpec();
    Container runner = pod.getContainers().get(0);
    assertEquals("fdp-runner", runner.getName());
    assertEquals(SPARK_IMAGE, runner.getImage());
    assertEquals("File", runner.getTerminationMessagePolicy());
    assertEquals("/dev/termination-log", runner.getTerminationMessagePath());
    assertEquals("fdp-runner", pod.getServiceAccountName());
    assertEquals(
        JOB,
        job.getSpec()
            .getTemplate()
            .getMetadata()
            .getLabels()
            .get(Fabric8WorkloadApplier.SPARK_DRIVER_LABEL));

    Map<String, EnvVar> env = env(runner);
    assertEquals(
        "metadata.name",
        env.get(RunnerEnvironment.POD_NAME).getValueFrom().getFieldRef().getFieldPath());
    assertEquals(
        "status.podIP",
        env.get(RunnerEnvironment.POD_IP).getValueFrom().getFieldRef().getFieldPath());
    assertEquals(
        "k8s://https://kubernetes.default.svc", env.get(RunnerEnvironment.SPARK_MASTER).getValue());
    assertEquals(
        "/etc/fdp/plan/spark.properties", env.get(RunnerEnvironment.SPARK_CONF_PATH).getValue());
    assertEquals("beam-spark-4.2", env.get(RunnerEnvironment.LOWERING_BACKEND).getValue());
    assertEquals("AUTO", env.get(RunnerEnvironment.REQUESTED_BACKEND).getValue());
    // every field the runner rebuilds the spec from, so its digest matches the recorded one
    assertEquals("tenant-a", env.get(RunnerEnvironment.TENANT_ID).getValue());
    assertEquals("worldcheck", env.get(RunnerEnvironment.PIPELINE_NAME).getValue());
    assertEquals("dlq", env.get(RunnerEnvironment.ERROR_OUTPUT).getValue());
    assertEquals("0.01", env.get(RunnerEnvironment.MAX_ERROR_RATIO).getValue());
    assertEquals("false", env.get(RunnerEnvironment.INCLUDE_OFFENDING_VALUE).getValue());
    assertEquals("5", env.get(RunnerEnvironment.PARALLELISM).getValue());
  }

  @Test
  void driverServiceIsHeadlessOwnedByTheJobAndSelectsTheDriverPod() {
    Fabric8WorkloadApplier applier = applier(SPARK);
    Job job =
        applied(applier.buildBatchJob(NS, JOB, PLAN, manifest("beam-spark-4.2", SPARK_IMAGE)));
    Service service = applier.buildSparkDriverService(NS, JOB, job);
    assertEquals(JOB + "-driver", service.getMetadata().getName());
    assertEquals("None", service.getSpec().getClusterIP());
    assertTrue(service.getSpec().getPublishNotReadyAddresses());
    assertEquals(
        Map.of(Fabric8WorkloadApplier.SPARK_DRIVER_LABEL, JOB), service.getSpec().getSelector());
    assertEquals(
        List.of(7078, 7079), service.getSpec().getPorts().stream().map(p -> p.getPort()).toList());
    OwnerReference owner = service.getMetadata().getOwnerReferences().get(0);
    assertEquals("Job", owner.getKind());
    assertEquals(JOB, owner.getName());
    assertEquals("job-uid-1", owner.getUid());
    assertTrue(owner.getController());

    // a Job without a UID (not applied) cannot own it
    Job notApplied = applier.buildBatchJob(NS, JOB, PLAN, manifest("beam-spark-4.2", SPARK_IMAGE));
    assertThrows(
        IllegalStateException.class, () -> applier.buildSparkDriverService(NS, JOB, notApplied));
  }

  @Test
  void sparkSettingsPointExecutorsAtTheDriverServiceAndTheTemplate() throws IOException {
    Map<String, String> files =
        applier(SPARK).sparkPlanFiles(NS, JOB, PLAN, manifest("beam-spark-4.2", SPARK_IMAGE));
    Properties conf = new Properties();
    conf.load(new StringReader(files.get(Fabric8WorkloadApplier.SPARK_PROPERTIES_KEY)));
    assertEquals("k8s://https://kubernetes.default.svc", conf.getProperty("spark.master"));
    assertEquals("client", conf.getProperty("spark.submit.deployMode"));
    assertEquals(NS, conf.getProperty("spark.kubernetes.namespace"));
    assertEquals(SPARK_IMAGE, conf.getProperty("spark.kubernetes.container.image"));
    assertEquals(JOB + "-driver." + NS + ".svc", conf.getProperty("spark.driver.host"));
    assertEquals("7078", conf.getProperty("spark.driver.port"));
    assertEquals("7079", conf.getProperty("spark.driver.blockManager.port"));
    assertEquals(
        "fdp-runner",
        conf.getProperty("spark.kubernetes.authenticate.executor.serviceAccountName"));
    assertEquals(
        "/etc/fdp/plan/spark-executor-pod-template.yaml",
        conf.getProperty("spark.kubernetes.executor.podTemplateFile"));
    assertEquals(
        "fdp-spark-executor",
        conf.getProperty("spark.kubernetes.executor.podTemplateContainerName"));
    // parallelism 5 with 2 cores per executor: 3 executors
    assertEquals("3", conf.getProperty("spark.executor.instances"));
    assertEquals("2", conf.getProperty("spark.executor.cores"));
    assertEquals("4g", conf.getProperty("spark.executor.memory"));
    assertEquals("5", conf.getProperty("spark.default.parallelism"));
    // the driver adds what only its pod knows
    assertNull(conf.getProperty("spark.kubernetes.driver.pod.name"));
    assertNull(conf.getProperty("spark.driver.bindAddress"));
  }

  @Test
  void executorTemplateCarriesTheJobPodsVolumesMountsAndEnvironmentReadOnly() {
    Fabric8WorkloadApplier applier = applier(SPARK);
    RunManifest manifest = manifest("beam-spark-4.2", SPARK_IMAGE);
    Job job = applier.buildBatchJob(NS, JOB, PLAN, manifest);
    Pod template =
        new KubernetesSerialization()
            .unmarshal(
                applier
                    .sparkPlanFiles(NS, JOB, PLAN, manifest)
                    .get(Fabric8WorkloadApplier.SPARK_EXECUTOR_TEMPLATE_KEY),
                Pod.class);
    PodSpec driver = job.getSpec().getTemplate().getSpec();
    PodSpec executor = template.getSpec();
    Container executorContainer = executor.getContainers().get(0);
    assertEquals("fdp-spark-executor", executorContainer.getName());
    assertEquals("fdp-runner", executor.getServiceAccountName());
    assertEquals(driver.getVolumes(), executor.getVolumes());
    assertEquals(
        driver.getContainers().get(0).getVolumeMounts(), executorContainer.getVolumeMounts());

    Map<String, EnvVar> driverEnv = env(driver.getContainers().get(0));
    Map<String, EnvVar> executorEnv = env(executorContainer);
    for (String name :
        List.of(
            Locations.ENVIRONMENT_VARIABLE,
            RunLocations.INPUT_PREFIXES_VARIABLE,
            RunnerEnvironment.TENANT_ID,
            RunnerEnvironment.RUN_ID)) {
      assertEquals(driverEnv.get(name), executorEnv.get(name), name);
    }
    // the driver-only settings stay on the driver
    for (String name :
        List.of(
            RunnerEnvironment.POD_NAME, RunnerEnvironment.POD_IP, RunnerEnvironment.SPARK_MASTER)) {
      assertFalse(executorEnv.containsKey(name), name);
    }
    assertEquals(
        Locations.text(List.of(PLATFORM)),
        executorEnv.get(Locations.ENVIRONMENT_VARIABLE).getValue());
    assertEquals(
        "gs://fdp-inputs/{tenant}/",
        executorEnv.get(RunLocations.INPUT_PREFIXES_VARIABLE).getValue());

    Volume location =
        executor.getVolumes().stream()
            .filter(v -> v.getName().equals("location-platform"))
            .findFirst()
            .orElseThrow();
    assertEquals("fdp-platform-packs", location.getPersistentVolumeClaim().getClaimName());
    VolumeMount mount =
        executorContainer.getVolumeMounts().stream()
            .filter(m -> m.getName().equals("location-platform"))
            .findFirst()
            .orElseThrow();
    assertEquals("/opt/fdp/locations/platform", mount.getMountPath());
    assertTrue(mount.getReadOnly());
    assertTrue(executorContainer.getSecurityContext().getReadOnlyRootFilesystem());
  }

  @Test
  void aSparkRunWithoutSparkSettingsIsRefusedWithTheReason() {
    IllegalArgumentException ex =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                applier(null)
                    .buildBatchJob(NS, JOB, PLAN, manifest("beam-spark-4.2", SPARK_IMAGE)));
    assertTrue(ex.getMessage().contains("runners.spark"), ex.getMessage());
    RunManifest noImage = manifest("beam-spark-4.2", null);
    IllegalArgumentException noImageEx =
        assertThrows(
            IllegalArgumentException.class,
            () -> applier(SPARK).buildBatchJob(NS, JOB, PLAN, noImage));
    assertTrue(noImageEx.getMessage().contains("spec.imageRef"), noImageEx.getMessage());
  }

  @Test
  void flinkBoundedJobsHaveNoSparkPartsAndKeepTheirTerminationMessage() {
    Fabric8WorkloadApplier applier = applier(SPARK);
    RunManifest manifest = manifest("beam-flink-2.2", FLINK_IMAGE);
    Job job = applier.buildBatchJob(NS, JOB, PLAN, manifest);
    Container runner = job.getSpec().getTemplate().getSpec().getContainers().get(0);
    assertEquals(FLINK_IMAGE, runner.getImage());
    assertEquals("File", runner.getTerminationMessagePolicy());
    Map<String, EnvVar> env = env(runner);
    for (String name :
        List.of(
            RunnerEnvironment.POD_NAME,
            RunnerEnvironment.POD_IP,
            RunnerEnvironment.SPARK_MASTER,
            RunnerEnvironment.SPARK_CONF_PATH)) {
      assertFalse(env.containsKey(name), name);
    }
    assertFalse(
        job.getSpec()
            .getTemplate()
            .getMetadata()
            .getLabels()
            .containsKey(Fabric8WorkloadApplier.SPARK_DRIVER_LABEL));
    assertEquals("beam-flink-2.2", env.get(RunnerEnvironment.LOWERING_BACKEND).getValue());
    assertFalse(Fabric8WorkloadApplier.isSpark(manifest));
    ConfigMap plan = applier.buildPlanConfigMap(NS, PLAN, manifest, Map.of());
    assertEquals(
        java.util.Set.of("pipeline.yaml", "resolved-schemas.json"), plan.getData().keySet());
    assertEquals(1, job.getSpec().getBackoffLimit());
    assertEquals("Never", job.getSpec().getTemplate().getSpec().getRestartPolicy());
  }

  @Test
  void everyPodOfARunHoldsOnlyItsOwnTenantsSecretsReadOnly() {
    Fabric8WorkloadApplier applier = applier(SPARK);
    RunManifest manifest = manifest("beam-spark-4.2", SPARK_IMAGE);
    PodSpec driver =
        applier.buildBatchJob(NS, JOB, PLAN, manifest).getSpec().getTemplate().getSpec();
    for (String folder : List.of("opensearch", "itineris")) {
      var volume =
          driver.getVolumes().stream()
              .filter(v -> v.getName().equals("run-secret-" + folder))
              .findFirst()
              .orElseThrow();
      assertEquals("fdp-run-tenant-a-" + folder, volume.getSecret().getSecretName());
      assertTrue(volume.getSecret().getOptional());
      var mount =
          driver.getContainers().get(0).getVolumeMounts().stream()
              .filter(m -> m.getName().equals("run-secret-" + folder))
              .findFirst()
              .orElseThrow();
      assertEquals("/etc/fdp/run-secrets/" + folder, mount.getMountPath());
      assertTrue(mount.getReadOnly());
    }
    assertTrue(
        driver.getContainers().get(0).getEnv().stream()
            .anyMatch(
                e ->
                    e.getName().equals(RunnerEnvironment.SECRETS_DIR)
                        && e.getValue().equals("/etc/fdp/run-secrets")));
    assertTrue(
        driver.getVolumes().stream()
            .noneMatch(
                v -> v.getSecret() != null && v.getSecret().getSecretName().contains("tenant-b")));

    @SuppressWarnings("unchecked")
    Map<String, Object> flink =
        (Map<String, Object>)
            applier
                .buildFlinkDeploymentResource(
                    NS, JOB, PLAN, manifest("beam-flink-2.2", FLINK_IMAGE))
                .getAdditionalProperties()
                .get("spec");
    String rendered = new KubernetesSerialization().asJson(flink);
    assertTrue(rendered.contains("\"secretName\":\"fdp-run-tenant-a-opensearch\""), rendered);
    assertTrue(rendered.contains("\"mountPath\":\"/etc/fdp/run-secrets/itineris\""), rendered);

    // A tenant that cannot name a Secret is refused, never started without its credentials.
    RunManifest odd = manifest("beam-spark-4.2", SPARK_IMAGE, m -> m.tenantId = "Tenant A");
    assertThrows(IllegalArgumentException.class, () -> applier.buildBatchJob(NS, JOB, PLAN, odd));
  }

  @Test
  void runSecretFoldersAreValidated() {
    assertThrows(IllegalArgumentException.class, () -> RunSecrets.parse("p-", "Open_Search", "/s"));
    assertThrows(IllegalArgumentException.class, () -> RunSecrets.parse("p-", "a,a", "/s"));
    assertThrows(IllegalArgumentException.class, () -> RunSecrets.parse("Bad Prefix", "a", "/s"));
    // folders without a name prefix are refused: there is no default
    IllegalArgumentException noPrefix =
        assertThrows(IllegalArgumentException.class, () -> RunSecrets.parse(" ", "a", "/s"));
    assertTrue(noPrefix.getMessage().contains(RunSecrets.PREFIX_VARIABLE), noPrefix.getMessage());
    // folders without a directory, or with one that is not absolute, are refused
    assertThrows(IllegalArgumentException.class, () -> RunSecrets.parse("p-", "a", null));
    assertThrows(IllegalArgumentException.class, () -> RunSecrets.parse("p-", "a", "secrets"));
    assertThrows(IllegalArgumentException.class, () -> RunSecrets.parse("p-", "a", "/s/../etc"));
    assertTrue(RunSecrets.parse(null, null, null).folders().isEmpty());
    assertEquals(
        "x-acme-opensearch",
        RunSecrets.parse("x-", "opensearch", "/s").secretName("acme", "opensearch"));
  }

  @Test
  void flinkDeploymentsGetTheLocationsToo() {
    @SuppressWarnings("unchecked")
    Map<String, Object> spec =
        (Map<String, Object>)
            applier(SPARK)
                .buildFlinkDeploymentResource(
                    NS, JOB, PLAN, manifest("beam-flink-2.2", FLINK_IMAGE))
                .getAdditionalProperties()
                .get("spec");
    PodTemplateSpec pod = podTemplate(spec);
    assertTrue(
        pod.getSpec().getVolumes().stream()
            .anyMatch(
                v ->
                    v.getPersistentVolumeClaim() != null
                        && "fdp-platform-packs"
                            .equals(v.getPersistentVolumeClaim().getClaimName())),
        pod::toString);
    assertTrue(
        env(pod.getSpec().getContainers().get(0)).containsKey(Locations.ENVIRONMENT_VARIABLE));
  }

  @Test
  void aContinuousRunsPodsGetTheRunsOwnSettingsAndTheOperatorsSizing() {
    RunManifest m = manifest("beam-flink-2.2", FLINK_IMAGE, c -> c.executionMode = "CONTINUOUS");
    @SuppressWarnings("unchecked")
    Map<String, Object> spec =
        (Map<String, Object>)
            applier(SPARK)
                .buildFlinkDeploymentResource(NS, JOB, PLAN, m)
                .getAdditionalProperties()
                .get("spec");
    // the same run settings a bounded run's pods get: never a runner's guess
    Map<String, EnvVar> runEnv = env(podTemplate(spec).getSpec().getContainers().get(0));
    for (Map.Entry<String, String> expected :
        Map.of(
                RunnerEnvironment.TENANT_ID, "tenant-a",
                RunnerEnvironment.EXECUTION_MODE, "CONTINUOUS",
                RunnerEnvironment.PIPELINE_NAME, "worldcheck",
                RunnerEnvironment.ALLOWED_SETTINGS_ROOT, "/etc/fdp/plan",
                RunnerEnvironment.CHECKPOINT_INTERVAL_MS, "45000")
            .entrySet())
      assertEquals(
          expected.getValue(), runEnv.get(expected.getKey()).getValue(), expected.getKey());
    // The FlinkDeployment's own members are an untyped map until FDP has its model.
    String rendered = new KubernetesSerialization().asJson(spec);
    for (String expected :
        List.of(
            "\"memory\":\"1536m\"",
            "\"memory\":\"3072m\"",
            "\"cpu\":0.5",
            "\"cpu\":2.0",
            "\"upgradeMode\":\"savepoint\""))
      assertTrue(rendered.contains(expected), expected + " in " + rendered);
    // what the DataPipeline gives wins over the operator's settings
    RunManifest sized =
        manifest(
            "beam-flink-2.2",
            FLINK_IMAGE,
            c -> {
              c.executionMode = "CONTINUOUS";
              c.taskManagerMemory = "8g";
            });
    String given =
        new KubernetesSerialization()
            .asJson(
                applier(SPARK)
                    .buildFlinkDeploymentResource(NS, JOB, PLAN, sized)
                    .getAdditionalProperties()
                    .get("spec"));
    assertTrue(given.contains("\"memory\":\"8g\""), given);
  }

  @Test
  void aRunWithoutItsOwnSettingsIsRefusedNotGuessed() {
    // A run's parallelism is a number the DataPipeline always has: it cannot be left out.
    Map<String, java.util.function.Consumer<Manifest>> without =
        Map.of(
            "tenantId", c -> c.tenantId = null,
            "executionMode", c -> c.executionMode = null,
            "runId", c -> c.runId = null);
    for (String missing : without.keySet()) {
      RunManifest m = manifest("beam-spark-4.2", SPARK_IMAGE, without.get(missing));
      IllegalArgumentException ex =
          assertThrows(
              IllegalArgumentException.class,
              () -> applier(SPARK).buildBatchJob(NS, JOB, PLAN, m),
              missing);
      assertTrue(ex.getMessage().contains(missing), ex.getMessage());
    }
    // without the operator's FlinkDeployment settings, a continuous run is refused
    Fabric8WorkloadApplier unsized =
        new Fabric8WorkloadApplier(
            unusedClient(),
            FLINK_IMAGE,
            "local:///opt/fdp/fdp-runner.jar",
            "v2_2",
            "fdp-runner",
            "pulsar://pulsar:6650",
            "fdp-pulsar-client",
            SPARK,
            RunLocations.none(),
            RunSecrets.none());
    IllegalStateException unsizedRun =
        assertThrows(
            IllegalStateException.class,
            () ->
                unsized.buildFlinkDeploymentResource(
                    NS, JOB, PLAN, manifest("beam-flink-2.2", FLINK_IMAGE)));
    assertTrue(
        unsizedRun
            .getMessage()
            .contains(Fabric8WorkloadApplier.FlinkDeploymentSettings.JOB_MANAGER_MEMORY),
        unsizedRun.getMessage());
  }

  @Test
  void writesTheRenderedSparkRunForReview() throws IOException {
    Fabric8WorkloadApplier applier = applier(SPARK);
    RunManifest manifest = manifest("beam-spark-4.2", SPARK_IMAGE);
    Job job = applied(applier.buildBatchJob(NS, JOB, PLAN, manifest));
    Service service = applier.buildSparkDriverService(NS, JOB, job);
    ConfigMap plan =
        applier.buildPlanConfigMap(
            NS, PLAN, manifest, applier.sparkPlanFiles(NS, JOB, PLAN, manifest));
    KubernetesSerialization yaml = new KubernetesSerialization();
    Path out = Path.of("target", "spark-run-manifests.yaml");
    Files.createDirectories(out.getParent());
    Files.writeString(
        out, yaml.asYaml(job) + yaml.asYaml(service) + yaml.asYaml(plan), StandardCharsets.UTF_8);
    assertTrue(Files.size(out) > 0);
  }

  @Test
  void locationsAreValidated() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            RunLocations.parse(
                declared(new Locations.Location("x", "/x", Set.of("*")), null), null));
    ArrayNode unknown =
        (ArrayNode)
            JsonTrees.read(
                declared(
                        new Locations.Location("x", "/x", Set.of("*")),
                        source(new VolumeBuilder().withNewEmptyDir().endEmptyDir().build()))
                    .getBytes(java.nio.charset.StandardCharsets.UTF_8));
    ((ObjectNode) unknown.get(0)).put(NOT_A_MEMBER, 1);
    assertThrows(
        IllegalArgumentException.class, () -> RunLocations.parse(unknown.toString(), null));
    ArrayNode relative =
        (ArrayNode)
            JsonTrees.read(
                declared(
                        new Locations.Location("x", "/x", Set.of("*")),
                        source(new VolumeBuilder().withNewEmptyDir().endEmptyDir().build()))
                    .getBytes(java.nio.charset.StandardCharsets.UTF_8));
    ((ObjectNode) relative.get(0)).put(ContractJson.name(RunLocations.Declared::path), "relative");
    assertThrows(
        IllegalArgumentException.class, () -> RunLocations.parse(relative.toString(), null));
    assertTrue(RunLocations.parse(null, null).env().isEmpty());
  }

  @Test
  void sparkSettingsAreValidated() {
    assertThrows(
        IllegalArgumentException.class,
        () -> new Fabric8WorkloadApplier.SparkSettings("local[2]", 2, "4g"));
    assertThrows(
        IllegalArgumentException.class,
        () -> new Fabric8WorkloadApplier.SparkSettings("k8s://https://x", 0, "4g"));
    assertThrows(
        IllegalArgumentException.class,
        () -> new Fabric8WorkloadApplier.SparkSettings("k8s://https://x", 2, "4 GB"));
    assertEquals(1, SPARK.executorsFor(0));
    assertEquals(1, SPARK.executorsFor(2));
    assertEquals(2, SPARK.executorsFor(3));
  }
}
