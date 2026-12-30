package com.forwardmeasure.dataprocessing.operator;

import com.forwardmeasure.dataprocessing.api.RunState;
import com.forwardmeasure.dataprocessing.launcher.PipelineRunDispatcher;
import com.forwardmeasure.dataprocessing.launcher.jpa.entity.PipelineRunEntity;
import com.forwardmeasure.dataprocessing.planner.RunnerBackend;
import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.client.KubernetesClient;
import java.util.EnumMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Real Fabric8 Kubernetes implementation of {@link PipelineRunDispatcher.ClusterDispatchPort}:
 * creates {@code DataPipeline} custom resources ({@code fdp.forwardmeasure.com/v1alpha1}) from
 * immutable durable {@link PipelineRunEntity} snapshots and deletes them on cancellation,
 * confirming stop only once the CR is completely gone from the API server.
 *
 * <p>Each run goes to the runner resolved for it at admission ({@link
 * PipelineRunEntity#getBackend()}): the runner image of its family (Flink or Spark) and that
 * image's entry class. Once a bounded run has ended, {@link #observe} reads its runner's
 * termination message (the run outcome) from the Job's pod.
 */
public final class Fabric8ClusterDispatchPort implements PipelineRunDispatcher.ClusterDispatchPort {

  private static final org.slf4j.Logger LOG =
      org.slf4j.LoggerFactory.getLogger(Fabric8ClusterDispatchPort.class);

  /** The Flink runner image's entry class. */
  public static final String FLINK_ENTRY_CLASS =
      "com.forwardmeasure.dataprocessing.runtime.flink.FdpRunnerMain";

  /** The Spark runner image's entry class. */
  public static final String SPARK_ENTRY_CLASS =
      "com.forwardmeasure.dataprocessing.runtime.spark.FdpSparkRunnerMain";

  private final KubernetesClient client;
  private final String defaultNamespace;
  private final Map<RunnerBackend.Family, String> runnerImages;
  private final String jarUri;
  private final int outcomeLogLines;

  /**
   * @param outcomeLogLines how many of a runner's last log lines are searched for its outcome line
   *     when the outcome is larger than its termination message ({@code
   *     fdp.dispatch.outcome-log-lines}); at least one
   * @param runnerImages the runner image of each family; both Flink ({@code
   *     fdp.dispatch.runner-image}) and Spark ({@code fdp.dispatch.spark-runner-image}) are
   *     required, since the planner may resolve a run to either
   */
  public Fabric8ClusterDispatchPort(
      KubernetesClient client,
      String defaultNamespace,
      Map<RunnerBackend.Family, String> runnerImages,
      String jarUri,
      int outcomeLogLines) {
    if (outcomeLogLines < 1)
      throw new IllegalArgumentException(
          "fdp.dispatch.outcome-log-lines must be at least 1, not " + outcomeLogLines);
    this.outcomeLogLines = outcomeLogLines;
    this.client = Objects.requireNonNull(client, "client");
    this.defaultNamespace = Objects.requireNonNull(defaultNamespace, "defaultNamespace");
    Objects.requireNonNull(runnerImages, "runnerImages");
    Map<RunnerBackend.Family, String> images = new EnumMap<>(RunnerBackend.Family.class);
    for (RunnerBackend.Family family : RunnerBackend.Family.values()) {
      String image = runnerImages.get(family);
      if (image == null || image.isBlank()) {
        throw new IllegalArgumentException(
            "No "
                + family.name().toLowerCase(Locale.ROOT)
                + " runner image is configured (fdp.dispatch."
                + (family == RunnerBackend.Family.SPARK ? "spark-runner-image" : "runner-image")
                + "): a run resolved to "
                + family.name().toLowerCase(Locale.ROOT)
                + " could not be dispatched");
      }
      images.put(family, image);
    }
    this.runnerImages = Map.copyOf(images);
    this.jarUri = Objects.requireNonNull(jarUri, "jarUri");
  }

  /** The image and entry class a run's resolved backend runs with. */
  static String imageFor(Map<RunnerBackend.Family, String> images, RunnerBackend backend) {
    return images.get(backend.family());
  }

  /** The entry class of a backend's runner image. */
  public static String entryClassFor(RunnerBackend backend) {
    return backend.family() == RunnerBackend.Family.SPARK ? SPARK_ENTRY_CLASS : FLINK_ENTRY_CLASS;
  }

  @Override
  public PipelineRunDispatcher.DispatchReceipt dispatch(PipelineRunEntity run) {
    Objects.requireNonNull(run, "run");
    String namespace = resolveNamespace(run.getTenantId());
    String crName = crNameFor(run);
    DataPipeline cr = resourceFor(run, namespace, crName);
    DataPipeline applied =
        client.resources(DataPipeline.class).inNamespace(namespace).resource(cr).serverSideApply();
    String uid =
        applied != null && applied.getMetadata() != null ? applied.getMetadata().getUid() : null;
    return new PipelineRunDispatcher.DispatchReceipt(
        "DataPipeline", crName, uid, run.getSpecDigest());
  }

  /** The {@code DataPipeline} resource a run is dispatched as. */
  DataPipeline resourceFor(PipelineRunEntity run, String namespace, String crName) {
    RunnerBackend backend = RunnerBackend.fromId(run.getBackend());
    DataPipelineSpec spec = new DataPipelineSpec();
    spec.setRunId(run.getUuid().toString());
    spec.setPipelineName(run.getPipelineName());
    spec.setTenantId(run.getTenantId());
    spec.setExecutionMode(run.getExecutionMode().name());
    spec.setDelivery(run.getDelivery() == null ? "AT_LEAST_ONCE" : run.getDelivery().name());
    spec.setParallelism(run.getParallelism() == null ? 1 : run.getParallelism());
    spec.setImageRef(imageFor(runnerImages, backend));
    spec.setEntryClass(entryClassFor(backend));
    spec.setRequestedBackend(run.getRequestedBackend().name());
    spec.setLoweringBackend(backend.id());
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
                    "fdp.forwardmeasure.com/run-id", run.getUuid().toString(),
                    "fdp.forwardmeasure.com/backend", backend.id()))
            .build());
    cr.setSpec(spec);
    return cr;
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
    if (!isTerminal(mapped)) {
      return Optional.of(
          new PipelineRunDispatcher.ObservedStatus(
              mapped, status.getMessage(), status.getExternalJobId()));
    }
    RunnerTermination.Read termination = terminationOf(namespace, status);
    return Optional.of(
        new PipelineRunDispatcher.ObservedStatus(
            mapped,
            status.getMessage(),
            status.getExternalJobId(),
            termination.message(),
            termination.absence()));
  }

  /**
   * The termination message of the runner of an ended run: the runner container of its Job's pod (a
   * Spark run's driver is that pod). A continuous run's FlinkDeployment has no such container.
   */
  private RunnerTermination.Read terminationOf(String namespace, DataPipelineStatus status) {
    if (!"Job".equals(status.getTargetKind()) || status.getTargetName() == null) {
      return new RunnerTermination.Read(
          null,
          "the run's workload is "
              + Objects.toString(status.getTargetKind(), "not recorded")
              + ", not a Job with a runner container");
    }
    List<Pod> pods =
        client
            .pods()
            .inNamespace(namespace)
            .withLabel(RunnerTermination.JOB_NAME_LABEL, status.getTargetName())
            .list()
            .getItems();
    RunnerTermination.Read read = RunnerTermination.of(status.getTargetName(), pods);
    if (read.message() == null || !read.message().contains("\"outcome_in_log\"")) return read;
    Optional<String> pod = RunnerTermination.lastRunnerPod(pods);
    if (pod.isEmpty()) return read;
    String log;
    try {
      log =
          client
              .pods()
              .inNamespace(namespace)
              .withName(pod.get())
              .inContainer(RunnerTermination.RUNNER_CONTAINER)
              .tailingLines(outcomeLogLines)
              .getLog();
    } catch (RuntimeException unreadable) {
      LOG.warn(
          "Cannot read the log of runner pod {} for its outcome; the run keeps the termination"
              + " message's summary",
          pod.get(),
          unreadable);
      return read;
    }
    return RunnerTermination.completed(read, pod.get(), log, outcomeLogLines);
  }

  private static boolean isTerminal(RunState state) {
    return state == RunState.SUCCEEDED || state == RunState.FAILED || state == RunState.CANCELLED;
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
