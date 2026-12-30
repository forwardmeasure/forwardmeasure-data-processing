package com.forwardmeasure.dataprocessing.operator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.dataprocessing.api.Backend;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.RunCounter;
import com.forwardmeasure.dataprocessing.api.RunCounters;
import com.forwardmeasure.dataprocessing.api.RunOutcome;
import com.forwardmeasure.dataprocessing.api.RunState;
import com.forwardmeasure.dataprocessing.launcher.PipelineRunDispatcher;
import com.forwardmeasure.dataprocessing.launcher.jpa.entity.PipelineRunEntity;
import com.forwardmeasure.dataprocessing.planner.RunnerBackend;
import io.fabric8.kubernetes.api.model.ContainerStateBuilder;
import io.fabric8.kubernetes.api.model.ContainerStatusBuilder;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.PodList;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.MixedOperation;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * The dispatch port: the image and entry class a run's backend runs with, and the run outcome read
 * from the ended runner container's termination message.
 */
final class Fabric8ClusterDispatchPortTest {

  private static final String FLINK_IMAGE = "docker.io/forwardmeasure/fdp-flink-runner@sha256:f";
  private static final String SPARK_IMAGE = "docker.io/forwardmeasure/fdp-spark-runner@sha256:s";
  private static final Map<RunnerBackend.Family, String> IMAGES =
      Map.of(RunnerBackend.Family.FLINK, FLINK_IMAGE, RunnerBackend.Family.SPARK, SPARK_IMAGE);
  private static final String OUTCOME =
      text(new RunOutcome("DONE", "beam-spark-4.2", Map.of("fdp", Map.of("n", 3L)), false, null));

  private static String text(RunOutcome outcome) {
    return ContractJson.write(outcome).toString();
  }

  /** The marker a runner writes when its outcome of {@code bytes} is kept in its log. */
  private static String marker(String state, String backend, long bytes) {
    return text(new RunOutcome(state, backend, null, true, bytes));
  }

  private static PipelineRunEntity run(Backend requested, String backend) {
    PipelineRunEntity run =
        PipelineRunEntity.create(
            "tenant-a",
            "corr-1",
            "worldcheck",
            ExecutionMode.BOUNDED,
            "a".repeat(64),
            "b".repeat(64),
            "pipeline:\n  transforms: []\n",
            "{}",
            DeliverySemantics.AT_LEAST_ONCE,
            4,
            "dlq",
            0.0,
            false,
            requested,
            backend,
            RunState.ACCEPTED,
            "accepted");
    run.setUuid(UUID.randomUUID());
    run.recordDispatched("DataPipeline", "dp-1", "uid-1", "job-1");
    return run;
  }

  /**
   * A client answering the two reads observe() makes: the DataPipeline, and the pods of its Job,
   * recording the label selector the pods are listed by.
   */
  private static KubernetesClient client(
      DataPipeline pipeline, List<Pod> pods, List<String> podSelectors) {
    return client(pipeline, pods, podSelectors, null);
  }

  /** As above, with {@code log} the runner container's log (null: reading it fails). */
  private static KubernetesClient client(
      DataPipeline pipeline, List<Pod> pods, List<String> podSelectors, String log) {
    Object[] chain = new Object[1];
    chain[0] =
        Proxy.newProxyInstance(
            Fabric8ClusterDispatchPortTest.class.getClassLoader(),
            new Class<?>[] {
              MixedOperation.class,
              io.fabric8.kubernetes.client.dsl.PodResource.class,
              io.fabric8.kubernetes.client.dsl.ContainerResource.class
            },
            (proxy, method, args) ->
                switch (method.getName()) {
                  case "inNamespace", "withName", "inContainer", "tailingLines" -> chain[0];
                  case "getLog" -> {
                    if (log == null) throw new IllegalStateException("no log in this test");
                    yield log;
                  }
                  case "withLabel" -> {
                    podSelectors.add(args[0] + "=" + args[1]);
                    yield chain[0];
                  }
                  case "get" -> pipeline;
                  case "list" -> new PodList("v1", pods, "PodList", null);
                  default -> throw new UnsupportedOperationException("Unexpected call " + method);
                });
    return (KubernetesClient)
        Proxy.newProxyInstance(
            Fabric8ClusterDispatchPortTest.class.getClassLoader(),
            new Class<?>[] {KubernetesClient.class},
            (proxy, method, args) ->
                switch (method.getName()) {
                  case "resources", "pods" -> chain[0];
                  default -> throw new UnsupportedOperationException("Unexpected call " + method);
                });
  }

  private static KubernetesClient unused() {
    return client(null, List.of(), new ArrayList<>());
  }

  private static DataPipeline ended(String phase, String targetKind) {
    DataPipeline cr = new DataPipeline();
    DataPipelineStatus status = new DataPipelineStatus();
    status.setPhase(phase);
    status.setTargetKind(targetKind);
    status.setTargetName("fdp-worldcheck-job");
    status.setMessage("Job " + phase.toLowerCase());
    cr.setStatus(status);
    return cr;
  }

  private static Pod runnerPod(String name, String finishedAt, int exitCode, String message) {
    return new PodBuilder()
        .withNewMetadata()
        .withName(name)
        .endMetadata()
        .withNewStatus()
        .withContainerStatuses(
            new ContainerStatusBuilder()
                .withName(RunnerTermination.RUNNER_CONTAINER)
                .withState(
                    new ContainerStateBuilder()
                        .withNewTerminated()
                        .withExitCode(exitCode)
                        .withReason(exitCode == 0 ? "Completed" : "Error")
                        .withFinishedAt(finishedAt)
                        .withMessage(message)
                        .endTerminated()
                        .build())
                .build())
        .endStatus()
        .build();
  }

  @Test
  void aSparkRunGetsTheSparkImageAndEntryClass() {
    Fabric8ClusterDispatchPort port =
        new Fabric8ClusterDispatchPort(
            unused(), "fdp", IMAGES, "local:///opt/fdp/fdp-runner.jar", 2000);
    DataPipeline cr = port.resourceFor(run(Backend.AUTO, "beam-spark-4.2"), "fdp", "dp-1");
    assertEquals(SPARK_IMAGE, cr.getSpec().getImageRef());
    assertEquals(
        "com.forwardmeasure.dataprocessing.runtime.spark.FdpSparkRunnerMain",
        cr.getSpec().getEntryClass());
    assertEquals("beam-spark-4.2", cr.getSpec().getLoweringBackend());
    assertEquals("AUTO", cr.getSpec().getRequestedBackend());
    assertEquals(
        "beam-spark-4.2", cr.getMetadata().getLabels().get("fdp.forwardmeasure.com/backend"));
  }

  @Test
  void flinkRunsGetTheFlinkImageAndEntryClass() {
    Fabric8ClusterDispatchPort port =
        new Fabric8ClusterDispatchPort(
            unused(), "fdp", IMAGES, "local:///opt/fdp/fdp-runner.jar", 2000);
    for (String backend : List.of("beam-flink-2.2", "flink-2.2-cep")) {
      DataPipeline cr = port.resourceFor(run(Backend.FLINK, backend), "fdp", "dp-1");
      assertEquals(FLINK_IMAGE, cr.getSpec().getImageRef(), backend);
      assertEquals(
          "com.forwardmeasure.dataprocessing.runtime.flink.FdpRunnerMain",
          cr.getSpec().getEntryClass(),
          backend);
      assertEquals(backend, cr.getSpec().getLoweringBackend());
      assertEquals("FLINK", cr.getSpec().getRequestedBackend());
    }
  }

  @Test
  void aMissingImageIsRefusedNamingItsSetting() {
    IllegalArgumentException ex =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new Fabric8ClusterDispatchPort(
                    unused(), "fdp", Map.of(RunnerBackend.Family.FLINK, FLINK_IMAGE), "jar", 2000));
    assertTrue(ex.getMessage().contains("fdp.dispatch.spark-runner-image"), ex.getMessage());
    IllegalArgumentException noLines =
        assertThrows(
            IllegalArgumentException.class,
            () -> new Fabric8ClusterDispatchPort(unused(), "fdp", IMAGES, "jar", 0));
    assertTrue(
        noLines.getMessage().contains("fdp.dispatch.outcome-log-lines"), noLines.getMessage());
  }

  @Test
  void anEndedRunCarriesTheLastRunnerAttemptsTerminationMessage() {
    List<String> selectors = new ArrayList<>();
    KubernetesClient client =
        client(
            ended("Succeeded", "Job"),
            List.of(
                runnerPod("job-a", "2026-12-30T01:00:00Z", 1, "{\"first\":\"attempt\"}"),
                runnerPod("job-b", "2026-12-30T02:00:00Z", 0, OUTCOME)),
            selectors);
    Optional<PipelineRunDispatcher.ObservedStatus> observed =
        new Fabric8ClusterDispatchPort(client, "fdp", IMAGES, "jar", 2000)
            .observe(run(Backend.AUTO, "beam-spark-4.2"));
    assertEquals(RunState.SUCCEEDED, observed.orElseThrow().state());
    assertEquals(OUTCOME, observed.get().terminationMessage());
    assertNull(observed.get().noTerminationMessage());
    assertEquals(List.of("batch.kubernetes.io/job-name=fdp-worldcheck-job"), selectors);
  }

  @Test
  void theOversizeMarkerIsCarriedAsWritten() {
    String marker = marker("DONE", "beam-spark-4.2", 9000);
    KubernetesClient client =
        client(
            ended("Succeeded", "Job"),
            List.of(runnerPod("job-a", "2026-12-30T01:00:00Z", 0, marker)),
            new ArrayList<>());
    PipelineRunDispatcher.ObservedStatus observed =
        new Fabric8ClusterDispatchPort(client, "fdp", IMAGES, "jar", 2000)
            .observe(run(Backend.AUTO, "beam-spark-4.2"))
            .orElseThrow();
    assertEquals(marker, observed.terminationMessage());
  }

  @Test
  void anOutcomeTooLargeForTheTerminationMessageIsReadWholeFromTheRunnersLog() {
    String full =
        text(
            new RunOutcome(
                "DONE",
                "beam-flink-2.2",
                Map.of(RunCounters.step("Read"), Map.of(RunCounter.RECORDS.getValue(), 5818856L)),
                false,
                null));
    int bytes = full.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
    String marker = marker("DONE", "beam-flink-2.2", bytes);
    String log =
        "INFO starting\n2026-12-30 INFO FdpRunnerMain - FDP run r1 "
            + com.forwardmeasure.dataprocessing.api.RunOutcomeLog.line(full)
            + "\nINFO shutting down\n";
    PipelineRunDispatcher.ObservedStatus observed =
        new Fabric8ClusterDispatchPort(
                client(
                    ended("Succeeded", "Job"),
                    List.of(runnerPod("job-a", "2026-12-30T01:00:00Z", 0, marker)),
                    new ArrayList<>(),
                    log),
                "fdp",
                IMAGES,
                "jar",
                2000)
            .observe(run(Backend.AUTO, "beam-flink-2.2"))
            .orElseThrow();
    assertEquals(full, observed.terminationMessage());

    // A line that is not the outcome the message describes is not taken for it.
    RunnerTermination.Read read = new RunnerTermination.Read(marker, null);
    String other =
        text(
            new RunOutcome(
                "DONE",
                "beam-flink-2.2",
                Map.of(RunCounters.step("Read"), Map.of(RunCounter.RECORDS.getValue(), 1L)),
                false,
                null));
    assertEquals(
        marker,
        RunnerTermination.completed(
                read,
                "job-a",
                com.forwardmeasure.dataprocessing.api.RunOutcomeLog.line(other),
                2000)
            .message());
    assertEquals(
        marker,
        RunnerTermination.completed(
                read,
                "job-a",
                com.forwardmeasure.dataprocessing.api.RunOutcomeLog.line(
                    text(
                        new RunOutcome(
                            "FAIL",
                            "beam-flink-2.2",
                            Map.of(
                                RunCounters.step("Read"),
                                Map.of(RunCounter.RECORDS.getValue(), 5818856L)),
                            false,
                            null))), // same size, other state
                2000)
            .message());
    assertEquals(
        marker, RunnerTermination.completed(read, "job-a", "no outcome here", 2000).message());
    // An outcome small enough for the message is never replaced.
    RunnerTermination.Read whole = new RunnerTermination.Read(full, null);
    assertEquals(full, RunnerTermination.completed(whole, "job-a", log, 2000).message());
  }

  @Test
  void aRunnerThatWroteNothingIsReportedWithItsExit() {
    KubernetesClient client =
        client(
            ended("Failed", "Job"),
            List.of(runnerPod("job-a", "2026-12-30T01:00:00Z", 137, "")),
            new ArrayList<>());
    PipelineRunDispatcher.ObservedStatus observed =
        new Fabric8ClusterDispatchPort(client, "fdp", IMAGES, "jar", 2000)
            .observe(run(Backend.AUTO, "beam-flink-2.2"))
            .orElseThrow();
    assertEquals(RunState.FAILED, observed.state());
    assertNull(observed.terminationMessage());
    assertTrue(
        observed.noTerminationMessage().contains("job-a exited with code 137 (Error)"),
        observed.noTerminationMessage());
  }

  @Test
  void anEndedRunWithoutPodsOrWithoutAJobSaysWhy() {
    PipelineRunDispatcher.ObservedStatus noPods =
        new Fabric8ClusterDispatchPort(
                client(ended("Failed", "Job"), List.of(), new ArrayList<>()),
                "fdp",
                IMAGES,
                "jar",
                2000)
            .observe(run(Backend.AUTO, "beam-flink-2.2"))
            .orElseThrow();
    assertNull(noPods.terminationMessage());
    assertTrue(noPods.noTerminationMessage().startsWith("no pod of Job fdp-worldcheck-job"));

    PipelineRunDispatcher.ObservedStatus flinkDeployment =
        new Fabric8ClusterDispatchPort(
                client(ended("Cancelled", "FlinkDeployment"), List.of(), new ArrayList<>()),
                "fdp",
                IMAGES,
                "jar",
                2000)
            .observe(run(Backend.AUTO, "beam-flink-2.2"))
            .orElseThrow();
    assertTrue(
        flinkDeployment.noTerminationMessage().contains("FlinkDeployment, not a Job"),
        flinkDeployment.noTerminationMessage());
  }

  @Test
  void aRunStillGoingReadsNoPods() {
    DataPipeline running = ended("Running", "Job");
    List<String> selectors = new ArrayList<>();
    PipelineRunDispatcher.ObservedStatus observed =
        new Fabric8ClusterDispatchPort(
                client(running, List.of(), selectors), "fdp", IMAGES, "jar", 2000)
            .observe(run(Backend.AUTO, "beam-flink-2.2"))
            .orElseThrow();
    assertEquals(RunState.RUNNING, observed.state());
    assertNull(observed.terminationMessage());
    assertTrue(selectors.isEmpty());
  }
}
