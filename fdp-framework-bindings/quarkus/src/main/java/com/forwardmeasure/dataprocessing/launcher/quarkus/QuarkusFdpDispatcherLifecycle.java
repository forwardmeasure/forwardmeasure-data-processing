package com.forwardmeasure.dataprocessing.launcher.quarkus;

import com.forwardmeasure.dataprocessing.launcher.PipelineRunDispatcher;
import com.forwardmeasure.dataprocessing.launcher.ScheduledPipelineRunDispatcher;
import com.forwardmeasure.dataprocessing.operator.Fabric8ClusterDispatchPort;
import com.forwardmeasure.dataprocessing.planner.RunnerBackend;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import io.quarkus.runtime.ShutdownEvent;
import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import org.eclipse.microprofile.config.inject.ConfigProperty;

/**
 * Starts the durable {@link ScheduledPipelineRunDispatcher} loop in Quarkus when {@code
 * fdp.dispatch.enabled=true}, bridging admitted {@code pipeline_run} rows to {@code DataPipeline}
 * CRs via {@link Fabric8ClusterDispatchPort} inside real JTA transactions.
 */
@ApplicationScoped
public class QuarkusFdpDispatcherLifecycle {

  private final QuarkusFdpDispatchStep step;
  private final boolean enabled;
  private final Optional<String> namespace;
  private final Optional<String> runnerImage;
  private final Optional<String> sparkRunnerImage;
  private final Optional<String> jarUri;
  private final Optional<Duration> pollInterval;
  private final Optional<Integer> batchSize;

  private KubernetesClient client;
  private ScheduledPipelineRunDispatcher scheduler;
  private final Optional<Integer> outcomeLogLines;

  public QuarkusFdpDispatcherLifecycle(
      QuarkusFdpDispatchStep step,
      @ConfigProperty(name = "fdp.dispatch.enabled", defaultValue = "false") boolean enabled,
      @ConfigProperty(name = "fdp.dispatch.namespace") Optional<String> namespace,
      // Optional here only because this bean exists with dispatch off as well: each is required
      // when dispatch is on (onStart), with no fallback.
      @ConfigProperty(name = "fdp.dispatch.runner-image") Optional<String> runnerImage,
      @ConfigProperty(name = "fdp.dispatch.spark-runner-image") Optional<String> sparkRunnerImage,
      @ConfigProperty(name = "fdp.dispatch.jar-uri") Optional<String> jarUri,
      @ConfigProperty(name = "fdp.dispatch.poll-interval") Optional<Duration> pollInterval,
      @ConfigProperty(name = "fdp.dispatch.batch-size") Optional<Integer> batchSize,
      @ConfigProperty(name = "fdp.dispatch.outcome-log-lines") Optional<Integer> outcomeLogLines) {
    this.outcomeLogLines = outcomeLogLines;
    this.step = step;
    this.enabled = enabled;
    this.namespace = namespace;
    this.runnerImage = runnerImage;
    this.sparkRunnerImage = sparkRunnerImage;
    this.jarUri = jarUri;
    this.pollInterval = pollInterval;
    this.batchSize = batchSize;
  }

  void onStart(@Observes StartupEvent event) {
    if (!enabled) {
      return;
    }
    String targetNamespace = required(namespace, "fdp.dispatch.namespace");
    client = new KubernetesClientBuilder().build();
    Fabric8ClusterDispatchPort port =
        new Fabric8ClusterDispatchPort(
            client,
            targetNamespace,
            Map.of(
                RunnerBackend.Family.FLINK, required(runnerImage, "fdp.dispatch.runner-image"),
                RunnerBackend.Family.SPARK,
                    required(sparkRunnerImage, "fdp.dispatch.spark-runner-image")),
            required(jarUri, "fdp.dispatch.jar-uri"),
            required(outcomeLogLines, "fdp.dispatch.outcome-log-lines"));
    PipelineRunDispatcher transactionalRunner =
        new PipelineRunDispatcher() {
          @Override
          public int reconcileOnce(int limit) {
            return step.reconcileOnce(port, limit);
          }
        };
    scheduler =
        new ScheduledPipelineRunDispatcher(
            transactionalRunner,
            required(pollInterval, "fdp.dispatch.poll-interval"),
            required(batchSize, "fdp.dispatch.batch-size"));
    scheduler.start();
  }

  private static <T> T required(Optional<T> setting, String name) {
    return setting
        .filter(value -> !(value instanceof String text) || !text.isBlank())
        .orElseThrow(
            () -> new IllegalStateException(name + " is required when fdp.dispatch.enabled=true"));
  }

  void onStop(@Observes ShutdownEvent event) {
    if (scheduler != null) {
      scheduler.close();
      scheduler = null;
    }
    if (client != null) {
      client.close();
      client = null;
    }
  }
}
