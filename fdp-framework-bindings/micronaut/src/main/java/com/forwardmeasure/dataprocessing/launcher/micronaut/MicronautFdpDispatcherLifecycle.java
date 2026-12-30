package com.forwardmeasure.dataprocessing.launcher.micronaut;

import com.forwardmeasure.dataprocessing.launcher.PipelineRunDispatcher;
import com.forwardmeasure.dataprocessing.launcher.ScheduledPipelineRunDispatcher;
import com.forwardmeasure.dataprocessing.operator.Fabric8ClusterDispatchPort;
import com.forwardmeasure.dataprocessing.planner.RunnerBackend;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import io.micronaut.context.annotation.Context;
import io.micronaut.context.annotation.Requires;
import io.micronaut.context.annotation.Value;
import io.micronaut.context.event.ApplicationEventListener;
import io.micronaut.context.event.StartupEvent;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.util.Map;

/**
 * Starts the durable {@link ScheduledPipelineRunDispatcher} loop in Micronaut when {@code
 * fdp.dispatch.enabled=true}, bridging admitted {@code pipeline_run} rows to {@code DataPipeline}
 * CRs via {@link Fabric8ClusterDispatchPort} inside real transactions.
 */
@Context
@Requires(property = "fdp.dispatch.enabled", value = "true")
public class MicronautFdpDispatcherLifecycle
    implements ApplicationEventListener<StartupEvent>, AutoCloseable {

  private final MicronautFdpDispatchStep step;
  private final String namespace;
  private final String runnerImage;
  private final String sparkRunnerImage;
  private final String jarUri;
  private final Duration pollInterval;
  private final int batchSize;

  private KubernetesClient client;
  private ScheduledPipelineRunDispatcher scheduler;
  private final int outcomeLogLines;

  public MicronautFdpDispatcherLifecycle(
      MicronautFdpDispatchStep step,
      @Value("${fdp.dispatch.namespace}") String namespace,
      @Value("${fdp.dispatch.runner-image}") String runnerImage,
      @Value("${fdp.dispatch.spark-runner-image}") String sparkRunnerImage,
      @Value("${fdp.dispatch.jar-uri}") String jarUri,
      @Value("${fdp.dispatch.poll-interval}") Duration pollInterval,
      @Value("${fdp.dispatch.batch-size}") int batchSize,
      @Value("${fdp.dispatch.outcome-log-lines}") int outcomeLogLines) {
    this.outcomeLogLines = outcomeLogLines;
    this.step = step;
    this.namespace = namespace;
    this.runnerImage = runnerImage;
    this.sparkRunnerImage = sparkRunnerImage;
    this.jarUri = jarUri;
    this.pollInterval = pollInterval;
    this.batchSize = batchSize;
  }

  @Override
  public void onApplicationEvent(StartupEvent event) {
    client = new KubernetesClientBuilder().build();
    Fabric8ClusterDispatchPort port =
        new Fabric8ClusterDispatchPort(
            client,
            namespace,
            Map.of(
                RunnerBackend.Family.FLINK, runnerImage,
                RunnerBackend.Family.SPARK, sparkRunnerImage),
            jarUri,
            outcomeLogLines);
    PipelineRunDispatcher transactionalRunner =
        new PipelineRunDispatcher() {
          @Override
          public int reconcileOnce(int limit) {
            return step.reconcileOnce(port, limit);
          }
        };
    scheduler = new ScheduledPipelineRunDispatcher(transactionalRunner, pollInterval, batchSize);
    scheduler.start();
  }

  @PreDestroy
  @Override
  public void close() {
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
