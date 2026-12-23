package com.forwardmeasure.dataprocessing.launcher.quarkus;

import com.forwardmeasure.dataprocessing.launcher.PipelineRunDispatcher;
import com.forwardmeasure.dataprocessing.launcher.ScheduledPipelineRunDispatcher;
import com.forwardmeasure.dataprocessing.operator.Fabric8ClusterDispatchPort;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import io.quarkus.runtime.ShutdownEvent;
import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import java.time.Duration;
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
  private final String runnerImage;
  private final String jarUri;
  private final Duration pollInterval;
  private final int batchSize;

  private KubernetesClient client;
  private ScheduledPipelineRunDispatcher scheduler;

  public QuarkusFdpDispatcherLifecycle(
      QuarkusFdpDispatchStep step,
      @ConfigProperty(name = "fdp.dispatch.enabled", defaultValue = "false") boolean enabled,
      @ConfigProperty(name = "fdp.dispatch.namespace") Optional<String> namespace,
      @ConfigProperty(
              name = "fdp.dispatch.runner-image",
              defaultValue = "docker.io/forwardmeasure/fdp-flink-runner:0.1.0-SNAPSHOT")
          String runnerImage,
      @ConfigProperty(
              name = "fdp.dispatch.jar-uri",
              defaultValue = "local:///opt/fdp/fdp-runner.jar")
          String jarUri,
      @ConfigProperty(name = "fdp.dispatch.poll-interval", defaultValue = "PT2S")
          Duration pollInterval,
      @ConfigProperty(name = "fdp.dispatch.batch-size", defaultValue = "20") int batchSize) {
    this.step = step;
    this.enabled = enabled;
    this.namespace = namespace;
    this.runnerImage = runnerImage;
    this.jarUri = jarUri;
    this.pollInterval = pollInterval;
    this.batchSize = batchSize;
  }

  void onStart(@Observes StartupEvent event) {
    if (!enabled) {
      return;
    }
    String targetNamespace =
        namespace
            .filter(value -> !value.isBlank())
            .orElseThrow(
                () ->
                    new IllegalStateException(
                        "fdp.dispatch.namespace is required when fdp.dispatch.enabled=true"));
    client = new KubernetesClientBuilder().build();
    Fabric8ClusterDispatchPort port =
        new Fabric8ClusterDispatchPort(client, targetNamespace, runnerImage, jarUri);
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
