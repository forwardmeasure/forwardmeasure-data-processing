package com.forwardmeasure.dataprocessing.operator;

import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import com.sun.net.httpserver.HttpServer;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import io.javaoperatorsdk.operator.Operator;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Standalone Kubernetes controller entrypoint for the {@code DataPipeline} operator. Exposes
 * {@code /q/health/{started,ready,live}} probes matching {@code
 * forwardmeasure-data-processing-helm-chart}.
 */
public final class DataPipelineOperatorMain {

  private static final Logger LOG = LoggerFactory.getLogger(DataPipelineOperatorMain.class);

  private DataPipelineOperatorMain() {}

  public static void main(String[] args) throws IOException {
    int healthPort = Integer.parseInt(env("FDP_HEALTH_PORT", "8080"));
    String watchedNamespaces = env("FDP_WATCHED_NAMESPACES", env("POD_NAMESPACE", "default"));
    String flinkImage =
        env("FDP_FLINK_RUNNER_IMAGE", "docker.io/forwardmeasure/fdp-flink-runner:0.1.0-SNAPSHOT");
    String flinkVersion = env("FDP_FLINK_VERSION", "v2_2");
    String runnerSa = env("FDP_RUNNER_SERVICE_ACCOUNT", "fdp-runner");
    String pulsarUrl =
        env("FDP_PULSAR_SERVICE_URL", "pulsar://pulsar-broker.pulsar.svc.cluster.local:6650");

    Set<String> namespaces =
        Arrays.stream(watchedNamespaces.split(","))
            .map(String::trim)
            .filter(s -> !s.isEmpty())
            .collect(Collectors.toUnmodifiableSet());

    AtomicBoolean ready = new AtomicBoolean(false);
    HttpServer health = startHealthServer(healthPort, ready);

    KubernetesClient client = new KubernetesClientBuilder().build();
    Fabric8WorkloadApplier applier =
        new Fabric8WorkloadApplier(client, flinkImage, flinkVersion, runnerSa, pulsarUrl);
    DataPipelineReconciler reconciler = new DataPipelineReconciler(new FdpPlanner(), applier);

    Operator operator = new Operator(cfg -> cfg.withKubernetesClient(client));
    operator.register(
        reconciler, cfg -> cfg.settingNamespaces(namespaces));

    Runtime.getRuntime()
        .addShutdownHook(
            new Thread(
                () -> {
                  LOG.info("Shutting down DataPipeline operator");
                  ready.set(false);
                  operator.stop();
                  health.stop(2);
                  client.close();
                },
                "fdp-operator-shutdown"));

    LOG.info("Starting DataPipeline operator watching namespaces={}", namespaces);
    operator.start();
    ready.set(true);
  }

  static HttpServer startHealthServer(int port, AtomicBoolean ready) throws IOException {
    HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
    server.createContext(
        "/q/health/live", exchange -> writeJson(exchange, 200, "{\"status\":\"UP\"}"));
    server.createContext(
        "/q/health/started",
        exchange ->
            writeJson(
                exchange,
                ready.get() ? 200 : 503,
                ready.get() ? "{\"status\":\"UP\"}" : "{\"status\":\"DOWN\"}"));
    server.createContext(
        "/q/health/ready",
        exchange ->
            writeJson(
                exchange,
                ready.get() ? 200 : 503,
                ready.get() ? "{\"status\":\"UP\"}" : "{\"status\":\"DOWN\"}"));
    server.start();
    return server;
  }

  private static void writeJson(
      com.sun.net.httpserver.HttpExchange exchange, int status, String body) throws IOException {
    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
    exchange.getResponseHeaders().set("Content-Type", "application/json");
    exchange.sendResponseHeaders(status, bytes.length);
    try (OutputStream out = exchange.getResponseBody()) {
      out.write(bytes);
    }
  }

  private static String env(String key, String defaultValue) {
    String val = System.getenv(key);
    return (val == null || val.isBlank()) ? defaultValue : val;
  }
}
