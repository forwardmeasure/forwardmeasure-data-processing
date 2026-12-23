package com.forwardmeasure.dataprocessing.operator;

import com.forwardmeasure.dataprocessing.api.SchemaResolver;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import com.sun.net.httpserver.HttpServer;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import io.javaoperatorsdk.operator.Operator;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Standalone Kubernetes controller entrypoint for the {@code DataPipeline} operator. Exposes
 * {@code /q/health/{started,ready,live}} probes matching {@code
 * forwardmeasure-data-processing-helm-chart}, and wires a real {@link SchemaResolver} (confined to
 * {@code FDP_ALLOWED_SCHEMA_ROOT}) and secret-file {@link SecretResolver} ({@code FDP_SECRETS_DIR}).
 */
public final class DataPipelineOperatorMain {

  private static final Logger LOG = LoggerFactory.getLogger(DataPipelineOperatorMain.class);

  private DataPipelineOperatorMain() {}

  public static void main(String[] args) throws IOException {
    int healthPort = Integer.parseInt(env("FDP_HEALTH_PORT", "8080"));
    String watchedNamespaces = env("FDP_WATCHED_NAMESPACES", env("POD_NAMESPACE", "default"));
    String flinkImage =
        env("FDP_FLINK_RUNNER_IMAGE", "docker.io/forwardmeasure/fdp-flink-runner:0.1.0-SNAPSHOT");
    String jarUri = env("FDP_RUNNER_JAR_URI", "local:///opt/fdp/fdp-runner.jar");
    String flinkVersion = env("FDP_FLINK_VERSION", "v2_2");
    String runnerSa = env("FDP_RUNNER_SERVICE_ACCOUNT", "fdp-runner");
    String pulsarUrl =
        env("FDP_PULSAR_SERVICE_URL", "pulsar://pulsar-broker.pulsar.svc.cluster.local:6650");
    Path schemaRoot = Path.of(env("FDP_ALLOWED_SCHEMA_ROOT", "/etc/fdp/schemas"));
    Path secretsDir = Path.of(env("FDP_SECRETS_DIR", "/var/run/fdp/secrets"));
    boolean enforceNsTenant = Boolean.parseBoolean(env("FDP_ENFORCE_NAMESPACE_TENANT", "true"));

    Set<String> namespaces =
        Arrays.stream(watchedNamespaces.split(","))
            .map(String::trim)
            .filter(s -> !s.isEmpty())
            .collect(Collectors.toUnmodifiableSet());

    AtomicBoolean ready = new AtomicBoolean(false);
    HttpServer health = startHealthServer(healthPort, ready);

    SecretResolver secrets = fileBackedSecretResolver(secretsDir);
    SchemaResolver schemas = SchemaResolver.standard(schemaRoot, secrets);

    KubernetesClient client = new KubernetesClientBuilder().build();
    Fabric8WorkloadApplier applier =
        new Fabric8WorkloadApplier(client, flinkImage, jarUri, flinkVersion, runnerSa, pulsarUrl);
    DataPipelineReconciler reconciler =
        new DataPipelineReconciler(new FdpPlanner(schemas), applier, enforceNsTenant);

    Operator operator = new Operator(cfg -> cfg.withKubernetesClient(client));
    operator.register(reconciler, cfg -> cfg.settingNamespaces(namespaces));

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

    LOG.info(
        "Starting DataPipeline operator watching namespaces={} enforceNsTenant={}",
        namespaces,
        enforceNsTenant);
    operator.start();
    ready.set(true);
  }

  private static SecretResolver fileBackedSecretResolver(Path secretsDir) {
    Path root = secretsDir.toAbsolutePath().normalize();
    return ref -> {
      Path target = root.resolve(ref.path()).normalize();
      if (!target.startsWith(root)) {
        throw new SecurityException("Secret path escapes FDP_SECRETS_DIR: " + ref.uri());
      }
      try {
        return Files.readString(target, StandardCharsets.UTF_8).trim();
      } catch (IOException ex) {
        throw new IllegalArgumentException("Secret file not found for ref: " + ref.uri(), ex);
      }
    };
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
