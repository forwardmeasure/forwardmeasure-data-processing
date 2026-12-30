package com.forwardmeasure.dataprocessing.operator;

import com.forwardmeasure.dataprocessing.api.RunnerEnvironment;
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
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Standalone Kubernetes controller entrypoint for the {@code DataPipeline} operator. Exposes {@code
 * /q/health/{started,ready,live}} probes matching {@code
 * forwardmeasure-data-processing-helm-chart}, and wires a real {@link SchemaResolver} (confined to
 * {@code FDP_ALLOWED_SCHEMA_ROOT}) and secret-file {@link SecretResolver} ({@code
 * FDP_SECRETS_DIR}).
 */
public final class DataPipelineOperatorMain {

  private static final Logger LOG = LoggerFactory.getLogger(DataPipelineOperatorMain.class);

  private DataPipelineOperatorMain() {}

  public static void main(String[] args) throws IOException {
    // Every setting comes from FDP's chart; none is assumed.
    int healthPort = Integer.parseInt(SETTINGS.required("FDP_HEALTH_PORT"));
    String watchedNamespaces = SETTINGS.required("FDP_WATCHED_NAMESPACES");
    String flinkImage = SETTINGS.required("FDP_FLINK_RUNNER_IMAGE");
    String jarUri = SETTINGS.required("FDP_RUNNER_JAR_URI");
    String flinkVersion = SETTINGS.required("FDP_FLINK_VERSION");
    String runnerSa = SETTINGS.required("FDP_RUNNER_SERVICE_ACCOUNT");
    String pulsarUrl = SETTINGS.required(RunnerEnvironment.PULSAR_SERVICE_URL);
    // Without one, runs reach Pulsar without a token.
    String pulsarAuthSecretName = SETTINGS.optional("FDP_PULSAR_AUTH_SECRET_NAME").orElse("");
    // Without a root, no file:// schema is read; without a directory, no schema secret is.
    Path schemaRoot = SETTINGS.optional("FDP_ALLOWED_SCHEMA_ROOT").map(Path::of).orElse(null);
    boolean enforceNsTenant =
        Boolean.parseBoolean(SETTINGS.required("FDP_ENFORCE_NAMESPACE_TENANT"));
    Fabric8WorkloadApplier.SparkSettings spark = sparkSettings();

    Set<String> namespaces =
        Arrays.stream(watchedNamespaces.split(","))
            .map(String::trim)
            .filter(s -> !s.isEmpty())
            .collect(Collectors.toUnmodifiableSet());

    AtomicBoolean ready = new AtomicBoolean(false);
    HttpServer health = startHealthServer(healthPort, ready);

    SecretResolver secrets = SETTINGS.secrets();
    SchemaResolver schemas = SchemaResolver.standard(schemaRoot, secrets);

    KubernetesClient client = new KubernetesClientBuilder().build();
    Fabric8WorkloadApplier applier =
        new Fabric8WorkloadApplier(
            client,
            flinkImage,
            jarUri,
            flinkVersion,
            runnerSa,
            pulsarUrl,
            pulsarAuthSecretName,
            spark,
            RunLocations.fromEnvironment(),
            RunSecrets.fromEnvironment(),
            Fabric8WorkloadApplier.FlinkDeploymentSettings.from(SETTINGS).orElse(null));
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
        "Starting DataPipeline operator watching namespaces={} enforceNsTenant={} spark={}",
        namespaces,
        enforceNsTenant,
        spark == null ? "not enabled: runs resolved to Spark are refused" : spark);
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

  /**
   * How runs resolved to Spark run on Kubernetes, from {@code FDP_SPARK_ENABLED}, {@code
   * FDP_SPARK_MASTER}, {@code FDP_SPARK_EXECUTOR_CORES} and {@code FDP_SPARK_EXECUTOR_MEMORY}
   * (chart values {@code runners.spark.*}); {@code null} when Spark is not enabled.
   */
  static Fabric8WorkloadApplier.SparkSettings sparkSettings() {
    // Spark is off unless the chart turns it on (runners.spark.enabled).
    if (!Boolean.parseBoolean(SETTINGS.optional("FDP_SPARK_ENABLED").orElse("false"))) {
      return null;
    }
    String master = SETTINGS.required(RunnerEnvironment.SPARK_MASTER);
    String cores = SETTINGS.required("FDP_SPARK_EXECUTOR_CORES");
    try {
      return new Fabric8WorkloadApplier.SparkSettings(
          master, Integer.parseInt(cores), SETTINGS.required("FDP_SPARK_EXECUTOR_MEMORY"));
    } catch (NumberFormatException ex) {
      throw new IllegalStateException(
          "FDP_SPARK_EXECUTOR_CORES must be a whole number; it is '" + cores + "'", ex);
    }
  }

  private static final com.forwardmeasure.dataprocessing.api.RunnerEnvironment SETTINGS =
      com.forwardmeasure.dataprocessing.api.RunnerEnvironment.system(
          "FDP's chart sets it on the operator");
}
