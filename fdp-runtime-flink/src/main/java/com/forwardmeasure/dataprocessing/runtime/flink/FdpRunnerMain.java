package com.forwardmeasure.dataprocessing.runtime.flink;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ErrorPolicy;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.FileBackedSecretResolver;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.api.ResolvedSchema;
import com.forwardmeasure.dataprocessing.api.SchemaResolver;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.cep.CepRuleSpec;
import com.forwardmeasure.dataprocessing.cep.FdpCepYamlBridge;
import com.forwardmeasure.dataprocessing.compiler.FdpCoreBindings;
import com.forwardmeasure.dataprocessing.connectors.camel.FdpCamelBindings;
import com.forwardmeasure.dataprocessing.connectors.files.FdpFileBindings;
import com.forwardmeasure.dataprocessing.connectors.jdbc.FdpJdbcBindings;
import com.forwardmeasure.dataprocessing.connectors.opensearch.FdpOpenSearchBindings;
import com.forwardmeasure.dataprocessing.connectors.pulsar.FdpPulsarBindings;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Production runner entrypoint invoked by both Kubernetes {@code batch/v1 Job} and Flink Kubernetes
 * Operator {@code FlinkDeployment}. Loads an immutable pipeline YAML and pinned resolved schema
 * bundle, verifies the expected SHA-256 plan digest (failing closed on drift), resolves secrets
 * solely from mounted files under {@code FDP_SECRETS_DIR}, registers all standard pure-Java
 * connector bindings (plus opt-in Kafka when present on classpath), explicitly provisions
 * OpenSearch indexes before graph compilation, and executes via {@link FdpFlinkRuntime} (or {@link
 * FdpCepYamlBridge} for {@code DetectPattern} CEP plans).
 */
public final class FdpRunnerMain {

  private static final Logger LOG = LoggerFactory.getLogger(FdpRunnerMain.class);
  private static final ObjectMapper MAPPER = com.forwardmeasure.platform.api.JsonTrees.mapper();

  private FdpRunnerMain() {}

  public static void main(String[] args) throws Exception {
    Map<String, String> cli = parseArgs(args);
    String runId = cli.getOrDefault("run-id", env("FDP_RUN_ID", "local"));
    String expectedDigest = cli.getOrDefault("expected-digest", env("FDP_EXPECTED_DIGEST", ""));
    String yamlPath =
        cli.getOrDefault(
            "pipeline-yaml", env("FDP_PIPELINE_YAML_PATH", "/etc/fdp/plan/pipeline.yaml"));
    String schemasPath =
        cli.getOrDefault(
            "resolved-schemas",
            env("FDP_RESOLVED_SCHEMAS_PATH", "/etc/fdp/plan/resolved-schemas.json"));
    String tenantId = env("FDP_TENANT_ID", "default");
    String name = env("FDP_PIPELINE_NAME", runId);
    ExecutionMode mode = ExecutionMode.valueOf(env("FDP_EXECUTION_MODE", "BOUNDED"));
    DeliverySemantics delivery = DeliverySemantics.valueOf(env("FDP_DELIVERY", "AT_LEAST_ONCE"));
    int parallelism = Integer.parseInt(env("FDP_PARALLELISM", "1"));
    String flinkMaster = env("FDP_FLINK_MASTER", "[auto]");
    long checkpointMs = Long.parseLong(env("FDP_CHECKPOINT_INTERVAL_MS", "30000"));
    Path secretsDir = Path.of(env("FDP_SECRETS_DIR", "/var/run/fdp/secrets"));
    Path allowedDataRoot = Path.of(env("FDP_ALLOWED_DATA_ROOT", "/etc/fdp/data"));
    Path allowedSettingsRoot = Path.of(env("FDP_ALLOWED_SETTINGS_ROOT", "/etc/fdp/plan"));

    String yaml = Files.readString(Path.of(yamlPath), StandardCharsets.UTF_8);
    Map<String, ResolvedSchema> pinned = loadPinnedSchemas(Path.of(schemasPath));
    // Pinned SchemaResolver never hits remote URLs after admission
    SchemaResolver pinnedResolver =
        url -> {
          ResolvedSchema found = pinned.get(url);
          if (found == null) {
            throw new IllegalStateException(
                "Schema URL '" + url + "' was not pinned at admission time");
          }
          return found;
        };

    PipelineSpec spec =
        new PipelineSpec(
            FdpPlanner.API_VERSION,
            name,
            tenantId,
            mode,
            delivery,
            new ErrorPolicy(
                env("FDP_ERROR_OUTPUT", "dlq"),
                Double.parseDouble(env("FDP_MAX_ERROR_RATIO", "0.0")),
                Boolean.parseBoolean(env("FDP_INCLUDE_OFFENDING_VALUE", "false"))),
            parallelism,
            yaml);

    FdpExecutionPlan plan = new FdpPlanner(pinnedResolver).plan(spec);
    if (!expectedDigest.isBlank() && !expectedDigest.equals(plan.specDigest())) {
      throw new IllegalStateException(
          "Refusing to run drifted plan: expected digest "
              + expectedDigest
              + " but computed "
              + plan.specDigest());
    }

    if (plan.containsCep()) {
      CepRuleSpec rule = FdpCepYamlBridge.fromPlan(plan);
      String sql = FdpCepYamlBridge.compileSqlFromPlan(plan);
      LOG.info(
          "Validated CEP run={} digest={} rule={} within={} sqlBytes={}",
          runId,
          plan.specDigest(),
          rule.ruleId(),
          rule.within(),
          sql.length());
      throw new UnsupportedOperationException(
          "Standalone CEP streaming source/sink wiring in FdpRunnerMain is not yet configured for"
              + " rule '"
              + rule.ruleId()
              + "'; use FdpCepYamlBridge with explicit Flink DataStream sources/sinks");
    }

    SecretResolver secrets = FileBackedSecretResolver.of(secretsDir);
    FdpOpenSearchBindings.provisionAll(
        plan.beamPlan().nodes(), secrets, pinnedResolver, allowedSettingsRoot);

    Map<String, NodeBinding> bindings =
        assembleBindings(pinnedResolver, secrets, allowedDataRoot, allowedSettingsRoot);
    LOG.info(
        "Executing FDP run={} digest={} mode={} parallelism={} master={} bindings={}",
        runId,
        plan.specDigest(),
        mode,
        parallelism,
        flinkMaster,
        bindings.keySet().size());
    PipelineResult result = FdpFlinkRuntime.run(plan, bindings, flinkMaster, checkpointMs);
    PipelineResult.State state = result.waitUntilFinish();
    if (state != PipelineResult.State.DONE) {
      throw new IllegalStateException("FDP run " + runId + " ended with state: " + state);
    }
  }

  /** Registers every standard pure-Java connector binding plus opt-in Kafka when on classpath. */
  public static Map<String, NodeBinding> assembleBindings(
      SchemaResolver pinnedResolver,
      SecretResolver secrets,
      Path allowedDataRoot,
      Path allowedSettingsRoot) {
    Map<String, NodeBinding> bindings = new LinkedHashMap<>(FdpCoreBindings.all(pinnedResolver));
    bindings.putAll(FdpFileBindings.all(allowedDataRoot));
    bindings.putAll(FdpPulsarBindings.all());
    bindings.putAll(FdpJdbcBindings.all(secrets));
    bindings.putAll(FdpOpenSearchBindings.all(secrets, pinnedResolver, allowedSettingsRoot));
    bindings.putAll(FdpCamelBindings.all(secrets, allowedDataRoot));
    registerOptionalKafka(bindings);
    return bindings;
  }

  @SuppressWarnings("unchecked")
  private static void registerOptionalKafka(Map<String, NodeBinding> bindings) {
    try {
      Class<?> kafkaClass =
          Class.forName("com.forwardmeasure.dataprocessing.connectors.kafka.FdpKafkaBindings");
      Method all = kafkaClass.getMethod("all");
      Object result = all.invoke(null);
      if (result instanceof Map<?, ?> map) {
        bindings.putAll((Map<String, NodeBinding>) map);
        LOG.info("Registered optional Kafka connector bindings");
      }
    } catch (ClassNotFoundException ignored) {
      // Kafka connector is strictly opt-in; absent on standard Pulsar-first runner image.
    } catch (Exception ex) {
      throw new IllegalStateException("Failed to register optional Kafka connector bindings", ex);
    }
  }

  private static Map<String, ResolvedSchema> loadPinnedSchemas(Path path) throws IOException {
    if (!Files.exists(path)) {
      return Map.of();
    }
    String raw = Files.readString(path, StandardCharsets.UTF_8).trim();
    if (raw.isEmpty() || "{}".equals(raw)) {
      return Map.of();
    }
    return MAPPER.readValue(raw, new TypeReference<>() {});
  }

  private static Map<String, String> parseArgs(String[] args) {
    Map<String, String> out = new LinkedHashMap<>();
    for (int i = 0; i + 1 < args.length; i++) {
      if (args[i].startsWith("--")) {
        out.put(args[i].substring(2), args[i + 1]);
        i++;
      }
    }
    return out;
  }

  private static String env(String key, String fallback) {
    String val = System.getenv(key);
    return (val == null || val.isBlank()) ? fallback : val;
  }
}
