package com.forwardmeasure.dataprocessing.runtime.flink;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ErrorPolicy;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.api.ResolvedSchema;
import com.forwardmeasure.dataprocessing.api.SchemaResolver;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.compiler.FdpCoreBindings;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import java.io.IOException;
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
 * solely from mounted files under {@code FDP_SECRETS_DIR}, and runs {@link FdpFlinkRuntime}.
 */
public final class FdpRunnerMain {

  private static final Logger LOG = LoggerFactory.getLogger(FdpRunnerMain.class);
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private FdpRunnerMain() {}

  public static void main(String[] args) throws Exception {
    Map<String, String> cli = parseArgs(args);
    String runId = cli.getOrDefault("run-id", env("FDP_RUN_ID", "local"));
    String expectedDigest = cli.getOrDefault("expected-digest", env("FDP_EXPECTED_DIGEST", ""));
    String yamlPath =
        cli.getOrDefault("pipeline-yaml", env("FDP_PIPELINE_YAML_PATH", "/etc/fdp/plan/pipeline.yaml"));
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

    SecretResolver secrets = fileBackedSecrets(secretsDir);
    Map<String, NodeBinding> bindings = new LinkedHashMap<>(FdpCoreBindings.all(pinnedResolver));
    LOG.info(
        "Executing FDP run={} digest={} mode={} parallelism={} master={}",
        runId,
        plan.specDigest(),
        mode,
        parallelism,
        flinkMaster);
    PipelineResult result = FdpFlinkRuntime.run(plan, bindings, flinkMaster, checkpointMs);
    PipelineResult.State state = result.waitUntilFinish();
    if (state != PipelineResult.State.DONE) {
      throw new IllegalStateException("FDP run " + runId + " ended with state: " + state);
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

  public static SecretResolver fileBackedSecrets(Path secretsDir) {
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
