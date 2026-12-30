package com.forwardmeasure.dataprocessing.runtime.spark;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.dataprocessing.api.Backend;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ErrorPolicy;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.api.ResolvedSchema;
import com.forwardmeasure.dataprocessing.api.RunnerEnvironment;
import com.forwardmeasure.dataprocessing.api.SchemaResolver;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.compiler.DeclarativeSteps;
import com.forwardmeasure.dataprocessing.compiler.FdpCoreBindings;
import com.forwardmeasure.dataprocessing.compiler.RunOutcome;
import com.forwardmeasure.dataprocessing.connectors.camel.FdpCamelBindings;
import com.forwardmeasure.dataprocessing.connectors.files.FdpFileBindings;
import com.forwardmeasure.dataprocessing.connectors.jdbc.FdpJdbcBindings;
import com.forwardmeasure.dataprocessing.connectors.opensearch.FdpOpenSearchBindings;
import com.forwardmeasure.dataprocessing.connectors.pulsar.FdpPulsarBindings;
import com.forwardmeasure.dataprocessing.connectors.sinks.WriteWithConstraintsBinding;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import com.forwardmeasure.dataprocessing.planner.RunnerBackend;
import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.spark.api.java.JavaSparkContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Runner entrypoint for Apache Spark 4.2 {@link ExecutionMode#BOUNDED} batch pipelines. Loads an
 * immutable pipeline YAML and pinned resolved schema bundle, verifies the expected SHA-256 plan
 * digest (failing closed on drift), rejects {@code CONTINUOUS} and CEP {@code DetectPattern} plans
 * via {@link FdpSparkRuntime#optionsFor}, resolves secrets solely from mounted files under {@code
 * FDP_SECRETS_DIR}, registers all standard pure-Java connector bindings (plus opt-in Kafka when
 * present on classpath), explicitly provisions OpenSearch indexes before graph compilation, and
 * executes via {@link FdpSparkRuntime}.
 *
 * <p>It runs only runs resolved to Spark ({@code beam-spark-4.2}): the backend the launcher
 * recorded ({@code FDP_LOWERING_BACKEND}), or the plan's own when none is given. With a {@code
 * k8s://} master ({@code FDP_SPARK_MASTER}) its pod is the Spark driver in client mode ({@link
 * SparkOnKubernetes}). When the run ends it writes its outcome (fdp-compiler {@code RunOutcome}) to
 * the pod's termination message and its log.
 */
public final class FdpSparkRunnerMain {

  private static final Logger LOG = LoggerFactory.getLogger(FdpSparkRunnerMain.class);
  private static final ObjectMapper MAPPER = JsonTrees.mapper();

  private FdpSparkRunnerMain() {}

  public static void main(String[] args) throws Exception {
    Map<String, String> cli = parseArgs(args);
    // Every setting comes from the operator (or the command line); none is assumed.
    com.forwardmeasure.dataprocessing.api.RunnerEnvironment settings =
        com.forwardmeasure.dataprocessing.api.RunnerEnvironment.system();
    String runId = settings.required(cli, "run-id", RunnerEnvironment.RUN_ID);
    String expectedDigest =
        settings.required(cli, "expected-digest", RunnerEnvironment.EXPECTED_DIGEST);
    String yamlPath = settings.required(cli, "pipeline-yaml", RunnerEnvironment.PIPELINE_YAML_PATH);
    String schemasPath =
        settings.required(cli, "resolved-schemas", RunnerEnvironment.RESOLVED_SCHEMAS_PATH);
    String tenantId = settings.required(RunnerEnvironment.TENANT_ID);
    String name = settings.required(RunnerEnvironment.PIPELINE_NAME);
    ExecutionMode mode = ExecutionMode.valueOf(settings.required(RunnerEnvironment.EXECUTION_MODE));
    DeliverySemantics delivery =
        DeliverySemantics.valueOf(settings.required(RunnerEnvironment.DELIVERY));
    int parallelism = Integer.parseInt(settings.required(RunnerEnvironment.PARALLELISM));
    String sparkMaster = settings.required(cli, "spark-master", RunnerEnvironment.SPARK_MASTER);
    // Local files are read only under a data root the run is given; without one, none are.
    Path allowedDataRoot =
        settings.optional(RunnerEnvironment.ALLOWED_DATA_ROOT).map(Path::of).orElse(null);
    Path allowedSettingsRoot = Path.of(settings.required(RunnerEnvironment.ALLOWED_SETTINGS_ROOT));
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
                settings.required(RunnerEnvironment.ERROR_OUTPUT),
                Double.parseDouble(settings.required(RunnerEnvironment.MAX_ERROR_RATIO)),
                Boolean.parseBoolean(settings.required(RunnerEnvironment.INCLUDE_OFFENDING_VALUE))),
            parallelism,
            yaml,
            Backend.valueOf(settings.required(RunnerEnvironment.REQUESTED_BACKEND)));

    DeclarativeSteps steps = DeclarativeSteps.fromEnvironment();
    FdpExecutionPlan plan =
        new FdpPlanner(FdpPlanner.standardCatalogue(), pinnedResolver, steps).plan(spec);
    if (!expectedDigest.equals(plan.specDigest())) {
      throw new IllegalStateException(
          "Refusing to run drifted plan: expected digest "
              + expectedDigest
              + " but computed "
              + plan.specDigest());
    }
    plan =
        plan.onRecordedBackend(
            RunnerBackend.fromId(settings.required(RunnerEnvironment.LOWERING_BACKEND)));
    if (plan.backend() != RunnerBackend.BEAM_SPARK) {
      throw new IllegalStateException(
          "This is the Spark runner, but run "
              + runId
              + " is resolved to "
              + plan.loweringBackend()
              + " ("
              + plan.backendReason()
              + ")");
    }

    // Fail closed before provisioning external resources if mode/CEP/runner checks reject the plan.
    FdpSparkRuntime.optionsFor(plan, sparkMaster);

    SecretResolver secrets = settings.secrets();
    FdpOpenSearchBindings.provisionAll(
        plan.beamPlan().nodes(), secrets, pinnedResolver, allowedSettingsRoot);

    Map<String, NodeBinding> bindings =
        assembleBindings(pinnedResolver, secrets, allowedDataRoot, allowedSettingsRoot);
    bindings.putAll(steps.bindings(tenantId));
    LOG.info(
        "Executing FDP Spark run={} digest={} mode={} parallelism={} master={} bindings={}",
        runId,
        plan.specDigest(),
        mode,
        parallelism,
        sparkMaster,
        bindings.keySet().size());
    JavaSparkContext context = null;
    if (SparkOnKubernetes.isKubernetes(sparkMaster)) {
      String confPath = System.getenv(SparkOnKubernetes.CONF_PATH_VARIABLE);
      context =
          new JavaSparkContext(
              SparkOnKubernetes.conf(
                      sparkMaster,
                      confPath == null || confPath.isBlank() ? null : Path.of(confPath),
                      System.getenv(SparkOnKubernetes.POD_NAME_VARIABLE),
                      System.getenv(SparkOnKubernetes.POD_IP_VARIABLE))
                  .setAppName(FdpSparkRuntime.applicationName(plan)));
    }
    try {
      PipelineResult result =
          context == null
              ? FdpSparkRuntime.run(plan, bindings, sparkMaster)
              : FdpSparkRuntime.run(plan, bindings, sparkMaster, context);
      PipelineResult.State state = result.waitUntilFinish();
      String outcome = RunOutcome.write(RunOutcome.of(result, plan.loweringBackend()));
      // One line with the whole outcome: the dispatcher reads it when the termination message
      // cannot hold it.
      LOG.info(
          "FDP run {} {}",
          runId,
          com.forwardmeasure.dataprocessing.api.RunOutcomeLog.line(outcome));
      if (state != PipelineResult.State.DONE) {
        throw new IllegalStateException("FDP Spark run " + runId + " ended with state: " + state);
      }
    } finally {
      if (context != null) {
        // Beam does not stop a context it was given; stopping it removes the executor pods
        context.stop();
      }
    }
  }

  /** Registers every standard pure-Java connector binding plus opt-in Kafka when on classpath. */
  public static Map<String, NodeBinding> assembleBindings(
      SchemaResolver pinnedResolver,
      SecretResolver secrets,
      Path allowedDataRoot,
      Path allowedSettingsRoot) {
    Map<String, NodeBinding> bindings = new LinkedHashMap<>(FdpCoreBindings.all(pinnedResolver));
    if (allowedDataRoot != null) bindings.putAll(FdpFileBindings.all(allowedDataRoot));
    bindings.putAll(FdpPulsarBindings.all());
    bindings.putAll(FdpJdbcBindings.all(secrets));
    bindings.putAll(FdpOpenSearchBindings.all(secrets, pinnedResolver, allowedSettingsRoot));
    bindings.putAll(FdpCamelBindings.all(secrets, allowedDataRoot));
    bindings.putAll(WriteWithConstraintsBinding.all(secrets));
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
}
