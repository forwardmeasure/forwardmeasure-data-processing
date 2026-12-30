package com.forwardmeasure.dataprocessing.planner;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.api.ResolvedSchema;
import com.forwardmeasure.dataprocessing.api.SchemaResolver;
import com.forwardmeasure.dataprocessing.api.SecretRef;
import com.forwardmeasure.dataprocessing.api.SpecDigest;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.apache.beam.sdk.extensions.yaml.frontend.model.Document;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Outcome;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.ParsedDocument;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.Source;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.YamlParser;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BeamRunner;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingCatalogue;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingDescriptor;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ExecutionPlan;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PipelinePlanner;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.RunnerCapabilities;

/**
 * Pure-Java planner built on {@code apache-beam-yaml-java}. Validates YAML 1.2 syntax, DAG
 * topology, schemas, secret-reference hygiene (forbids inline passwords/tokens), and CEP guardrails
 * (mandatory {@code within} and bounded {@code max_states_per_key}), and chooses the runner ({@link
 * BackendRule}): Flink or Spark, from the spec's {@code backend}, its execution mode, its complex
 * event processing and the input sizes its {@code ReadWithLayout} steps declare.
 */
public final class FdpPlanner {

  public static final String API_VERSION = "fdp.forwardmeasure.com/v1alpha1";

  private static final Set<String> SECRET_CONFIG_KEYS =
      Set.of(
          "password",
          "token",
          "secret",
          "api_key",
          "client_secret",
          "auth_secret",
          "schema_auth_secret",
          "access_key",
          "secret_key",
          "private_key",
          "connection_string");

  private static final Set<String> SCHEMA_URL_KEYS =
      Set.of("input_schema_url", "output_schema_url", "schema_url");

  /**
   * Total declared {@code ReadWithLayout} input at which {@code AUTO} chooses Spark for a bounded
   * run: 1 GiB. Deployments set {@code fdp.planner.spark-threshold-bytes}.
   */
  public static final long DEFAULT_SPARK_THRESHOLD_BYTES = 1L << 30;

  private final YamlParser parser;
  private final BindingCatalogue catalogue;
  private final SchemaResolver schemaResolver;
  private final StepCatalogue steps;
  private final long sparkThresholdBytes;

  public FdpPlanner() {
    this(standardCatalogue(), null);
  }

  public FdpPlanner(BindingCatalogue catalogue) {
    this(catalogue, null);
  }

  public FdpPlanner(SchemaResolver schemaResolver) {
    this(standardCatalogue(), schemaResolver);
  }

  public FdpPlanner(BindingCatalogue catalogue, SchemaResolver schemaResolver) {
    this(catalogue, schemaResolver, StepCatalogue.byName());
  }

  /** A planner that knows the declarative steps {@code steps} gives each pipeline's tenant. */
  public FdpPlanner(
      BindingCatalogue catalogue, SchemaResolver schemaResolver, StepCatalogue steps) {
    this(catalogue, schemaResolver, steps, DEFAULT_SPARK_THRESHOLD_BYTES);
  }

  /** A launcher's planner: the standard steps by name, and the deployment's Spark threshold. */
  public FdpPlanner(SchemaResolver schemaResolver, long sparkThresholdBytes) {
    this(standardCatalogue(), schemaResolver, StepCatalogue.byName(), sparkThresholdBytes);
  }

  /**
   * A planner that knows the declarative steps {@code steps} gives each pipeline's tenant and
   * chooses Spark for a bounded {@code AUTO} run once its declared input reaches {@code
   * sparkThresholdBytes}.
   */
  public FdpPlanner(
      BindingCatalogue catalogue,
      SchemaResolver schemaResolver,
      StepCatalogue steps,
      long sparkThresholdBytes) {
    if (sparkThresholdBytes < 1) {
      throw new IllegalArgumentException(
          "The Spark threshold (fdp.planner.spark-threshold-bytes) must be a positive number of"
              + " bytes; it is "
              + sparkThresholdBytes);
    }
    this.parser = new YamlParser();
    this.catalogue = catalogue;
    this.schemaResolver = schemaResolver;
    this.steps = java.util.Objects.requireNonNull(steps, "steps");
    this.sparkThresholdBytes = sparkThresholdBytes;
  }

  /** The declared input at which a bounded {@code AUTO} run goes to Spark. */
  public long sparkThresholdBytes() {
    return sparkThresholdBytes;
  }

  public static BindingCatalogue standardCatalogue() {
    BindingCatalogue cat = BindingCatalogue.standard();
    List<BindingDescriptor> fdpDescriptors =
        List.of(
            new BindingDescriptor(
                "ReadFromPulsar", "fdp.pulsar.read", "1.0.0", true, false, false, "sdk"),
            new BindingDescriptor(
                "WriteToPulsar", "fdp.pulsar.write", "1.0.0", false, true, false, "sdk"),
            new BindingDescriptor(
                "ReadFromKafka", "beam-yaml.kafka.read", "1.0.0", true, false, false, "sdk"),
            new BindingDescriptor(
                "WriteToKafka", "beam-yaml.kafka.write", "1.0.0", false, true, false, "sdk"),
            new BindingDescriptor(
                "ReadFromJdbc", "fdp.jdbc.read", "1.0.0", true, false, false, "sdk"),
            new BindingDescriptor(
                "WriteToJdbc", "fdp.jdbc.write", "1.0.0", false, true, false, "sdk"),
            new BindingDescriptor(
                "WriteToOpenSearch", "fdp.opensearch.write", "1.0.0", false, true, true, "sdk"),
            new BindingDescriptor(
                "ReadFromCamel", "fdp.camel.read", "1.0.0", true, false, false, "sdk"),
            new BindingDescriptor(
                "WriteToCamel", "fdp.camel.write", "1.0.0", false, true, true, "sdk"),
            new BindingDescriptor(
                "ReadFromText", "beam-yaml.files.read-text", "1.0.0", true, false, false, "sdk"),
            new BindingDescriptor(
                "WriteToText", "beam-yaml.files.write-text", "1.0.0", false, true, false, "sdk"),
            new BindingDescriptor(
                "ReadDelimitedFile", "fdp.files.csv.read", "1.0.0", true, false, false, "sdk"),
            new BindingDescriptor(
                "ValidateContract", "fdp.contract.validate", "1.0.0", false, false, true, "sdk"),
            new BindingDescriptor(
                "NormalizeFields", "fdp.fields.normalize", "1.0.0", false, false, false, "sdk"),
            new BindingDescriptor(
                "TransformPayload", "fdp.payload.transform", "1.0.0", false, false, true, "sdk"),
            new BindingDescriptor(
                "ValidateJsonSchema", "fdp.schema.validate", "1.0.0", false, false, true, "sdk"),
            new BindingDescriptor(
                "DetectPattern",
                "fdp.cep.detect-pattern",
                "1.0.0",
                false,
                false,
                false,
                "flink-cep"));
    for (BindingDescriptor d : fdpDescriptors) {
      cat = cat.with(d);
    }
    return cat;
  }

  public FdpExecutionPlan plan(PipelineSpec spec) {
    validateOuterSpec(spec);
    ParsedDocument parsed;
    ExecutionPlan plan;
    try {
      parsed = parser.parse(Source.text(spec.pipelineYaml(), spec.name() + ".yaml")).orThrow();
      Document doc = parsed.document();
      Outcome<ExecutionPlan> planOutcome =
          new PipelinePlanner(steps.register(catalogue, spec.tenantId())).plan(doc);
      plan = planOutcome.orThrow();
    } catch (Outcome.BeamYamlException ex) {
      throw new IllegalArgumentException("Invalid pipeline YAML: " + ex.getMessage(), ex);
    }

    List<String> cepNodes = new ArrayList<>();
    Map<String, ResolvedSchema> resolvedSchemas = new LinkedHashMap<>();
    for (PlannedNode node : plan.nodes()) {
      enforceNoInlineSecrets(node.nodeId(), node.config());
      resolveNodeSchemas(node.config(), resolvedSchemas);
      if ("DetectPattern".equals(node.type())) {
        validateCepGuardrails(node.nodeId(), node.config());
        cepNodes.add(node.nodeId());
      }
    }

    validateDeliveryCapabilityMatrix(spec, plan);

    String digest = SpecDigest.sha256(spec);
    if (!resolvedSchemas.isEmpty()) {
      TreeMap<String, String> sorted = new TreeMap<>();
      resolvedSchemas.forEach((url, schema) -> sorted.put(url, schema.sha256()));
      digest = ResolvedSchema.sha256Hex(digest + "|" + sorted);
    }

    BackendRule.Choice backend =
        BackendRule.resolve(
            spec.backend(),
            spec.executionMode(),
            !cepNodes.isEmpty(),
            plan,
            spec.name(),
            sparkThresholdBytes);

    return new FdpExecutionPlan(
        spec,
        digest,
        spec.executionMode(),
        plan,
        !cepNodes.isEmpty(),
        cepNodes,
        resolvedSchemas,
        backend.backend(),
        backend.reason());
  }

  /**
   * Validates that {@code plan} is compatible with the target Apache Beam runner using {@link
   * RunnerCapabilities#requireCompatible(BeamRunner, ExecutionPlan)}, failing fast before runtime
   * compilation or cluster submission.
   */
  public static void validateRunnerCompatibility(BeamRunner runner, FdpExecutionPlan plan) {
    try {
      RunnerCapabilities.requireCompatible(runner, plan.beamPlan()).orThrow();
    } catch (Outcome.BeamYamlException ex) {
      throw new IllegalArgumentException(
          "Pipeline '"
              + plan.spec().name()
              + "' is incompatible with runner "
              + runner.runnerSimpleName()
              + ": "
              + ex.getMessage(),
          ex);
    }
  }

  public static void validateOuterSpec(PipelineSpec spec) {
    if (spec == null) {
      throw new IllegalArgumentException("PipelineSpec must not be null");
    }
    if (!API_VERSION.equals(spec.apiVersion())) {
      throw new IllegalArgumentException(
          "Unsupported api_version '" + spec.apiVersion() + "'; expected '" + API_VERSION + "'");
    }
    if (spec.name() == null || spec.name().isBlank() || spec.name().length() > 256) {
      throw new IllegalArgumentException("Pipeline name must be non-blank and <= 256 characters");
    }
    if (spec.tenantId() == null || spec.tenantId().isBlank() || spec.tenantId().length() > 128) {
      throw new IllegalArgumentException("tenant_id must be non-blank and <= 128 characters");
    }
    if (spec.executionMode() == null) {
      throw new IllegalArgumentException("execution_mode is required");
    }
    if (spec.delivery() == null) {
      throw new IllegalArgumentException("delivery is required");
    }
    if (spec.parallelism() < 1) {
      throw new IllegalArgumentException("parallelism must be >= 1");
    }
    if (spec.errors() == null
        || spec.errors().output() == null
        || spec.errors().output().isBlank()) {
      throw new IllegalArgumentException("errors.output must be non-blank");
    }
    double ratio = spec.errors().maxErrorRatio();
    if (Double.isNaN(ratio) || ratio < 0.0 || ratio > 1.0) {
      throw new IllegalArgumentException("errors.max_error_ratio must be in [0.0, 1.0]");
    }
    if (spec.pipelineYaml() == null || spec.pipelineYaml().isBlank()) {
      throw new IllegalArgumentException("pipeline_yaml must be non-blank");
    }
  }

  private void resolveNodeSchemas(JsonNode config, Map<String, ResolvedSchema> resolved) {
    if (schemaResolver == null || config == null || !config.isObject()) {
      return;
    }
    String authSecret = config.path("schema_auth_secret").asText(null);
    for (String key : SCHEMA_URL_KEYS) {
      String url = config.path(key).asText("");
      if (!url.isBlank() && !resolved.containsKey(url)) {
        resolved.put(url, schemaResolver.resolve(url, authSecret));
      }
    }
  }

  private static final java.util.regex.Pattern INLINE_URI_SECRET =
      java.util.regex.Pattern.compile(
          "(?i)[?&](password|token|secret|api_key|accessKey|secretKey|client_secret)=([^&]+)");

  private static void enforceNoInlineSecrets(String nodeId, JsonNode config) {
    if (config == null) {
      return;
    }
    if (config.isArray()) {
      for (int i = 0; i < config.size(); i++) {
        enforceNoInlineSecrets(nodeId + "[" + i + "]", config.get(i));
      }
      return;
    }
    if (!config.isObject()) {
      return;
    }
    for (Map.Entry<String, JsonNode> entry : config.properties()) {
      String key = entry.getKey().toLowerCase();
      JsonNode value = entry.getValue();
      if (SECRET_CONFIG_KEYS.contains(key)) {
        if (value.isTextual()) {
          String raw = value.asText();
          if (!raw.isBlank() && !SecretRef.isSecretRef(raw)) {
            throw new IllegalArgumentException(
                "Inline credential forbidden at node '"
                    + nodeId
                    + "' field '"
                    + entry.getKey()
                    + "'; use a secret:// reference");
          }
        } else if (!value.isNull() && !value.isMissingNode()) {
          throw new IllegalArgumentException(
              "Non-string literal credential forbidden at node '"
                  + nodeId
                  + "' field '"
                  + entry.getKey()
                  + "'; use a secret:// reference");
        }
      } else if (value.isTextual()) {
        java.util.regex.Matcher m = INLINE_URI_SECRET.matcher(value.asText());
        while (m.find()) {
          String paramVal = m.group(2);
          if (!SecretRef.isSecretRef(paramVal)) {
            throw new IllegalArgumentException(
                "Inline credential in URI query parameter '"
                    + m.group(1)
                    + "' forbidden at node '"
                    + nodeId
                    + "' field '"
                    + entry.getKey()
                    + "'; use a secret:// reference");
          }
        }
      } else if (value.isObject() || value.isArray()) {
        enforceNoInlineSecrets(nodeId + "." + entry.getKey(), value);
      }
    }
  }

  /**
   * Explicit delivery capability matrix (Codex #7): refuses {@code EXACTLY_ONCE} when a pipeline
   * writes to non-transactional sinks lacking checkpoint-coupled commit or idempotent key upsert.
   */
  public static void validateDeliveryCapabilityMatrix(PipelineSpec spec, ExecutionPlan plan) {
    if (spec.delivery() != com.forwardmeasure.dataprocessing.api.DeliverySemantics.EXACTLY_ONCE) {
      return;
    }
    Set<String> nonTransactionalSinks =
        Set.of("WriteToPulsar", "WriteToKafka", "WriteToJdbc", "WriteToCamel");
    for (PlannedNode node : plan.nodes()) {
      if (nonTransactionalSinks.contains(node.type())) {
        throw new IllegalArgumentException(
            "EXACTLY_ONCE is not supported for sink '"
                + node.type()
                + "' at node '"
                + node.nodeId()
                + "' (non-transactional sink); request AT_LEAST_ONCE or use WriteToOpenSearch with"
                + " id_field");
      }
    }
  }

  /**
   * Parses {@code 15m}, {@code 30s}, {@code 2h}, {@code 1d}, or ISO-8601 {@code PT15M}; rejects
   * non-durations like {@code forever}.
   */
  public static java.time.Duration parseBoundedDuration(String raw, String nodeId) {
    if (raw == null || raw.isBlank()) {
      throw new IllegalArgumentException(
          "DetectPattern '" + nodeId + "' requires a bounded 'within' duration (e.g. '15m')");
    }
    String trimmed = raw.trim();
    try {
      java.time.Duration d;
      if (trimmed.startsWith("PT") || trimmed.startsWith("P")) {
        d = java.time.Duration.parse(trimmed);
      } else if (trimmed.matches("[0-9]+[smhd]")) {
        long val = Long.parseLong(trimmed.substring(0, trimmed.length() - 1));
        d =
            switch (trimmed.charAt(trimmed.length() - 1)) {
              case 's' -> java.time.Duration.ofSeconds(val);
              case 'm' -> java.time.Duration.ofMinutes(val);
              case 'h' -> java.time.Duration.ofHours(val);
              case 'd' -> java.time.Duration.ofDays(val);
              default -> throw new IllegalArgumentException("Invalid duration unit: " + raw);
            };
      } else {
        throw new IllegalArgumentException(
            "Invalid 'within' duration '" + raw + "' at DetectPattern '" + nodeId + "'");
      }
      if (d.isZero() || d.isNegative()) {
        throw new IllegalArgumentException(
            "DetectPattern '" + nodeId + "' 'within' must be strictly positive, got: " + raw);
      }
      return d;
    } catch (java.time.format.DateTimeParseException ex) {
      throw new IllegalArgumentException(
          "Invalid 'within' duration '" + raw + "' at DetectPattern '" + nodeId + "'", ex);
    }
  }

  private static void validateCepGuardrails(String nodeId, JsonNode config) {
    if (config == null || !config.isObject()) {
      throw new IllegalArgumentException("DetectPattern '" + nodeId + "' requires a config object");
    }
    parseBoundedDuration(config.path("within").asText(""), nodeId);
    int maxStates = config.path("max_states_per_key").asInt(0);
    if (maxStates <= 0 || maxStates > 100_000) {
      throw new IllegalArgumentException(
          "DetectPattern '"
              + nodeId
              + "' requires 'max_states_per_key' in [1, 100000], got: "
              + maxStates);
    }
    JsonNode steps = config.path("steps");
    if (!steps.isArray() || steps.isEmpty()) {
      throw new IllegalArgumentException(
          "DetectPattern '" + nodeId + "' requires at least one step");
    }
    for (JsonNode step : steps) {
      JsonNode quant = step.path("quantifier");
      if (quant.isObject()) {
        boolean unbounded = quant.path("unbounded").asBoolean(false);
        if (unbounded || (!quant.has("max") && quant.path("min").asInt(1) >= 0)) {
          String stepName = step.path("name").asText("<unnamed>");
          throw new IllegalArgumentException(
              "DetectPattern '"
                  + nodeId
                  + "' step '"
                  + stepName
                  + "' must declare a finite quantifier 'max' (unbounded Kleene star rejected)");
        }
      }
    }
  }
}
