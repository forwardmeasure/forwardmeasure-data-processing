package com.forwardmeasure.dataprocessing.planner;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.api.SecretRef;
import com.forwardmeasure.dataprocessing.api.SpecDigest;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.beam.sdk.extensions.yaml.frontend.model.Document;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Outcome;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.ParsedDocument;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.Source;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.YamlParser;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingCatalogue;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingDescriptor;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ExecutionPlan;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PipelinePlanner;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;

/**
 * Pure-Java planner built on {@code apache-beam-yaml-java}. Validates YAML 1.2 syntax, DAG
 * topology, schemas, secret-reference hygiene (forbids inline passwords/tokens), and CEP
 * guardrails (mandatory {@code within} and bounded {@code max_states_per_key}).
 */
public final class FdpPlanner {

  public static final String API_VERSION = "fdp.forwardmeasure.com/v1alpha1";

  private static final Set<String> SECRET_CONFIG_KEYS =
      Set.of("password", "token", "secret", "api_key", "client_secret");

  private final YamlParser parser;
  private final BindingCatalogue catalogue;

  public FdpPlanner() {
    this(standardCatalogue());
  }

  public FdpPlanner(BindingCatalogue catalogue) {
    this.parser = new YamlParser();
    this.catalogue = catalogue;
  }

  public static BindingCatalogue standardCatalogue() {
    BindingCatalogue cat = BindingCatalogue.standard();
    List<BindingDescriptor> fdpDescriptors =
        List.of(
            new BindingDescriptor("ReadFromPulsar", "fdp.pulsar.read", "1.0.0", true, false, true, "sdk"),
            new BindingDescriptor("WriteToPulsar", "fdp.pulsar.write", "1.0.0", false, true, true, "sdk"),
            new BindingDescriptor("ReadFromKafka", "beam-yaml.kafka.read", "1.0.0", true, false, true, "sdk"),
            new BindingDescriptor("WriteToKafka", "beam-yaml.kafka.write", "1.0.0", false, true, true, "sdk"),
            new BindingDescriptor("ReadFromJdbc", "fdp.jdbc.read", "1.0.0", true, false, true, "sdk"),
            new BindingDescriptor("WriteToJdbc", "fdp.jdbc.write", "1.0.0", false, true, true, "sdk"),
            new BindingDescriptor("WriteToOpenSearch", "fdp.opensearch.write", "1.0.0", false, true, true, "sdk"),
            new BindingDescriptor("ReadFromCamel", "fdp.camel.read", "1.0.0", true, false, true, "sdk"),
            new BindingDescriptor("WriteToCamel", "fdp.camel.write", "1.0.0", false, true, true, "sdk"),
            new BindingDescriptor("ReadFromText", "beam-yaml.files.read-text", "1.0.0", true, false, true, "sdk"),
            new BindingDescriptor("WriteToText", "beam-yaml.files.write-text", "1.0.0", false, true, true, "sdk"),
            new BindingDescriptor("ReadDelimitedFile", "fdp.files.csv.read", "1.0.0", true, false, true, "sdk"),
            new BindingDescriptor("ValidateContract", "fdp.contract.validate", "1.0.0", false, false, true, "sdk"),
            new BindingDescriptor("NormalizeFields", "fdp.fields.normalize", "1.0.0", false, false, true, "sdk"),
            new BindingDescriptor("DetectPattern", "fdp.cep.detect-pattern", "1.0.0", false, false, true, "flink-cep"));
    for (BindingDescriptor d : fdpDescriptors) {
      cat = cat.with(d);
    }
    return cat;
  }

  public FdpExecutionPlan plan(PipelineSpec spec) {
    ParsedDocument parsed =
        parser.parse(Source.text(spec.pipelineYaml(), spec.name() + ".yaml")).orThrow();
    Document doc = parsed.document();
    Outcome<ExecutionPlan> planOutcome = new PipelinePlanner(catalogue).plan(doc);
    ExecutionPlan plan = planOutcome.orThrow();

    List<String> cepNodes = new ArrayList<>();
    for (PlannedNode node : plan.nodes()) {
      enforceNoInlineSecrets(node.nodeId(), node.config());
      if ("DetectPattern".equals(node.type())) {
        validateCepGuardrails(node.nodeId(), node.config());
        cepNodes.add(node.nodeId());
      }
    }

    return new FdpExecutionPlan(
        spec,
        SpecDigest.sha256(spec),
        spec.executionMode(),
        plan,
        !cepNodes.isEmpty(),
        cepNodes);
  }

  private static void enforceNoInlineSecrets(String nodeId, JsonNode config) {
    if (config == null || !config.isObject()) {
      return;
    }
    for (Map.Entry<String, JsonNode> entry : config.properties()) {
      String key = entry.getKey().toLowerCase();
      JsonNode value = entry.getValue();
      if (SECRET_CONFIG_KEYS.contains(key) && value.isTextual()) {
        String raw = value.asText();
        if (!raw.isBlank() && !SecretRef.isSecretRef(raw)) {
          throw new IllegalArgumentException(
              "Inline credential forbidden at node '"
                  + nodeId
                  + "' field '"
                  + entry.getKey()
                  + "'; use a secret:// reference");
        }
      } else if (value.isObject()) {
        enforceNoInlineSecrets(nodeId + "." + entry.getKey(), value);
      }
    }
  }

  private static void validateCepGuardrails(String nodeId, JsonNode config) {
    if (config == null || !config.isObject()) {
      throw new IllegalArgumentException("DetectPattern '" + nodeId + "' requires a config object");
    }
    String within = config.path("within").asText("");
    if (within.isBlank()) {
      throw new IllegalArgumentException(
          "DetectPattern '" + nodeId + "' requires a bounded 'within' duration (e.g. '15m')");
    }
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
