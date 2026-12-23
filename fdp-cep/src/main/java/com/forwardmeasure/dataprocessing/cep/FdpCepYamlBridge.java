package com.forwardmeasure.dataprocessing.cep;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import java.time.Duration;
import java.util.Objects;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.flink.cep.pattern.Pattern;

/**
 * Bridges a validated {@code DetectPattern} YAML node from {@link FdpExecutionPlan} into a {@link
 * CepRuleSpec}, SQL {@code MATCH_RECOGNIZE} query, and native Flink 2.2 {@code flink-cep} {@link
 * Pattern} — closing the previously disconnected YAML-to-CEP gap.
 */
public final class FdpCepYamlBridge {

  private FdpCepYamlBridge() {}

  public static CepRuleSpec fromPlan(FdpExecutionPlan plan) {
    Objects.requireNonNull(plan, "plan");
    if (!plan.containsCep() || plan.cepNodeNames().isEmpty()) {
      throw new IllegalArgumentException("Plan contains no DetectPattern CEP node");
    }
    String nodeName = plan.cepNodeNames().get(0);
    PlannedNode node =
        plan.beamPlan().nodes().stream()
            .filter(n -> nodeName.equals(n.nodeId()))
            .findFirst()
            .orElseThrow(
                () -> new IllegalStateException("CEP node not found in plan: " + nodeName));
    return fromNode(node);
  }

  public static CepRuleSpec fromNode(PlannedNode node) {
    JsonNode cfg = node.config();
    Duration within = FdpPlanner.parseBoundedDuration(cfg.path("within").asText(""), node.nodeId());
    int maxStates = cfg.path("max_states_per_key").asInt(1000);
    JsonNode steps = cfg.path("steps");
    if (!steps.isArray() || steps.isEmpty()) {
      throw new IllegalArgumentException("DetectPattern requires at least one step");
    }
    JsonNode first = steps.get(0);
    JsonNode quant = first.path("quantifier");
    int minSmall = quant.path("min").asInt(1);
    int maxSmall = quant.path("max").asInt(minSmall);
    double minAmount = first.path("min_amount").asDouble(cfg.path("min_amount").asDouble(0.0));
    double maxAmount =
        first.path("max_amount").asDouble(cfg.path("max_amount").asDouble(Double.MAX_VALUE));

    return new CepRuleSpec(
        cfg.path("rule_id").asText(node.nodeId()),
        cfg.path("rule_version").asText("1.0.0"),
        cfg.path("source_table").asText("events"),
        cfg.path("partition_key").asText("account_id"),
        cfg.path("order_by").asText("event_time"),
        within,
        maxStates,
        minSmall,
        maxSmall,
        minAmount,
        maxAmount,
        cfg.path("cross_border_field").asText("country"));
  }

  public static Pattern<FlinkCepNfaCompiler.TransactionEvent, ?> compileNfaFromPlan(
      FdpExecutionPlan plan) {
    return FlinkCepNfaCompiler.compilePattern(fromPlan(plan));
  }

  public static String compileSqlFromPlan(FdpExecutionPlan plan) {
    return MatchRecognizeSqlCompiler.compileStructuringQuery(fromPlan(plan));
  }

  /**
   * Maps a validated multi-step {@code DetectPattern} YAML node to a {@link
   * GenericSequenceRuleSpec}.
   */
  public static GenericSequenceRuleSpec genericFromPlan(FdpExecutionPlan plan) {
    Objects.requireNonNull(plan, "plan");
    if (!plan.containsCep() || plan.cepNodeNames().isEmpty()) {
      throw new IllegalArgumentException("Plan contains no DetectPattern CEP node");
    }
    String nodeName = plan.cepNodeNames().get(0);
    PlannedNode node =
        plan.beamPlan().nodes().stream()
            .filter(n -> nodeName.equals(n.nodeId()))
            .findFirst()
            .orElseThrow(
                () -> new IllegalStateException("CEP node not found in plan: " + nodeName));
    JsonNode cfg = node.config();
    Duration within = FdpPlanner.parseBoundedDuration(cfg.path("within").asText(""), node.nodeId());
    int maxStates = cfg.path("max_states_per_key").asInt(1000);
    JsonNode stepsNode = cfg.path("steps");
    if (!stepsNode.isArray() || stepsNode.isEmpty()) {
      throw new IllegalArgumentException("DetectPattern requires at least one step");
    }
    java.util.List<GenericSequenceRuleSpec.StepSpec> steps = new java.util.ArrayList<>();
    for (JsonNode s : stepsNode) {
      JsonNode quant = s.path("quantifier");
      int min = quant.path("min").asInt(1);
      int max = quant.path("max").asInt(min);
      JsonNode where = s.path("where");
      String field = where.path("field").asText(null);
      String op = where.path("op").asText(null);
      String value = where.path("value").isMissingNode() ? null : where.path("value").asText();
      steps.add(
          new GenericSequenceRuleSpec.StepSpec(
              s.path("name").asText("step_" + steps.size()), min, max, field, op, value));
    }
    return new GenericSequenceRuleSpec(
        cfg.path("rule_id").asText(node.nodeId()),
        cfg.path("rule_version").asText("1.0.0"),
        cfg.path("partition_key").asText("account_id"),
        within,
        maxStates,
        steps);
  }
}
