package com.forwardmeasure.dataprocessing.cep;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.forwardmeasure.dataprocessing.api.SpecDigest;
import java.io.Serializable;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.flink.cep.nfa.aftermatch.AfterMatchSkipStrategy;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.pattern.conditions.SimpleCondition;

/**
 * Generalized, bounded multi-step CEP sequence rule supporting arbitrary ordered YAML {@code
 * DetectPattern.steps[]} with finite {@code {min, max}} quantifiers, simple field predicates
 * ({@code eq}, {@code gt}, {@code gte}, {@code lt}, {@code lte}), and deterministic CloudEvent 1.0
 * JSON emission for idempotent downstream workflow triggers.
 */
public record GenericSequenceRuleSpec(
    String ruleId,
    String ruleVersion,
    String partitionKeyField,
    Duration within,
    int maxStatesPerKey,
    List<StepSpec> steps)
    implements Serializable {

  public record StepSpec(
      String name,
      int min,
      int max,
      String field,
      String op,
      String value)
      implements Serializable {
    public StepSpec {
      if (name == null || name.isBlank()) {
        throw new IllegalArgumentException("CEP step name must be non-blank");
      }
      if (min < 1 || max < min) {
        throw new IllegalArgumentException(
            "CEP step '" + name + "' requires finite quantifier 1 <= min <= max");
      }
      if (field != null && !field.isBlank()) {
        if (op == null || !List.of("eq", "ne", "gt", "gte", "lt", "lte").contains(op)) {
          throw new IllegalArgumentException(
              "Unsupported CEP predicate op '" + op + "' on step '" + name + "'");
        }
      }
    }

    public boolean matches(Map<String, Object> event) {
      if (field == null || field.isBlank()) {
        return true;
      }
      Object actual = event.get(field);
      if (actual == null) {
        return false;
      }
      return switch (op) {
        case "eq" -> Objects.equals(String.valueOf(actual), value);
        case "ne" -> !Objects.equals(String.valueOf(actual), value);
        case "gt" -> compareNum(actual, value) > 0;
        case "gte" -> compareNum(actual, value) >= 0;
        case "lt" -> compareNum(actual, value) < 0;
        case "lte" -> compareNum(actual, value) <= 0;
        default -> false;
      };
    }

    private static int compareNum(Object actual, String expected) {
      double a =
          actual instanceof Number n ? n.doubleValue() : Double.parseDouble(actual.toString());
      double b = Double.parseDouble(expected);
      return Double.compare(a, b);
    }
  }

  public GenericSequenceRuleSpec {
    if (ruleId == null || ruleId.isBlank()) {
      throw new IllegalArgumentException("ruleId must be non-blank");
    }
    if (ruleVersion == null || ruleVersion.isBlank()) {
      throw new IllegalArgumentException("ruleVersion must be non-blank");
    }
    Objects.requireNonNull(within, "within");
    if (within.isZero() || within.isNegative()) {
      throw new IllegalArgumentException("within must be strictly positive");
    }
    if (maxStatesPerKey <= 0 || maxStatesPerKey > 100_000) {
      throw new IllegalArgumentException("maxStatesPerKey must be in [1, 100000]");
    }
    if (steps == null || steps.isEmpty()) {
      throw new IllegalArgumentException("steps must be non-empty");
    }
    steps = List.copyOf(steps);
  }

  /** Compiles this generic multi-step sequence into a native Flink {@link Pattern}. */
  public Pattern<Map<String, Object>, ?> compilePattern() {
    StepSpec first = steps.get(0);
    Pattern<Map<String, Object>, ?> pattern =
        Pattern.<Map<String, Object>>begin(
                first.name(), AfterMatchSkipStrategy.skipPastLastEvent())
            .where(new StepCondition(first));
    if (first.min() > 1 || first.max() > 1) {
      pattern = pattern.times(first.min(), first.max());
    }
    for (int i = 1; i < steps.size(); i++) {
      StepSpec step = steps.get(i);
      pattern = pattern.followedBy(step.name()).where(new StepCondition(step));
      if (step.min() > 1 || step.max() > 1) {
        pattern = pattern.times(step.min(), step.max());
      }
    }
    return pattern.within(Duration.ofMillis(within.toMillis()));
  }

  /** Builds a deterministic CloudEvent 1.0 JSON alert so downstream triggers deduplicate safely. */
  public String toCloudEventJson(
      String partitionKey,
      Instant windowStart,
      Instant windowEnd,
      Map<String, List<Map<String, Object>>> match) {
    String id =
        SpecDigest.sha256(
            ruleId + ":" + ruleVersion + ":" + partitionKey + ":" + windowStart + ":" + windowEnd);
    Map<String, Object> ce = new LinkedHashMap<>();
    ce.put("specversion", "1.0");
    ce.put("id", id);
    ce.put("type", "com.forwardmeasure.cep.match");
    ce.put("source", "urn:forwardmeasure:fdp:cep:" + ruleId);
    ce.put("subject", partitionKey);
    ce.put("time", windowEnd.toString());
    ce.put(
        "data",
        Map.of(
            "rule_id", ruleId,
            "rule_version", ruleVersion,
            "window_start", windowStart.toString(),
            "window_end", windowEnd.toString(),
            "match", match));
    try {
      return new ObjectMapper().writeValueAsString(ce);
    } catch (Exception ex) {
      throw new IllegalStateException("Failed to serialize CEP CloudEvent", ex);
    }
  }

  private static final class StepCondition extends SimpleCondition<Map<String, Object>> {
    private static final long serialVersionUID = 1L;
    private final StepSpec step;

    StepCondition(StepSpec step) {
      this.step = step;
    }

    @Override
    public boolean filter(Map<String, Object> value) {
      return step.matches(value);
    }
  }
}
