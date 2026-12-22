package com.forwardmeasure.dataprocessing.cep;

import com.forwardmeasure.dataprocessing.api.SpecDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/**
 * Validated, bounded specification for a Flink 2.2 CEP velocity/sequence rule (Phase 2).
 *
 * <p>Enforces mandatory {@code within} duration and {@code maxStatesPerKey} guardrail so unbounded
 * Kleene-star patterns can never exhaust RocksDB/heap state.
 */
public record CepRuleSpec(
    String ruleId,
    String ruleVersion,
    String sourceTable,
    String partitionKeyField,
    String orderByField,
    Duration within,
    int maxStatesPerKey,
    int minSmallEvents,
    int maxSmallEvents,
    double minAmount,
    double maxAmount,
    String crossBorderField) {

  public CepRuleSpec {
    if (ruleId == null || ruleId.isBlank() || !ruleId.matches("[A-Za-z0-9_.-]+")) {
      throw new IllegalArgumentException("Invalid ruleId: " + ruleId);
    }
    if (ruleVersion == null || ruleVersion.isBlank()) {
      throw new IllegalArgumentException("ruleVersion must be non-blank");
    }
    validateIdentifier(sourceTable, "sourceTable");
    validateIdentifier(partitionKeyField, "partitionKeyField");
    validateIdentifier(orderByField, "orderByField");
    validateIdentifier(crossBorderField, "crossBorderField");
    Objects.requireNonNull(within, "within");
    if (within.isZero() || within.isNegative()) {
      throw new IllegalArgumentException("within must be strictly positive");
    }
    if (maxStatesPerKey <= 0 || maxStatesPerKey > 100_000) {
      throw new IllegalArgumentException("maxStatesPerKey must be in [1, 100000]");
    }
    if (minSmallEvents < 1 || maxSmallEvents < minSmallEvents) {
      throw new IllegalArgumentException(
          "Finite quantifier required: 1 <= minSmallEvents <= maxSmallEvents");
    }
  }

  public static void validateIdentifier(String id, String name) {
    if (id == null || !id.matches("[A-Za-z_][A-Za-z0-9_]*")) {
      throw new IllegalArgumentException("Unsafe SQL identifier for " + name + ": " + id);
    }
  }

  /** Computes deterministic CloudEvent ID so downstream FOWF workflow triggers are idempotent. */
  public String cloudEventId(String partitionKey, Instant windowStart, Instant windowEnd) {
    return SpecDigest.sha256(
        ruleId + ":" + ruleVersion + ":" + partitionKey + ":" + windowStart + ":" + windowEnd);
  }
}
