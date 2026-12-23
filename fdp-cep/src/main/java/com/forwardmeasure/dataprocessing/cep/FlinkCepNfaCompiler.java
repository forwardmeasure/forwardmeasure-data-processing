package com.forwardmeasure.dataprocessing.cep;

import java.io.Serializable;
import java.time.Duration;
import java.util.Objects;
import org.apache.flink.cep.nfa.aftermatch.AfterMatchSkipStrategy;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.pattern.conditions.IterativeCondition;

/**
 * Power-mode Phase 2 CEP backend: compiles a validated {@link CepRuleSpec} into a native Flink
 * {@code flink-cep} {@link Pattern} NFA with bounded {@code within(...)}, finite quantifier, and
 * {@code skipPastLastEvent()} — ideal for broadcast-state dynamic rule updates or custom Java
 * predicates.
 *
 * <p>Note: Flink's {@link Pattern} API does not expose a native per-key NFA state count cap; {@link
 * CepRuleSpec#maxStatesPerKey()} is preserved on the spec for admission validation and operator
 * guardrails, and runtime bounding relies on {@code within(...)}, finite quantifiers, and Flink
 * state TTL / memory limits.
 */
public final class FlinkCepNfaCompiler {

  public record TransactionEvent(
      String accountId, double amount, String country, long eventTimeMs)
      implements Serializable {}

  private FlinkCepNfaCompiler() {}

  public static Pattern<TransactionEvent, ?> compilePattern(CepRuleSpec spec) {
    Objects.requireNonNull(spec, "spec");
    double min = spec.minAmount();
    double max = spec.maxAmount();

    return Pattern.<TransactionEvent>begin("small_tx", AfterMatchSkipStrategy.skipPastLastEvent())
        .where(
            new IterativeCondition<>() {
              @Override
              public boolean filter(TransactionEvent event, Context<TransactionEvent> ctx) {
                return event.amount() >= min && event.amount() < max;
              }
            })
        .times(spec.minSmallEvents(), spec.maxSmallEvents())
        .followedBy("cross_border")
        .where(
            new IterativeCondition<>() {
              @Override
              public boolean filter(TransactionEvent event, Context<TransactionEvent> ctx)
                  throws Exception {
                for (TransactionEvent prev : ctx.getEventsForPattern("small_tx")) {
                  return !Objects.equals(prev.country(), event.country());
                }
                return false;
              }
            })
        .within(Duration.ofMillis(spec.within().toMillis()));
  }
}
