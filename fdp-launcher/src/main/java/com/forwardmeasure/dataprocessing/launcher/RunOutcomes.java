package com.forwardmeasure.dataprocessing.launcher;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.dataprocessing.api.RunOutcome;
import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Reads the outcome a runner writes to its Kubernetes termination message (fdp-compiler's {@code
 * RunOutcome}), which is the API's {@link RunOutcome}, in one of two forms:
 *
 * <ul>
 *   <li>the whole outcome, with its counters;
 *   <li>{@code outcome_in_log}: the outcome was larger than a termination message holds; {@code
 *       outcome_bytes} gives its size, and it is complete in the runner's log.
 * </ul>
 *
 * Anything else is refused with what is wrong, so a run never reports counts it did not get.
 */
public final class RunOutcomes {

  private static final String COUNTERS = ContractJson.name(RunOutcome::counters);
  private static final String OUTCOME_BYTES = ContractJson.name(RunOutcome::outcomeBytes);
  private static final String RUNNER_STATE = ContractJson.name(RunOutcome::runnerState);
  private static final String BACKEND = ContractJson.name(RunOutcome::backend);

  private RunOutcomes() {}

  /** The API outcome of a termination message; {@link IllegalArgumentException} saying why not. */
  public static RunOutcome fromTerminationMessage(String message) {
    if (message == null || message.isBlank()) {
      throw new IllegalArgumentException("the termination message is empty");
    }
    JsonNode root;
    try {
      root = JsonTrees.read(message.getBytes(StandardCharsets.UTF_8));
    } catch (IllegalArgumentException ex) {
      throw new IllegalArgumentException(
          "the termination message is not JSON (" + ex.getMessage() + ")", ex);
    }
    if (root == null || !root.isObject()) {
      throw new IllegalArgumentException("the termination message is not a JSON object");
    }
    // Counts are whole numbers as written: a fraction is refused, never rounded into a count.
    JsonNode counters = root.get(COUNTERS);
    if (counters != null && counters.isObject()) {
      for (Map.Entry<String, JsonNode> namespace : counters.properties()) {
        for (Map.Entry<String, JsonNode> count : namespace.getValue().properties()) {
          if (!count.getValue().isIntegralNumber() || !count.getValue().canConvertToLong()) {
            throw new IllegalArgumentException(
                COUNTERS
                    + "."
                    + namespace.getKey()
                    + "."
                    + count.getKey()
                    + " is not a whole number");
          }
        }
      }
    }
    RunOutcome outcome;
    try {
      outcome = ContractJson.read(root, RunOutcome.class);
    } catch (IllegalArgumentException ex) {
      throw new IllegalArgumentException(
          "the termination message is not a run outcome: " + ex.getMessage(), ex);
    }
    if (outcome.runnerState().isBlank()) {
      throw new IllegalArgumentException("the outcome has no " + RUNNER_STATE);
    }
    if (outcome.backend().isBlank()) {
      throw new IllegalArgumentException("the outcome has no " + BACKEND);
    }
    if (outcome.outcomeInLog()) {
      if (outcome.outcomeBytes() == null || outcome.outcomeBytes() < 1) {
        throw new IllegalArgumentException(
            "an outcome kept in the log must give " + OUTCOME_BYTES + ", a positive whole number");
      }
      if (!outcome.counters().isEmpty()) {
        throw new IllegalArgumentException(
            "an outcome kept in the log gives its counters there, not in the message");
      }
      return outcome;
    }
    if (counters == null || !counters.isObject()) {
      throw new IllegalArgumentException("the outcome has no " + COUNTERS + " object");
    }
    if (outcome.outcomeBytes() != null) {
      throw new IllegalArgumentException("only an outcome kept in the log gives " + OUTCOME_BYTES);
    }
    return outcome;
  }
}
