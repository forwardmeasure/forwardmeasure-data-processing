package com.forwardmeasure.dataprocessing.planner;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.dataprocessing.api.Backend;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.StepSettings;
import com.forwardmeasure.dataprocessing.api.StepTypes;
import java.util.List;
import java.util.Objects;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Diagnostic;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BeamRunner;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ExecutionPlan;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.RunnerCapabilities;

/**
 * How the planner chooses the runner (design section 6, failure F10), reading only the planned YAML
 * tree:
 *
 * <ul>
 *   <li>A continuous run, or one with complex event processing ({@code DetectPattern}), runs on
 *       Flink; asking for Spark for it is refused.
 *   <li>A bounded run asking for {@link Backend#FLINK} or {@link Backend#SPARK} gets it; Spark is
 *       refused when the plan has an unbounded output, which Beam's Spark runner does not run.
 *   <li>A bounded run asking for {@link Backend#AUTO} runs on Spark when the sizes its {@code
 *       ReadWithLayout} steps declare ({@code config.input.size_bytes}) add up to at least the
 *       threshold, and on Flink otherwise: below the threshold, with no {@code ReadWithLayout}
 *       step, with a step that declares no size (the input's size is then unknown), or with an
 *       output Spark cannot run.
 * </ul>
 */
final class BackendRule {

  /** The step whose declared input sizes choose the runner. */
  static final String READ_WITH_LAYOUT = StepTypes.READ_WITH_LAYOUT;

  private BackendRule() {}

  /** The chosen runner and why. */
  record Choice(RunnerBackend backend, String reason) {}

  static Choice resolve(
      Backend requested,
      ExecutionMode mode,
      boolean containsCep,
      ExecutionPlan plan,
      String pipeline,
      long sparkThresholdBytes) {
    Backend asked = requested == null ? Backend.AUTO : requested;
    for (PlannedNode node : plan.nodes()) {
      // a malformed size is refused whichever runner is asked for, as the step refuses it
      if (READ_WITH_LAYOUT.equals(node.type())) declaredInputSize(node.nodeId(), node.config());
    }
    if (mode == ExecutionMode.CONTINUOUS || containsCep) {
      String why =
          mode == ExecutionMode.CONTINUOUS
              ? "a continuous run runs on Flink"
              : "complex event processing (DetectPattern) runs on Flink";
      if (asked == Backend.SPARK) {
        throw new IllegalArgumentException(
            "Pipeline '"
                + pipeline
                + "' asks for backend SPARK, but "
                + why
                + ": Spark is refused for continuous runs and complex event processing (design"
                + " F10)");
      }
      RunnerBackend backend = containsCep ? RunnerBackend.FLINK_CEP : RunnerBackend.BEAM_FLINK;
      return new Choice(backend, asked == Backend.FLINK ? "FLINK asked for; " + why : why);
    }
    List<Diagnostic> sparkProblems = RunnerCapabilities.validate(BeamRunner.SPARK, plan);
    switch (asked) {
      case FLINK:
        return new Choice(RunnerBackend.BEAM_FLINK, "FLINK asked for");
      case SPARK:
        if (!sparkProblems.isEmpty()) {
          throw new IllegalArgumentException(
              "Pipeline '"
                  + pipeline
                  + "' asks for backend SPARK, which cannot run it: "
                  + messages(sparkProblems));
        }
        return new Choice(RunnerBackend.BEAM_SPARK, "SPARK asked for");
      case AUTO:
      default:
        return auto(plan, sparkProblems, sparkThresholdBytes);
    }
  }

  private static Choice auto(
      ExecutionPlan plan, List<Diagnostic> sparkProblems, long sparkThresholdBytes) {
    long total = 0;
    int reads = 0;
    for (PlannedNode node : plan.nodes()) {
      if (!READ_WITH_LAYOUT.equals(node.type())) continue;
      reads++;
      Long size = declaredInputSize(node.nodeId(), node.config());
      if (size == null) {
        return new Choice(
            RunnerBackend.BEAM_FLINK,
            "AUTO: ReadWithLayout step '"
                + node.nodeId()
                + "' declares no config.input.size_bytes, so the input size is unknown; Flink");
      }
      total = saturatedAdd(total, size);
    }
    if (reads == 0) {
      return new Choice(
          RunnerBackend.BEAM_FLINK,
          "AUTO: no ReadWithLayout step declares an input size, so the input size is unknown;"
              + " Flink");
    }
    if (total < sparkThresholdBytes) {
      return new Choice(
          RunnerBackend.BEAM_FLINK,
          "AUTO: declared input "
              + total
              + " bytes is below the Spark threshold of "
              + sparkThresholdBytes
              + " bytes; Flink");
    }
    if (!sparkProblems.isEmpty()) {
      return new Choice(
          RunnerBackend.BEAM_FLINK,
          "AUTO: declared input "
              + total
              + " bytes reaches the Spark threshold of "
              + sparkThresholdBytes
              + " bytes, but Spark cannot run this plan ("
              + messages(sparkProblems)
              + "); Flink");
    }
    return new Choice(
        RunnerBackend.BEAM_SPARK,
        "AUTO: declared input "
            + total
            + " bytes reaches the Spark threshold of "
            + sparkThresholdBytes
            + " bytes; Spark");
  }

  /**
   * The size a {@code ReadWithLayout} step declares for its input, or {@code null} when it declares
   * none. A size that is not a whole number of bytes, 0 or more, is refused, as the step itself
   * refuses it.
   */
  static Long declaredInputSize(String nodeId, JsonNode config) {
    if (config == null) return null;
    try {
      return StepSettings.read(
              config, com.forwardmeasure.dataprocessing.api.steps.ReadWithLayoutConfig.class)
          .input()
          .sizeBytes();
    } catch (IllegalArgumentException invalid) {
      throw new IllegalArgumentException(
          "ReadWithLayout step '" + nodeId + "': " + invalid.getMessage(), invalid);
    }
  }

  /**
   * Refuses running a plan on {@code backend} when that runner cannot run it: Spark for a
   * continuous run, complex event processing or an unbounded output; plain Beam on Flink for
   * complex event processing; Flink CEP for a plan without it.
   */
  static void requireRunnable(
      RunnerBackend backend,
      ExecutionMode mode,
      boolean containsCep,
      ExecutionPlan plan,
      String pipeline) {
    Objects.requireNonNull(backend, "backend");
    switch (backend) {
      case BEAM_SPARK -> {
        if (mode == ExecutionMode.CONTINUOUS || containsCep) {
          throw new IllegalArgumentException(
              "Pipeline '"
                  + pipeline
                  + "' cannot run on "
                  + backend.id()
                  + ": Spark is refused for continuous runs and complex event processing (design"
                  + " F10)");
        }
        List<Diagnostic> problems = RunnerCapabilities.validate(BeamRunner.SPARK, plan);
        if (!problems.isEmpty()) {
          throw new IllegalArgumentException(
              "Pipeline '"
                  + pipeline
                  + "' cannot run on "
                  + backend.id()
                  + ": "
                  + messages(problems));
        }
      }
      case BEAM_FLINK -> {
        if (containsCep) {
          throw new IllegalArgumentException(
              "Pipeline '"
                  + pipeline
                  + "' has complex event processing, which runs on "
                  + RunnerBackend.FLINK_CEP.id()
                  + ", not "
                  + backend.id());
        }
      }
      case FLINK_CEP -> {
        if (!containsCep) {
          throw new IllegalArgumentException(
              "Pipeline '"
                  + pipeline
                  + "' has no complex event processing, so it does not run on "
                  + backend.id());
        }
      }
    }
  }

  private static long saturatedAdd(long a, long b) {
    long sum = a + b;
    return ((a ^ sum) & (b ^ sum)) < 0 ? Long.MAX_VALUE : sum;
  }

  private static String messages(List<Diagnostic> diagnostics) {
    return String.join("; ", diagnostics.stream().map(d -> d.code() + ": " + d.message()).toList());
  }
}
