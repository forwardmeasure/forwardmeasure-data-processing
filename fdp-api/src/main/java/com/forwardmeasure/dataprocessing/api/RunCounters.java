package com.forwardmeasure.dataprocessing.api;

/**
 * The names a run's counters are kept under in {@link RunOutcome#counters()}, made from fdp-api's
 * vocabulary ({@link RunCounterNamespace}, {@link RunCounter}, {@link RunCounterReason}): a step or
 * sink counts only under these, so a reader of the outcome finds each by the same names.
 */
public final class RunCounters {
  private RunCounters() {}

  /** What separates a step's namespace from one of its mapping blocks'. */
  public static final String BLOCK_SEPARATOR = ".";

  /** The namespace of step {@code step}'s counters. */
  public static String step(String step) {
    return RunCounterNamespace.STEP.getValue() + step;
  }

  /** The namespace of the counters of mapping block {@code block} of step {@code step}. */
  public static String block(String step, String block) {
    return step(step) + BLOCK_SEPARATOR + block;
  }

  /** The namespace of sink {@code sink}'s counters. */
  public static String sink(String sink) {
    return RunCounterNamespace.SINK.getValue() + sink;
  }

  /** The counter of one {@code reason} of {@code kind}: refused, skipped, issues or rejected. */
  public static String reason(RunCounterReason kind, String reason) {
    return kind.getValue() + reason;
  }
}
