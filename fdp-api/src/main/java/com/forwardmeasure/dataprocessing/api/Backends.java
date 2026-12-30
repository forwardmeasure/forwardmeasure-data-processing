package com.forwardmeasure.dataprocessing.api;

/**
 * The value {@link PipelineSpec#backend()} keeps: the runner asked for, {@link Backend#AUTO} when
 * the request names none (the schema's default).
 */
public final class Backends {

  private Backends() {}

  /** {@code requested}, or {@link Backend#AUTO} when it is absent. */
  public static Backend orAuto(Backend requested) {
    return requested == null ? Backend.AUTO : requested;
  }
}
