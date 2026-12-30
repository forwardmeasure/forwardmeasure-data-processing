package com.forwardmeasure.dataprocessing.planner;

import java.util.Arrays;
import java.util.Objects;

/**
 * The runner a planned pipeline runs on (design section 6), as the run records it: {@link #id()} is
 * what {@code RunStatus.backend}, the {@code pipeline_run.backend} column, the {@code DataPipeline}
 * resource and the runner's outcome name.
 */
public enum RunnerBackend {
  /** Beam on Flink 2.2: continuous runs, and bounded runs below the Spark threshold. */
  BEAM_FLINK("beam-flink-2.2", Family.FLINK),
  /** Flink 2.2 complex event processing ({@code DetectPattern}). */
  FLINK_CEP("flink-2.2-cep", Family.FLINK),
  /** Beam on Spark 4.2: large bounded runs. */
  BEAM_SPARK("beam-spark-4.2", Family.SPARK);

  /** The runner image a backend's pods run. */
  public enum Family {
    FLINK,
    SPARK
  }

  private final String id;
  private final Family family;

  RunnerBackend(String id, Family family) {
    this.id = id;
    this.family = family;
  }

  /** The recorded name, e.g. {@code beam-spark-4.2}. */
  public String id() {
    return id;
  }

  public Family family() {
    return family;
  }

  /** The backend a recorded name stands for. */
  public static RunnerBackend fromId(String id) {
    Objects.requireNonNull(id, "id");
    return Arrays.stream(values())
        .filter(b -> b.id.equals(id))
        .findFirst()
        .orElseThrow(
            () ->
                new IllegalArgumentException(
                    "Unknown runner backend '"
                        + id
                        + "'; expected one of "
                        + Arrays.stream(values()).map(RunnerBackend::id).toList()));
  }
}
