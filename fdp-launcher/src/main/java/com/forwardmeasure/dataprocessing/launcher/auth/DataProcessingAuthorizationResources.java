package com.forwardmeasure.dataprocessing.launcher.auth;

import com.forwardmeasure.authzen.AuthorizationResource;
import java.util.Map;
import java.util.Objects;

/** AuthZEN resource factories for {@code forwardmeasure-data-processing}. */
public final class DataProcessingAuthorizationResources {
  private DataProcessingAuthorizationResources() {}

  public static AuthorizationResource pipelineRun(String correlationOrRunId) {
    Objects.requireNonNull(correlationOrRunId, "correlationOrRunId");
    return new AuthorizationResource(
        "dataprocessing-pipeline-run",
        "pipeline-runs",
        Map.of("run_key", correlationOrRunId));
  }

  public static AuthorizationResource pipeline(String pipelineName) {
    Objects.requireNonNull(pipelineName, "pipelineName");
    return new AuthorizationResource(
        "dataprocessing-pipeline", "pipelines", Map.of("name", pipelineName));
  }
}
