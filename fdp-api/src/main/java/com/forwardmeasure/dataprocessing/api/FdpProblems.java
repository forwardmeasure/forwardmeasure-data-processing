package com.forwardmeasure.dataprocessing.api;

import com.forwardmeasure.openworkflow.common.model.Problem;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

/** Builders for shared ForwardMeasure RFC 9457 {@link Problem} payloads. */
public final class FdpProblems {
  public static final String CORRELATION_ID_REUSED =
      "urn:forwardmeasure:data-processing:correlation-id-reused";
  public static final String INVALID_PIPELINE_SPEC =
      "urn:forwardmeasure:data-processing:invalid-pipeline-spec";
  public static final String RUN_NOT_FOUND =
      "urn:forwardmeasure:data-processing:run-not-found";

  private FdpProblems() {}

  public static Problem correlationIdReused(String correlationId, UUID traceCorrelation) {
    return new Problem()
        .type(CORRELATION_ID_REUSED)
        .title("Correlation ID already admitted with a different request digest")
        .status(409)
        .detail(
            "Correlation ID '"
                + correlationId
                + "' was already used for a different PipelineSpec.")
        .instance(
            "/pipeline-runs?correlation_id="
                + URLEncoder.encode(correlationId, StandardCharsets.UTF_8))
        .correlationId(traceCorrelation);
  }

  public static Problem invalidSpec(String detail, UUID traceCorrelation) {
    return new Problem()
        .type(INVALID_PIPELINE_SPEC)
        .title("Invalid pipeline specification")
        .status(400)
        .detail(detail)
        .correlationId(traceCorrelation);
  }

  public static Problem notFound(String runId, UUID traceCorrelation) {
    return new Problem()
        .type(RUN_NOT_FOUND)
        .title("Pipeline run not found")
        .status(404)
        .detail("No pipeline run found with ID '" + runId + "'.")
        .instance("/pipeline-runs/" + runId)
        .correlationId(traceCorrelation);
  }
}
