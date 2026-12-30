package com.forwardmeasure.dataprocessing.connectors.sinks.itineris;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.dataprocessing.connectors.sinks.RecordOutcome;
import com.forwardmeasure.dataprocessing.connectors.sinks.RetryAfter;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkBatchRefusedException;
import com.forwardmeasure.openworkflow.common.model.Problem;
import java.io.IOException;
import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * What a failed Itineris call means for the batch being written. Itineris answers every failure as
 * an RFC 9457 problem (gremlin.openapi.yaml, control-plane.openapi.yaml); the decision is on the
 * HTTP status, and the problem's {@code type} is passed on as a signal.
 *
 * <table>
 *   <caption>How answers are classified</caption>
 *   <tr><th>Answer</th><th>Outcome</th><th>Signals</th></tr>
 *   <tr><td>HTTP 429</td><td>every record THROTTLED: slow down, no attempt used</td><td>{@code
 *       429}, the problem type</td></tr>
 *   <tr><td>HTTP 409 (another transaction changed or locked the same data; nothing written)
 *       </td><td>every record TRANSIENT</td><td>{@code 409}, the problem type</td></tr>
 *   <tr><td>HTTP 408, 5xx (503 a backend or AuthZEN unreachable, 504 the query's timeout_ms, 500
 *       a server failure)</td><td>every record TRANSIENT</td><td>the status, the problem type</td>
 *       </tr>
 *   <tr><td>no answer (connection refused, reset, closed)</td><td>every record TRANSIENT</td>
 *       <td>{@code io_error}</td></tr>
 *   <tr><td>HTTP 413</td><td>{@link SinkBatchRefusedException}: lower {@code batching.max_bytes}
 *       </td><td></td></tr>
 *   <tr><td>any other HTTP 4xx (400, 401, 403, 404, 422 ...)</td><td>{@link
 *       SinkBatchRefusedException} with Itineris's whole answer: one query writes the whole batch,
 *       so no failure is attributable to one record</td><td></td></tr>
 *   <tr><td>an answer that is not the API's JSON</td><td>{@link SinkBatchRefusedException}</td>
 *       <td></td></tr>
 * </table>
 *
 * <p>A 503 uses up an attempt (a backend that stays down ends the run with the engine's typed,
 * resumable failure once {@code retry.max_attempts} is reached) and is also a signal, so {@code
 * adaptive.on: [429, 503]} slows the writers down meanwhile. Every write is an idempotent merge, so
 * repeating one whose commit failed part way is safe.
 */
final class ItinerisAnswers {

  private static final ObjectMapper JSON = JsonTrees.mapper();

  private ItinerisAnswers() {}

  /** A failed call the engine should repeat. */
  record Retry(RecordOutcome outcome, Set<String> signals, Optional<Duration> retryAfter) {}

  /**
   * One failed call of either generated client.
   *
   * @param code the HTTP status, 0 when there was no answer
   * @param body the answer's body, or null
   * @param headers the answer's headers, or null
   * @param failure the client's exception
   */
  record Failure(int code, String body, Map<String, List<String>> headers, Exception failure) {

    static Failure of(com.forwardmeasure.itineris.gremlin.client.ApiException ex) {
      return new Failure(ex.getCode(), ex.getResponseBody(), ex.getResponseHeaders(), ex);
    }

    static Failure of(com.forwardmeasure.itineris.controlplane.client.ApiException ex) {
      return new Failure(ex.getCode(), ex.getResponseBody(), ex.getResponseHeaders(), ex);
    }
  }

  /**
   * Classifies {@code f}.
   *
   * @param what the call, for messages ("the Gremlin write of 40 entities to graph g")
   * @return the outcome to give every record when the call is to be repeated
   * @throws SinkBatchRefusedException when repeating cannot help
   */
  static Retry classify(String what, UUID correlationId, Failure f)
      throws SinkBatchRefusedException {
    if (f.code() == 0) {
      Throwable cause = f.failure().getCause();
      if (causedBy(f.failure(), JsonProcessingException.class)) {
        throw new SinkBatchRefusedException(
            "malformed_response",
            "Itineris's answer to "
                + what
                + " is not the API's JSON (correlation id "
                + correlationId
                + "): "
                + f.failure().getMessage(),
            f.failure());
      }
      if (cause instanceof IOException) {
        String detail =
            "Itineris could not be reached for "
                + what
                + " (correlation id "
                + correlationId
                + "): "
                + cause;
        return new Retry(
            RecordOutcome.transientFailure("io_error", detail),
            Set.of("io_error"),
            Optional.empty());
      }
      throw new SinkBatchRefusedException(
          "itineris_client_error",
          "The Itineris client failed before sending "
              + what
              + " (correlation id "
              + correlationId
              + "): "
              + f.failure(),
          f.failure());
    }
    int status = f.code();
    String code = Integer.toString(status);
    String problemType = problemType(f.body());
    String detail =
        "Itineris answered HTTP "
            + status
            + " to "
            + what
            + " (correlation id "
            + correlationId
            + "): "
            + (f.body() == null || f.body().isBlank() ? "(no body)" : f.body());
    Set<String> signals = new LinkedHashSet<>();
    signals.add(code);
    if (problemType != null) {
      signals.add(problemType);
    }
    Optional<Duration> retryAfter = RetryAfter.parse(header(f.headers(), "Retry-After"));
    if (status == 429) {
      return new Retry(RecordOutcome.throttled(code, detail), signals, retryAfter);
    }
    if (status == 408 || status == 409 || status >= 500) {
      return new Retry(RecordOutcome.transientFailure(code, detail), signals, retryAfter);
    }
    if (status == 413) {
      throw new SinkBatchRefusedException(
          "http_413",
          detail + ". The batch is larger than Itineris accepts; lower batching.max_bytes.",
          f.failure());
    }
    throw new SinkBatchRefusedException("http_" + status, detail, f.failure());
  }

  /** The problem's {@code type}, or null when the body is not a problem. */
  static String problemType(String body) {
    if (body == null || body.isBlank()) {
      return null;
    }
    try {
      return JSON.readValue(body, Problem.class).getType();
    } catch (IOException | RuntimeException notAProblem) {
      return null;
    }
  }

  private static String header(Map<String, List<String>> headers, String name) {
    if (headers == null) {
      return null;
    }
    for (Map.Entry<String, List<String>> e : headers.entrySet()) {
      if (e.getKey() != null
          && e.getKey().equalsIgnoreCase(name)
          && e.getValue() != null
          && !e.getValue().isEmpty()) {
        return e.getValue().get(0);
      }
    }
    return null;
  }

  private static boolean causedBy(Throwable t, Class<? extends Throwable> type) {
    for (Throwable c = t; c != null; c = c.getCause()) {
      if (type.isInstance(c)) {
        return true;
      }
    }
    return false;
  }
}
