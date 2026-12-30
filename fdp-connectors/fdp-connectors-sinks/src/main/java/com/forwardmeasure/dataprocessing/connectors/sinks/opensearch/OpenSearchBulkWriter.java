package com.forwardmeasure.dataprocessing.connectors.sinks.opensearch;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.connectors.sinks.BatchResult;
import com.forwardmeasure.dataprocessing.connectors.sinks.RecordOutcome;
import com.forwardmeasure.dataprocessing.connectors.sinks.RetryAfter;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkBatchRefusedException;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkRecord;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkWriter;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkWriterFactory;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Writes a batch with one OpenSearch {@code _bulk} request and reads its per-item answers.
 *
 * <table>
 *   <caption>How answers are classified</caption>
 *   <tr><th>Answer</th><th>Outcome</th><th>Signal</th></tr>
 *   <tr><td>HTTP 429</td><td>every record THROTTLED</td><td>{@code 429}</td></tr>
 *   <tr><td>HTTP 5xx</td><td>every record TRANSIENT</td><td>the status</td></tr>
 *   <tr><td>connection error, timeout</td><td>every record TRANSIENT</td><td>{@code io_error}</td></tr>
 *   <tr><td>HTTP 413</td><td>{@link SinkBatchRefusedException}: the batch is larger than the
 *       cluster accepts; lower {@code batching.max_bytes}</td><td></td></tr>
 *   <tr><td>other HTTP 4xx (401, 403, 400, ...)</td><td>{@link SinkBatchRefusedException}</td>
 *       <td></td></tr>
 *   <tr><td>item with status 429 or {@code es_rejected_execution_exception}</td><td>THROTTLED</td>
 *       <td>{@code 429}, the error type</td></tr>
 *   <tr><td>item with status 5xx</td><td>TRANSIENT</td><td>the status, the error type</td></tr>
 *   <tr><td>item with any other error</td><td>PERMANENT, reason = the error type, detail = the
 *       error object as JSON</td><td></td></tr>
 *   <tr><td>item with no error (a delete of a missing document included)</td><td>WRITTEN</td>
 *       <td></td></tr>
 * </table>
 *
 * <p>{@code Retry-After} (seconds or an HTTP date) is returned with the result.
 */
public final class OpenSearchBulkWriter implements SinkWriter {

  private static final Logger LOG = LoggerFactory.getLogger(OpenSearchBulkWriter.class);

  /** The action line of one record of a _bulk body: its index and its id. */
  record BulkAction(@JsonProperty("_index") String index, @JsonProperty("_id") String id) {}

  /** A partial update's body: the document, written whole when the index has none of that id. */
  record Upsert(
      @JsonProperty("doc") JsonNode doc, @JsonProperty("doc_as_upsert") Boolean docAsUpsert) {}

  /** OpenSearch's _bulk answer: whether an item failed, and each item under its action. */
  record BulkAnswer(
      @JsonProperty(value = "errors", required = true) Boolean errors,
      @JsonProperty(value = "items", required = true) List<Map<String, BulkItem>> items) {}

  /** One item of a _bulk answer: its HTTP status and, when it failed, why. */
  record BulkItem(@JsonProperty("status") Integer status, @JsonProperty("error") JsonNode error) {}

  /** Why an item failed: the error's type, such as version_conflict_engine_exception. */
  record BulkError(@JsonProperty("type") String type) {}

  private static final String UPSERT_DOC = ContractJson.name(Upsert::doc);
  private static final String UPSERT_AS_DOC = ContractJson.name(Upsert::docAsUpsert);
  private static final byte[] NEWLINE = {'\n'};

  /** {@code write_mode}. */
  public enum WriteMode {
    /** {@code index}: create or replace the document. */
    INDEX("index"),
    /**
     * {@code create}: create only; an existing id is refused by OpenSearch as {@code
     * version_conflict_engine_exception}.
     */
    CREATE("create"),
    /** {@code update} with {@code doc_as_upsert}: merge into the document, or create it. */
    UPSERT("update"),
    /** {@code delete}: remove the document; a missing document counts as written. */
    DELETE("delete");

    final String action;

    WriteMode(String action) {
      this.action = action;
    }
  }

  /** The serializable recipe, holding only configuration and secret references. */
  static final class Factory implements SinkWriterFactory {
    private static final long serialVersionUID = 1L;
    private final String sinkName;
    private final String baseUrl;
    private final String index;
    private final WriteMode mode;
    private final String username;
    private final String passwordRef;
    private final String caRef;
    private final Duration timeout;

    Factory(
        String sinkName,
        String baseUrl,
        String index,
        WriteMode mode,
        String username,
        String passwordRef,
        String caRef,
        Duration timeout) {
      this.sinkName = sinkName;
      this.baseUrl = baseUrl;
      this.index = index;
      this.mode = mode;
      this.username = username;
      this.passwordRef = passwordRef;
      this.caRef = caRef;
      this.timeout = timeout;
    }

    @Override
    public SinkWriter open(SecretResolver secrets) {
      String auth =
          OpenSearchHttp.basicAuth(
              OpenSearchHttp.user(username, secrets),
              OpenSearchHttp.secret(passwordRef, secrets, "password"));
      HttpClient client = OpenSearchHttp.client(OpenSearchHttp.secret(caRef, secrets, "CA"));
      return new OpenSearchBulkWriter(sinkName, baseUrl, index, mode, auth, timeout, client);
    }
  }

  private final String sinkName;
  private final URI bulkUri;
  private final String index;
  private final WriteMode mode;
  private final String authHeader;
  private final Duration timeout;
  private final HttpClient client;

  OpenSearchBulkWriter(
      String sinkName,
      String baseUrl,
      String index,
      WriteMode mode,
      String authHeader,
      Duration timeout,
      HttpClient client) {
    this.sinkName = sinkName;
    this.bulkUri = URI.create(baseUrl + "/_bulk");
    this.index = index;
    this.mode = mode;
    this.authHeader = authHeader;
    this.timeout = timeout;
    this.client = client;
  }

  @Override
  public BatchResult write(List<SinkRecord> batch)
      throws SinkBatchRefusedException, InterruptedException {
    byte[] body = body(batch);
    HttpRequest.Builder req =
        HttpRequest.newBuilder(bulkUri)
            .timeout(timeout)
            .header("Content-Type", "application/x-ndjson")
            .POST(HttpRequest.BodyPublishers.ofByteArray(body));
    if (authHeader != null) {
      req.header("Authorization", authHeader);
    }
    HttpResponse<String> resp;
    try {
      resp = client.send(req.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    } catch (IOException ex) {
      LOG.warn(
          "Sink '{}': _bulk of {} record(s) to {} failed: {}",
          sinkName,
          batch.size(),
          bulkUri,
          ex.toString(),
          ex);
      return BatchResult.uniform(
          batch.size(),
          RecordOutcome.transientFailure("io_error", ex.toString()),
          Set.of("io_error"),
          Optional.empty());
    }
    int status = resp.statusCode();
    Optional<Duration> retryAfter = retryAfter(resp);
    if (status == 429) {
      return BatchResult.uniform(
          batch.size(),
          RecordOutcome.throttled("429", "HTTP 429: " + resp.body()),
          Set.of("429"),
          retryAfter);
    }
    if (status >= 500) {
      String code = Integer.toString(status);
      return BatchResult.uniform(
          batch.size(),
          RecordOutcome.transientFailure(code, "HTTP " + status + ": " + resp.body()),
          Set.of(code),
          retryAfter);
    }
    if (status == 413) {
      throw new SinkBatchRefusedException(
          "http_413",
          "OpenSearch refused a _bulk of "
              + body.length
              + " bytes as too large (http.max_content_length); lower batching.max_bytes");
    }
    if (status >= 300) {
      throw new SinkBatchRefusedException(
          "http_" + status, "OpenSearch _bulk answered HTTP " + status + ": " + resp.body());
    }
    return items(batch, resp.body(), retryAfter);
  }

  private BatchResult items(List<SinkRecord> batch, String body, Optional<Duration> retryAfter)
      throws SinkBatchRefusedException {
    BulkAnswer answer;
    try {
      answer =
          ContractJson.readKnown(
              JsonTrees.read(body.getBytes(StandardCharsets.UTF_8)), BulkAnswer.class);
    } catch (IllegalArgumentException ex) {
      throw new SinkBatchRefusedException(
          "malformed_response", "OpenSearch _bulk answer is not one: " + ex.getMessage(), ex);
    }
    List<Map<String, BulkItem>> items = answer.items();
    if (items.size() != batch.size()) {
      throw new SinkBatchRefusedException(
          "malformed_response",
          "OpenSearch _bulk answered "
              + items.size()
              + " item(s) for "
              + batch.size()
              + " record(s)");
    }
    List<RecordOutcome> outcomes = new ArrayList<>(batch.size());
    Set<String> signals = new LinkedHashSet<>();
    for (int i = 0; i < batch.size(); i++) {
      BulkItem item = items.get(i) == null ? null : items.get(i).get(mode.action);
      if (item == null) {
        throw new SinkBatchRefusedException(
            "malformed_response",
            "OpenSearch _bulk item " + i + " has no '" + mode.action + "' entry: " + items.get(i));
      }
      JsonNode error = item.error();
      if (error == null || error.isNull()) {
        outcomes.add(RecordOutcome.written());
        continue;
      }
      int itemStatus = item.status() == null ? 0 : item.status();
      String type = null;
      if (error.isObject()) type = ContractJson.readKnown(error, BulkError.class).type();
      if (type == null) type = "";
      if (type.isBlank()) {
        type = "http_" + itemStatus;
      }
      String detail = error.toString();
      if (itemStatus == 429 || "es_rejected_execution_exception".equals(type)) {
        signals.add("429");
        signals.add(type);
        outcomes.add(RecordOutcome.throttled(type, detail));
      } else if (itemStatus >= 500) {
        signals.add(Integer.toString(itemStatus));
        signals.add(type);
        outcomes.add(RecordOutcome.transientFailure(type, detail));
      } else {
        outcomes.add(RecordOutcome.permanent(type, detail));
      }
    }
    return new BatchResult(outcomes, signals, retryAfter);
  }

  private byte[] body(List<SinkRecord> batch) {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    try {
      for (SinkRecord r : batch) {
        out.write(
            JsonTrees.mapper()
                .writeValueAsBytes(Map.of(mode.action, new BulkAction(index, r.id()))));
        out.write(NEWLINE);
        switch (mode) {
          case INDEX, CREATE -> {
            out.write(r.document());
            out.write(NEWLINE);
          }
          case UPSERT -> {
            // The document as the engine wrote it, inside the update Jackson writes around it.
            try (JsonGenerator g = JsonTrees.mapper().createGenerator(out)) {
              g.disable(JsonGenerator.Feature.AUTO_CLOSE_TARGET);
              g.writeStartObject();
              g.writeFieldName(UPSERT_DOC);
              g.writeRawValue(new String(r.document(), StandardCharsets.UTF_8));
              g.writeBooleanField(UPSERT_AS_DOC, true);
              g.writeEndObject();
            }
            out.write(NEWLINE);
          }
          case DELETE -> {}
        }
      }
    } catch (IOException ex) {
      throw new IllegalStateException("Writing a _bulk body to memory failed", ex);
    }
    return out.toByteArray();
  }

  /** {@code Retry-After} in seconds or as an HTTP date; empty when absent or unreadable. */
  static Optional<Duration> retryAfter(HttpResponse<?> resp) {
    return RetryAfter.parse(resp.headers().firstValue("Retry-After").orElse(null));
  }

  @Override
  public void close() {
    client.shutdownNow();
  }
}
