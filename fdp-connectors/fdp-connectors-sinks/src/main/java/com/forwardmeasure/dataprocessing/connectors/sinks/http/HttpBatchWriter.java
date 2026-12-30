package com.forwardmeasure.dataprocessing.connectors.sinks.http;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.dataprocessing.api.SecretRef;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.connectors.sinks.BatchResult;
import com.forwardmeasure.dataprocessing.connectors.sinks.RecordOutcome;
import com.forwardmeasure.dataprocessing.connectors.sinks.RetryAfter;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkBatchRefusedException;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkRecord;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkWriter;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkWriterFactory;
import com.forwardmeasure.openworkflow.common.model.Problem;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.io.entity.ByteArrayEntity;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hc.core5.util.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Writes each batch as one JSON POST, and takes the service's answer for the whole batch:
 *
 * <ul>
 *   <li>2xx: every record is written.
 *   <li>429: the service asks to slow down; every record is throttled, after its {@code
 *       Retry-After} when it sends one.
 *   <li>408, 5xx, or no answer: may clear; every record is retried.
 *   <li>401 with the sink's own client: the token was refused before it was due to expire (it was
 *       revoked, say); it is forgotten and every record retried with a new one. With a fixed token,
 *       or no token, the batch is refused.
 *   <li>Any other answer: the service refuses the batch as sent, and will again; the batch is
 *       refused with the service's own reason, and the run stops with it.
 * </ul>
 *
 * <p>A request carries {@code X-Correlation-ID}, which is in every log line about it.
 */
final class HttpBatchWriter implements SinkWriter {

  private static final Logger LOG = LoggerFactory.getLogger(HttpBatchWriter.class);

  /** The serializable recipe, holding only configuration and secret references. */
  static final class Factory implements SinkWriterFactory {
    private static final long serialVersionUID = 1L;
    private final String sinkName;
    private final String url;
    private final String itemsMember;
    private final String envelope;
    private final String tokenRef;
    private final ClientCredentials clientCredentials;
    private final String caRef;
    private final Duration requestTimeout;

    Factory(
        String sinkName,
        String url,
        String itemsMember,
        String envelope,
        String tokenRef,
        ClientCredentials clientCredentials,
        String caRef,
        Duration requestTimeout) {
      this.sinkName = sinkName;
      this.url = url;
      this.itemsMember = itemsMember;
      this.envelope = envelope;
      this.tokenRef = tokenRef;
      this.clientCredentials = clientCredentials;
      this.caRef = caRef;
      this.requestTimeout = requestTimeout;
    }

    @Override
    public SinkWriter open(SecretResolver secrets) {
      if ((tokenRef != null || clientCredentials != null || caRef != null) && secrets == null)
        throw new IllegalStateException(
            "Sink '" + sinkName + "': no SecretResolver to resolve the sink's secrets");
      String ca = caRef == null ? null : secrets.resolve(new SecretRef(caRef));
      CloseableHttpClient http = SinkHttp.client(ca, "sink '" + sinkName + "'");
      ClientCredentialsTokens own =
          clientCredentials == null ? null : clientCredentials.tokens(http, secrets);
      BearerTokens fixed = null;
      if (tokenRef != null) {
        // Fails the worker's setup at once when the token cannot be resolved at all; it is then
        // resolved again for every batch, so a rotated token is picked up.
        secrets.resolve(new SecretRef(tokenRef));
        fixed = () -> secrets.resolve(new SecretRef(tokenRef));
      }
      return new HttpBatchWriter(
          sinkName, url, itemsMember, envelope, own, fixed, requestTimeout, http);
    }
  }

  private final String sinkName;
  private final String url;
  private final byte[] head;
  private final ClientCredentialsTokens own;
  private final BearerTokens fixed;
  private final RequestConfig requestConfig;
  private final CloseableHttpClient http;

  HttpBatchWriter(
      String sinkName,
      String url,
      String itemsMember,
      String envelope,
      ClientCredentialsTokens own,
      BearerTokens fixed,
      Duration requestTimeout,
      CloseableHttpClient http) {
    this.sinkName = sinkName;
    this.url = url;
    this.own = own;
    this.fixed = fixed;
    this.http = http;
    this.requestConfig =
        RequestConfig.custom()
            .setResponseTimeout(Timeout.of(requestTimeout.toMillis(), TimeUnit.MILLISECONDS))
            .build();
    this.head = head(JsonTrees.read(envelope.getBytes(StandardCharsets.UTF_8)), itemsMember);
  }

  /**
   * The body up to its records, as Jackson writes it: the envelope's members, then the records'
   * member with its array opened. Each record then follows as the engine wrote it, and {@link
   * #body} closes the array and the object.
   */
  private static byte[] head(JsonNode envelope, String itemsMember) {
    if (!envelope.isObject())
      throw new IllegalArgumentException("A sink's envelope must be a JSON object");
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (JsonGenerator g = JsonTrees.mapper().createGenerator(out)) {
      g.disable(JsonGenerator.Feature.AUTO_CLOSE_JSON_CONTENT);
      g.writeStartObject();
      for (java.util.Map.Entry<String, JsonNode> member : envelope.properties()) {
        g.writeFieldName(member.getKey());
        g.writeTree(member.getValue());
      }
      g.writeFieldName(itemsMember);
      g.writeStartArray();
    } catch (IOException impossible) {
      throw new java.io.UncheckedIOException(impossible);
    }
    return out.toByteArray();
  }

  @Override
  public BatchResult write(List<SinkRecord> batch)
      throws SinkBatchRefusedException, InterruptedException {
    int size = batch.size();
    String token;
    if (own != null) {
      try {
        token = own.token();
      } catch (ClientCredentialsTokens.Unavailable unavailable) {
        if (!unavailable.retryable())
          throw new SinkBatchRefusedException(
              "token_refused",
              "Sink '" + sinkName + "': no token: " + unavailable.getMessage(),
              unavailable);
        LOG.warn(
            "Sink '{}': no token yet, the batch is retried: {}",
            sinkName,
            unavailable.getMessage());
        return BatchResult.uniform(
            size,
            RecordOutcome.transientFailure("token_unavailable", unavailable.getMessage()),
            Set.of(),
            Optional.empty());
      }
    } else if (fixed != null) {
      try {
        token = fixed.token();
      } catch (RuntimeException unresolvable) {
        throw new SinkBatchRefusedException(
            "token_unresolvable",
            "Sink '" + sinkName + "': the token secret could not be resolved: " + unresolvable,
            unresolvable);
      }
      if (token == null || token.isBlank())
        throw new SinkBatchRefusedException(
            "token_unresolvable", "Sink '" + sinkName + "': the token secret is empty");
      token = token.trim();
    } else {
      token = null;
    }

    UUID correlationId = UUID.randomUUID();
    HttpPost post = new HttpPost(url);
    post.setConfig(requestConfig);
    post.setHeader("Accept", "application/json, application/problem+json");
    post.setHeader("X-Correlation-ID", correlationId.toString());
    if (token != null) post.setHeader("Authorization", "Bearer " + token);
    post.setEntity(new ByteArrayEntity(body(batch), ContentType.APPLICATION_JSON));
    Answer answer;
    try {
      answer =
          http.execute(
              post,
              response ->
                  new Answer(
                      response.getCode(),
                      response.getFirstHeader("Retry-After"),
                      response.getEntity() == null
                          ? ""
                          : EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8)));
    } catch (IOException noAnswer) {
      if (Thread.currentThread().isInterrupted())
        throw new InterruptedException(noAnswer.toString());
      LOG.warn(
          "Sink '{}': {} did not answer the batch of {} (correlation id {}); it is retried",
          sinkName,
          url,
          size,
          correlationId,
          noAnswer);
      return BatchResult.uniform(
          size,
          RecordOutcome.transientFailure("no_answer", url + " did not answer: " + noAnswer),
          Set.of(),
          Optional.empty());
    }
    int status = answer.status();
    if (status >= 200 && status < 300) return BatchResult.allWritten(size);
    String said =
        url
            + " answered "
            + status
            + " to a batch of "
            + size
            + " (correlation id "
            + correlationId
            + "): "
            + reason(answer.body());
    Optional<Duration> retryAfter =
        answer.retryAfter() == null
            ? Optional.empty()
            : RetryAfter.parse(answer.retryAfter().getValue());
    Set<String> signals = Set.of(Integer.toString(status));
    if (status == 429) {
      LOG.info("Sink '{}': {}; the batch is throttled", sinkName, said);
      return BatchResult.uniform(size, RecordOutcome.throttled("429", said), signals, retryAfter);
    }
    if (status == 408 || status >= 500) {
      LOG.warn("Sink '{}': {}; the batch is retried", sinkName, said);
      return BatchResult.uniform(
          size,
          RecordOutcome.transientFailure(Integer.toString(status), said),
          signals,
          retryAfter);
    }
    if (status == 401 && own != null) {
      own.forget(token);
      LOG.warn("Sink '{}': {}; the token is renewed and the batch retried", sinkName, said);
      return BatchResult.uniform(
          size, RecordOutcome.transientFailure("401", said), signals, Optional.empty());
    }
    LOG.error("Sink '{}': {}; the batch is refused", sinkName, said);
    throw new SinkBatchRefusedException("http_" + status, said);
  }

  /** The envelope's members and the batch's records, each as the engine made it. */
  private byte[] body(List<SinkRecord> batch) {
    int length = head.length + 2 + batch.size();
    for (SinkRecord record : batch) length += record.sizeBytes();
    ByteArrayOutputStream out = new ByteArrayOutputStream(length);
    out.writeBytes(head);
    for (int i = 0; i < batch.size(); i++) {
      if (i > 0) out.write(',');
      out.writeBytes(batch.get(i).document());
    }
    out.write(']');
    out.write('}');
    return out.toByteArray();
  }

  /** What the service said: an RFC 9457 problem's title, detail and errors, or its text. */
  private static String reason(String body) {
    if (body == null || body.isBlank()) return "(no body)";
    try {
      JsonNode tree = JsonTrees.read(body.getBytes(StandardCharsets.UTF_8));
      if (tree != null && tree.isObject()) {
        // By the members of an RFC 9457 problem (the platform's Problem), whichever it gives:
        // a service's problem need not carry every member the model requires.
        String title = tree.path(Problem.JSON_PROPERTY_TITLE).asText("");
        String detail = tree.path(Problem.JSON_PROPERTY_DETAIL).asText("");
        if (!title.isEmpty() || !detail.isEmpty()) {
          StringBuilder text = new StringBuilder(title);
          if (!detail.isEmpty()) text.append(text.isEmpty() ? "" : ": ").append(detail);
          // Everything else the service said (its type, errors, violations, ...), as written.
          com.fasterxml.jackson.databind.node.ObjectNode rest =
              (com.fasterxml.jackson.databind.node.ObjectNode) tree.deepCopy();
          rest.remove(List.of(Problem.JSON_PROPERTY_TITLE, Problem.JSON_PROPERTY_DETAIL));
          if (!rest.isEmpty()) text.append(' ').append(rest);
          return text.toString();
        }
      }
    } catch (IllegalArgumentException notAProblem) {
      // its text, below
    }
    return body.strip();
  }

  private record Answer(int status, Header retryAfter, String body) {}

  @Override
  public void close() {
    try {
      http.close();
    } catch (IOException closing) {
      LOG.warn("Sink '{}': closing its HTTP client failed", sinkName, closing);
    }
  }
}
