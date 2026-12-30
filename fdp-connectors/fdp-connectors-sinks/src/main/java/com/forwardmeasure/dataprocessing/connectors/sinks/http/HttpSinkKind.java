package com.forwardmeasure.dataprocessing.connectors.sinks.http;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.dataprocessing.api.steps.HttpSink;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkConstraints;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkKind;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkWriterFactory;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

/**
 * {@code kind: http}: each batch is one JSON POST to a service's batch operation, the records as
 * the array {@code items_member} of a body that also carries the fixed members of {@code envelope}.
 *
 * <pre>{@code
 * sink:
 *   kind: http
 *   id: record_key
 *   url: https://ingestion.example/reference-populations/revisions/<id>/refused-records
 *   items_member: records
 *   envelope: {}                         # optional fixed members of every body
 *   token_url: secret://service/token_url    # optional OAuth 2.0 client, all three or none
 *   client_id: secret://service/client_id
 *   client_secret: secret://service/client_secret
 *   token: secret://service/token        # or a fixed bearer token instead
 *   ca_certificate: secret://service/ca.crt  # optional
 *   request_timeout: PT60S               # required
 * }</pre>
 *
 * <p>How the service's answer is taken is {@link HttpBatchWriter}'s.
 */
public final class HttpSinkKind implements SinkKind {

  public static final String KIND = "http";

  @Override
  public String kind() {
    return KIND;
  }

  @Override
  public SinkWriterFactory configure(String sinkName, JsonNode cfg) {
    HttpSink sink = SinkConstraints.kindSettings(sinkName, cfg, HttpSink.class);
    // The body's fixed members, beside the records; none when the sink gives no envelope.
    JsonNode envelope =
        sink.envelope() == null ? JsonNodeFactory.instance.objectNode() : sink.envelope();
    return new HttpBatchWriter.Factory(
        sinkName,
        sink.url(),
        sink.itemsMember(),
        new String(JsonTrees.bytes(envelope), StandardCharsets.UTF_8),
        sink.token(),
        ClientCredentials.of(sink.tokenUrl(), sink.clientId(), sink.clientSecret()),
        sink.caCertificate(),
        Duration.parse(sink.requestTimeout()));
  }
}
