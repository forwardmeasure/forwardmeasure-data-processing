package com.forwardmeasure.dataprocessing.connectors.sinks.itineris;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.dataprocessing.api.steps.ItinerisSink;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkConstraints;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkKind;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkWriterFactory;
import com.forwardmeasure.dataprocessing.connectors.sinks.http.ClientCredentials;
import java.time.Duration;

/**
 * {@code sink.kind: itineris}: FollowTheMoney entities ({@code ftm-entity-v1}) written into an
 * Itineris graph over its Gremlin API, one request and one transaction per batch.
 *
 * <pre>
 * sink:
 *   kind: itineris
 *   id: id                                  # the engine's key: the entity id
 *   url: https://itineris.example:8443      # Itineris's API (Gremlin and control plane)
 *   graph: ftm-entities                     # created when absent, with the sink's schema
 *   token: secret://tenant/itineris-token   # a bearer token, optional; or, instead:
 *   token_url: secret://itineris/token_url  # the OAuth 2.0 token endpoint (or an https URL),
 *   client_id: secret://itineris/client_id  #   the client (or its id), and
 *   client_secret: secret://itineris/client_secret  # its secret: tokens are got and renewed
 *   ca_certificate: secret://tenant/itineris-ca   # PEM, optional; trusted for both endpoints
 *   request_timeout: PT60S                  # the query's timeout_ms, optional, default PT60S
 * </pre>
 *
 * <p>{@code token}, {@code client_secret} and {@code ca_certificate} must be {@code secret://}
 * references; they are resolved only on the worker, the token again for every request. With the
 * client credentials ({@link ClientCredentialsTokens}) the sink gets its own tokens and renews each
 * before it expires, so a load outlasts any one token. How entities become vertices and edges:
 * {@link FtmGraphElements}; the query: {@link GremlinBatch}; answers: {@link ItinerisAnswers}.
 */
public final class ItinerisSinkKind implements SinkKind {

  public static final String KIND = "itineris";

  @Override
  public String kind() {
    return KIND;
  }

  @Override
  public SinkWriterFactory configure(String sinkName, JsonNode cfg) {
    ItinerisSink sink = SinkConstraints.kindSettings(sinkName, cfg, ItinerisSink.class);
    String url = sink.url();
    String base = url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
    return new ItinerisGraphWriter.Factory(
        sinkName,
        base,
        sink.graph(),
        sink.token(),
        ClientCredentials.of(sink.tokenUrl(), sink.clientId(), sink.clientSecret()),
        sink.caCertificate(),
        Duration.parse(sink.requestTimeout()));
  }
}
