package com.forwardmeasure.dataprocessing.connectors.sinks.opensearch;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.dataprocessing.api.steps.OpenSearchSink;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkConstraints;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkKind;
import com.forwardmeasure.dataprocessing.connectors.sinks.SinkWriterFactory;
import java.time.Duration;

/**
 * {@code sink.kind: opensearch}: documents written with the {@code _bulk} API on the JDK HTTP
 * client.
 *
 * <pre>
 * sink:
 *   kind: opensearch
 *   id: uid                          # the engine's key: the document _id
 *   url: https://opensearch:9200
 *   index: screening-2026-12-30
 *   write_mode: index                # index | create | upsert | delete
 *   username: secret://tenant/os-user   # or a literal user name
 *   password: secret://tenant/os-password
 *   ca_certificate: secret://tenant/os-ca   # PEM, optional
 *   request_timeout: PT60S           # optional, default PT60S
 * </pre>
 *
 * <p>{@code password} and {@code ca_certificate} must be {@code secret://} references; they are
 * resolved only in the worker's {@code @Setup}.
 */
public final class OpenSearchSinkKind implements SinkKind {

  public static final String KIND = "opensearch";

  @Override
  public String kind() {
    return KIND;
  }

  @Override
  public SinkWriterFactory configure(String sinkName, JsonNode cfg) {
    OpenSearchSink sink = SinkConstraints.kindSettings(sinkName, cfg, OpenSearchSink.class);
    String url = sink.url();
    String base = url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
    OpenSearchBulkWriter.WriteMode mode =
        sink.writeMode() == null
            ? OpenSearchBulkWriter.WriteMode.INDEX
            : switch (sink.writeMode()) {
              case INDEX -> OpenSearchBulkWriter.WriteMode.INDEX;
              case CREATE -> OpenSearchBulkWriter.WriteMode.CREATE;
              case UPSERT -> OpenSearchBulkWriter.WriteMode.UPSERT;
              case DELETE -> OpenSearchBulkWriter.WriteMode.DELETE;
            };
    return new OpenSearchBulkWriter.Factory(
        sinkName,
        base,
        sink.index(),
        mode,
        sink.username(),
        sink.password(),
        sink.caCertificate(),
        Duration.parse(sink.requestTimeout()));
  }
}
