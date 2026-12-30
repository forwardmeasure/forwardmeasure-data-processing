package com.forwardmeasure.dataprocessing.connectors.sinks.itineris;

import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;

/**
 * The HTTP transport under Itineris's generated clients: one connection pool per writer, the
 * writer's private CA when it has one, no automatic retries (the sink engine decides every retry)
 * and no redirects (a bearer token is never sent to another host).
 *
 * <p>Once connected, the generated clients wait for Itineris's answer with no read timeout; the
 * query's own limit is {@code timeout_ms}, which Itineris enforces and answers with 504. A peer
 * that has gone without closing the connection is found by TCP keep-alive, as in the generated
 * clients' own pool: probes after 60 s idle, every 15 s, 4 unanswered declare it dead.
 */
final class ItinerisHttp {

  private ItinerisHttp() {}

  static CloseableHttpClient client(String caPem) {
    return com.forwardmeasure.dataprocessing.connectors.sinks.http.SinkHttp.client(
        caPem, "Itineris");
  }
}
