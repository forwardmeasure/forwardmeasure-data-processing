package com.forwardmeasure.dataprocessing.connectors.sinks.http;

import com.forwardmeasure.dataprocessing.connectors.sinks.PemTrust;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.client5.http.ssl.ClientTlsStrategyBuilder;
import org.apache.hc.core5.http.io.SocketConfig;

/**
 * The HTTP client a sink writes with: pooled keep-alive connections, the service's own CA when it
 * has one, and no retries or redirects of its own. Retrying is the sink engine's, with the run's
 * back-off and attempts, so the client never repeats a request behind its back.
 */
public final class SinkHttp {

  private SinkHttp() {}

  /**
   * A client trusting {@code caPem} (PEM, null for the JVM's trust store) for {@code service}, the
   * name a TLS failure is reported under.
   */
  public static CloseableHttpClient client(String caPem, String service) {
    PoolingHttpClientConnectionManagerBuilder pool =
        PoolingHttpClientConnectionManagerBuilder.create()
            .setDefaultSocketConfig(
                SocketConfig.custom()
                    .setSoKeepAlive(true)
                    .setTcpKeepIdle(60)
                    .setTcpKeepInterval(15)
                    .setTcpKeepCount(4)
                    .build());
    if (caPem != null && !caPem.isBlank()) {
      pool.setTlsSocketStrategy(
          ClientTlsStrategyBuilder.create()
              .setSslContext(PemTrust.sslContext(caPem, service))
              .buildClassic());
    }
    return HttpClients.custom()
        .setConnectionManager(pool.build())
        .disableAutomaticRetries()
        .disableRedirectHandling()
        .build();
  }
}
