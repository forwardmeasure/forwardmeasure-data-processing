package com.forwardmeasure.dataprocessing.connectors.sinks.opensearch;

import com.forwardmeasure.dataprocessing.api.SecretRef;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.connectors.sinks.PemTrust;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;

/**
 * The JDK HTTP client and credentials for OpenSearch, the same way as the {@code WriteToOpenSearch}
 * binding ({@code FdpOpenSearchBindings}): a private CA from a PEM secret, Basic authentication,
 * secrets resolved only on the worker.
 *
 * <p>The PEM trust is the sinks' shared {@link PemTrust}. {@code
 * FdpOpenSearchBindings.createHttpClient} is package-private in another module and still has its
 * own copy.
 */
final class OpenSearchHttp {

  private OpenSearchHttp() {}

  static HttpClient client(String caPem) {
    HttpClient.Builder builder = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10));
    if (caPem != null && !caPem.isBlank()) {
      builder.sslContext(PemTrust.sslContext(caPem, "OpenSearch"));
    }
    return builder.build();
  }

  static String basicAuth(String username, String password) {
    if (username == null || password == null) {
      return null;
    }
    String raw = username + ":" + password;
    return "Basic " + Base64.getEncoder().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
  }

  /** Resolves a {@code secret://} reference; null stays null. */
  static String secret(String ref, SecretResolver secrets, String what) {
    if (ref == null) {
      return null;
    }
    if (secrets == null) {
      throw new IllegalStateException("No SecretResolver to resolve the OpenSearch " + what);
    }
    return secrets.resolve(new SecretRef(ref));
  }

  /** A literal user name, or a {@code secret://} reference to one. */
  static String user(String value, SecretResolver secrets) {
    if (value == null) {
      return null;
    }
    return SecretRef.isSecretRef(value) ? secret(value, secrets, "username") : value;
  }
}
