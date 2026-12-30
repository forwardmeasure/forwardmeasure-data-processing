package com.forwardmeasure.dataprocessing.connectors.sinks.http;

import com.forwardmeasure.dataprocessing.api.SecretRef;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import java.io.Serializable;
import java.time.Clock;
import java.util.Objects;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;

/**
 * A sink's OAuth 2.0 client, its {@code token_url}, {@code client_id} and {@code client_secret}
 * keys: the secret always a {@code secret://} reference, the endpoint and id a reference or the
 * value itself. With them the sink gets and renews its own tokens ({@link
 * ClientCredentialsTokens}).
 */
public record ClientCredentials(String tokenUrl, String clientId, String clientSecret)
    implements Serializable {

  public ClientCredentials {
    Objects.requireNonNull(tokenUrl, "tokenUrl");
    Objects.requireNonNull(clientId, "clientId");
    Objects.requireNonNull(clientSecret, "clientSecret");
  }

  /**
   * The client a sink's settings name, or null when they name none; the settings have checked that
   * the three are given together, or not at all.
   */
  public static ClientCredentials of(String tokenUrl, String clientId, String clientSecret) {
    return tokenUrl == null ? null : new ClientCredentials(tokenUrl, clientId, clientSecret);
  }

  /** Fails the worker's setup at once when a credential cannot be resolved at all. */
  public void resolve(SecretResolver secrets) {
    value(tokenUrl, secrets);
    value(clientId, secrets);
    value(clientSecret, secrets);
  }

  /** The tokens of this client, got through {@code http}; each credential resolved per token. */
  public ClientCredentialsTokens tokens(CloseableHttpClient http, SecretResolver secrets) {
    resolve(secrets);
    return new ClientCredentialsTokens(
        http,
        () -> value(tokenUrl, secrets),
        () -> value(clientId, secrets),
        () -> value(clientSecret, secrets),
        Clock.systemUTC());
  }

  private static String value(String given, SecretResolver secrets) {
    return SecretRef.isSecretRef(given) ? secrets.resolve(new SecretRef(given)) : given;
  }
}
