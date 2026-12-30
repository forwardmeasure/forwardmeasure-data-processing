package com.forwardmeasure.dataprocessing.connectors.sinks.http;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.JsonTrees;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.function.Supplier;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.entity.UrlEncodedFormEntity;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hc.core5.http.message.BasicNameValuePair;

/**
 * The sink's bearer tokens, got from the identity provider's token endpoint with the OAuth 2.0
 * client credentials grant (RFC 6749 section 4.4) and kept until shortly before they expire, so a
 * load longer than a token's lifetime keeps its access. The endpoint, client id and secret are
 * resolved again for every token, so a rotated secret is picked up.
 *
 * <p>A token the provider cannot give now (no answer, 429, 5xx) is {@link Unavailable#retryable()
 * retryable}: the batch is retried with the run's back-off. A refusal (any other 4xx, such as an
 * unknown client or a wrong secret) will not clear by retrying, and the batch is refused.
 */
public final class ClientCredentialsTokens implements BearerTokens {

  /** What a token endpoint answers (RFC 6749 section 5.1); members FDP does not use are left. */
  record TokenAnswer(
      @JsonProperty("access_token") String accessToken,
      @JsonProperty("expires_in") Long expiresIn) {}

  /**
   * What FDP asks a token endpoint for, sent as a form: the client credentials grant with the
   * client's own credentials in the request body (RFC 6749 sections 4.4.2 and 2.3.1).
   */
  record TokenRequest(
      @JsonProperty("grant_type") String grantType,
      @JsonProperty("client_id") String clientId,
      @JsonProperty("client_secret") String clientSecret) {
    /** The client credentials grant's type. */
    static final String CLIENT_CREDENTIALS = "client_credentials";
  }

  /** What a token endpoint answers when it refuses (RFC 6749 section 5.2). */
  record TokenError(
      @JsonProperty("error") String error,
      @JsonProperty("error_description") String errorDescription) {}

  /** Why no token could be got, and whether asking again can help. */
  public static final class Unavailable extends RuntimeException {
    private static final long serialVersionUID = 1L;
    private final boolean retryable;

    Unavailable(String message, boolean retryable, Throwable cause) {
      super(message, cause);
      this.retryable = retryable;
    }

    public boolean retryable() {
      return retryable;
    }
  }

  private final CloseableHttpClient http;
  private final Supplier<String> tokenUrl;
  private final Supplier<String> clientId;
  private final Supplier<String> clientSecret;
  private final Clock clock;
  private String token;
  private Instant renewAt = Instant.MIN;

  public ClientCredentialsTokens(
      CloseableHttpClient http,
      Supplier<String> tokenUrl,
      Supplier<String> clientId,
      Supplier<String> clientSecret,
      Clock clock) {
    this.http = Objects.requireNonNull(http, "http");
    this.tokenUrl = Objects.requireNonNull(tokenUrl, "tokenUrl");
    this.clientId = Objects.requireNonNull(clientId, "clientId");
    this.clientSecret = Objects.requireNonNull(clientSecret, "clientSecret");
    this.clock = Objects.requireNonNull(clock, "clock");
  }

  @Override
  public synchronized String token() {
    Instant now = clock.instant();
    if (token != null && now.isBefore(renewAt)) return token;
    String url = tokenUrl.get().strip();
    HttpPost post = new HttpPost(url);
    post.setHeader("Accept", "application/json");
    post.setEntity(
        new UrlEncodedFormEntity(
            ContractJson.members(
                    new TokenRequest(
                        TokenRequest.CLIENT_CREDENTIALS,
                        clientId.get().strip(),
                        clientSecret.get().strip()))
                .entrySet()
                .stream()
                .map(m -> new BasicNameValuePair(m.getKey(), String.valueOf(m.getValue())))
                .toList(),
            java.nio.charset.StandardCharsets.UTF_8));
    int status;
    String body;
    try {
      var answer =
          http.execute(
              post,
              response ->
                  new Object[] {
                    response.getCode(),
                    response.getEntity() == null ? "" : EntityUtils.toString(response.getEntity())
                  });
      status = (Integer) answer[0];
      body = (String) answer[1];
    } catch (IOException noAnswer) {
      throw new Unavailable(
          "The token endpoint " + url + " did not answer: " + noAnswer, true, noAnswer);
    }
    if (status != 200) {
      boolean retryable = status == 429 || status >= 500;
      throw new Unavailable(
          "The token endpoint " + url + " answered " + status + ": " + error(body),
          retryable,
          null);
    }
    TokenAnswer tokenAnswer;
    try {
      tokenAnswer = ContractJson.readKnown(json(body), TokenAnswer.class);
    } catch (IllegalArgumentException unreadable) {
      throw new Unavailable(
          "The token endpoint " + url + " answered 200 with no JSON token", false, unreadable);
    }
    String accessToken = tokenAnswer.accessToken() == null ? "" : tokenAnswer.accessToken();
    if (accessToken.isBlank())
      throw new Unavailable(
          "The token endpoint "
              + url
              + " answered 200 without an "
              + ContractJson.name(TokenAnswer::accessToken),
          false,
          null);
    long expiresIn = tokenAnswer.expiresIn() == null ? 0 : tokenAnswer.expiresIn();
    // Renewed before it expires: a tenth of its lifetime early, at most 30 seconds; a token
    // without a stated lifetime is used for this request only.
    Duration lifetime = Duration.ofSeconds(Math.max(0, expiresIn));
    Duration early = lifetime.dividedBy(10);
    if (early.compareTo(Duration.ofSeconds(30)) > 0) early = Duration.ofSeconds(30);
    this.token = accessToken;
    this.renewAt = now.plus(lifetime).minus(early);
    return accessToken;
  }

  /**
   * Forgets {@code refused} if it is the token kept, so the next request gets a new one: for a
   * token the service refused (401) before it was due to expire, for example once it was revoked.
   */
  public synchronized void forget(String refused) {
    if (refused != null && refused.equals(token)) {
      token = null;
      renewAt = Instant.MIN;
    }
  }

  /** {@code body} as JSON; {@link IllegalArgumentException} when it is not. */
  private static JsonNode json(String body) {
    if (body == null) throw new IllegalArgumentException("no body");
    return JsonTrees.read(body.getBytes(java.nio.charset.StandardCharsets.UTF_8));
  }

  /** The provider's error and description (RFC 6749 section 5.2), never the request's secret. */
  private static String error(String body) {
    try {
      TokenError problem = ContractJson.readKnown(json(body), TokenError.class);
      String error = problem.error() == null ? "" : problem.error();
      String description = problem.errorDescription() == null ? "" : problem.errorDescription();
      if (!error.isEmpty()) return description.isEmpty() ? error : error + " (" + description + ")";
    } catch (IllegalArgumentException notJson) {
      // the answer's text, shortened, below
    }
    String text = body == null ? "" : body.strip();
    return text.length() > 200 ? text.substring(0, 200) + "..." : text;
  }
}
