package com.forwardmeasure.dataprocessing.connectors.sinks.http;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.core5.http.ContentType;
import org.junit.jupiter.api.Test;

class ClientCredentialsTokensTest {

  /** A clock the test moves. */
  static final class Hands extends Clock {
    final AtomicReference<Instant> now =
        new AtomicReference<>(Instant.parse("2026-12-30T12:00:00Z"));

    void forward(Duration d) {
      now.updateAndGet(i -> i.plus(d));
    }

    @Override
    public Instant instant() {
      return now.get();
    }

    @Override
    public java.time.ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(java.time.ZoneId zone) {
      return this;
    }
  }

  static ClientCredentialsTokens tokens(
      CloseableHttpClient http, FakeTokenEndpoint idp, String secret, Clock clock) {
    return new ClientCredentialsTokens(
        http, idp::url, () -> FakeTokenEndpoint.CLIENT_ID, () -> secret, clock);
  }

  @Test
  void aTokenIsKeptUntilShortlyBeforeItExpiresThenRenewed() throws Exception {
    Hands clock = new Hands();
    try (FakeTokenEndpoint idp = new FakeTokenEndpoint();
        CloseableHttpClient http = SinkHttp.client(null, "the token endpoint")) {
      idp.expiresIn = 300; // renewed 30 seconds early
      ClientCredentialsTokens t = tokens(http, idp, FakeTokenEndpoint.CLIENT_SECRET, clock);
      assertEquals("issued-1", t.token());
      assertEquals("issued-1", t.token());
      clock.forward(Duration.ofSeconds(269));
      assertEquals("issued-1", t.token());
      clock.forward(Duration.ofSeconds(1));
      assertEquals("issued-2", t.token());
      assertEquals(2, idp.requests.size());
      var sent = idp.requests.get(0);
      assertEquals(HttpPost.METHOD_NAME, sent.method());
      assertTrue(
          sent.contentType().startsWith(ContentType.APPLICATION_FORM_URLENCODED.getMimeType()));
      assertEquals(
          new ClientCredentialsTokens.TokenRequest(
              ClientCredentialsTokens.TokenRequest.CLIENT_CREDENTIALS,
              FakeTokenEndpoint.CLIENT_ID,
              FakeTokenEndpoint.CLIENT_SECRET),
          sent.form());
    }
  }

  @Test
  void aShortLivedTokenIsRenewedATenthOfItsLifetimeEarlyAndOneWithNoLifetimeIsNotKept()
      throws Exception {
    Hands clock = new Hands();
    try (FakeTokenEndpoint idp = new FakeTokenEndpoint();
        CloseableHttpClient http = SinkHttp.client(null, "the token endpoint")) {
      idp.expiresIn = 60; // renewed 6 seconds early
      ClientCredentialsTokens t = tokens(http, idp, FakeTokenEndpoint.CLIENT_SECRET, clock);
      assertEquals("issued-1", t.token());
      clock.forward(Duration.ofSeconds(53));
      assertEquals("issued-1", t.token());
      clock.forward(Duration.ofSeconds(1));
      assertEquals("issued-2", t.token());
      idp.queued.add(new FakeTokenEndpoint.Answer(200, "{\"access_token\":\"no-lifetime\"}"));
      clock.forward(Duration.ofSeconds(60));
      assertEquals("no-lifetime", t.token());
      assertEquals("issued-3", t.token());
    }
  }

  @Test
  void aProviderThatCannotAnswerNowIsRetryableAndARefusalIsNot() throws Exception {
    Hands clock = new Hands();
    try (FakeTokenEndpoint idp = new FakeTokenEndpoint();
        CloseableHttpClient http = SinkHttp.client(null, "the token endpoint")) {
      ClientCredentialsTokens t = tokens(http, idp, FakeTokenEndpoint.CLIENT_SECRET, clock);
      for (int status : new int[] {429, 500, 503}) {
        idp.queued.add(
            new FakeTokenEndpoint.Answer(status, "{\"error\":\"temporarily_unavailable\"}"));
        ClientCredentialsTokens.Unavailable u =
            assertThrows(ClientCredentialsTokens.Unavailable.class, t::token);
        assertTrue(u.retryable(), () -> status + ": " + u.getMessage());
        assertTrue(u.getMessage().contains("answered " + status), u.getMessage());
      }
      assertEquals("issued-1", t.token());

      ClientCredentialsTokens wrong = tokens(http, idp, "not-the-secret", new Hands());
      ClientCredentialsTokens.Unavailable refused =
          assertThrows(ClientCredentialsTokens.Unavailable.class, wrong::token);
      assertFalse(refused.retryable());
      assertTrue(
          refused.getMessage().contains("unauthorized_client (Invalid client credentials)"),
          refused.getMessage());
      assertFalse(refused.getMessage().contains("not-the-secret"), refused.getMessage());

      idp.queued.add(new FakeTokenEndpoint.Answer(200, "{\"token_type\":\"Bearer\"}"));
      ClientCredentialsTokens.Unavailable empty =
          assertThrows(ClientCredentialsTokens.Unavailable.class, wrong::token);
      assertFalse(empty.retryable());
      assertTrue(empty.getMessage().contains("without an access_token"), empty.getMessage());
    }
  }

  @Test
  void noAnswerAtAllIsRetryable() throws Exception {
    FakeTokenEndpoint idp = new FakeTokenEndpoint();
    String url = idp.url();
    idp.close();
    try (CloseableHttpClient http = SinkHttp.client(null, "the token endpoint")) {
      ClientCredentialsTokens t =
          new ClientCredentialsTokens(
              http,
              () -> url,
              () -> FakeTokenEndpoint.CLIENT_ID,
              () -> FakeTokenEndpoint.CLIENT_SECRET,
              new Hands());
      ClientCredentialsTokens.Unavailable u =
          assertThrows(ClientCredentialsTokens.Unavailable.class, t::token);
      assertTrue(u.retryable());
      assertTrue(u.getMessage().contains("did not answer"), u.getMessage());
    }
  }

  @Test
  void aRotatedSecretIsUsedForTheNextToken() throws Exception {
    Hands clock = new Hands();
    AtomicReference<String> secret = new AtomicReference<>("old-secret");
    try (FakeTokenEndpoint idp = new FakeTokenEndpoint();
        CloseableHttpClient http = SinkHttp.client(null, "the token endpoint")) {
      ClientCredentialsTokens t =
          new ClientCredentialsTokens(
              http, idp::url, () -> FakeTokenEndpoint.CLIENT_ID, secret::get, clock);
      assertThrows(ClientCredentialsTokens.Unavailable.class, t::token);
      secret.set(FakeTokenEndpoint.CLIENT_SECRET);
      assertEquals("issued-1", t.token());
    }
  }
}
