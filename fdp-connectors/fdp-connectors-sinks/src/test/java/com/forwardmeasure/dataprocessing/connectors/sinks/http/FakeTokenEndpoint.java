package com.forwardmeasure.dataprocessing.connectors.sinks.http;

import com.forwardmeasure.core.api.ContractJson;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedDeque;
import org.apache.hc.core5.http.HttpHeaders;

/**
 * An OAuth 2.0 token endpoint on the loopback interface: it answers the client credentials grant of
 * the one client it knows with numbered tokens ({@code issued-1}, {@code issued-2}, ...), and plays
 * back any answers queued first.
 */
public final class FakeTokenEndpoint implements AutoCloseable {

  public static final String CLIENT_ID = "fdp-itineris";
  public static final String CLIENT_SECRET = "synthetic-client-secret";

  public record Answer(int status, String body) {}

  public final HttpServer server;

  /** A request the endpoint was sent: its method, its content type and its form. */
  public record Sent(
      String method, String contentType, ClientCredentialsTokens.TokenRequest form) {}

  public final List<Sent> requests = Collections.synchronizedList(new ArrayList<>());
  public final Deque<Answer> queued = new ConcurrentLinkedDeque<>();
  public volatile long expiresIn = 300;
  private int issued;

  public FakeTokenEndpoint() throws IOException {
    server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext("/realms/tenant/protocol/openid-connect/token", this::handle);
    server.start();
  }

  public String url() {
    return "http://127.0.0.1:"
        + server.getAddress().getPort()
        + "/realms/tenant/protocol/openid-connect/token";
  }

  private synchronized void handle(HttpExchange ex) throws IOException {
    Map<String, Object> fields = new LinkedHashMap<>();
    String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
    for (String pair : body.split("&")) {
      int eq = pair.indexOf('=');
      if (eq > 0)
        fields.put(
            URLDecoder.decode(pair.substring(0, eq), StandardCharsets.UTF_8),
            URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8));
    }
    ClientCredentialsTokens.TokenRequest form =
        ContractJson.fromMembers(fields, ClientCredentialsTokens.TokenRequest.class);
    requests.add(
        new Sent(
            ex.getRequestMethod(),
            String.valueOf(ex.getRequestHeaders().getFirst(HttpHeaders.CONTENT_TYPE)),
            form));
    Answer answer = queued.poll();
    if (answer == null) {
      if (!ClientCredentialsTokens.TokenRequest.CLIENT_CREDENTIALS.equals(form.grantType()))
        answer = new Answer(400, error("unsupported_grant_type", null));
      else if (!CLIENT_ID.equals(form.clientId()) || !CLIENT_SECRET.equals(form.clientSecret()))
        answer = new Answer(401, error("unauthorized_client", "Invalid client credentials"));
      else
        answer =
            new Answer(
                200,
                ContractJson.write(
                        new ClientCredentialsTokens.TokenAnswer("issued-" + (++issued), expiresIn))
                    .toString());
    }
    byte[] out = answer.body().getBytes(StandardCharsets.UTF_8);
    ex.getResponseHeaders().add("Content-Type", "application/json");
    ex.sendResponseHeaders(answer.status(), out.length);
    ex.getResponseBody().write(out);
    ex.close();
  }

  /** A token endpoint's refusal (RFC 6749 section 5.2); {@code description} may be null. */
  public static String error(String code, String description) {
    return ContractJson.write(new ClientCredentialsTokens.TokenError(code, description)).toString();
  }

  @Override
  public void close() {
    server.stop(0);
  }
}
