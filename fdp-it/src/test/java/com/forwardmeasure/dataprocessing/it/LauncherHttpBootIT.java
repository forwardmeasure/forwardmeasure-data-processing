package com.forwardmeasure.dataprocessing.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.forwardmeasure.dataprocessing.migrations.FdpMigrationsMain;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.security.interfaces.RSAPublicKey;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Gate A (R01): Boots the ACTUAL packaged Quarkus, Spring Boot, and Micronaut launcher JARs as OS
 * subprocesses against real migrated PostgreSQL 17 (using a non-superuser runtime role {@code
 * fdp_app}) and a real RS256 OIDC/JWKS + AuthZEN HTTP server (zero Mockito, zero H2).
 *
 * <p>Exercises health probes (open), 401 (unauthenticated), 403 (AuthZEN deny), 503 (AuthZEN
 * unavailable), 400 (invalid spec), 200 ({@code /pipelines/validate}), 202 ({@code /pipeline-runs}
 * admit + idempotent replay + concurrent replay), 409 (changed fingerprint conflict), 200 ({@code
 * GET /pipeline-runs/{id}}), 404 (missing/other-tenant), and 204 ({@code POST
 * /pipeline-runs/{id}/cancel}), and verifies persisted rows live in {@code fdp.pipeline_run}.
 */
@Testcontainers(disabledWithoutDocker = true)
class LauncherHttpBootIT {

  @Container
  static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17-alpine");

  private static final ObjectMapper MAPPER = com.forwardmeasure.platform.api.JsonTrees.mapper();
  private static final String SIMPLE_YAML =
      """
      pipeline:
        transforms:
          - type: Create
            name: Seed
            config:
              elements:
                - {id: "001", country: "GB"}
      """;

  @TempDir Path tempDir;

  @Test
  void bootsAllThreePackagedLaunchersAgainstPostgresAndExercisesFullHttpContract()
      throws Exception {
    // 1. Migrate with admin role, then restrict runtime role fdp_app to non-superuser DML only
    FdpMigrationsMain.migrate(
        POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword(), "fdp");
    try (Connection conn =
            DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        Statement st = conn.createStatement()) {
      st.execute(
          "CREATE ROLE fdp_app LOGIN PASSWORD 'fdp_app_pw' NOSUPERUSER NOCREATEDB NOCREATEROLE");
      st.execute("GRANT USAGE ON SCHEMA fdp TO fdp_app");
      st.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA fdp TO fdp_app");
      st.execute("GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA fdp TO fdp_app");
    }

    // 2. Real RS256 OIDC + AuthZEN HTTP server (zero Mockito)
    KeyPair kp = generateRsa();
    AtomicReference<String> authzenMode = new AtomicReference<>("allow");
    HttpServer idp = startOidcAndAuthzenServer(kp, authzenMode);
    String issuer = "http://127.0.0.1:" + idp.getAddress().getPort();
    String jwksUrl = issuer + "/protocol/openid-connect/certs";

    Path root = locateRepoRoot();
    Path quarkusJar =
        root.resolve("fdp-deployments/launcher-quarkus/target/quarkus-app/quarkus-run.jar");
    Path springJar =
        root.resolve(
            "fdp-deployments/launcher-spring/target/fdp-launcher-spring-service-0.1.0-SNAPSHOT.jar");
    Path micronautJar =
        root.resolve(
            "fdp-deployments/launcher-micronaut/target/fdp-launcher-micronaut-service-0.1.0-SNAPSHOT-runnable.jar");

    String keycloakOrgId = UUID.randomUUID().toString();
    String tenantDid = "did:web:org-a.forwardmeasure.test";
    String tenantId =
        com.forwardmeasure.authzen.KeycloakOrganizationClaims.extract(
                Map.of(
                    "sub", "actor-a",
                    "organization",
                        Map.of(
                            "org-a",
                            Map.of("id", keycloakOrgId, "forwardmeasure.tenant-did", tenantDid)),
                    "resource_access",
                        Map.of("fdp-launcher", Map.of("roles", List.of("operator")))),
                "fdp-launcher")
            .tenantId()
            .value()
            .toString();
    String token =
        signJwt(
            kp,
            issuer,
            "fdp-launcher",
            "actor-a",
            keycloakOrgId,
            tenantDid,
            "org-a",
            List.of("operator"));

    try {
      verifyLauncher(
          "quarkus",
          quarkusJar,
          "/q/health/ready",
          List.of(
              "-Dmp.jwt.verify.issuer=" + issuer,
              "-Dmp.jwt.verify.publickey.location=" + jwksUrl,
              "-Dfdp.secrets.dir=" + tempDir,
              "-Dfdp.schemas.allowed-root=" + tempDir),
          issuer,
          tenantId,
          token,
          authzenMode);

      verifyLauncher(
          "spring",
          springJar,
          "/actuator/health",
          List.of(
              "-Dspring.security.oauth2.resourceserver.jwt.issuer-uri=" + issuer,
              "-Dspring.security.oauth2.resourceserver.jwt.jwk-set-uri=" + jwksUrl,
              "-Dfdp.secrets.dir=" + tempDir,
              "-Dfdp.schemas.allowed-root=" + tempDir),
          issuer,
          tenantId,
          token,
          authzenMode);

      verifyLauncher(
          "micronaut",
          micronautJar,
          "/health",
          List.of(
              "-Dmicronaut.security.token.jwt.signatures.jwks.local.url=" + jwksUrl,
              "-Dfdp.secrets.dir=" + tempDir,
              "-Dfdp.schemas.allowed-root=" + tempDir),
          issuer,
          tenantId,
          token,
          authzenMode);
    } finally {
      idp.stop(0);
    }
  }

  private void verifyLauncher(
      String name,
      Path jar,
      String healthPath,
      List<String> extraJvmArgs,
      String issuer,
      String tenantId,
      String token,
      AtomicReference<String> authzenMode)
      throws Exception {
    assertTrue(Files.exists(jar), "Missing packaged launcher artifact for " + name + ": " + jar);
    int port = freePort();
    String baseUrl = "http://127.0.0.1:" + port;
    String baseJdbc = POSTGRES.getJdbcUrl();
    String jdbcUrl = baseJdbc + (baseJdbc.contains("?") ? "&" : "?") + "currentSchema=fdp";

    List<String> cmd = new java.util.ArrayList<>();
    cmd.add(ProcessHandle.current().info().command().orElse("java"));
    cmd.addAll(extraJvmArgs);
    cmd.add("-jar");
    cmd.add(jar.toString());

    Path logFile = tempDir.resolve("launcher-" + name + ".log");
    ProcessBuilder pb = new ProcessBuilder(cmd);
    pb.redirectErrorStream(true);
    pb.redirectOutput(logFile.toFile());
    Map<String, String> env = pb.environment();
    env.put("FDP_HTTP_PORT", String.valueOf(port));
    env.put("FDP_DB_JDBC_URL", jdbcUrl);
    env.put("FDP_DB_HOST", POSTGRES.getHost());
    env.put("FDP_DB_PORT", String.valueOf(POSTGRES.getMappedPort(5432)));
    env.put("FDP_DB_SCHEMA", "fdp");
    env.put("DB_USERNAME", "fdp_app");
    env.put("DB_PASSWORD", "fdp_app_pw");
    env.put("FDP_AUTHZEN_ISSUER", issuer);
    env.put("FDP_AUTHZEN_CLIENT_ID", "fdp-launcher");
    env.put("AUTHZEN_CLIENT_SECRET", "test-secret");
    env.put("FDP_AUTHZEN_ORG_CLIENT_ID", "fdp-launcher");

    Process proc = pb.start();
    HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
    try {
      waitForHealth(http, baseUrl + healthPath, proc, logFile, name);

      // 1. Unauthenticated API call MUST return 401
      HttpResponse<String> unauth =
          http.send(
              HttpRequest.newBuilder(URI.create(baseUrl + "/pipelines/validate"))
                  .header("Content-Type", "application/json")
                  .POST(HttpRequest.BodyPublishers.ofString("{}"))
                  .build(),
              HttpResponse.BodyHandlers.ofString());
      assertEquals(401, unauth.statusCode(), name + " unauth expected 401, got " + unauth.body());

      String specJson = buildSpecJson(tenantId, 2, SIMPLE_YAML);
      String launchJson =
          MAPPER.writeValueAsString(
              Map.of("correlation_id", name + "-corr-1", "spec", MAPPER.readTree(specJson)));

      // 2. AuthZEN allow -> validate 200
      authzenMode.set("allow");
      HttpResponse<String> validateOk =
          http.send(
              authPost(baseUrl + "/pipelines/validate", token, specJson),
              HttpResponse.BodyHandlers.ofString());
      assertEquals(200, validateOk.statusCode(), name + " validate: " + validateOk.body());

      // 3. Invalid spec -> 400
      String badSpecJson = buildSpecJson(tenantId, 0, SIMPLE_YAML);
      HttpResponse<String> validateBad =
          http.send(
              authPost(baseUrl + "/pipelines/validate", token, badSpecJson),
              HttpResponse.BodyHandlers.ofString());
      assertEquals(400, validateBad.statusCode(), name + " bad spec: " + validateBad.body());

      // 4. Launch -> 202, then concurrent replay -> both 202 same run_id
      HttpResponse<String> admit1 =
          http.send(
              authPost(baseUrl + "/pipeline-runs", token, launchJson),
              HttpResponse.BodyHandlers.ofString());
      assertEquals(202, admit1.statusCode(), name + " admit: " + admit1.body());
      String runId = MAPPER.readTree(admit1.body()).path("run_id").asText();
      assertTrue(!runId.isBlank(), name + " blank run_id: " + admit1.body());

      String raceCorr = name + "-race-" + UUID.randomUUID();
      String raceBody =
          MAPPER.writeValueAsString(
              Map.of("correlation_id", raceCorr, "spec", MAPPER.readTree(specJson)));
      try (var pool = Executors.newFixedThreadPool(2)) {
        Callable<HttpResponse<String>> call =
            () ->
                http.send(
                    authPost(baseUrl + "/pipeline-runs", token, raceBody),
                    HttpResponse.BodyHandlers.ofString());
        Future<HttpResponse<String>> f1 = pool.submit(call);
        Future<HttpResponse<String>> f2 = pool.submit(call);
        HttpResponse<String> r1 = f1.get();
        HttpResponse<String> r2 = f2.get();
        assertEquals(202, r1.statusCode(), name + " race r1: " + r1.body());
        assertEquals(202, r2.statusCode(), name + " race r2: " + r2.body());
        assertEquals(
            MAPPER.readTree(r1.body()).path("run_id").asText(),
            MAPPER.readTree(r2.body()).path("run_id").asText(),
            name + " concurrent replay produced two different run_ids");
      }

      // 5. Same correlation_id with changed parallelism -> 409
      String conflictBody =
          MAPPER.writeValueAsString(
              Map.of(
                  "correlation_id",
                  name + "-corr-1",
                  "spec",
                  MAPPER.readTree(buildSpecJson(tenantId, 4, SIMPLE_YAML))));
      HttpResponse<String> conflict =
          http.send(
              authPost(baseUrl + "/pipeline-runs", token, conflictBody),
              HttpResponse.BodyHandlers.ofString());
      assertEquals(409, conflict.statusCode(), name + " conflict: " + conflict.body());

      // 6. GET run -> 200, missing -> 404
      HttpResponse<String> getOk =
          http.send(
              HttpRequest.newBuilder(URI.create(baseUrl + "/pipeline-runs/" + runId))
                  .header("Authorization", "Bearer " + token)
                  .GET()
                  .build(),
              HttpResponse.BodyHandlers.ofString());
      assertEquals(200, getOk.statusCode(), name + " get: " + getOk.body());
      assertEquals("ACCEPTED", MAPPER.readTree(getOk.body()).path("state").asText());

      HttpResponse<String> getMissing =
          http.send(
              HttpRequest.newBuilder(URI.create(baseUrl + "/pipeline-runs/" + UUID.randomUUID()))
                  .header("Authorization", "Bearer " + token)
                  .GET()
                  .build(),
              HttpResponse.BodyHandlers.ofString());
      assertEquals(404, getMissing.statusCode(), name + " missing: " + getMissing.body());

      // 7. Cancel -> 204
      HttpResponse<String> cancel =
          http.send(
              HttpRequest.newBuilder(URI.create(baseUrl + "/pipeline-runs/" + runId + "/cancel"))
                  .header("Authorization", "Bearer " + token)
                  .POST(HttpRequest.BodyPublishers.noBody())
                  .build(),
              HttpResponse.BodyHandlers.ofString());
      assertEquals(204, cancel.statusCode(), name + " cancel: " + cancel.body());

      // 8. Verify row really persisted in fdp.pipeline_run
      try (Connection conn =
              DriverManager.getConnection(
                  POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
          Statement st = conn.createStatement();
          ResultSet rs =
              st.executeQuery(
                  "SELECT state, tenant_id FROM fdp.pipeline_run WHERE uuid = '" + runId + "'")) {
        assertTrue(rs.next(), name + " row missing from fdp.pipeline_run");
        assertEquals("CANCELLED", rs.getString(1));
        assertEquals(tenantId, rs.getString(2));
      }

      // 9. AuthZEN deny -> 403, unavailable -> 503 (use fresh correlation IDs to bypass decision
      // cache)
      authzenMode.set("deny");
      String denyBody =
          MAPPER.writeValueAsString(
              Map.of(
                  "correlation_id",
                  name + "-deny-" + UUID.randomUUID(),
                  "spec",
                  MAPPER.readTree(specJson)));
      HttpResponse<String> denied =
          http.send(
              authPost(baseUrl + "/pipeline-runs", token, denyBody),
              HttpResponse.BodyHandlers.ofString());
      assertEquals(403, denied.statusCode(), name + " deny: " + denied.body());

      authzenMode.set("unavailable");
      String downBody =
          MAPPER.writeValueAsString(
              Map.of(
                  "correlation_id",
                  name + "-down-" + UUID.randomUUID(),
                  "spec",
                  MAPPER.readTree(specJson)));
      HttpResponse<String> down =
          http.send(
              authPost(baseUrl + "/pipeline-runs", token, downBody),
              HttpResponse.BodyHandlers.ofString());
      assertEquals(503, down.statusCode(), name + " unavailable: " + down.body());
    } catch (Throwable t) {
      String logs = Files.exists(logFile) ? Files.readString(logFile) : "<no logs>";
      String interesting =
          logs.lines()
              .filter(
                  l ->
                      l.contains("ERROR")
                          || l.contains("Exception")
                          || l.contains("Caused by")
                          || l.contains("Servlet.service")
                          || l.contains("SEVERE"))
              .limit(40)
              .reduce("", (a, b) -> a + "\n" + b);
      String tail = logs.length() > 1500 ? logs.substring(logs.length() - 1500) : logs;
      throw new AssertionError(
          "Launcher '"
              + name
              + "' failed: "
              + t.getMessage()
              + "\n--- ERRORS ---"
              + interesting
              + "\n--- TAIL ---\n"
              + tail,
          t);
    } finally {
      proc.destroyForcibly();
      proc.waitFor();
    }
  }

  private static String buildSpecJson(String tenantId, int parallelism, String yaml)
      throws Exception {
    Map<String, Object> spec = new LinkedHashMap<>();
    spec.put("api_version", FdpPlanner.API_VERSION);
    spec.put("name", "gate-a-smoke");
    spec.put("tenant_id", tenantId);
    spec.put("execution_mode", "BOUNDED");
    spec.put("delivery", "AT_LEAST_ONCE");
    spec.put(
        "errors",
        Map.of("output", "dlq", "max_error_ratio", 0.0, "include_offending_value", false));
    spec.put("parallelism", parallelism);
    spec.put("pipeline_yaml", yaml);
    return MAPPER.writeValueAsString(spec);
  }

  private static HttpRequest authPost(String url, String token, String body) {
    return HttpRequest.newBuilder(URI.create(url))
        .header("Authorization", "Bearer " + token)
        .header("Content-Type", "application/json")
        .timeout(Duration.ofSeconds(10))
        .POST(HttpRequest.BodyPublishers.ofString(body))
        .build();
  }

  private static void waitForHealth(
      HttpClient http, String url, Process proc, Path logFile, String name) {
    org.awaitility.Awaitility.await("health on " + name + " at " + url)
        .atMost(Duration.ofSeconds(45))
        .pollInterval(Duration.ofMillis(500))
        .until(
            () -> {
              if (!proc.isAlive()) {
                String logs = Files.exists(logFile) ? Files.readString(logFile) : "<no logs>";
                throw new IllegalStateException(
                    name + " exited early with code " + proc.exitValue() + ":\n" + logs);
              }
              try {
                HttpResponse<String> r =
                    http.send(
                        HttpRequest.newBuilder(URI.create(url))
                            .timeout(Duration.ofSeconds(2))
                            .GET()
                            .build(),
                        HttpResponse.BodyHandlers.ofString());
                return r.statusCode() == 200;
              } catch (Exception ignored) {
                System.getLogger(LauncherHttpBootIT.class.getName())
                    .log(System.Logger.Level.DEBUG, "Retrying readiness probe", ignored);
                return false;
              }
            });
  }

  private static int freePort() throws IOException {
    try (ServerSocket s = new ServerSocket(0)) {
      return s.getLocalPort();
    }
  }

  private static Path locateRepoRoot() {
    Path cur = Path.of("").toAbsolutePath();
    while (cur != null) {
      if (Files.exists(cur.resolve("fdp-deployments/launcher-quarkus"))) {
        return cur;
      }
      cur = cur.getParent();
    }
    throw new IllegalStateException(
        "Cannot locate FDP repository root from " + Path.of("").toAbsolutePath());
  }

  private static KeyPair generateRsa() throws Exception {
    KeyPairGenerator kpg = KeyPairGenerator.getInstance("RSA");
    kpg.initialize(2048);
    return kpg.generateKeyPair();
  }

  private static HttpServer startOidcAndAuthzenServer(KeyPair kp, AtomicReference<String> mode)
      throws IOException {
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    int port = server.getAddress().getPort();
    String issuer = "http://127.0.0.1:" + port;
    RSAPublicKey pub = (RSAPublicKey) kp.getPublic();
    String n = b64uUnsigned(pub.getModulus());
    String e = b64uUnsigned(pub.getPublicExponent());
    String jwks =
        MAPPER.writeValueAsString(
            Map.of(
                "keys",
                List.of(
                    Map.of(
                        "kty", "RSA",
                        "kid", "fdp-test-key",
                        "use", "sig",
                        "alg", "RS256",
                        "n", n,
                        "e", e))));
    String discovery =
        MAPPER.writeValueAsString(
            Map.of(
                "issuer",
                issuer,
                "jwks_uri",
                issuer + "/protocol/openid-connect/certs",
                "token_endpoint",
                issuer + "/protocol/openid-connect/token",
                "id_token_signing_alg_values_supported",
                List.of("RS256")));
    server.createContext("/.well-known/openid-configuration", ex -> sendJson(ex, 200, discovery));
    server.createContext("/protocol/openid-connect/certs", ex -> sendJson(ex, 200, jwks));
    server.createContext(
        "/protocol/openid-connect/token",
        ex ->
            sendJson(
                ex,
                200,
                "{\"access_token\":\"svc-token\",\"token_type\":\"Bearer\",\"expires_in\":300}"));
    server.createContext(
        "/authzen/access/v1/evaluation",
        ex -> {
          byte[] reqBody = ex.getRequestBody().readAllBytes();
          String reqCorr = ex.getRequestHeaders().getFirst("X-Request-Id");
          String reqIdHeader = ex.getRequestHeaders().getFirst("X-Correlation-Id");
          JsonNode parsed =
              reqBody.length > 0 ? MAPPER.readTree(reqBody) : MAPPER.createObjectNode();
          String bodyCorr = parsed.path("context").path("correlation_id").asText("");
          String corr = !bodyCorr.isBlank() ? bodyCorr : (reqCorr != null ? reqCorr : reqIdHeader);
          if (corr != null && !corr.isBlank()) {
            ex.getResponseHeaders().set("X-Request-Id", corr);
            ex.getResponseHeaders().set("X-Correlation-Id", corr);
          }
          String m = mode.get();
          if ("unavailable".equals(m)) {
            sendJson(ex, 503, "{\"error\":\"pdp_down\"}");
          } else {
            boolean decision = !"deny".equals(m);
            Map<String, Object> resp = new LinkedHashMap<>();
            resp.put("decision", decision);
            if (corr != null && !corr.isBlank()) {
              resp.put("context", Map.of("correlation_id", corr));
            }
            sendJson(ex, 200, MAPPER.writeValueAsString(resp));
          }
        });
    server.start();
    return server;
  }

  private static String signJwt(
      KeyPair kp,
      String issuer,
      String clientId,
      String sub,
      String orgId,
      String tenantDid,
      String orgAlias,
      List<String> roles)
      throws Exception {
    long now = Instant.now().getEpochSecond();
    String header =
        b64u(MAPPER.writeValueAsBytes(Map.of("alg", "RS256", "typ", "JWT", "kid", "fdp-test-key")));
    Map<String, Object> claims = new LinkedHashMap<>();
    claims.put("iss", issuer);
    claims.put("sub", sub);
    claims.put("aud", clientId);
    claims.put("iat", now);
    claims.put("exp", now + 3600);
    claims.put(
        "organization",
        Map.of(orgAlias, Map.of("id", orgId, "forwardmeasure.tenant-did", tenantDid)));
    claims.put("resource_access", Map.of(clientId, Map.of("roles", roles)));
    String payload = b64u(MAPPER.writeValueAsBytes(claims));
    String signingInput = header + "." + payload;
    Signature sig = Signature.getInstance("SHA256withRSA");
    sig.initSign(kp.getPrivate());
    sig.update(signingInput.getBytes(StandardCharsets.US_ASCII));
    return signingInput + "." + b64u(sig.sign());
  }

  private static void sendJson(HttpExchange ex, int status, String body) throws IOException {
    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
    ex.getResponseHeaders().set("Content-Type", "application/json");
    ex.sendResponseHeaders(status, bytes.length);
    try (OutputStream out = ex.getResponseBody()) {
      out.write(bytes);
    }
  }

  private static String b64u(byte[] bytes) {
    return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
  }

  private static String b64uUnsigned(BigInteger bi) {
    byte[] raw = bi.toByteArray();
    if (raw.length > 1 && raw[0] == 0) {
      byte[] trimmed = new byte[raw.length - 1];
      System.arraycopy(raw, 1, trimmed, 0, trimmed.length);
      return b64u(trimmed);
    }
    return b64u(raw);
  }
}
