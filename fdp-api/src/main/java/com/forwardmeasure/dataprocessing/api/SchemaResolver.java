package com.forwardmeasure.dataprocessing.api;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Objects;
import java.util.Set;

/**
 * Pluggable SPI resolving external {@code input_schema_url} / {@code output_schema_url} references
 * at plan time so digests can be pinned and workers never hammer schema stores on startup.
 *
 * <p>Default implementation ({@link #standard(Path, SecretResolver)}) supports:
 *
 * <ul>
 *   <li>{@code file://} — strictly confined within an allowlisted root directory
 *   <li>{@code classpath://} — loads read-only classpath schema resources
 *   <li>{@code http://} / {@code https://} — JDK {@link HttpClient} with optional {@code secret://}
 *       bearer token
 *   <li>{@code apicurio://} — Apicurio Registry v3 REST API ({@code
 *       apicurio://host:port/groups/<g>/artifacts/<a>[/versions/<v>]})
 * </ul>
 */
@FunctionalInterface
public interface SchemaResolver {

  ResolvedSchema resolve(String schemaUrl);

  default ResolvedSchema resolve(String schemaUrl, String authSecretRef) {
    return resolve(schemaUrl);
  }

  public static final int MAX_SCHEMA_BYTES = 10 * 1024 * 1024;

  static SchemaResolver standard(Path allowedRoot, SecretResolver secrets) {
    return new StandardSchemaResolver(allowedRoot, secrets, false, Set.of());
  }

  static SchemaResolver standard(
      Path allowedRoot, SecretResolver secrets, boolean apicurioPlainHttp) {
    return new StandardSchemaResolver(allowedRoot, secrets, apicurioPlainHttp, Set.of());
  }

  static SchemaResolver standard(
      Path allowedRoot,
      SecretResolver secrets,
      boolean apicurioPlainHttp,
      Set<String> allowedHosts) {
    return new StandardSchemaResolver(allowedRoot, secrets, apicurioPlainHttp, allowedHosts);
  }

  final class StandardSchemaResolver implements SchemaResolver {
    private final Path allowedRoot;
    private final SecretResolver secrets;
    private final boolean apicurioPlainHttp;
    private final Set<String> allowedHosts;
    private final HttpClient httpClient;

    StandardSchemaResolver(
        Path allowedRoot,
        SecretResolver secrets,
        boolean apicurioPlainHttp,
        Set<String> allowedHosts) {
      this.allowedRoot = allowedRoot == null ? null : allowedRoot.toAbsolutePath().normalize();
      this.secrets = Objects.requireNonNull(secrets, "secrets");
      this.apicurioPlainHttp = apicurioPlainHttp;
      this.allowedHosts = allowedHosts == null ? Set.of() : Set.copyOf(allowedHosts);
      this.httpClient =
          HttpClient.newBuilder()
              .followRedirects(HttpClient.Redirect.NEVER)
              .connectTimeout(Duration.ofSeconds(10))
              .build();
    }

    @Override
    public ResolvedSchema resolve(String schemaUrl) {
      return resolve(schemaUrl, null);
    }

    @Override
    public ResolvedSchema resolve(String schemaUrl, String authSecretRef) {
      if (schemaUrl == null || schemaUrl.isBlank()) {
        throw new IllegalArgumentException("schemaUrl must be non-blank");
      }
      if (schemaUrl.startsWith("file://")) {
        return resolveFile(schemaUrl);
      }
      if (schemaUrl.startsWith("classpath://")) {
        return resolveClasspath(schemaUrl);
      }
      if (schemaUrl.startsWith("apicurio://")) {
        return resolveApicurio(schemaUrl, authSecretRef);
      }
      if (schemaUrl.startsWith("https://") || schemaUrl.startsWith("http://")) {
        return resolveHttp(schemaUrl, authSecretRef);
      }
      throw new IllegalArgumentException("Unsupported schema URL scheme: " + schemaUrl);
    }

    private ResolvedSchema resolveFile(String schemaUrl) {
      if (allowedRoot == null) {
        throw new SecurityException("file:// schema resolution is disabled (no allowedRoot)");
      }
      Path target = Path.of(URI.create(schemaUrl)).toAbsolutePath().normalize();
      if (!target.startsWith(allowedRoot)) {
        throw new SecurityException("Schema path escapes allowed root: " + schemaUrl);
      }
      try {
        String content = Files.readString(target, StandardCharsets.UTF_8);
        return ResolvedSchema.of(schemaUrl, inferContentType(schemaUrl), content);
      } catch (IOException ex) {
        throw new IllegalArgumentException("Cannot read schema file: " + schemaUrl, ex);
      }
    }

    private ResolvedSchema resolveClasspath(String schemaUrl) {
      String resource = schemaUrl.substring("classpath://".length());
      try (InputStream in = SchemaResolver.class.getClassLoader().getResourceAsStream(resource)) {
        if (in == null) {
          throw new IllegalArgumentException("Classpath schema resource not found: " + resource);
        }
        String content = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        return ResolvedSchema.of(schemaUrl, inferContentType(schemaUrl), content);
      } catch (IOException ex) {
        throw new IllegalArgumentException("Cannot read classpath schema: " + schemaUrl, ex);
      }
    }

    /**
     * Resolves {@code apicurio://<authority>/groups/<group>/artifacts/<artifact>[/versions/<ver>]}
     * against the Apicurio Registry v3 REST API. When {@code /versions/<ver>} is omitted, resolves
     * {@code branch=latest}.
     */
    private ResolvedSchema resolveApicurio(String schemaUrl, String authSecretRef) {
      URI parsed = URI.create(schemaUrl);
      String path = parsed.getPath();
      String[] segs = path.split("/");
      // Expected: "", "groups", <g>, "artifacts", <a> [, "versions", <v>]
      if (segs.length < 5 || !"groups".equals(segs[1]) || !"artifacts".equals(segs[3])) {
        throw new IllegalArgumentException(
            "Invalid apicurio:// URI (expected"
                + " apicurio://host/groups/<g>/artifacts/<a>[/versions/<v>]): "
                + schemaUrl);
      }
      String group = URLEncoder.encode(segs[2], StandardCharsets.UTF_8);
      String artifact = URLEncoder.encode(segs[4], StandardCharsets.UTF_8);
      String version =
          (segs.length >= 7 && "versions".equals(segs[5]))
              ? URLEncoder.encode(segs[6], StandardCharsets.UTF_8)
              : "branch=latest";
      String scheme = apicurioPlainHttp ? "http" : "https";
      String authority = parsed.getAuthority();
      String restUrl =
          scheme
              + "://"
              + authority
              + "/apis/registry/v3/groups/"
              + group
              + "/artifacts/"
              + artifact
              + "/versions/"
              + version
              + "/content";
      return resolveHttp(restUrl, authSecretRef, schemaUrl);
    }

    private ResolvedSchema resolveHttp(String url, String authSecretRef) {
      return resolveHttp(url, authSecretRef, url);
    }

    private ResolvedSchema resolveHttp(String fetchUrl, String authSecretRef, String canonicalUri) {
      try {
        URI uri = URI.create(fetchUrl);
        String host = uri.getHost();
        if (host == null || host.isBlank()) {
          throw new IllegalArgumentException("Schema URL missing host: " + canonicalUri);
        }
        if ("169.254.169.254".equals(host) || "metadata.google.internal".equalsIgnoreCase(host)) {
          throw new SecurityException("Schema host forbidden (metadata endpoint): " + host);
        }
        if (!allowedHosts.isEmpty() && !allowedHosts.contains(host)) {
          throw new SecurityException("Schema host not in allowlist: " + host);
        }
        HttpRequest.Builder req = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(15)).GET();
        if (authSecretRef != null && !authSecretRef.isBlank()) {
          if (!SecretRef.isSecretRef(authSecretRef)) {
            throw new IllegalArgumentException(
                "schema_auth_secret must be a secret:// reference (literal tokens forbidden)");
          }
          String token = secrets.resolve(new SecretRef(authSecretRef));
          req.header("Authorization", "Bearer " + token);
        }
        HttpResponse<byte[]> resp =
            httpClient.send(req.build(), HttpResponse.BodyHandlers.ofByteArray());
        if (resp.statusCode() != 200) {
          throw new IllegalStateException(
              "Failed to resolve schema " + canonicalUri + ": HTTP " + resp.statusCode());
        }
        byte[] bodyBytes = resp.body();
        if (bodyBytes.length > MAX_SCHEMA_BYTES) {
          throw new IllegalArgumentException(
              "Schema response exceeds max size (" + MAX_SCHEMA_BYTES + " bytes): " + canonicalUri);
        }
        String ct =
            resp.headers().firstValue("Content-Type").orElse(inferContentType(canonicalUri));
        return ResolvedSchema.of(canonicalUri, ct, new String(bodyBytes, StandardCharsets.UTF_8));
      } catch (IOException | InterruptedException ex) {
        if (ex instanceof InterruptedException) {
          Thread.currentThread().interrupt();
        }
        throw new IllegalStateException("Failed to fetch schema " + canonicalUri, ex);
      }
    }

    private static String inferContentType(String url) {
      String lower = url.toLowerCase();
      if (lower.endsWith(".xml")
          || lower.endsWith(".xsd")
          || lower.endsWith(".xsl")
          || lower.endsWith(".xslt")) {
        return FdpEnvelope.XML;
      }
      if (lower.endsWith(".yaml") || lower.endsWith(".yml")) {
        return "application/yaml";
      }
      return FdpEnvelope.JSON;
    }
  }
}
