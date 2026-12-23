package com.forwardmeasure.dataprocessing.api;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Objects;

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

  static SchemaResolver standard(Path allowedRoot, SecretResolver secrets) {
    return new StandardSchemaResolver(allowedRoot, secrets, false);
  }

  static SchemaResolver standard(
      Path allowedRoot, SecretResolver secrets, boolean apicurioPlainHttp) {
    return new StandardSchemaResolver(allowedRoot, secrets, apicurioPlainHttp);
  }

  final class StandardSchemaResolver implements SchemaResolver {
    private final Path allowedRoot;
    private final SecretResolver secrets;
    private final boolean apicurioPlainHttp;
    private final HttpClient httpClient;

    StandardSchemaResolver(Path allowedRoot, SecretResolver secrets, boolean apicurioPlainHttp) {
      this.allowedRoot =
          allowedRoot == null ? null : allowedRoot.toAbsolutePath().normalize();
      this.secrets = Objects.requireNonNull(secrets, "secrets");
      this.apicurioPlainHttp = apicurioPlainHttp;
      this.httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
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
      if (segs.length < 5
          || !"groups".equals(segs[1])
          || !"artifacts".equals(segs[3])) {
        throw new IllegalArgumentException(
            "Invalid apicurio:// URI (expected apicurio://host/groups/<g>/artifacts/<a>[/versions/<v>]): "
                + schemaUrl);
      }
      String group = segs[2];
      String artifact = segs[4];
      String version =
          (segs.length >= 7 && "versions".equals(segs[5])) ? segs[6] : "branch=latest";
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
        HttpRequest.Builder req =
            HttpRequest.newBuilder(URI.create(fetchUrl)).timeout(Duration.ofSeconds(15)).GET();
        if (authSecretRef != null && !authSecretRef.isBlank()) {
          String token =
              SecretRef.isSecretRef(authSecretRef)
                  ? secrets.resolve(new SecretRef(authSecretRef))
                  : authSecretRef;
          req.header("Authorization", "Bearer " + token);
        }
        HttpResponse<String> resp =
            httpClient.send(req.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        if (resp.statusCode() != 200) {
          throw new IllegalStateException(
              "Failed to resolve schema " + canonicalUri + ": HTTP " + resp.statusCode());
        }
        String ct =
            resp.headers().firstValue("Content-Type").orElse(inferContentType(canonicalUri));
        return ResolvedSchema.of(canonicalUri, ct, resp.body());
      } catch (IOException | InterruptedException ex) {
        if (ex instanceof InterruptedException) {
          Thread.currentThread().interrupt();
        }
        throw new IllegalStateException("Failed to fetch schema " + canonicalUri, ex);
      }
    }

    private static String inferContentType(String url) {
      String lower = url.toLowerCase();
      if (lower.endsWith(".xml") || lower.endsWith(".xsd") || lower.endsWith(".xsl") || lower.endsWith(".xslt")) {
        return FdpEnvelope.XML;
      }
      if (lower.endsWith(".yaml") || lower.endsWith(".yml")) {
        return "application/yaml";
      }
      return FdpEnvelope.JSON;
    }
  }
}
