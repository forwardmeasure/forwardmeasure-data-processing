package com.forwardmeasure.dataprocessing.api;

import java.util.Objects;

/**
 * Reference to an external secret (e.g. {@code secret://tenant/postgres}). Credentials are never
 * embedded directly in pipeline YAML, compiled plans, or Kubernetes manifests.
 */
public record SecretRef(String uri) {
  public static final String SCHEME = "secret://";

  public SecretRef {
    Objects.requireNonNull(uri, "secret uri");
    if (!uri.startsWith(SCHEME) || uri.length() <= SCHEME.length()) {
      throw new IllegalArgumentException(
          "SecretRef must start with '" + SCHEME + "', got: " + uri);
    }
  }

  public String path() {
    return uri.substring(SCHEME.length());
  }

  public static boolean isSecretRef(String value) {
    return value != null && value.startsWith(SCHEME);
  }
}
