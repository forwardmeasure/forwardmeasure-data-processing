package com.forwardmeasure.dataprocessing.api;

import java.io.Serializable;
import java.util.Map;

/**
 * Resolves {@link SecretRef} URIs at runtime only — never embeds resolved credentials in YAML,
 * compiled plans, or Kubernetes manifests.
 */
@FunctionalInterface
public interface SecretResolver extends Serializable {
  String resolve(SecretRef ref);

  static SecretResolver fromMap(Map<String, String> values) {
    Map<String, String> snapshot = Map.copyOf(values);
    return ref -> {
      String found = snapshot.get(ref.uri());
      if (found == null) {
        found = snapshot.get(ref.path());
      }
      if (found == null) {
        throw new IllegalArgumentException("Secret not found for ref: " + ref.uri());
      }
      return found;
    };
  }
}
