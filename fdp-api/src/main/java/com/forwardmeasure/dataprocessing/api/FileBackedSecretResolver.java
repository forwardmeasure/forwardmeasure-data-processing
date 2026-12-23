package com.forwardmeasure.dataprocessing.api;

import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;

/**
 * Production {@link SecretResolver} reading secret values strictly from mounted files confined to
 * an allowlisted root directory (e.g. Kubernetes projected Secret volumes / External Secrets
 * Operator mounts). Never caches or embeds secret values inside serialized job graphs — only the
 * root directory path is serialized.
 */
public final class FileBackedSecretResolver implements SecretResolver, Serializable {
  private static final long serialVersionUID = 1L;

  private final String rootDir;

  public FileBackedSecretResolver(Path secretsRoot) {
    Objects.requireNonNull(secretsRoot, "secretsRoot");
    this.rootDir = secretsRoot.toAbsolutePath().normalize().toString();
  }

  public static FileBackedSecretResolver of(Path secretsRoot) {
    return new FileBackedSecretResolver(secretsRoot);
  }

  @Override
  public String resolve(SecretRef ref) {
    Objects.requireNonNull(ref, "ref");
    Path root = Path.of(rootDir).toAbsolutePath().normalize();
    Path target = root.resolve(ref.path()).normalize();
    if (!target.startsWith(root)) {
      throw new SecurityException("Secret path escapes secretsRoot (" + root + "): " + ref.uri());
    }
    try {
      return Files.readString(target, StandardCharsets.UTF_8).trim();
    } catch (IOException ex) {
      throw new IllegalArgumentException("Secret file not found for ref: " + ref.uri(), ex);
    }
  }

  public String rootDir() {
    return rootDir;
  }
}
