package com.forwardmeasure.dataprocessing.api;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;

/**
 * Plan-time resolved external schema document with its canonical SHA-256 digest. Pinned into {@code
 * FdpExecutionPlan.schemaDigests()} so schema evolution triggers explicit operator drift instead of
 * silent runtime mismatch.
 */
public record ResolvedSchema(String uri, String contentType, String content, String sha256)
    implements Serializable {

  public ResolvedSchema {
    Objects.requireNonNull(uri, "uri");
    Objects.requireNonNull(content, "content");
    contentType = (contentType == null || contentType.isBlank()) ? FdpEnvelope.JSON : contentType;
    sha256 = (sha256 == null || sha256.isBlank()) ? sha256Hex(content) : sha256;
  }

  public static ResolvedSchema of(String uri, String contentType, String content) {
    return new ResolvedSchema(uri, contentType, content, sha256Hex(content));
  }

  public static String sha256Hex(String content) {
    try {
      MessageDigest md = MessageDigest.getInstance("SHA-256");
      return HexFormat.of().formatHex(md.digest(content.getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException ex) {
      throw new IllegalStateException("SHA-256 unavailable", ex);
    }
  }
}
