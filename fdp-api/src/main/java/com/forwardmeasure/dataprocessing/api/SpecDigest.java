package com.forwardmeasure.dataprocessing.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.forwardmeasure.core.api.ContractJson;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * Computes canonical SHA-256 digests for {@link PipelineSpec} admission and drift detection.
 *
 * <p>A spec that asks for {@link Backend#AUTO}, or names no backend, digests without the {@code
 * backend} member: it means what every spec meant before {@code backend} existed, so it keeps the
 * digest it had then and a retried launch of an earlier run still replays. A spec that names {@link
 * Backend#FLINK} or {@link Backend#SPARK} digests with it, so the same correlation ID with another
 * runner asked for is a different request.
 */
public final class SpecDigest {
  private static final ObjectMapper MAPPER =
      new ObjectMapper()
          .registerModule(new JavaTimeModule())
          .configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true)
          .configure(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS, false);

  private static final String BACKEND = ContractJson.name(PipelineSpec::backend);

  private SpecDigest() {}

  public static String sha256(PipelineSpec spec) {
    try {
      ObjectNode tree = MAPPER.valueToTree(spec);
      if (spec.backend() == null || spec.backend() == Backend.AUTO) {
        tree.remove(BACKEND);
      }
      byte[] canonical = MAPPER.writeValueAsBytes(tree);
      return sha256(canonical);
    } catch (Exception ex) {
      throw new IllegalStateException("Failed to canonicalize PipelineSpec", ex);
    }
  }

  public static String sha256(String text) {
    return sha256(text.getBytes(StandardCharsets.UTF_8));
  }

  public static String sha256(byte[] bytes) {
    try {
      MessageDigest md = MessageDigest.getInstance("SHA-256");
      return HexFormat.of().formatHex(md.digest(bytes));
    } catch (NoSuchAlgorithmException ex) {
      throw new IllegalStateException("SHA-256 unavailable", ex);
    }
  }
}
