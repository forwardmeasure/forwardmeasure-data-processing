package com.forwardmeasure.dataprocessing.api;

import java.io.Serializable;
import java.util.Map;
import java.util.Objects;

/**
 * Canonical interchange envelope carrying an explicit {@code contentType} so pipelines can freely
 * mix JSON, JSONL, XML, delimited text, and binary payloads without forcing lossy double-encoding.
 */
public record FdpEnvelope(
    String id,
    String sourceKey,
    String contentType,
    String payload,
    Map<String, String> metadata)
    implements Serializable {

  public static final String JSON = "application/json";
  public static final String JSONL = "application/x-ndjson";
  public static final String XML = "application/xml";
  public static final String DELIMITED = "text/csv";
  public static final String OCTET_STREAM = "application/octet-stream";

  public FdpEnvelope {
    Objects.requireNonNull(contentType, "contentType");
    Objects.requireNonNull(payload, "payload");
    id = id == null ? "" : id;
    sourceKey = sourceKey == null ? "" : sourceKey;
    metadata = metadata == null ? Map.of() : Map.copyOf(metadata);
  }
}
