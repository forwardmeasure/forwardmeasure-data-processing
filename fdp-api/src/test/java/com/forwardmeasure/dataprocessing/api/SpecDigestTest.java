package com.forwardmeasure.dataprocessing.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import org.junit.jupiter.api.Test;

/**
 * The spec digest with a backend: AUTO keeps every existing digest; FLINK or SPARK is part of it.
 */
final class SpecDigestTest {

  /**
   * The digest of {@link #spec} computed by the PipelineSpec of before this change (no backend
   * component), with the same SpecDigest: replays of existing correlation ids must still match.
   */
  private static final String DIGEST_BEFORE_BACKEND =
      "4a4bff80662faa1da8b9b05cb6c362de3a1646f46515feb209976c4ac6cae092";

  private static PipelineSpec spec(Backend backend) {
    return new PipelineSpec(
        "fdp.forwardmeasure.com/v1alpha1",
        "orders",
        "tenant-a",
        ExecutionMode.BOUNDED,
        DeliverySemantics.AT_LEAST_ONCE,
        new ErrorPolicy("dlq", 0.01, true),
        2,
        "pipeline:\n  transforms: []\n",
        backend);
  }

  @Test
  void autoAndAbsentKeepTheDigestOfBeforeTheBackend() {
    assertEquals(DIGEST_BEFORE_BACKEND, SpecDigest.sha256(spec(Backend.AUTO)));
    assertEquals(DIGEST_BEFORE_BACKEND, SpecDigest.sha256(spec(null)));
  }

  @Test
  void anAbsentBackendIsAuto() {
    assertEquals(Backend.AUTO, spec(null).backend());
  }

  @Test
  void flinkAndSparkAreEachPartOfTheDigest() {
    String flink = SpecDigest.sha256(spec(Backend.FLINK));
    String spark = SpecDigest.sha256(spec(Backend.SPARK));
    assertNotEquals(DIGEST_BEFORE_BACKEND, flink);
    assertNotEquals(DIGEST_BEFORE_BACKEND, spark);
    assertNotEquals(flink, spark);
  }
}
