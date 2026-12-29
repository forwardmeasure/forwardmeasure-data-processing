package com.forwardmeasure.dataprocessing.connectors.pulsar;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.function.Supplier;
import org.apache.pulsar.client.api.PulsarClientException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Pure in-JVM unit tests (zero containers) for FDP reloadable Pulsar JWT authentication. */
final class FdpPulsarAuthTest {

  @Test
  void reloadableTokenSupplierReflectsRotatedTokenFile(@TempDir Path tempDir) throws Exception {
    Path tokenFile = tempDir.resolve("token");
    Files.writeString(tokenFile, "fdp-jwt-v1\n", StandardCharsets.UTF_8);

    Supplier<String> supplier = FdpPulsarBindings.reloadableTokenSupplier(tokenFile);
    assertEquals("fdp-jwt-v1", supplier.get());

    Files.writeString(tokenFile, "  fdp-jwt-v2  \n", StandardCharsets.UTF_8);
    assertEquals("fdp-jwt-v2", supplier.get());
  }

  @Test
  void buildPulsarClientAndAdminFailFastWhenTokenFileIsMissingOrEmpty(@TempDir Path tempDir)
      throws Exception {
    Path missing = tempDir.resolve("missing");
    assertThrows(
        PulsarClientException.class,
        () ->
            FdpPulsarBindings.buildPulsarClient(
                "pulsar://127.0.0.1:6650",
                missing.toString(),
                null,
                null,
                "pulsar://127.0.0.1:6650"));
    assertThrows(
        PulsarClientException.class,
        () ->
            FdpPulsarBindings.buildPulsarAdmin(
                "http://127.0.0.1:8080",
                missing.toString(),
                null,
                null,
                "pulsar://127.0.0.1:6650"));

    Path empty = tempDir.resolve("empty");
    Files.writeString(empty, " \n", StandardCharsets.UTF_8);
    assertThrows(
        PulsarClientException.class,
        () ->
            FdpPulsarBindings.buildPulsarClient(
                "pulsar://127.0.0.1:6650",
                empty.toString(),
                null,
                null,
                "pulsar://127.0.0.1:6650"));
    assertThrows(
        PulsarClientException.class,
        () ->
            FdpPulsarBindings.buildPulsarAdmin(
                "http://127.0.0.1:8080", empty.toString(), null, null, "pulsar://127.0.0.1:6650"));
  }

  @Test
  void missingPlatformServiceUrlFailsClosedAndNeverAttachesPlatformToken(@TempDir Path tempDir)
      throws Exception {
    // Codex V1: omitting FDP_PULSAR_SERVICE_URL must fail closed (never attach platform token).
    assertFalse(
        FdpPulsarBindings.shouldAttachPlatformToken("pulsar://untrusted.example.com:6650", null));
    assertFalse(
        FdpPulsarBindings.shouldAttachPlatformToken("pulsar://untrusted.example.com:6650", "  "));
    assertFalse(
        FdpPulsarBindings.shouldAttachPlatformToken("http://untrusted.example.com:8080", null));

    Path missing = tempDir.resolve("missing");
    try (var client =
            FdpPulsarBindings.buildPulsarClient(
                "pulsar://untrusted.example.com:6650", missing.toString(), null, null, null);
        var admin =
            FdpPulsarBindings.buildPulsarAdmin(
                "http://untrusted.example.com:8080", missing.toString(), null, null, null)) {
      assertEquals("http://untrusted.example.com:8080", admin.getServiceUrl());
    }
  }

  @Test
  void platformTokenOnlyAttachedForPlatformBrokerHost(@TempDir Path tempDir) throws Exception {
    String platformUrl = "pulsar://pulsar-cluster-broker.pulsar.svc.cluster.local:6650";
    assertTrue(
        FdpPulsarBindings.shouldAttachPlatformToken(
            "pulsar://pulsar-cluster-broker.pulsar.svc.cluster.local:6650", platformUrl));
    assertTrue(
        FdpPulsarBindings.shouldAttachPlatformToken(
            "http://pulsar-cluster-broker.pulsar.svc.cluster.local:8080", platformUrl));
    assertFalse(
        FdpPulsarBindings.shouldAttachPlatformToken(
            "pulsar://untrusted.example.com:6650", platformUrl));
    assertFalse(
        FdpPulsarBindings.shouldAttachPlatformToken(
            "http://untrusted.example.com:8080", platformUrl));

    // Missing token file is ignored when targeting an external non-platform host because
    // the platform fdp-runtime token is never attached to external hosts on either client or admin.
    Path missing = tempDir.resolve("missing");
    try (var client =
            FdpPulsarBindings.buildPulsarClient(
                "pulsar://untrusted.example.com:6650",
                missing.toString(),
                null,
                null,
                platformUrl);
        var admin =
            FdpPulsarBindings.buildPulsarAdmin(
                "http://untrusted.example.com:8080", missing.toString(), null, null, platformUrl)) {
      assertEquals("http://untrusted.example.com:8080", admin.getServiceUrl());
    }
  }
}
