package com.forwardmeasure.dataprocessing.connectors.pulsar;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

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
  void buildPulsarClientFailsFastWhenTokenFileIsMissingOrEmpty(@TempDir Path tempDir)
      throws Exception {
    Path missing = tempDir.resolve("missing");
    assertThrows(
        PulsarClientException.class,
        () ->
            FdpPulsarBindings.buildPulsarClient(
                "pulsar://127.0.0.1:6650", missing.toString(), null, null));

    Path empty = tempDir.resolve("empty");
    Files.writeString(empty, " \n", StandardCharsets.UTF_8);
    assertThrows(
        PulsarClientException.class,
        () ->
            FdpPulsarBindings.buildPulsarClient(
                "pulsar://127.0.0.1:6650", empty.toString(), null, null));
  }
}
