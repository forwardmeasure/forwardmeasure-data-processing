package com.forwardmeasure.dataprocessing.api;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LocationsTest {

  @TempDir Path dir;

  private Locations locations() throws Exception {
    Path platform = Files.createDirectories(dir.resolve("platform/layouts"));
    Files.writeString(platform.resolve("a.json"), "{\"a\":1}");
    Path acme = Files.createDirectories(dir.resolve("acme"));
    Files.writeString(acme.resolve("b.json"), "{\"b\":2}");
    Path outside = Files.createDirectories(dir.resolve("outside"));
    Files.writeString(outside.resolve("secret.txt"), "not yours");
    Files.createSymbolicLink(acme.resolve("escape.txt"), outside.resolve("secret.txt"));
    return Locations.parse(
        Locations.text(
            List.of(
                new Locations.Location(
                    "platform", dir.resolve("platform").toString(), Set.of(Locations.ALL_TENANTS)),
                new Locations.Location("acme", dir.resolve("acme").toString(), Set.of("acme")))));
  }

  @Test
  void aReferenceIsReadOnlyWithItsDigest() throws Exception {
    Locations.ForTenant acme = locations().forTenant("acme");
    byte[] bytes = "{\"a\":1}".getBytes(StandardCharsets.UTF_8);
    String sha = Locations.sha256(bytes);
    assertArrayEquals(
        bytes, acme.read(new Locations.Reference("location://platform/layouts/a.json", sha)));
    SecurityException wrong =
        assertThrows(
            SecurityException.class,
            () ->
                acme.read(
                    new Locations.Reference("location://platform/layouts/a.json", "0".repeat(64))));
    assertTrue(wrong.getMessage().contains(sha), wrong.getMessage());
  }

  @Test
  void aTenantUsesOnlyItsLocations() throws Exception {
    Locations all = locations();
    assertTrue(Files.exists(all.forTenant("acme").resolve("location://acme/b.json")));
    assertThrows(
        SecurityException.class, () -> all.forTenant("other").resolve("location://acme/b.json"));
    assertThrows(
        IllegalArgumentException.class,
        () -> all.forTenant("acme").resolve("location://nowhere/b.json"));
  }

  @Test
  void nothingLeavesItsLocation() throws Exception {
    Locations.ForTenant acme = locations().forTenant("acme");
    assertThrows(
        SecurityException.class, () -> acme.resolve("location://acme/../outside/secret.txt"));
    assertThrows(SecurityException.class, () -> acme.resolve("location://acme/escape.txt"));
    assertThrows(
        SecurityException.class,
        () -> acme.resolve(dir.resolve("outside/secret.txt").toUri().toString()));
    assertEquals(
        dir.resolve("acme/b.json").toRealPath(),
        acme.resolve(dir.resolve("acme/b.json").toUri().toString()));
    assertThrows(IllegalArgumentException.class, () -> acme.resolve("gs://bucket/b.json"));
  }

  @Test
  void aPrivateCopyIsCheckedAndKeptApart() throws Exception {
    Locations.ForTenant acme = locations().forTenant("acme");
    String sha = Locations.sha256("{\"b\":2}".getBytes(StandardCharsets.UTF_8));
    Path copy =
        acme.privateCopy(
            new Locations.Reference("location://acme/b.json", sha), dir.resolve("copies"));
    assertEquals("{\"b\":2}", Files.readString(copy));
    Files.writeString(dir.resolve("acme/b.json"), "{\"b\":3}");
    assertEquals("{\"b\":2}", Files.readString(copy), "the copy does not follow the volume");
    assertThrows(
        SecurityException.class,
        () ->
            acme.privateCopy(
                new Locations.Reference("location://acme/b.json", sha), dir.resolve("copies")));
  }
}
