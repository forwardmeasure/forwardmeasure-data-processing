package com.forwardmeasure.dataprocessing.connectors.files.layout;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.dataprocessing.api.steps.LocationPin;
import com.forwardmeasure.dataprocessing.api.steps.ReadWithLayoutConfig;
import com.forwardmeasure.dataprocessing.api.steps.SourceInput;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

/**
 * The input's declared size ({@code config.input.size_bytes}): checked against the object's size
 * before any record is read, and failing the run the way a different SHA-256 does.
 */
final class ReadWithLayoutSizeTest {

  private static final String SHA = "a".repeat(64);
  private static final String TEXT =
      "UID\tLAST NAME\tE/I\tCATEGORY\tAGE\tNOTES\n1\tA\tI\tCRIME\t1\tn\n";

  private static Path screening(TestInfo test) throws Exception {
    Path file = ReadWithLayoutTest.dir(test).resolve("screening.tsv");
    ReadWithLayoutTest.write(file, StandardCharsets.ISO_8859_1, TEXT);
    return file;
  }

  private static Throwable failureOf(ReadWithLayout read) {
    Pipeline p = Pipeline.create(ReadWithLayoutTest.options());
    PCollectionTuple unused = p.apply(read);
    return assertThrows(Exception.class, () -> p.run().waitUntilFinish());
  }

  private static boolean says(Throwable failure, String text) {
    return Stream.iterate(failure, t -> t != null, Throwable::getCause)
        .anyMatch(t -> String.valueOf(t.getMessage()).contains(text));
  }

  @Test
  void theDeclaredSizeMatchingReadsEveryRecord(TestInfo test) throws Exception {
    Path file = screening(test);
    Pipeline p = Pipeline.create(ReadWithLayoutTest.options());
    p.apply(
        ReadWithLayout.of(
                ReadWithLayoutTest.layout(ReadWithLayoutTest.TAB_LAYOUT, "none"),
                file.toString(),
                ReadWithLayoutTest.sha256(file))
            .withSizeBytes(Files.size(file)));
    assertEquals(org.apache.beam.sdk.PipelineResult.State.DONE, p.run().waitUntilFinish());
  }

  /** The checksums GCS keeps for an object: CRC32C big-endian and MD5, each in base64. */
  private static String crc32c(Path file) throws Exception {
    java.util.zip.CRC32C crc = new java.util.zip.CRC32C();
    crc.update(Files.readAllBytes(file));
    return "crc32c:"
        + java.util.Base64.getEncoder()
            .encodeToString(java.nio.ByteBuffer.allocate(4).putInt((int) crc.getValue()).array());
  }

  private static String md5(Path file) throws Exception {
    return "md5:"
        + java.util.Base64.getEncoder()
            .encodeToString(
                java.security.MessageDigest.getInstance("MD5").digest(Files.readAllBytes(file)));
  }

  @Test
  void anObjectStoresChecksumPinsTheInputAsASha256Does(TestInfo test) throws Exception {
    Path file = screening(test);
    for (String checksum : new String[] {crc32c(file), md5(file)}) {
      Pipeline p = Pipeline.create(ReadWithLayoutTest.options());
      p.apply(
          ReadWithLayout.ofChecksum(
                  ReadWithLayoutTest.layout(ReadWithLayoutTest.TAB_LAYOUT, "none"),
                  file.toString(),
                  checksum)
              .withSizeBytes(Files.size(file)));
      assertEquals(org.apache.beam.sdk.PipelineResult.State.DONE, p.run().waitUntilFinish());
    }
    Throwable failure =
        failureOf(
            ReadWithLayout.ofChecksum(
                ReadWithLayoutTest.layout(ReadWithLayoutTest.TAB_LAYOUT, "none"),
                file.toString(),
                "crc32c:AAAAAA=="));
    assertTrue(
        says(failure, "does not have the pinned crc32c checksum: expected AAAAAA==, found "),
        String.valueOf(failure));
    ReadWithLayoutBinding.Input pinned =
        ReadWithLayoutBinding.Input.of(
            new SourceInput("gs://b/a.tsv", null, "crc32c:AAAAAA==", 3L));
    assertEquals("crc32c:AAAAAA==", pinned.checksum());
    assertNull(pinned.sha256());
    assertThrows(
        IllegalArgumentException.class,
        () -> new SourceInput("gs://b/a.tsv", SHA, "crc32c:AAAAAA==", null));
    assertThrows(
        IllegalArgumentException.class,
        () -> new SourceInput("gs://b/a.tsv", null, "sha1:abc", null));
  }

  @Test
  void aDifferentSizeFailsTheRunBeforeAnyRecordSayingBoth(TestInfo test) throws Exception {
    Path file = screening(test);
    long actual = Files.size(file);
    Throwable failure =
        failureOf(
            ReadWithLayout.of(
                    ReadWithLayoutTest.layout(ReadWithLayoutTest.TAB_LAYOUT, "none"),
                    file.toString(),
                    ReadWithLayoutTest.sha256(file))
                .withSizeBytes(actual + 1));
    assertTrue(
        says(
            failure,
            "does not have the declared size: expected "
                + (actual + 1)
                + " bytes (config.input.size_bytes), found "
                + actual),
        () -> String.valueOf(failure));
    assertTrue(says(failure, "No record of it was read."), () -> String.valueOf(failure));
  }

  @Test
  void aDifferentSizeAndDigestAreBothReported(TestInfo test) throws Exception {
    Path file = screening(test);
    Throwable failure =
        failureOf(
            ReadWithLayout.of(
                    ReadWithLayoutTest.layout(ReadWithLayoutTest.TAB_LAYOUT, "none"),
                    file.toString(),
                    "0".repeat(64))
                .withSizeBytes(1));
    assertTrue(says(failure, "the declared size"), () -> String.valueOf(failure));
    assertTrue(says(failure, "nor the pinned SHA-256"), () -> String.valueOf(failure));
  }

  @Test
  void aNegativeSizeIsRefused() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            ReadWithLayout.of(
                    ReadWithLayoutTest.layout(ReadWithLayoutTest.TAB_LAYOUT, "none"), "/x", SHA)
                .withSizeBytes(-1));
  }

  @Test
  void theInputReferenceTakesAnOptionalSizeAndStillRefusesUnknownKeys() {
    String uri = "location://inputs/a.tsv";
    ReadWithLayoutBinding.Input sized =
        ReadWithLayoutBinding.Input.of(new SourceInput(uri, SHA, null, 1234L));
    assertEquals(1234L, sized.sizeBytes());
    assertEquals(uri, sized.uri());
    assertNull(ReadWithLayoutBinding.Input.of(new SourceInput(uri, SHA, null, null)).sizeBytes());

    // As an author might write the step: a member the input does not have, or a size that is not
    // a whole number of bytes, 0 or more, is refused naming it.
    String input = ContractJson.name(ReadWithLayoutConfig::input);
    String sizeBytes = ContractJson.name(SourceInput::sizeBytes);
    String unknownMember = ContractJson.name(ReadWithLayoutConfig::splitBytes);
    ObjectNode unknown = step(new SourceInput(uri, SHA, null, null));
    ((ObjectNode) unknown.get(input)).put(unknownMember, 1);
    IllegalArgumentException refused =
        assertThrows(IllegalArgumentException.class, () -> ReadWithLayoutBinding.settings(unknown));
    assertTrue(refused.getMessage().contains(unknownMember), refused.getMessage());

    assertThrows(IllegalArgumentException.class, () -> new SourceInput(uri, SHA, null, -1L));
    for (JsonNode bad :
        List.of(
            JsonNodeFactory.instance.numberNode(1.5),
            JsonNodeFactory.instance.textNode("12"),
            JsonNodeFactory.instance.numberNode(
                new java.math.BigInteger("99999999999999999999")))) {
      ObjectNode step = step(new SourceInput(uri, SHA, null, null));
      ((ObjectNode) step.get(input)).set(sizeBytes, bad);
      IllegalArgumentException ex =
          assertThrows(
              IllegalArgumentException.class,
              () -> ReadWithLayoutBinding.settings(step),
              bad::toString);
      assertTrue(ex.getMessage().contains(sizeBytes), bad + ": " + ex.getMessage());
    }
  }

  /** A ReadWithLayout step's settings reading {@code input}, as the step writes them. */
  private static ObjectNode step(SourceInput input) {
    return ContractJson.write(
        new ReadWithLayoutConfig(
            new LocationPin("location://platform/layouts/x.yaml", SHA), input, null, null));
  }
}
