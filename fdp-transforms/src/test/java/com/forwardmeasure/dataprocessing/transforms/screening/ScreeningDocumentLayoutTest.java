package com.forwardmeasure.dataprocessing.transforms.screening;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.core.api.LinearYamlFactory;
import com.forwardmeasure.dataprocessing.api.steps.ScreeningDocumentRecord;
import com.forwardmeasure.dataprocessing.api.steps.ScreeningDocumentRecordDateDetailsInner;
import com.forwardmeasure.dataprocessing.api.steps.ScreeningDocumentRecordDateDetailsInner.PrecisionEnum;
import com.forwardmeasure.dataprocessing.api.steps.ScreeningDocumentRecordLocationsInner;
import com.forwardmeasure.dataprocessing.api.steps.ScreeningDocumentRecordNamesInner;
import com.forwardmeasure.dataprocessing.transforms.TargetLayout;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.RowsAsJson;
import org.apache.beam.sdk.values.Row;
import org.junit.jupiter.api.Test;

/**
 * FDP's screening document layout is Entity Intelligence's screening-document-schema-v2, and FDP
 * checks every keyword it uses.
 */
class ScreeningDocumentLayoutTest {

  static final Path LAYOUT =
      Path.of("..", "fdp-locations", "platform", "layouts", "screening-document-v2.json")
          .toAbsolutePath()
          .normalize();
  static final String PLATFORM_SCHEMA = "/contracts/screening-document-schema-v2.yaml";
  static final String DATE_DETAILS = ContractJson.name(ScreeningDocumentRecord::dateDetails);
  static final String VALUE = ContractJson.name(ScreeningDocumentRecordDateDetailsInner::value);
  static final String PRECISION =
      ContractJson.name(ScreeningDocumentRecordDateDetailsInner::precision);
  static final String LOCATIONS = ContractJson.name(ScreeningDocumentRecord::locations);
  static final String SOURCE_DATA = ContractJson.name(ScreeningDocumentRecord::sourceData);
  static final String NAMES = ContractJson.name(ScreeningDocumentRecord::names);

  static TargetLayout layout() throws Exception {
    return TargetLayout.of(JsonTrees.read(Files.readAllBytes(LAYOUT)));
  }

  @Test
  void theCopyEqualsThePlatformSchema() throws Exception {
    JsonNode platform;
    try (InputStream in = ScreeningDocumentLayoutTest.class.getResourceAsStream(PLATFORM_SCHEMA)) {
      assertNotNull(in, PLATFORM_SCHEMA + " is on the test class path (platform data contracts)");
      platform = LinearYamlFactory.mapper().readTree(in);
    }
    assertEquals(
        platform,
        JsonTrees.read(Files.readAllBytes(LAYOUT)),
        "layouts/screening-document-v2.json must equal "
            + PLATFORM_SCHEMA
            + " of forwardmeasure-platform-data-contracts; regenerate it from that file");
  }

  /** Each date detail as the layout's members, the way a document carries it. */
  static List<Map<String, Object>> details(ScreeningDocumentRecordDateDetailsInner... details) {
    return java.util.Arrays.stream(details).map(ContractJson::members).toList();
  }

  static Map<String, Object> document() {
    Map<String, Object> source = new LinkedHashMap<>();
    source.put("UID", "1001");
    source.put("DOB", null);
    ScreeningDocumentRecord d =
        new ScreeningDocumentRecord(
            "1001",
            ScreeningDocumentRecord.EntityKindEnum.PERSON,
            null,
            null,
            List.of(
                new ScreeningDocumentRecordNamesInner(
                    "Example, Alex", ScreeningDocumentBuilder.PRIMARY_NAME)),
            null,
            null,
            null,
            null,
            List.of(new ScreeningDocumentRecordLocationsInner(null, null, "Paris", null, null)),
            null,
            ContractJson.values(source),
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            52,
            null,
            null,
            null,
            null,
            List.of(
                new ScreeningDocumentRecordDateDetailsInner("1970-01-31", PrecisionEnum.DAY),
                new ScreeningDocumentRecordDateDetailsInner("1971", PrecisionEnum.YEAR)));
    Map<String, Object> members = ContractJson.members(d);
    // As ScreeningDocuments gives it: an empty field is left out.
    members.values().removeIf(v -> v instanceof List<?> l && l.isEmpty());
    return members;
  }

  @Test
  void aDocumentConforms() throws Exception {
    Row row = layout().conform(document());
    ScreeningDocumentRecord d =
        ContractJson.read(RowsAsJson.toJson(row), ScreeningDocumentRecord.class);
    assertEquals("1001", d.uid());
    assertEquals(2, d.dateDetails().size());
    assertEquals(52, d.age());
  }

  void refused(String reason, String path, java.util.function.Consumer<Map<String, Object>> change)
      throws Exception {
    TargetLayout layout = layout();
    Map<String, Object> d = document();
    change.accept(d);
    TargetLayout.Refusal r = assertThrows(TargetLayout.Refusal.class, () -> layout.conform(d));
    assertEquals(reason, r.reason(), r.getMessage());
    assertEquals(path, r.path(), r.getMessage());
  }

  @Test
  void aDateWhosePrecisionDisagreesWithItsValueIsRefused() throws Exception {
    refused(
        "one_of_mismatch",
        DATE_DETAILS + "[0]",
        d ->
            d.put(
                DATE_DETAILS,
                details(new ScreeningDocumentRecordDateDetailsInner("1970", PrecisionEnum.DAY))));
  }

  @Test
  void aPrecisionOutsideTheEnumIsRefused() throws Exception {
    refused(
        "not_in_enum",
        DATE_DETAILS + "[0]." + PRECISION,
        // WEEK is no precision of the model: the member is given as an author might write it.
        d -> d.put(DATE_DETAILS, List.of(Map.of(VALUE, "1970", PRECISION, "WEEK"))));
  }

  @Test
  void anEmptyLocationIsRefused() throws Exception {
    refused("too_few_properties", LOCATIONS + "[0]", d -> d.put(LOCATIONS, List.of(Map.of())));
  }

  @Test
  void sourceDataHoldsTextOnly() throws Exception {
    refused("wrong_type", SOURCE_DATA + ".AGE", d -> d.put(SOURCE_DATA, Map.of("AGE", 52)));
  }

  @Test
  void aDocumentWithoutNamesIsRefused() throws Exception {
    refused("missing_required", NAMES, d -> d.remove(NAMES));
  }

  @Test
  void anAlternativeKeywordFdpDoesNotCheckIsRefused() {
    IllegalArgumentException ex =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                TargetLayout.of(
                    JsonTrees.mapper()
                        .readTree(
                            "{\"type\":\"object\",\"properties\":{\"a\":{\"type\":\"string\","
                                + "\"oneOf\":[{\"type\":\"string\"}]}}}")));
    assertEquals(true, ex.getMessage().contains("type"), ex.getMessage());
  }
}
