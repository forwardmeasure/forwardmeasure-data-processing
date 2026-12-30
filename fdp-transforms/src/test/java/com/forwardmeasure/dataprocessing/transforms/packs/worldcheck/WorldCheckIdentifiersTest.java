package com.forwardmeasure.dataprocessing.transforms.packs.worldcheck;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.LinearYamlFactory;
import com.forwardmeasure.dataprocessing.transforms.packs.core.CorePack;
import com.forwardmeasure.dataprocessing.transforms.packs.model.IdentificationItem;
import com.forwardmeasure.dataprocessing.transforms.packs.model.LocationItem;
import com.forwardmeasure.dataprocessing.transforms.packs.model.WorldCheckIdentifierTable;
import java.io.InputStream;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * fdp.worldcheck@1's issued identifiers and screening fields, as Entity Intelligence's World-Check
 * mapping gives them. Synthetic values only.
 */
class WorldCheckIdentifiersTest {

  /** The platform's World-Check mapping, as far as this test reads it. */
  @JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
  record PlatformMapping(WorldCheckIdentifierTable identifierLabelTable) {}

  private static final IdentificationItem.IdentificationSchema PASSPORT =
      IdentificationItem.IdentificationSchema.PASSPORT;
  private static final IdentificationItem.IdentificationSchema IDENTIFICATION =
      IdentificationItem.IdentificationSchema.IDENTIFICATION;

  private static IdentificationItem item(
      IdentificationItem.IdentificationSchema schema,
      String scheme,
      String number,
      String type,
      String country,
      String authority) {
    return new IdentificationItem(
        schema, scheme, number, type, country, null, authority, null, null, null, null);
  }

  private static List<IdentificationItem> items(List<String> texts) {
    return CorePack.records(texts, IdentificationItem.class);
  }

  static final String PLATFORM_MAPPING = "/contracts/worldcheck-opensearch-mapping-v2.yaml";

  @Test
  void theIdentifierTableIsEntityIntelligences() throws Exception {
    PlatformMapping mapping;
    try (InputStream in = getClass().getResourceAsStream(PLATFORM_MAPPING)) {
      assertNotNull(in, PLATFORM_MAPPING + " is on the test class path (platform data contracts)");
      mapping =
          ContractJson.readKnown(LinearYamlFactory.mapper().readTree(in), PlatformMapping.class);
    }
    assertEquals(
        mapping.identifierLabelTable(),
        WorldCheckPack.pinned(
            WorldCheckPack.IDENTIFIERS,
            WorldCheckPack.IDENTIFIERS_SHA256,
            WorldCheckIdentifierTable.class),
        WorldCheckPack.IDENTIFIERS
            + " must equal identifier_label_table of "
            + PLATFORM_MAPPING
            + "; regenerate it as JSON and update IDENTIFIERS_SHA256");
  }

  @Test
  void passportsTakeTheOneCitizenshipLabelsTheirIssuer() {
    assertEquals(
        List.of(
            item(PASSPORT, "passport", "P1234567", "PASSPORTS", "fr", null),
            item(IDENTIFICATION, "tax_id", "12345678", "AD-NRT", "ad", null),
            item(IDENTIFICATION, "national_id", "123456789", "SSN", "us", null),
            item(IDENTIFICATION, "masked_identifier", "XXX-XX-1234", "SSN", null, "US_SSN")),
        items(
            WorldCheckPack.WcIdentifiers.eval(
                "P1234567",
                "{AD-NRT}12345678;{NO-SUCH}1;bare",
                "123456789;XXX-XX-1234",
                "France",
                "M")));
  }

  @Test
  void aPassportOfSeveralCitizenshipsHasNoIssuer() {
    assertEquals(
        List.of(item(PASSPORT, "passport", "P1234567", "PASSPORTS", null, null)),
        items(WorldCheckPack.WcIdentifiers.eval("P1234567", null, null, "France;Germany", "F")));
    assertEquals(
        List.of(item(PASSPORT, "passport", "P1234567", "PASSPORTS", null, null)),
        items(WorldCheckPack.WcIdentifiers.eval("P1234567", null, null, "France;Atlantis", "F")));
  }

  @Test
  void aLabelWhoseMeaningDiffersByKindTakesTheRecords() {
    assertEquals(
        List.of(item(IDENTIFICATION, "registry_number", "A1", "CO-MM", null, "CO_MM")),
        items(WorldCheckPack.WcIdentifiers.eval(null, "{CO-MM}A1", null, null, "M")));
    assertEquals(
        List.of(item(IDENTIFICATION, "company_registration", "A1", "CO-MM", "co", null)),
        items(WorldCheckPack.WcIdentifiers.eval(null, "{CO-MM}A1", null, null, "E")));
  }

  @Test
  void holderPropertiesTakeTheNumbersTheirSchemeCrosswalksTo() {
    Map<String, List<String>> passports =
        WorldCheckPack.WcIdentifierValues.eval(
            "P1234567;XX1234",
            "{AD-NRT}12345678;{NO-SUCH}1",
            "XXX-XX-1234",
            "France",
            "M",
            "passportNumber");
    assertEquals(List.of("P1234567"), passports.get(CorePack.VALUES));
    assertEquals(List.of("XX1234"), passports.get(WorldCheckPack.MASKED_IDENTIFIER));
    assertEquals(List.of(), passports.get(WorldCheckPack.UNMAPPED_IDENTIFIER_LABEL));
    Map<String, List<String>> ids =
        WorldCheckPack.WcIdentifierValues.eval(
            "P1234567;XX1234",
            "{AD-NRT}12345678;{NO-SUCH}1",
            "XXX-XX-1234",
            "France",
            "M",
            "idNumber");
    assertEquals(List.of(), ids.get(CorePack.VALUES), "a tax number is FtM's taxNumber");
    assertEquals(List.of("XXX-XX-1234"), ids.get(WorldCheckPack.MASKED_IDENTIFIER));
    assertEquals(List.of("1"), ids.get(WorldCheckPack.UNMAPPED_IDENTIFIER_LABEL));
  }

  @Test
  void locationsCategoriesAndSources() {
    assertEquals(
        List.of(
            new LocationItem("FRANCE", "FR", "Paris", "Ile-de-France"),
            new LocationItem("United Kingdom", "GB", null, null)),
        CorePack.records(
            WorldCheckPack.WcLocations.eval(
                "~ Paris, Ile-de-France ~ FRANCE;~ ~ United Kingdom;~ ~ UNKNOWN;nothing"),
            LocationItem.class));
    assertEquals(
        List.of("pep", "adverse_media"),
        WorldCheckPack.WcScreeningCategories.eval("PEP;Adverse Media;Other;pep"));
    assertEquals(
        List.of("https://example.org/a", "http://www.example.com/b?x=1"),
        WorldCheckPack.WcSourceUrls.eval(
            "https://example.org/a. not-a-url;http://www.example.com/b?x=1 https://example.org/a"));
    assertEquals(
        List.of("example.org", "example.com"),
        WorldCheckPack.WcSourceDomains.eval(
            "https://example.org/a. not-a-url;http://www.example.com/b?x=1"));
    assertEquals(List.of("example.net"), WorldCheckPack.WcSourceDomains.eval("www.example.net; x"));
  }
}
