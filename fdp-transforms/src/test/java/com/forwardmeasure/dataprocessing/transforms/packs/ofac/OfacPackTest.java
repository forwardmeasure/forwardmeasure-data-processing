package com.forwardmeasure.dataprocessing.transforms.packs.ofac;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.dataprocessing.transforms.packs.PackLoader;
import com.forwardmeasure.dataprocessing.transforms.packs.core.CorePack;
import com.forwardmeasure.dataprocessing.transforms.packs.model.IdentificationItem;
import com.forwardmeasure.dataprocessing.transforms.packs.model.OfacAkaItem;
import com.forwardmeasure.dataprocessing.transforms.packs.model.OfacIdItem;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** fdp.ofac@1, function by function, on synthetic entries written as OFAC writes them. */
class OfacPackTest {

  static final String REMARK =
      "DOB 01 Jan 1960; alt. DOB circa 1961; POB Havana, Cuba; nationality Cuba; citizen Spain;"
          + " Gender Male; Passport A1234567 (Cuba) issued 02 Feb 2001 expires 02 Feb 2011;"
          + " alt. Passport B7654321 (Spain); National ID No. 99-123 (Spain); Tax ID No. T-1;"
          + " Website www.example.org; Digital Currency Address - XBT 1ExampleAddr;"
          + " Secondary sanctions risk: section 1(b) of Executive Order 13224, as amended;"
          + " Telephone 555 0100; a.k.a. 'EXAMPLE ONE'; f.k.a. 'OLD EXAMPLE';"
          + " Linked To: EXAMPLE HOLDINGS LTD.";

  static OfacIdItem id(String type, String number) {
    return new OfacIdItem(type, number, null, null, null);
  }

  @Test
  void thePackIsFoundByItsReference() {
    assertTrue(PackLoader.load().all().containsKey("fdp.ofac@1"));
  }

  @Test
  void entryTypesOfBothFormatsBecomeSchemasAndProfiles() {
    assertEquals("Person", OfacPack.OfacSchema.eval("individual"));
    assertEquals("Person", OfacPack.OfacSchema.eval("Individual"));
    assertEquals("Organization", OfacPack.OfacSchema.eval(null));
    assertEquals("Organization", OfacPack.OfacSchema.eval("Entity"));
    assertEquals("Vessel", OfacPack.OfacSchema.eval("vessel"));
    assertEquals("Airplane", OfacPack.OfacSchema.eval("Aircraft"));
    assertEquals("physical_asset", OfacPack.OfacKind.eval("Aircraft"));
    assertEquals("aircraft", OfacPack.OfacSubtype.eval("aircraft"));
    assertNull(OfacPack.OfacSubtype.eval("individual"));
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> OfacPack.OfacSchema.eval("ship"));
    assertTrue(e.getMessage().startsWith("unknown_entry_type"), e.getMessage());
  }

  @Test
  void classicCellsSplitAsOfacWritesThem() {
    assertEquals(List.of("SDGT", "IRGC"), OfacPack.OfacPrograms.eval("SDGT] [IRGC"));
    assertEquals(List.of("CUBA"), OfacPack.OfacPrograms.eval("CUBA"));
    assertEquals("EXAMPLE", OfacPack.OfacNamePart.eval("EXAMPLE, Alex Middle", "last"));
    assertEquals("Alex Middle", OfacPack.OfacNamePart.eval("EXAMPLE, Alex Middle", "first"));
    assertNull(OfacPack.OfacNamePart.eval("EXAMPLE", "first"));
  }

  @Test
  void aClassicRemarkBecomesTheSameItemsTheXmlFileHas() {
    List<String> items = OfacPack.OfacRemarks.eval(REMARK);
    OfacIdItem passport =
        CorePack.records(items, OfacIdItem.class).stream()
            .filter(i -> "A1234567".equals(i.idNumber()))
            .findFirst()
            .orElseThrow();
    assertEquals(
        new OfacIdItem("Passport", "A1234567", "Cuba", "02 Feb 2001", "02 Feb 2011"), passport);
    assertEquals(
        List.of("01 Jan 1960", "circa 1961"), OfacPack.OfacFacts.eval(items, "birth_date"));
    assertEquals(List.of("Havana, Cuba"), OfacPack.OfacFacts.eval(items, "birth_place"));
    assertEquals(List.of("EXAMPLE ONE"), OfacPack.OfacFacts.eval(items, "alias"));
    assertEquals(List.of("OLD EXAMPLE"), OfacPack.OfacFacts.eval(items, "previous_name"));
    assertEquals(List.of("EXAMPLE HOLDINGS LTD"), OfacPack.OfacFacts.eval(items, "linked_to"));
    assertEquals(List.of("XBT 1ExampleAddr"), OfacPack.OfacWallets.eval(items));

    Map<String, List<String>> passports = OfacPack.OfacIds.eval(items, "Person", "passportNumber");
    assertEquals(List.of("A1234567", "B7654321"), passports.get(CorePack.VALUES));
    assertEquals(
        List.of("male"), OfacPack.OfacIds.eval(items, "Person", "gender").get(CorePack.VALUES));
    // an Organization has no passports: those identifiers are kept as other identifiers
    assertEquals(
        List.of(),
        OfacPack.OfacIds.eval(items, "Organization", "passportNumber").get(CorePack.VALUES));
    List<String> orgOther = OfacPack.OfacOtherIds.eval(items, "Organization");
    assertTrue(
        orgOther.contains("Passport: A1234567 (Cuba) issued 02 Feb 2001 expires 02 Feb 2011"),
        orgOther::toString);
    assertTrue(orgOther.contains("Gender: Male"), orgOther::toString);
    List<String> personOther = OfacPack.OfacOtherIds.eval(items, "Person");
    assertEquals(
        List.of("Secondary sanctions risk: section 1(b) of Executive Order 13224, as amended"),
        personOther);
  }

  static OfacIdItem issued(String type, String number, String country, String issued) {
    return new OfacIdItem(type, number, country, issued, null);
  }

  @Test
  void issuedIdentifiersAreDocumentsOfTheirSchemeWithTheirIssuer() {
    List<String> items =
        CorePack.recordTexts(
            List.of(
                issued("Passport", "A1234567", "Cuba", "01 Jan 2010"),
                issued("Italian Fiscal Code", "RSSMRA70A01H501U", null, null),
                issued("Cedula No.", "12345678", "Atlantis", null),
                issued("Trade License No.", "TL-1", "United Arab Emirates", "circa 2011"),
                id("Website", "www.example.com"),
                id("Gender", "Male")));
    List<IdentificationItem> person =
        CorePack.records(OfacPack.OfacIdentifiers.eval(items, "Person"), IdentificationItem.class);
    assertEquals(4, person.size(), person::toString);
    IdentificationItem passport = person.get(0);
    assertEquals(IdentificationItem.IdentificationSchema.PASSPORT, passport.schema());
    assertEquals("passport", passport.scheme());
    assertEquals("cu", passport.country());
    assertEquals("2010-01-01", passport.startDate());
    // The type fixes the issuer when OFAC states none.
    assertEquals("it", person.get(1).country());
    assertEquals("tax_id", person.get(1).scheme());
    // A stated country that does not resolve is kept as written, never replaced.
    assertNull(person.get(2).country());
    assertEquals("Atlantis", person.get(2).countryUnresolved());
    IdentificationItem licence = person.get(3);
    assertEquals("registry_number", licence.scheme());
    assertEquals("OFAC_LICENSE", licence.authority());
    assertEquals("ae", licence.country());
    assertEquals("circa 2011", licence.startDateUnresolved());
    // A vessel holds no identification documents: its identifiers are its own properties.
    assertEquals(List.of(), OfacPack.OfacIdentifiers.eval(items, "Vessel"));
    assertEquals(
        List.of("cu", "it", "ae"),
        CorePack.ItemParts.eval(
                OfacPack.OfacIdentifiers.eval(items, "Person"),
                ContractJson.name(IdentificationItem::country),
                ContractJson.name(IdentificationItem::countryUnresolved))
            .get(CorePack.VALUES));
  }

  @Test
  void proseInAClassicRemarkIsNotAnIdentifierAndARegistersCityIsItsAuthority() {
    List<OfacIdItem> items =
        CorePack.records(
            OfacPack.OfacRemarks.eval(
                "alt. Passport 4117921 (Pakistan) issued 09 Sep 2008 expires 09 Sep 2013;"
                    + " Passport issued in Sarajevo, Bosnia-Herzegovina;"
                    + " Passport OR801168 and Kuwaiti National ID No. 281020505755 issued under"
                    + " the name Example; Passport 4117921 issued under the name Example;"
                    + " Registration Number FN 161285 i (Austria);"
                    + " National ID No. CNIC: 35202-5400413-9 (Pakistan);"
                    + " Cedula No. Cedula: M-137560 (Guatemala);"
                    + " Registration Number 14(RV. NO: 103100149) (Somalia);"
                    + " Registration Number ch-645.1.009.280-5 (Switzerland);"
                    + " Organization Established Date 01 Jan 1983 to 31 Dec 1984;"
                    + " Matricula Mercantil No 57622 (Uraba)."),
            OfacIdItem.class);
    assertEquals(
        List.of(
            "4117921",
            "FN 161285 i",
            "CNIC: 35202-5400413-9",
            "Cedula: M-137560",
            "14(RV. NO: 103100149)",
            "ch-645.1.009.280-5",
            "01 Jan 1983 to 31 Dec 1984",
            "57622"),
        items.stream().map(OfacIdItem::idNumber).toList());
    // The XML file writes the register's city inside the number: both give the same document.
    List<String> classic =
        OfacPack.OfacIdentifiers.eval(CorePack.recordTexts(List.of(items.get(7))), "Company");
    List<String> xml =
        OfacPack.OfacIdentifiers.eval(
            CorePack.recordTexts(List.of(id("Matricula Mercantil No", "57622 (Uraba)"))),
            "Company");
    assertEquals(classic, xml);
    IdentificationItem register = CorePack.records(xml, IdentificationItem.class).get(0);
    assertEquals("57622", register.number());
    assertEquals("Uraba", register.authority());
    assertEquals("co", register.country());
    assertEquals(
        List.of("57622"),
        OfacPack.OfacIds.eval(
                CorePack.recordTexts(List.of(id("Matricula Mercantil No", "57622 (Uraba)"))),
                "Company",
                "registrationNumber")
            .get(CorePack.VALUES));
  }

  @Test
  void everySchemeOfTheIdentifierTableIsTheCataloguesAndItsIssuerFitsIt() {
    var catalogue = com.forwardmeasure.platform.entityprofiles.EntityProfileCatalogue.load();
    int schemes = 0;
    for (Map.Entry<String, OfacPack.IdType> e : OfacPack.Table.INSTANCE.idTypes.entrySet()) {
      OfacPack.IdType t = e.getValue();
      if (t.scheme() == null) continue;
      schemes++;
      var def = catalogue.scheme(t.scheme());
      assertTrue(def.isPresent(), e.getKey() + ": no catalogue scheme " + t.scheme());
      var form = def.get().getIssuer() == null ? null : def.get().getIssuer().getForm();
      if (t.issuer() != null) {
        assertTrue(t.issuer().matches("[A-Z]{2}"), e.getKey() + ": issuer " + t.issuer());
        assertTrue(
            form == com.forwardmeasure.core.api.model.IssuerForm.COUNTRY
                || form == com.forwardmeasure.core.api.model.IssuerForm.SUBDIVISION,
            e.getKey() + ": a country issuer for a scheme of issuer form " + form);
      }
      if (form == com.forwardmeasure.core.api.model.IssuerForm.AUTHORITY
          && Boolean.TRUE.equals(def.get().getIssuer().getRequired())) {
        assertTrue(t.authority() != null, e.getKey() + ": " + t.scheme() + " needs its register");
      }
      if (t.authority() != null) {
        assertTrue(t.authority().matches("[A-Z0-9_]+"), e.getKey() + ": " + t.authority());
      }
    }
    assertTrue(schemes > 100, "schemes: " + schemes);
  }

  @Test
  void valuesAreTransformedOrLeftUnresolvedAsWritten() {
    List<String> items =
        CorePack.recordTexts(
            List.of(
                id("Vessel Registration Identification", "IMO 1234567"),
                id("Organization Established Date", "18 Dec 1976"),
                id("Gender", "Unknown"),
                id("Former Vessel Flag", "Panama"),
                id("Vessel Year of Build", "1999")));
    assertEquals(
        List.of("IMO1234567"),
        OfacPack.OfacIds.eval(items, "Vessel", "imoNumber").get(CorePack.VALUES));
    assertEquals(
        List.of("1976-12-18"),
        OfacPack.OfacIds.eval(items, "Organization", "incorporationDate").get(CorePack.VALUES));
    assertEquals(
        List.of("Gender: Unknown"),
        OfacPack.OfacIds.eval(items, "Person", "gender").get(CorePack.UNRESOLVED));
    assertEquals(
        List.of("pa"), OfacPack.OfacIds.eval(items, "Vessel", "pastFlags").get(CorePack.VALUES));
    assertEquals(
        List.of("1999"), OfacPack.OfacIds.eval(items, "Vessel", "buildDate").get(CorePack.VALUES));
    Map<String, List<String>> dates =
        OfacPack.OfacDates.eval(
            List.of("01 Jan 1960", "Feb 1961", "1962", "circa 1963", "1964 to 1966"));
    assertEquals(List.of("1960-01-01", "1961-02", "1962"), dates.get(CorePack.VALUES));
    assertEquals(List.of("circa 1963", "1964 to 1966"), dates.get(CorePack.UNRESOLVED));
  }

  @Test
  void countriesAsOfacWritesThemResolveAndQualifiedOnesDoNot() {
    Map<String, List<String>> c =
        OfacPack.OfacCountries.eval(
            "Korea, North;Congo, Democratic Republic of the;Bahamas, The;Virgin Islands, British;"
                + "North Macedonia, The Republic of;Cote d Ivoire;Region: Gaza;Palestinian;"
                + "Democratic People's Republic of Korea;Republic of Palau;"
                + "St. Vincent and the Grenadines;possibly Palestinian;Unknown;Mozambique (False);"
                + "Region: Kafia Kingi",
            ";");
    assertEquals(
        List.of("kp", "cd", "bs", "vg", "mk", "ci", "ps", "ps", "kp", "pw", "vc"),
        c.get(CorePack.VALUES));
    assertEquals(
        List.of("possibly Palestinian", "Unknown", "Mozambique (False)", "Region: Kafia Kingi"),
        c.get(CorePack.UNRESOLVED));
  }

  @Test
  void aRangeThatIsOneWholeYearOrMonthIsThatPeriodAndOtherRangesAreNot() {
    Map<String, List<String>> d =
        OfacPack.OfacDates.eval(
            List.of(
                "01 Jan 1973 to 31 Dec 1973",
                "01 Oct 2021 to 31 Oct 2021",
                "01 Feb 2024 to 29 Feb 2024",
                "1970 to 1970",
                "1970 to 1972",
                "01 Jan 1961 to 31 Dec 1963",
                "05 Jan 2016 to 06 Jan 2016",
                "circa 1960"));
    assertEquals(List.of("1973", "2021-10", "2024-02", "1970"), d.get(CorePack.VALUES));
    assertEquals(
        List.of(
            "1970 to 1972",
            "01 Jan 1961 to 31 Dec 1963",
            "05 Jan 2016 to 06 Jan 2016",
            "circa 1960"),
        d.get(CorePack.UNRESOLVED));
  }

  @Test
  void xmlAliasesAreSortedByTypeAndCategory() {
    List<String> akas =
        CorePack.recordTexts(
            List.of(
                new OfacAkaItem("a.k.a.", "strong", "Alex", "EXAMPLE"),
                new OfacAkaItem("a.k.a.", "weak", null, "AX"),
                new OfacAkaItem("f.k.a.", "strong", null, "OLD EXAMPLE")));
    assertEquals(List.of("Alex EXAMPLE"), OfacPack.OfacAliases.eval(akas, "alias"));
    assertEquals(List.of("AX"), OfacPack.OfacAliases.eval(akas, "weakAlias"));
    assertEquals(List.of("OLD EXAMPLE"), OfacPack.OfacAliases.eval(akas, "previousName"));
  }
}
