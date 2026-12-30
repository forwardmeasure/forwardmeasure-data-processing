package com.forwardmeasure.dataprocessing.transforms.packs.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.dataprocessing.transforms.packs.PackLoader;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** fdp.core@1, function by function. All values are synthetic. */
class CorePackTest {

  @Test
  void thePackIsFoundByItsReference() {
    assertTrue(PackLoader.load().all().containsKey("fdp.core@1"));
  }

  @Test
  void entityKeysDifferWhenTheirPartsDifferInAnyWay() {
    String a = CorePack.EntityKey.eval("ds", "subject", List.of("12"));
    assertEquals(64, a.length());
    assertEquals(a, CorePack.EntityKey.eval("ds", "subject", List.of("12")));
    assertNotEquals(a, CorePack.EntityKey.eval("ds", "subject", List.of("1", "2")));
    assertNotEquals(a, CorePack.EntityKey.eval("ds", "link", List.of("12")));
    assertNotEquals(a, CorePack.EntityKey.eval("other", "subject", List.of("12")));
    assertNotEquals(
        CorePack.EntityKey.eval("ds", "x", Arrays.asList("1", null)),
        CorePack.EntityKey.eval("ds", "x", Arrays.asList("1", "")));
    assertNull(CorePack.EntityKey.eval("ds", "subject", Arrays.asList(null, " ")));
  }

  @Test
  void splittingAndJoiningKeepEveryValue() {
    assertEquals(List.of("Al", "Bo", "Al"), CorePack.SplitValues.eval(" Al; Bo ;;Al ", ";"));
    assertEquals(List.of(), CorePack.SplitValues.eval(null, ";"));
    assertEquals(List.of("whole value"), CorePack.SplitValues.eval(" whole value ", null));
    assertEquals(List.of("a", "b"), CorePack.ValuesOf.eval(Arrays.asList("a", null, " ", " b")));
    assertEquals(
        "Alex Example", CorePack.JoinValues.eval(" ", Arrays.asList("Alex", null, "Example")));
    assertNull(CorePack.JoinValues.eval(" ", Arrays.asList(null, "")));
  }

  @Test
  void datesKeepThePrecisionGivenAndTheRestIsUnresolved() {
    Map<String, List<String>> d =
        CorePack.DatesOf.eval(
            "1970/01/31;1970/02/00;1970/00/00;1970/02/30;31/01/1970;", ";", "yyyy/MM/dd");
    assertEquals(List.of("1970-01-31", "1970-02", "1970"), d.get(CorePack.VALUES));
    assertEquals(List.of("1970/02/30", "31/01/1970"), d.get(CorePack.UNRESOLVED));
    assertEquals(
        List.of("1970-01-31"),
        CorePack.DatesOf.eval("31.01.1970", null, "dd.MM.yyyy").get(CorePack.VALUES));
    assertThrows(
        IllegalArgumentException.class, () -> CorePack.DatesOf.eval("1970", null, "dd/MM"));
  }

  @Test
  void countriesByNameCodeOrAliasBecomeFollowTheMoneyCodes() {
    Map<String, List<String>> c =
        CorePack.CountriesOf.eval(
            "UNITED KINGDOM;France;usa;DEU;gb;Côte d’Ivoire;COTE D'IVOIRE;HONG KONG;Atlantis", ";");
    assertEquals(List.of("gb", "fr", "us", "de", "gb", "ci", "ci", "hk"), c.get(CorePack.VALUES));
    assertEquals(List.of("Atlantis"), c.get(CorePack.UNRESOLVED));
  }

  @Test
  void namesWorldCheckStyleFilesUseResolve() {
    List<String> unresolved = new java.util.ArrayList<>();
    for (String name :
        List.of(
            "RUSSIA",
            "RUSSIAN FEDERATION",
            "UNITED STATES",
            "VIETNAM",
            "VIET NAM",
            "CZECHIA",
            "CZECH REPUBLIC",
            "NORTH MACEDONIA",
            "MACEDONIA",
            "CAPE VERDE",
            "CABO VERDE",
            "MYANMAR",
            "BURMA",
            "ESWATINI",
            "SWAZILAND",
            "TURKEY",
            "TURKIYE",
            "KOSOVO",
            "IRAN",
            "SYRIA",
            "NORTH KOREA",
            "SOUTH KOREA",
            "PALESTINE",
            "MACAO",
            "LAOS",
            "BOLIVIA",
            "VENEZUELA",
            "TANZANIA",
            "MOLDOVA",
            "IVORY COAST",
            "HONG KONG",
            "UNITED KINGDOM",
            "CONGO",
            "DEMOCRATIC REPUBLIC OF THE CONGO",
            "BOSNIA AND HERZEGOVINA",
            "SAINT KITTS AND NEVIS",
            "TRINIDAD AND TOBAGO",
            "ANTIGUA AND BARBUDA",
            "SAO TOME AND PRINCIPE",
            "VATICAN CITY",
            "MICRONESIA",
            "BRUNEI",
            "TIMOR-LESTE",
            "EAST TIMOR",
            "THE GAMBIA",
            "GAMBIA",
            "THE BAHAMAS",
            "BAHAMAS",
            "CURACAO",
            "ST. LUCIA",
            "SAINT LUCIA")) {
      if (!CorePack.CountriesOf.eval(name, null).get(CorePack.UNRESOLVED).isEmpty())
        unresolved.add(name);
    }
    assertEquals(List.of(), unresolved, "names that do not resolve");
  }

  @Test
  void labelledValuesTakeOnlyTheNamedLabels() {
    assertEquals(
        java.util.List.of("12-3456789", "98-7654321"),
        CorePack.LabelledValues.eval(
            "{EIN}12-3456789; {LEI}5493000EXAMPLE0000X; {TIN} 98-7654321;bare;{EIN}",
            ";",
            java.util.List.of("EIN", "TIN")));
    assertEquals(
        java.util.List.of(), CorePack.LabelledValues.eval(null, ";", java.util.List.of("EIN")));
  }

  @Test
  void itemsAreJsonObjectsOfStringsAndNothingElse() {
    assertEquals(
        List.of(Map.of("a", "1")),
        CorePack.items(java.util.Arrays.asList("{\"a\":\"1\",\"b\":null}", null)));
    for (String bad : List.of("[\"a\"]", "{\"a\":1}", "{\"a\":{\"b\":\"c\"}}", "not json")) {
      org.junit.jupiter.api.Assertions.assertThrows(
          IllegalArgumentException.class, () -> CorePack.items(List.of(bad)), bad);
    }
  }

  @Test
  void itemFunctionsPickFieldsFromNestedListsInSql() {
    org.apache.beam.sdk.schemas.Schema schema =
        org.apache.beam.sdk.schemas.Schema.builder()
            .addStringField("id")
            .addNullableField(
                "aliases",
                org.apache.beam.sdk.schemas.Schema.FieldType.array(
                    org.apache.beam.sdk.schemas.Schema.FieldType.STRING))
            .build();
    java.util.Map<String, String> strong = new java.util.LinkedHashMap<>();
    strong.put("category", "strong");
    strong.put("firstName", "Alex");
    strong.put("lastName", "Example");
    java.util.Map<String, String> weak = new java.util.LinkedHashMap<>();
    weak.put("category", "weak");
    weak.put("lastName", "AE");
    org.apache.beam.sdk.Pipeline p =
        org.apache.beam.sdk.Pipeline.create(
            org.apache.beam.sdk.options.PipelineOptionsFactory.create());
    var input =
        p.apply(
            org.apache.beam.sdk.transforms.Create.of(
                    org.apache.beam.sdk.values.Row.withSchema(schema)
                        .addValues("1", CorePack.itemTexts(List.of(strong, weak)))
                        .build(),
                    org.apache.beam.sdk.values.Row.withSchema(schema).addValues("2", null).build())
                .withRowSchema(schema));
    var out =
        org.apache.beam.sdk.extensions.yaml.frontend.sql.SqlBindings.apply(
                p,
                "Items",
                "SELECT t.id,"
                    + " item_joins_where(t.aliases, ARRAY['firstName', 'lastName'], ' ',"
                    + " 'category', 'strong') AS strong,"
                    + " item_values_where(t.aliases, 'lastName', 'category', 'weak') AS weak,"
                    + " item_values(t.aliases, 'category') AS categories"
                    + " FROM entries AS t",
                PackLoader.load(),
                List.of(
                    com.forwardmeasure.dataprocessing.transforms.entity.EntityMapping.CORE_PACK),
                Map.of("entries", input),
                false)
            .get(org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef.MAIN);
    org.apache.beam.sdk.testing.PAssert.that(
            out.apply(
                org.apache.beam.sdk.transforms.MapElements.into(
                        org.apache.beam.sdk.values.TypeDescriptors.strings())
                    .via(
                        r ->
                            r.getString("id")
                                + "|"
                                + r.getArray("strong")
                                + "|"
                                + r.getArray("weak")
                                + "|"
                                + r.getArray("categories"))))
        .containsInAnyOrder("1|[Alex Example]|[AE]|[strong, weak]", "2|[]|[]|[]");
    p.run().waitUntilFinish();
  }
}
