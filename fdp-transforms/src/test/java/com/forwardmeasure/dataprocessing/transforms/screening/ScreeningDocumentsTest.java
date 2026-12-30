package com.forwardmeasure.dataprocessing.transforms.screening;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.followthemoney.FtmModel;
import com.forwardmeasure.dataprocessing.api.Locations;
import com.forwardmeasure.dataprocessing.api.RecordOrigin;
import com.forwardmeasure.dataprocessing.api.RunCounter;
import com.forwardmeasure.dataprocessing.api.RunCounterReason;
import com.forwardmeasure.dataprocessing.api.RunCounters;
import com.forwardmeasure.dataprocessing.api.steps.EntityMappingConfig;
import com.forwardmeasure.dataprocessing.api.steps.ErrorHandling;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecord;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecordProfile;
import com.forwardmeasure.dataprocessing.api.steps.LocationPin;
import com.forwardmeasure.dataprocessing.api.steps.ScreeningDocumentRecord;
import com.forwardmeasure.dataprocessing.api.steps.ScreeningDocumentRecordDateDetailsInner;
import com.forwardmeasure.dataprocessing.api.steps.ScreeningDocumentRecordDateDetailsInner.PrecisionEnum;
import com.forwardmeasure.dataprocessing.api.steps.ScreeningDocumentRecordIdentifiersInner;
import com.forwardmeasure.dataprocessing.api.steps.ScreeningDocumentRecordLocationsInner;
import com.forwardmeasure.dataprocessing.api.steps.ScreeningDocumentRecordNamesInner;
import com.forwardmeasure.dataprocessing.api.steps.ScreeningDocumentsConfig;
import com.forwardmeasure.dataprocessing.api.steps.StepRefusal;
import com.forwardmeasure.dataprocessing.transforms.Refusals;
import com.forwardmeasure.dataprocessing.transforms.TargetLayout;
import com.forwardmeasure.dataprocessing.transforms.screening.ScreeningDocumentBuilder.Ftm;
import com.forwardmeasure.platform.entityprofiles.EntityProfileCatalogue;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.RowsAsJson;
import org.apache.beam.sdk.metrics.MetricNameFilter;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.MetricsFilter;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.junit.jupiter.api.Test;

/**
 * ScreeningDocuments on synthetic FollowTheMoney entities, on Beam's DirectRunner. No real data.
 */
class ScreeningDocumentsTest {

  static final Path PLATFORM =
      Path.of("..", "fdp-locations", "platform").toAbsolutePath().normalize();
  static final String STEP = "screen_test";

  /** The FtM properties the fixtures set that the builder only passes through. */
  static final String SUBJECT = "subject";

  static final String OBJECT = "object";
  static final String ENTITY = "entity";

  /** The synthetic provider's cell naming a row. */
  static final String ROW_ID_CELL = "ROW ID";

  static Locations.ForTenant locations() {
    return Locations.of(
            List.of(new Locations.Location("platform", PLATFORM.toString(), Set.of("*"))))
        .forTenant("tenant-a");
  }

  static final String LAYOUT = "location://platform/layouts/screening-document-v2.json";

  static JsonNode config() throws Exception {
    return ContractJson.write(settings(layoutSha(), Set.of()));
  }

  static String layoutSha() throws Exception {
    return Locations.sha256(
        Files.readAllBytes(PLATFORM.resolve("layouts/screening-document-v2.json")));
  }

  static ScreeningDocumentsConfig settings(String layoutSha, Set<String> extensionsOnly) {
    return new ScreeningDocumentsConfig(
        new LocationPin(LAYOUT, layoutSha), null, extensionsOnly, new ErrorHandling("refused"));
  }

  static TargetLayout ftmLayout() throws Exception {
    return TargetLayout.of(
        com.forwardmeasure.core.api.JsonTrees.read(
            Files.readAllBytes(PLATFORM.resolve("layouts/ftm-entity-v1.json"))));
  }

  /** An entity of layouts/ftm-entity-v1.json. */
  static final class E {
    final String id;
    final String schema;
    final FtmEntityRecordProfile profile;
    final Map<String, List<String>> props = new LinkedHashMap<>();
    final Map<String, List<String>> ext = new LinkedHashMap<>();
    final List<String> sources = new ArrayList<>();

    E(String id, String schema, String kind, String subtype) {
      this.id = h(id);
      this.schema = schema;
      this.profile = new FtmEntityRecordProfile(kind, subtype);
    }

    E p(String name, String... values) {
      List<String> v = new ArrayList<>(List.of(values));
      if (Set.of(Ftm.HOLDER, SUBJECT, OBJECT, ENTITY).contains(name)) v.replaceAll(x -> h(x));
      props.put(name, v);
      return this;
    }

    E x(String name, String... values) {
      ext.put(name, List.of(values));
      return this;
    }

    E source(Map<String, ?> cells) {
      sources.add(ContractJson.object(cells).toString());
      return this;
    }

    FtmEntityRecord record() {
      return new FtmEntityRecord(
          id,
          schema,
          props,
          List.of("synthetic"),
          profile,
          ext,
          List.of(),
          sources.isEmpty()
              ? List.of(ContractJson.object(Map.of(ROW_ID_CELL, id)).toString())
              : sources);
    }

    Row row(TargetLayout layout) throws TargetLayout.Refusal {
      return layout.conform(ContractJson.members(record()));
    }
  }

  static String location(ScreeningDocumentRecordLocationsInner location) {
    return ContractJson.write(location).toString();
  }

  static List<E> entities() {
    Map<String, Object> source = new LinkedHashMap<>();
    source.put("UID", "1001");
    source.put("LAST NAME", "Example");
    source.put("DOB", null);
    source.put(RecordOrigin.SOURCE, "f.tsv");
    source.put(RecordOrigin.OFFSET, 3);
    source.put("unknown_columns", Map.of("EXTRA", "x"));
    List<E> all = new ArrayList<>();
    all.add(
        new E("p1", "Person", "person", null)
            .p(Ftm.NAME, "Alex Example", "A. Example")
            .p(Ftm.FIRST_NAME, "Alex")
            .p(Ftm.LAST_NAME, "Example")
            .p(Ftm.ALIAS, "Al Ex", "al ex")
            .p(Ftm.WEAK_ALIAS, "AE")
            .p(Ftm.BIRTH_DATE, "1970-01-31", "1971", "1970-05", "1970-01-31")
            .p(Ftm.NATIONALITY, "fr")
            .p(Ftm.CITIZENSHIP, "fr", "de")
            .p(Ftm.COUNTRY, "fr", "gb")
            .p(Ftm.TITLE, "Dr")
            .p(Ftm.POSITION, "Minister")
            .p(Ftm.BIRTH_PLACE, "Paris")
            .p(Ftm.NOTES, "A note")
            .p(Ftm.KEYWORDS, "k1", "k2")
            .p(Ftm.SOURCE_URL, "https://www.example.org/a", "https://example.org/b")
            .p(Ftm.CREATED_AT, "2020-05-06")
            .p(Ftm.MODIFIED_AT, "2021")
            .p(Ftm.PASSPORT_NUMBER, "P1234567")
            .p(Ftm.ID_NUMBER, "ab-1234")
            .x(ScreeningDocumentBuilder.UID, "1001")
            .x(
                ScreeningDocumentBuilder.LISTING_CATEGORIES,
                "political_individual",
                "political_individual")
            .x(
                ScreeningDocumentBuilder.LOCATIONS,
                location(
                    new ScreeningDocumentRecordLocationsInner(
                        "FRANCE", "FR", "Paris", "Ile-de-France", null)),
                "not json")
            .x(ScreeningDocumentBuilder.COUNTRIES, "fr")
            .x(ScreeningDocumentBuilder.CATEGORIES, "pep")
            .x(ScreeningDocumentBuilder.AGE, "52")
            .x(ScreeningDocumentBuilder.DECEASED, "N")
            .x(ScreeningDocumentBuilder.AGE_AS_OF_DATE, "2020-01-01")
            .x(ScreeningDocumentBuilder.PEP_ROLES, "Role A")
            .x(ScreeningDocumentBuilder.PEP_STATUS, "Active")
            .x(ScreeningDocumentBuilder.UPDATE_CATEGORY, "C2")
            .x(ScreeningDocumentBuilder.EDITOR, "ed")
            .x(ScreeningDocumentBuilder.SOURCE_CATEGORIES, "POLITICAL INDIVIDUAL")
            .x(ScreeningDocumentBuilder.COMPANY_IDS, "1003")
            .x(ScreeningDocumentBuilder.LINKED_RECORD_IDS, "1002")
            .x(ScreeningDocumentBuilder.SPECIAL_INTEREST_CATEGORIES, "PEP")
            .source(source));
    // The holder's passport, as FtM writes both: the Passport entity and passportNumber.
    all.add(
        new E("i1", "Passport", "identifier", "passport")
            .p(Ftm.HOLDER, "p1")
            .p(Ftm.NUMBER, "P1234567")
            .p(Ftm.COUNTRY, "fr"));
    all.add(
        new E("i2", "Identification", "identifier", "tax_id")
            .p(Ftm.HOLDER, "p1")
            .p(Ftm.NUMBER, "GB12345")
            .p(Ftm.COUNTRY, "gb"));
    // Too short for a passport: left out, counted.
    all.add(
        new E("i3", "Passport", "identifier", "passport").p(Ftm.HOLDER, "p1").p(Ftm.NUMBER, "P12"));
    // No scheme in the profile: the catalogue's crosswalk (an Identification of type driving
    // licence) gives it.
    all.add(
        new E("i4", "Identification", "identifier", null)
            .p(Ftm.HOLDER, "p1")
            .p(Ftm.NUMBER, "DL9999")
            .p(Ftm.TYPE, "driving licence")
            .p(Ftm.AUTHORITY, "US-CA"));
    all.add(
        new E("o1", "Organization", "organization", null)
            .p(Ftm.NAME, "Example Holdings", "Example Holdings Ltd")
            .x(ScreeningDocumentBuilder.AGE, "-3"));
    // A scheme the organization profile does not take: kept as unclassified, issued by its label.
    all.add(
        new E("i5", "Identification", "identifier", "national_id")
            .p(Ftm.HOLDER, "o1")
            .p(Ftm.NUMBER, "N123456")
            .p(Ftm.COUNTRY, "gb")
            .p(Ftm.TYPE, "GB-NIN"));
    all.add(
        new E("l1", "UnknownLink", "relationship", "associated_with")
            .p(SUBJECT, "p1")
            .p(OBJECT, "o1"));
    all.add(new E("s1", "Sanction", "fact", "sanction_programme").p(ENTITY, "p1"));
    all.add(
        new E("i6", "Passport", "identifier", "passport")
            .p(Ftm.HOLDER, "zz")
            .p(Ftm.NUMBER, "P7654321"));
    all.add(new E("i7", "Passport", "identifier", "passport").p(Ftm.NUMBER, "P7654322"));
    all.add(new E("n1", "Person", "person", null));
    return all;
  }

  /** An FtM entity id (64 hex digits) for a short name. */
  static String h(String name) {
    try {
      return java.util.HexFormat.of()
          .formatHex(
              java.security.MessageDigest.getInstance("SHA-256")
                  .digest(name.getBytes(StandardCharsets.UTF_8)));
    } catch (java.security.NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  static Map<String, Long> counters(PipelineResult result) {
    Map<String, Long> out = new HashMap<>();
    for (MetricResult<Long> c :
        result
            .metrics()
            .queryMetrics(
                MetricsFilter.builder()
                    .addNameFilter(MetricNameFilter.inNamespace(RunCounters.step(STEP)))
                    .build())
            .getCounters()) {
      out.merge(c.getName().getName(), c.getAttempted(), Long::sum);
    }
    return out;
  }

  static List<ScreeningDocumentRecord> documents(Iterable<String> texts) {
    List<ScreeningDocumentRecord> out = new ArrayList<>();
    for (String s : texts) {
      out.add(ContractJson.read(s.getBytes(StandardCharsets.UTF_8), ScreeningDocumentRecord.class));
    }
    return out;
  }

  static ScreeningDocumentRecord byUid(List<ScreeningDocumentRecord> docs, String uid) {
    for (ScreeningDocumentRecord d : docs) if (uid.equals(d.uid())) return d;
    throw new AssertionError("no document " + uid + " in " + docs);
  }

  /** An identifier less its match value, which the catalogue computes. */
  record Id(String scheme, String issuer, String valueRaw) {
    static List<Id> of(List<ScreeningDocumentRecordIdentifiersInner> identifiers) {
      return identifiers.stream().map(i -> new Id(i.scheme(), i.issuer(), i.valueRaw())).toList();
    }
  }

  static ScreeningDocumentRecordNamesInner name(String value, String type) {
    return new ScreeningDocumentRecordNamesInner(value, type);
  }

  @Test
  void entitiesBecomeScreeningDocuments() throws Exception {
    TargetLayout ftm = ftmLayout();
    List<Row> rows = new ArrayList<>();
    for (E e : entities()) rows.add(e.row(ftm));
    Pipeline p = Pipeline.create(PipelineOptionsFactory.create());
    PCollection<Row> input = p.apply(Create.of(rows).withRowSchema(ftm.beamSchema()));
    ScreeningDocuments.Result r =
        ScreeningDocuments.expand(
            "Screen", STEP, ScreeningDocuments.config(config(), locations()), input);

    PAssert.that(
            r.documents()
                .apply(
                    "DocJson",
                    MapElements.into(TypeDescriptors.strings()).via(RowsAsJson::toJsonText)))
        .satisfies(
            texts -> {
              List<ScreeningDocumentRecord> docs = documents(texts);
              assertEquals(2, docs.size(), () -> "documents: " + docs);
              ScreeningDocumentRecord person = byUid(docs, "1001");
              assertEquals(ScreeningDocumentRecord.EntityKindEnum.PERSON, person.entityKind());
              assertNull(person.entitySubtype());
              assertEquals(
                  List.of(
                      name("Example, Alex", ScreeningDocumentBuilder.PRIMARY_NAME),
                      name("A. Example", ScreeningDocumentBuilder.ALIAS_NAME),
                      name("Al Ex", ScreeningDocumentBuilder.ALIAS_NAME),
                      name("AE", ScreeningDocumentBuilder.LOW_QUALITY_NAME)),
                  person.names());
              assertEquals(List.of(LocalDate.of(1970, 1, 31)), person.dates());
              assertEquals(
                  List.of(
                      new ScreeningDocumentRecordDateDetailsInner("1970-01-31", PrecisionEnum.DAY),
                      new ScreeningDocumentRecordDateDetailsInner("1971", PrecisionEnum.YEAR),
                      new ScreeningDocumentRecordDateDetailsInner("1970-05", PrecisionEnum.MONTH)),
                  person.dateDetails());
              assertEquals(List.of("political_individual"), person.listingCategories());
              assertEquals(List.of("FR", "DE"), person.nationalities());
              assertEquals(List.of("FR"), person.countries(), "the extension wins");
              assertEquals(
                  List.of(
                      new ScreeningDocumentRecordLocationsInner(
                          "FRANCE", "FR", "Paris", "Ile-de-France", null)),
                  person.locations());
              assertEquals(List.of("FR"), person.locationCountryCodes());
              assertEquals(
                  List.of(
                      new Id("driver_license", "US-CA", "DL9999"),
                      new Id("national_id", "UNDETERMINED", "ab-1234"),
                      new Id("passport", "FR", "P1234567"),
                      new Id("tax_id", "GB", "GB12345")),
                  Id.of(person.identifiers()));
              for (ScreeningDocumentRecordIdentifiersInner id : person.identifiers()) {
                assertTrue(!id.matchValue().isEmpty(), id.toString());
              }
              Map<String, Object> cells = new LinkedHashMap<>();
              cells.put("UID", "1001");
              cells.put("LAST NAME", "Example");
              cells.put("DOB", null);
              cells.put("EXTRA", "x");
              assertEquals(
                  ContractJson.values(cells),
                  person.sourceData(),
                  "the provider's cells, without FDP's record origin");
              assertEquals("Dr", person.title());
              assertEquals("Minister", person.position());
              assertEquals("Paris", person.placeOfBirth());
              assertEquals("A note", person.furtherInformation());
              assertEquals("C2", person.updateCategory());
              assertEquals("ed", person.editor());
              assertEquals("Active", person.pepStatus());
              assertEquals(List.of("POLITICAL INDIVIDUAL"), person.sourceCategories());
              assertEquals(List.of("1003"), person.companyIds());
              assertEquals(List.of("1002"), person.linkedRecordIds());
              assertEquals(List.of("k1", "k2"), person.keywords());
              assertEquals(
                  List.of("https://www.example.org/a", "https://example.org/b"),
                  person.externalSources());
              assertEquals(List.of("example.org"), person.externalSourceDomains());
              assertEquals(List.of("Role A"), person.pepRoles());
              assertEquals(List.of("PEP"), person.specialInterestCategories());
              assertEquals(List.of("pep"), person.categories());
              assertEquals(52, person.age());
              assertEquals(false, person.deceased());
              assertEquals(LocalDate.of(2020, 5, 6), person.enteredDate());
              assertNull(person.updatedDate(), "2021 is not a day");
              assertEquals(LocalDate.of(2020, 1, 1), person.ageAsOfDate());

              ScreeningDocumentRecord org = byUid(docs, h("o1"));
              assertEquals(ScreeningDocumentRecord.EntityKindEnum.ORGANIZATION, org.entityKind());
              assertEquals(
                  List.of(
                      name("Example Holdings", ScreeningDocumentBuilder.PRIMARY_NAME),
                      name("Example Holdings Ltd", ScreeningDocumentBuilder.ALIAS_NAME)),
                  org.names());
              assertEquals(
                  List.of(new Id("unclassified_identifier", "GB_NIN", "N123456")),
                  Id.of(org.identifiers()));
              assertNull(org.age(), "a negative age is left out");
              return null;
            });
    PAssert.that(
            r.refused()
                .apply(
                    "RefusedReasons",
                    MapElements.into(TypeDescriptors.strings())
                        .via(
                            row -> {
                              StepRefusal refusal = Refusals.read(row);
                              return refusal.reason() + " " + refusal.field();
                            })))
        .containsInAnyOrder(
            "no_holder " + ScreeningDocuments.HOLDER_PATH,
            "holder_not_found " + ScreeningDocuments.HOLDER_PATH,
            "missing_required " + ContractJson.name(ScreeningDocumentRecord::names));

    PipelineResult result = p.run();
    result.waitUntilFinish();
    Map<String, Long> c = counters(result);
    assertEquals(12L, c.get(RunCounter.ENTITIES.getValue()), c::toString);
    assertEquals(6L, c.get(RunCounter.IDENTIFICATIONS.getValue()), c::toString);
    assertEquals(2L, c.get(RunCounter.DOCUMENTS.getValue()), c::toString);
    assertEquals(
        1L,
        c.get(RunCounters.reason(RunCounterReason.SKIPPED, ScreeningDocuments.RELATIONSHIP_KIND)),
        c::toString);
    assertEquals(
        1L,
        c.get(RunCounters.reason(RunCounterReason.SKIPPED, ScreeningDocuments.FACT_KIND)),
        c::toString);
    assertEquals(1L, c.get(RunCounters.reason(RunCounterReason.REFUSED, "no_holder")), c::toString);
    assertEquals(
        1L, c.get(RunCounters.reason(RunCounterReason.REFUSED, "holder_not_found")), c::toString);
    assertEquals(
        1L, c.get(RunCounters.reason(RunCounterReason.REFUSED, "missing_required")), c::toString);
    assertEquals(
        1L, c.get(RunCounters.reason(RunCounterReason.ISSUES, "identifier_format")), c::toString);
    assertEquals(
        1L, c.get(RunCounters.reason(RunCounterReason.ISSUES, "invalid_location")), c::toString);
    assertEquals(
        1L, c.get(RunCounters.reason(RunCounterReason.ISSUES, "value_type_mismatch")), c::toString);
  }

  @Test
  void aRowThatIsNotAnEntityIsRefused() throws Exception {
    Row valid = new E("x1", "Person", "person", null).p(Ftm.NAME, "No Profile").row(ftmLayout());
    // The same row, its profile without a kind: a map the layout's rows cannot hold.
    String profile = ContractJson.name(FtmEntityRecord::profile);
    Schema.Builder b = Schema.builder();
    for (Schema.Field f : valid.getSchema().getFields()) {
      b.addField(
          f.getName().equals(profile)
              ? Schema.Field.of(
                  profile, FieldType.map(FieldType.STRING, FieldType.STRING.withNullable(true)))
              : f);
    }
    Schema schema = b.build();
    Map<String, Object> values = new LinkedHashMap<>();
    for (Schema.Field f : schema.getFields()) {
      values.put(
          f.getName(),
          f.getName().equals(profile)
              ? new HashMap<String, String>()
              : valid.getValue(f.getName()));
    }
    Row row = Row.withSchema(schema).withFieldValues(values).build();
    Pipeline p = Pipeline.create(PipelineOptionsFactory.create());
    ScreeningDocuments.Result r =
        ScreeningDocuments.expand(
            "Screen",
            STEP,
            ScreeningDocuments.config(config(), locations()),
            p.apply(Create.of(row).withRowSchema(schema)));
    PAssert.that(r.documents()).empty();
    PAssert.that(
            r.refused()
                .apply(
                    "Reasons",
                    MapElements.into(TypeDescriptors.strings())
                        .via(x -> Refusals.read(x).reason())))
        .containsInAnyOrder("invalid_entity");
    p.run().waitUntilFinish();
  }

  @Test
  void theConfigIsChecked() throws Exception {
    // A member the step does not have, as an author might write it, is refused naming it.
    String mapping = ContractJson.name(EntityMappingConfig::mapping);
    ObjectNode unknownKey = ContractJson.write(settings(layoutSha(), Set.of()));
    unknownKey.set(mapping, ContractJson.write(new LocationPin(LAYOUT, layoutSha())));
    IllegalArgumentException ex =
        assertThrows(
            IllegalArgumentException.class,
            () -> ScreeningDocuments.config(unknownKey, locations()));
    assertTrue(ex.getMessage().contains(mapping), ex.getMessage());
    JsonNode wrongSha = ContractJson.write(settings("0".repeat(64), Set.of()));
    assertThrows(RuntimeException.class, () -> ScreeningDocuments.config(wrongSha, locations()));
  }

  @Test
  void aFieldTakenFromExtensionsOnlyDoesNotFallBackToFtm() throws Exception {
    Row row =
        new E("c1", "Organization", "organization", null)
            .p(Ftm.NAME, "Example Co")
            .p(Ftm.COUNTRY, "gb")
            .row(ftmLayout());
    ScreeningDocumentBuilder builder =
        new ScreeningDocumentBuilder(EntityProfileCatalogue.load(), FtmModel.pinned());
    assertEquals(List.of("GB"), builder.build(FtmEntity.of(row), List.of()).document().countries());
    assertEquals(
        List.of(),
        builder
            .build(
                FtmEntity.of(row).extensionsOnly(Set.of(ScreeningDocumentBuilder.COUNTRIES)),
                List.of())
            .document()
            .countries());
    String names = ContractJson.name(ScreeningDocumentRecord::names);
    JsonNode bad = ContractJson.write(settings(layoutSha(), Set.of(names)));
    IllegalArgumentException ex =
        assertThrows(
            IllegalArgumentException.class, () -> ScreeningDocuments.config(bad, locations()));
    assertTrue(ex.getMessage().contains(names), ex.getMessage());
  }

  @Test
  void theFtmPropertiesTheBuilderReadsAreTheModels() {
    FtmModel model = FtmModel.pinned();
    List<String> all = new ArrayList<>(Ftm.ALL);
    all.addAll(List.of(SUBJECT, OBJECT, ENTITY));
    for (String property : all) {
      assertTrue(
          model.schemaNames().stream().anyMatch(s -> model.property(s, property).isPresent()),
          property + " is a property of FollowTheMoney " + model.version());
    }
  }

  @Test
  void issuersFromLabelsAreAuthorities() {
    assertEquals("RU_INN", ScreeningDocumentBuilder.labelIssuer("RU-INN"));
    assertEquals("SRC_1X", ScreeningDocumentBuilder.labelIssuer("1x"));
    assertEquals("AB_ID", ScreeningDocumentBuilder.labelIssuer("ab"));
  }
}
