package com.forwardmeasure.dataprocessing.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.core.followthemoney.FtmNames;
import com.forwardmeasure.dataprocessing.api.Backend;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ErrorPolicy;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.Locations;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.api.RunCounter;
import com.forwardmeasure.dataprocessing.api.RunCounterReason;
import com.forwardmeasure.dataprocessing.api.RunCounters;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecord;
import com.forwardmeasure.dataprocessing.compiler.DeclarativeSteps;
import com.forwardmeasure.dataprocessing.compiler.FdpCompiler;
import com.forwardmeasure.dataprocessing.connectors.files.layout.ReadWithLayoutBinding;
import com.forwardmeasure.dataprocessing.connectors.files.layout.SourceLayout;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import com.forwardmeasure.dataprocessing.transforms.Refusals;
import com.forwardmeasure.dataprocessing.transforms.entity.EntityMapping;
import com.forwardmeasure.dataprocessing.transforms.packs.PackLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CompiledPipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.RowsAsJson;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.junit.jupiter.api.Test;

/**
 * World-Check Premium to FollowTheMoney entities through FDP's planner and compiler, on synthetic
 * rows (World-Check's data is licensed and never part of the repository): the platform's source
 * layout, the platform's World-Check mapping, fdp.worldcheck@1, and the FtM entity layout.
 */
class WorldCheckFtmEntitiesTest {
  // Extensions the mapping (fdp-locations platform/mappings) declares beside FtM's properties.
  private static final String UID = "uid";
  private static final String LISTING_CATEGORIES = "listing_categories";

  static final Path PLATFORM =
      Path.of("..", "fdp-locations", "platform").toAbsolutePath().normalize();

  static List<String> columns() throws Exception {
    SourceLayout layout =
        SourceLayout.parse(
            Files.readString(PLATFORM.resolve("layouts/worldcheck-premium-v1.yaml")));
    return layout.record().beamSchema().getFieldNames();
  }

  /** One synthetic line: the named cells, every other cell empty. */
  static String line(List<String> columns, Map<String, String> cells) {
    List<String> out = new ArrayList<>();
    for (String c : columns) out.add(cells.getOrDefault(c, ""));
    return String.join("\t", out);
  }

  static Map<String, String> cells(String... kv) {
    Map<String, String> m = new HashMap<>();
    for (int i = 0; i < kv.length; i += 2) m.put(kv[i], kv[i + 1]);
    return m;
  }

  /** The file's SHA-256, read as a stream: the provider's full file is larger than an array. */
  static String sha(Path p) throws Exception {
    java.security.MessageDigest digest = java.security.MessageDigest.getInstance("SHA-256");
    try (var in = Files.newInputStream(p)) {
      byte[] buffer = new byte[1 << 20];
      int n;
      while ((n = in.read(buffer)) > 0) digest.update(buffer, 0, n);
    }
    return java.util.HexFormat.of().formatHex(digest.digest());
  }

  /** Writes the synthetic World-Check file into {@code inputs}. */
  static Path writeInput(Path inputs) throws Exception {
    List<String> columns = columns();
    Files.createDirectories(inputs);
    Path file = inputs.resolve("synthetic-world-check.tsv");
    List<String> lines = new ArrayList<>();
    lines.add(String.join("\t", columns));
    lines.add(
        line(
            columns,
            cells(
                "UID",
                "1001",
                "E/I",
                "M",
                "FIRST NAME",
                "Alex",
                "LAST NAME",
                "Example",
                "ALIASES",
                "Al Example",
                "ALTERNATIVE SPELLING",
                "Aleks Example",
                "CATEGORY",
                "POLITICAL INDIVIDUAL",
                "DOB",
                "1970/01/31",
                "DOBS",
                "1971/00/00;bad",
                "CITIZENSHIP",
                "France",
                "LOCATIONS",
                "~ Paris, Ile-de-France ~ FRANCE",
                "PASSPORTS",
                "P1234567;XX1234",
                "LINKED TO",
                "1002",
                "SPECIAL INTEREST CATEGORIES",
                "PEP;Adverse Media",
                "EXTERNAL SOURCES",
                "https://example.org/a not-a-url",
                "UPDATED",
                "2020/05/06")));
    lines.add(
        line(
            columns,
            cells(
                "UID",
                "1002",
                "E/I",
                "E",
                "LAST NAME",
                "Example Holdings",
                "CATEGORY",
                "CORPORATE",
                "COUNTRIES",
                "United Kingdom",
                "COMPANIES",
                "1003")));
    lines.add(
        line(
            columns,
            cells(
                "UID",
                "1003",
                "E/I",
                "E",
                "LAST NAME",
                "Example Star",
                "CATEGORY",
                "VESSEL",
                "IDENTIFICATION NUMBERS",
                "{INT-IMO} 9074729;{UNK-MMSI} 123456789")));
    lines.add(
        line(
            columns,
            cells(
                "UID",
                "1004",
                "E/I",
                "E",
                "LAST NAME",
                "Nowhere",
                "CATEGORY",
                "NO SUCH CATEGORY")));
    lines.add(line(columns, cells("UID", "1005", "E/I", "F", "CATEGORY", "INDIVIDUAL")));
    Files.writeString(file, String.join("\n", lines) + "\n", StandardCharsets.ISO_8859_1);

    return file;
  }

  /** The declarative steps over the platform location and {@code inputs}, for tenant-a. */
  static DeclarativeSteps steps(Path inputs) {
    Locations locations =
        Locations.of(
            List.of(
                new Locations.Location("platform", PLATFORM.toString(), Set.of("*")),
                new Locations.Location("inputs", inputs.toString(), Set.of("tenant-a"))));
    return new DeclarativeSteps(
        locations, PackLoader.load(), new ReadWithLayoutBinding.InputPolicy(List.of()));
  }

  /** The World-Check pipeline: read, map to entities, then {@code more} steps. */
  static String pipelineYaml(Path file, String more) throws Exception {
    return """
    pipeline:
      transforms:
        - type: ReadWithLayout
          name: ReadWorldCheck
          config:
            layout: {uri: "location://platform/layouts/worldcheck-premium-v1.yaml", sha256: "%s"}
            input: {uri: "location://inputs/synthetic-world-check.tsv", sha256: "%s"}
            error_handling: {output: refused}
        - type: EntityMapping
          name: Entities
          input: {wc: ReadWorldCheck}
          config:
            mapping: {uri: "location://platform/mappings/worldcheck-premium-ftm-v1.yaml", sha256: "%s"}
            layout: {uri: "location://platform/layouts/ftm-entity-v1.json", sha256: "%s"}
            error_handling: {output: refused}
    """
            .formatted(
                sha(PLATFORM.resolve("layouts/worldcheck-premium-v1.yaml")),
                sha(file),
                sha(PLATFORM.resolve("mappings/worldcheck-premium-ftm-v1.yaml")),
                sha(PLATFORM.resolve("layouts/ftm-entity-v1.json")))
        + more;
  }

  static FdpExecutionPlan plan(DeclarativeSteps steps, String yaml) {
    PipelineSpec spec =
        new PipelineSpec(
            FdpPlanner.API_VERSION,
            "worldcheck-ftm",
            "tenant-a",
            ExecutionMode.BOUNDED,
            DeliverySemantics.AT_LEAST_ONCE,
            new ErrorPolicy("refused", 1.0, false),
            1,
            yaml,
            Backend.AUTO);
    return new FdpPlanner(FdpPlanner.standardCatalogue(), null, steps).plan(spec);
  }

  @Test
  void syntheticWorldCheckRowsBecomeFollowTheMoneyEntities() throws Exception {
    Path inputs = Path.of("target", "worldcheck-ftm-test").toAbsolutePath();
    Path file = writeInput(inputs);
    DeclarativeSteps steps = steps(inputs);
    FdpExecutionPlan plan = plan(steps, pipelineYaml(file, ""));

    CompiledPipeline compiled =
        FdpCompiler.withBindings(steps.bindings("tenant-a"))
            .compile(plan, PipelineOptionsFactory.create());
    PCollection<Row> entities = compiled.rows(OutputRef.main("Entities")).orThrow();
    PCollection<Row> refused = compiled.rows(OutputRef.of("Entities", "refused")).orThrow();
    PCollection<Row> skipped = compiled.rows(OutputRef.of("Entities", "skipped")).orThrow();
    PCollection<Row> unread = compiled.rows(OutputRef.of("ReadWorldCheck", "refused")).orThrow();

    PAssert.that(json(entities, "EntitiesJson"))
        .satisfies(
            all -> {
              Map<String, FtmEntityRecord> byUid = new TreeMap<>();
              List<FtmEntityRecord> links = new ArrayList<>();
              List<FtmEntityRecord> identifications = new ArrayList<>();
              for (String s : all) {
                FtmEntityRecord n = entity(s);
                if (n.schema().equals(FtmNames.Schema.UNKNOWN_LINK)) links.add(n);
                else if (n.profile().kind().equals("identifier")) {
                  identifications.add(n);
                } else byUid.put(n.extensions().get(UID).get(0), n);
              }
              assertEquals(Set.of("1001", "1002", "1003"), byUid.keySet(), () -> all.toString());
              FtmEntityRecord person = byUid.get("1001");
              assertEquals(FtmNames.Schema.PERSON, person.schema());
              Map<String, List<String>> p = person.properties();
              assertEquals(List.of("Alex Example"), p.get(FtmNames.Property.NAME));
              assertEquals(List.of("Al Example", "Aleks Example"), p.get(FtmNames.Property.ALIAS));
              assertEquals(List.of("1970-01-31", "1971"), p.get(FtmNames.Property.BIRTH_DATE));
              assertEquals(List.of("male"), p.get(FtmNames.Property.GENDER));
              assertEquals(List.of("fr"), p.get(FtmNames.Property.CITIZENSHIP));
              assertEquals(List.of("fr"), p.get(FtmNames.Property.COUNTRY));
              assertEquals(List.of("P1234567"), p.get(FtmNames.Property.PASSPORT_NUMBER));
              assertEquals(List.of("role.pep"), p.get(FtmNames.Property.TOPICS));
              assertEquals(List.of("https://example.org/a"), p.get(FtmNames.Property.SOURCE_URL));
              assertEquals(List.of("2020-05-06"), p.get(FtmNames.Property.MODIFIED_AT));
              assertEquals("person", person.profile().kind());
              assertEquals(
                  List.of("political_individual"), person.extensions().get(LISTING_CATEGORIES));
              Set<String> issues = issues(person);
              for (String expected :
                  List.of(
                      "unparsed_date=bad",
                      "masked_identifier=XX1234",
                      "no_ftm_topic=Adverse Media",
                      "not_a_url=not-a-url")) {
                assertTrue(issues.contains(expected), issues::toString);
              }
              FtmEntityRecord org = byUid.get("1002");
              assertEquals(FtmNames.Schema.ORGANIZATION, org.schema());
              assertEquals("organization", org.profile().kind());
              assertEquals(List.of("gb"), org.properties().get(FtmNames.Property.COUNTRY));
              FtmEntityRecord vessel = byUid.get("1003");
              assertEquals(FtmNames.Schema.VESSEL, vessel.schema());
              assertEquals("physical_asset", vessel.profile().kind());
              assertEquals("vessel", vessel.profile().subtype());
              // A vessel cannot hold FtM Identification entities: its identifiers are its own
              // properties, through the catalogue's crosswalk.
              assertEquals(
                  List.of("9074729"), vessel.properties().get(FtmNames.Property.IMO_NUMBER));
              assertEquals(List.of("123456789"), vessel.properties().get(FtmNames.Property.MMSI));
              assertEquals(2, links.size(), () -> links.toString());
              Map<String, String> roles = new TreeMap<>();
              for (FtmEntityRecord l : links) {
                roles.put(
                    l.properties().get(FtmNames.Property.ROLE).get(0),
                    l.properties().get(FtmNames.Property.SUBJECT).get(0)
                        + ">"
                        + l.properties().get(FtmNames.Property.OBJECT).get(0));
              }
              assertEquals(byUid.get("1001").id() + ">" + org.id(), roles.get("linked_to"));
              assertEquals(org.id() + ">" + vessel.id(), roles.get("company"));
              // Each passport is a Passport entity held by the person, issued by the one
              // country of the record's citizenship (World-Check states no issuer).
              Map<String, List<String>> passports = new TreeMap<>();
              for (FtmEntityRecord i : identifications) {
                assertEquals(FtmNames.Schema.PASSPORT, i.schema(), i::toString);
                assertEquals("passport", i.profile().subtype());
                assertEquals(person.id(), i.properties().get(FtmNames.Property.HOLDER).get(0));
                passports.put(
                    i.properties().get(FtmNames.Property.NUMBER).get(0),
                    i.properties().get(FtmNames.Property.COUNTRY));
              }
              assertEquals(Map.of("P1234567", List.of("fr"), "XX1234", List.of("fr")), passports);
              return null;
            });
    PAssert.that(
            refused.apply(
                "RefusedReasons",
                MapElements.into(TypeDescriptors.strings())
                    .via(
                        r ->
                            Refusals.read(r).reason()
                                + ":"
                                + Refusals.read(r).detail().contains("unmapped_category"))))
        .containsInAnyOrder(EntityMapping.FUNCTION_FAILED + ":true");
    PAssert.that(
            skipped.apply(
                "SkippedReasons",
                MapElements.into(TypeDescriptors.strings())
                    .via(r -> Refusals.read(r).reason() + ":" + Refusals.read(r).field())))
        .containsInAnyOrder("required_missing:properties.name");
    PAssert.that(unread).empty();
    org.apache.beam.sdk.PipelineResult result = compiled.pipeline().run();
    result.waitUntilFinish();
    Map<String, Map<String, Long>> counters =
        com.forwardmeasure.dataprocessing.compiler.RunOutcome.of(result, "direct").counters();
    assertEquals(
        5L,
        count(counters, RunCounters.step("ReadWorldCheck"), RunCounter.RECORDS.getValue()),
        counters::toString);
    assertFalse(
        counters
            .get(RunCounters.step("ReadWorldCheck"))
            .containsKey(RunCounter.REFUSED.getValue()));
    // Three subjects, two links, two passports.
    assertEquals(
        7L,
        count(counters, RunCounters.step("Entities"), RunCounter.ENTITIES.getValue()),
        counters::toString);
    assertEquals(
        7L,
        count(counters, RunCounters.step("Entities"), RunCounter.CONFORMED.getValue()),
        counters::toString);
    assertEquals(
        1L,
        count(
            counters,
            RunCounters.block("Entities", "other"),
            RunCounters.reason(RunCounterReason.REFUSED, EntityMapping.FUNCTION_FAILED)));
    assertEquals(
        1L,
        count(
            counters,
            RunCounters.block("Entities", "person"),
            RunCounters.reason(RunCounterReason.SKIPPED, "required_missing")));
  }

  /** A counter of a run's outcome; 0 when the run never counted it. */
  static long count(Map<String, Map<String, Long>> counters, String namespace, String name) {
    return counters.getOrDefault(namespace, Map.of()).getOrDefault(name, 0L);
  }

  static PCollection<String> json(PCollection<Row> rows, String label) {
    return rows.apply(
        label, MapElements.into(TypeDescriptors.strings()).via(RowsAsJson::toJsonText));
  }

  /** An entity as FDP writes it, read by its contract: a member it does not name fails the read. */
  static FtmEntityRecord entity(String s) {
    return ContractJson.read(s.getBytes(StandardCharsets.UTF_8), FtmEntityRecord.class);
  }

  /** A document FDP writes, as a JSON tree. */
  static JsonNode tree(String s) {
    return JsonTrees.read(s.getBytes(StandardCharsets.UTF_8));
  }

  /** An entity's issues, each as {@code reason=value}. */
  static Set<String> issues(FtmEntityRecord e) {
    Set<String> out = new TreeSet<>();
    if (e.issues() != null) e.issues().forEach(i -> out.add(i.reason() + "=" + i.value()));
    return out;
  }
}
