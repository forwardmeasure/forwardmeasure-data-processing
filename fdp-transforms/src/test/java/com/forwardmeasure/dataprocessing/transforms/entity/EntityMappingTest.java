package com.forwardmeasure.dataprocessing.transforms.entity;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.dataprocessing.api.Locations;
import com.forwardmeasure.dataprocessing.api.MappingTerm;
import com.forwardmeasure.dataprocessing.api.steps.EntityMappingConfig;
import com.forwardmeasure.dataprocessing.api.steps.ErrorHandling;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecord;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecordIssuesInner;
import com.forwardmeasure.dataprocessing.api.steps.LocationPin;
import com.forwardmeasure.dataprocessing.api.steps.MappingBlock;
import com.forwardmeasure.dataprocessing.api.steps.MappingCountry;
import com.forwardmeasure.dataprocessing.api.steps.MappingDate;
import com.forwardmeasure.dataprocessing.api.steps.MappingExplode;
import com.forwardmeasure.dataprocessing.api.steps.MappingProfile;
import com.forwardmeasure.dataprocessing.api.steps.MappingQuery;
import com.forwardmeasure.dataprocessing.api.steps.MappingValue;
import com.forwardmeasure.dataprocessing.transforms.Refusals;
import com.forwardmeasure.dataprocessing.transforms.TargetLayout;
import com.forwardmeasure.dataprocessing.transforms.packs.PackLoader;
import com.forwardmeasure.dataprocessing.transforms.packs.core.CorePack;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.RowsAsJson;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.SchemaConverter;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Outcome;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.Source;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.YamlParser;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingCatalogue;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingDescriptor;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.Boundedness;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.CollectionContract;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ExecutionPlan;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PipelinePlanner;
import org.apache.beam.sdk.extensions.yaml.frontend.sql.FunctionPacks;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.junit.jupiter.api.Test;

/** EntityMapping on synthetic rows with World-Check-style columns. No real data. */
class EntityMappingTest {

  static final Path PLATFORM =
      Path.of("..", "fdp-locations", "platform").toAbsolutePath().normalize();
  static final FunctionPacks PACKS = PackLoader.load();

  static final Schema INPUT =
      Schema.builder()
          .addNullableStringField("UID")
          .addNullableStringField("E/I")
          .addNullableStringField("FIRST NAME")
          .addNullableStringField("LAST NAME")
          .addNullableStringField("ALIASES")
          .addNullableStringField("DOB")
          .addNullableStringField("CITIZENSHIP")
          .addNullableStringField("LINKED TO")
          .addNullableStringField("GENDER")
          .build();

  static Locations.ForTenant locations() {
    return Locations.of(
            List.of(new Locations.Location("platform", PLATFORM.toString(), Set.of("*"))))
        .forTenant("tenant-a");
  }

  static String layoutSha() throws Exception {
    return Locations.sha256(Files.readAllBytes(PLATFORM.resolve("layouts/ftm-entity-v1.json")));
  }

  /** The parts of the test's mapping a refusal case changes; the rest is fixed below. */
  static final class Mapping {
    String where = "t.`E/I` IN ('I', 'E')";
    String linkSchema = "UnknownLink";
    MappingProfile linkProfile = new MappingProfile(MappingTerm.of("linked_to"), null);
    String linkSubject = "subject";
    List<String> linkObjectKeys = List.of("linked");
  }

  /** One mapped value: only the members a test sets. */
  static final class Value {
    String column;
    List<String> columns;
    String join;
    String split;
    MappingDate date;
    MappingCountry country;
    String entity;
    List<String> keys;
    String sql;
    Boolean required;

    MappingValue build() {
      return new MappingValue(
          column, columns, join, split, null, null, date, country, entity, keys, sql, null,
          required);
    }
  }

  static MappingValue value(Consumer<Value> given) {
    Value v = new Value();
    given.accept(v);
    return v.build();
  }

  static MappingTerm sql(String expression) {
    return MappingTerm.of(value(v -> v.sql = expression));
  }

  static EntityMappingConfig config() throws Exception {
    return config(m -> {});
  }

  /**
   * A World-Check-style mapping of persons, organisations and their links, as {@code change}s it.
   */
  static EntityMappingConfig config(Consumer<Mapping> change) throws Exception {
    Mapping m = new Mapping();
    change.accept(m);
    Map<String, MappingValue> person = new LinkedHashMap<>();
    person.put(
        "name",
        value(
            v -> {
              v.columns = List.of("FIRST NAME", "LAST NAME");
              v.join = " ";
              v.required = true;
            }));
    person.put(
        "alias",
        value(
            v -> {
              v.column = "ALIASES";
              v.split = ";";
            }));
    person.put(
        "birthDate",
        value(
            v -> {
              v.column = "DOB";
              v.date = new MappingDate("yyyy/MM/dd", ";");
            }));
    person.put(
        "nationality",
        value(
            v -> {
              v.column = "CITIZENSHIP";
              v.country = new MappingCountry(";");
            }));
    person.put("gender", value(v -> v.column = "GENDER"));
    Map<String, MappingValue> link = new LinkedHashMap<>();
    link.put(
        "subject",
        value(
            v -> {
              v.entity = m.linkSubject;
              v.keys = List.of("UID");
            }));
    link.put(
        "object",
        value(
            v -> {
              v.entity = "subject";
              v.keys = m.linkObjectKeys;
            }));
    Map<String, MappingBlock> blocks = new LinkedHashMap<>();
    blocks.put(
        "subject",
        new MappingBlock(
            sql("CASE WHEN t.`E/I` = 'I' THEN 'Person' ELSE 'Organization' END"),
            List.of("UID"),
            null,
            null,
            new MappingProfile(
                sql("CASE WHEN t.`E/I` = 'I' THEN 'person' ELSE 'organisation' END"), null),
            person,
            null,
            null));
    blocks.put(
        "link",
        new MappingBlock(
            MappingTerm.of(m.linkSchema),
            List.of("UID", "linked"),
            null,
            new MappingExplode("LINKED TO", ";", null, "linked"),
            m.linkProfile,
            link,
            null,
            null));
    return new EntityMappingConfig(
        null,
        "synthetic_list",
        new LocationPin("location://platform/layouts/ftm-entity-v1.json", layoutSha()),
        null,
        List.of(new MappingQuery("wc", m.where, null, null, blocks)),
        new ErrorHandling("refused"));
  }

  /** An entity as the step writes it, read by its contract. */
  static FtmEntityRecord entity(String json) {
    return ContractJson.read(json.getBytes(StandardCharsets.UTF_8), FtmEntityRecord.class);
  }

  static Row row(String... v) {
    return Row.withSchema(INPUT).addValues(Arrays.asList((Object[]) v)).build();
  }

  static String id(String literal, String... keys) {
    return CorePack.EntityKey.eval("synthetic_list", literal, Arrays.asList(keys));
  }

  @Test
  void rowsBecomeMergedFollowTheMoneyEntitiesAndNothingIsSilent() throws Exception {
    EntityMappingSpec spec = EntityMapping.spec(ContractJson.write(config()));
    TargetLayout layout = EntityMapping.layout(spec, locations());
    Pipeline p = Pipeline.create(PipelineOptionsFactory.create());
    PCollection<Row> input =
        p.apply(
            Create.of(
                    row(
                        "1",
                        "I",
                        "Alex",
                        "Example",
                        "A. Example; Al Ex",
                        "1970/01/31;1971/00/00;bad",
                        "France;Atlantis",
                        "2",
                        "male"),
                    row("1", "I", "Alex", "Example", "Second Alias", null, null, null, "unknown"),
                    row("2", "E", null, "Example Holdings", null, null, null, null, null),
                    row("7", "E", null, "Example Trading", null, null, "GB", null, null),
                    row(null, "I", "No", "Key", null, null, null, null, null),
                    row("4", "X", "Not", "Selected", null, null, null, null, null),
                    row("5", "I", null, null, "Only Alias", null, null, null, null))
                .withRowSchema(INPUT));
    EntityMapping.Result r =
        EntityMapping.expand(p, "Map", "map_test", spec, layout, PACKS, Map.of("wc", input));

    PAssert.that(
            r.entities()
                .apply(
                    "EntityJson",
                    MapElements.into(TypeDescriptors.strings()).via(RowsAsJson::toJsonText)))
        .satisfies(
            rows -> {
              List<FtmEntityRecord> all = new ArrayList<>();
              for (String s : rows) all.add(entity(s));
              all.sort(Comparator.comparing(n -> n.schema() + n.id()));
              assertEquals(3, all.size(), () -> "entities: " + all);
              FtmEntityRecord org = all.get(0);
              assertEquals("Organization", org.schema());
              assertEquals(id("subject", "2"), org.id());
              assertEquals(List.of("Example Holdings"), org.properties().get("name"));
              FtmEntityRecord person = all.get(1);
              assertEquals("Person", person.schema());
              assertEquals(id("subject", "1"), person.id());
              assertEquals(
                  List.of("Alex Example", "Alex Example"), person.properties().get("name"));
              assertEquals(
                  List.of("A. Example", "Al Ex", "Second Alias"), person.properties().get("alias"));
              assertEquals(List.of("1970-01-31", "1971"), person.properties().get("birthDate"));
              assertEquals(List.of("fr"), person.properties().get("nationality"));
              assertEquals(List.of("male"), person.properties().get("gender"));
              assertEquals(2, person.sourceData().size(), "both rows of UID 1 are kept");
              assertEquals("person", person.profile().kind());
              List<FtmEntityRecordIssuesInner> issues = person.issues();
              List<String> reasons =
                  issues.stream().map(i -> i.reason() + "=" + i.value()).toList();
              assertTrue(reasons.contains("unparsed_date=bad"), issues::toString);
              assertTrue(reasons.contains("unresolved_country=Atlantis"), issues::toString);
              assertTrue(
                  issues.contains(
                      new FtmEntityRecordIssuesInner("gender", "not_allowed_value", "unknown")),
                  issues::toString);
              FtmEntityRecord link = all.get(2);
              assertEquals("UnknownLink", link.schema());
              assertEquals(id("link", "1", "2"), link.id());
              assertEquals(List.of(id("subject", "1")), link.properties().get("subject"));
              assertEquals(List.of(id("subject", "2")), link.properties().get("object"));
              return null;
            });
    PAssert.that(
            r.skipped()
                .apply(
                    "Skips",
                    MapElements.into(TypeDescriptors.strings())
                        .via(
                            s ->
                                Refusals.read(s).detail()
                                    + ":"
                                    + Refusals.read(s).reason()
                                    + ":"
                                    + Refusals.read(s).field())))
        .containsInAnyOrder(
            "entity block subject:no_key:null",
            "entity block subject:required_missing:properties.name");
    PAssert.that(
            r.refused()
                .apply(
                    "Refusals",
                    MapElements.into(TypeDescriptors.strings())
                        .via(s -> Refusals.read(s).reason() + ":" + Refusals.read(s).field())))
        .containsInAnyOrder("unknown_ftm_property:properties.nationality");
    p.run().waitUntilFinish();
  }

  @Test
  void aMappingFollowTheMoneyCannotHoldIsRefusedAtPlanning() throws Exception {
    assertPlanRefused(config(m -> m.linkSchema = "Thing"), "Thing is abstract");
    assertPlanRefused(config(m -> m.linkSchema = "Ownership"), "Ownership has no property subject");
    assertPlanRefused(config(m -> m.linkObjectKeys = List.of("nowhere")), "nowhere");
    assertPlanRefused(config(m -> m.linkProfile = null), "no profile.kind");
    // The mapping's SQL is parsed with the block, so the refusal names the block and member.
    assertPlanRefused(
        config(m -> m.where = "t.`E/I` INN ('I', 'E')"), "where: Not a Beam SQL expression");
    assertPlanRefused(config(m -> m.linkSubject = "nobody"), "unknown block 'nobody'");
  }

  @Test
  void aGoodMappingPlansWithItsThreeOutputs() throws Exception {
    Outcome<ExecutionPlan> outcome = plan(config());
    assertTrue(outcome.isSuccess(), () -> outcome.diagnostics().toString());
    var node =
        outcome.orThrow().nodes().stream()
            .filter(n -> n.type().equals("EntityMapping"))
            .findFirst()
            .orElseThrow();
    assertEquals(List.of("main", "refused", "skipped"), List.copyOf(node.outputs().keySet()));
  }

  private static void assertPlanRefused(EntityMappingConfig config, String expected)
      throws Exception {
    Outcome<ExecutionPlan> outcome = plan(config);
    assertTrue(outcome.isFailure(), "should be refused: " + expected);
    String messages = outcome.diagnostics().toString();
    assertTrue(messages.contains(expected), messages);
  }

  private static Outcome<ExecutionPlan> plan(EntityMappingConfig config) throws Exception {
    BindingDescriptor fixed =
        new BindingDescriptor("FixedRows", "test.fixed-rows", "1.0.0", true, false, false, "sdk");
    BindingCatalogue catalogue =
        BindingCatalogue.standard()
            .with(
                fixed,
                c ->
                    Map.of(
                        "main",
                        new CollectionContract(
                            SchemaConverter.fromBeamSchema(INPUT),
                            Boundedness.BOUNDED,
                            c.windowing())))
            .with(EntityMapping.DESCRIPTOR, EntityMapping.inference(PACKS, locations()));
    String yaml =
        """
        pipeline:
          transforms:
            - type: FixedRows
              name: Rows
            - type: EntityMapping
              name: Entities
              input: {wc: Rows}
              config: %s
        """
            .formatted(ContractJson.write(config));
    var doc = new YamlParser().parse(Source.text(yaml, "entities.yaml")).orThrow().document();
    return new PipelinePlanner(catalogue).plan(doc);
  }
}
