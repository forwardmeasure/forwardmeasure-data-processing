package com.forwardmeasure.dataprocessing.transforms;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.dataprocessing.api.Locations;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecord;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecordIssuesInner;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecordProfile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.RecordRows;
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
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.junit.jupiter.api.Test;

/** Target layouts and ConformToLayout, against the platform's FollowTheMoney entity layout. */
class ConformToLayoutTest {

  static final Path PLATFORM =
      Path.of("..", "fdp-locations", "platform").toAbsolutePath().normalize();
  static final String LAYOUT_URI = "location://platform/layouts/ftm-entity-v1.json";

  static Locations.ForTenant locations() {
    return Locations.of(
            List.of(new Locations.Location("platform", PLATFORM.toString(), Set.of("*"))))
        .forTenant("tenant-a");
  }

  static String layoutSha() throws Exception {
    return Locations.sha256(Files.readAllBytes(PLATFORM.resolve("layouts/ftm-entity-v1.json")));
  }

  static TargetLayout layout() throws Exception {
    return TargetLayout.of(
        JsonTrees.read(Files.readAllBytes(PLATFORM.resolve("layouts/ftm-entity-v1.json"))));
  }

  static final String ID = "a".repeat(64);

  static final String ID_MEMBER = ContractJson.name(FtmEntityRecord::id);
  static final String PROPERTIES = ContractJson.name(FtmEntityRecord::properties);
  static final String DATASETS = ContractJson.name(FtmEntityRecord::datasets);
  static final String PROFILE = ContractJson.name(FtmEntityRecord::profile);
  static final String KIND = ContractJson.name(FtmEntityRecordProfile::kind);
  static final String ISSUES = ContractJson.name(FtmEntityRecord::issues);
  static final String ISSUE_REASON = ContractJson.name(FtmEntityRecordIssuesInner::reason);
  static final String ISSUE_VALUE = ContractJson.name(FtmEntityRecordIssuesInner::value);

  /** The FtM properties of the fixture: data of the layout's open properties map. */
  static final String NAME = "name";

  static final String BIRTH_DATE = "birthDate";

  static FtmEntityRecord record(String id, Map<String, List<String>> properties) {
    return new FtmEntityRecord(
        id,
        "Person",
        properties,
        List.of("synthetic"),
        new FtmEntityRecordProfile("person", null),
        null,
        List.of(new FtmEntityRecordIssuesInner("nationality", "unresolved_country", "Atlantis")),
        List.of(ContractJson.object(Map.of("UID", "1")).toString()));
  }

  static FtmEntityRecord person() {
    Map<String, List<String>> props = new LinkedHashMap<>();
    props.put(NAME, List.of("Alex Example", "Alex Example"));
    props.put(BIRTH_DATE, List.of("1970-01"));
    return record(ID, props);
  }

  static Map<String, Object> entity() {
    return ContractJson.members(person());
  }

  @Test
  void aRecordOfMapsAndListsBecomesTheLayoutsTypedRecord() throws Exception {
    Row row = layout().conform(entity());
    assertEquals(
        person(),
        RecordRows.read(row, FtmEntityRecord.class),
        "duplicates kept, nulls kept, nested shapes kept");
    assertEquals(
        RecordRows.schema(FtmEntityRecord.class).getFieldNames(), row.getSchema().getFieldNames());
  }

  @Test
  void eachWayOfNotFittingHasItsReasonAndPath() throws Exception {
    TargetLayout layout = layout();
    assertRefused(layout, e -> e.remove(PROFILE), "missing_required", PROFILE);
    assertRefused(layout, e -> e.put(ID_MEMBER, "not-hex"), "pattern_mismatch", ID_MEMBER);
    assertRefused(
        layout,
        e -> e.put(PROPERTIES, Map.of(NAME, List.of("ok", 42L))),
        "wrong_type",
        PROPERTIES + "." + NAME + "[1]");
    assertRefused(layout, e -> e.put(DATASETS, List.of()), "too_few_items", DATASETS);
    // Members the model does not have, as an author might write them.
    assertRefused(layout, e -> e.put("colour", "red"), "unknown_property", "colour");
    assertRefused(
        layout,
        e -> e.put(PROFILE, Map.of(KIND, "person", "flavour", "x")),
        "unknown_property",
        PROFILE + ".flavour");
    assertRefused(
        layout,
        e -> e.put(ISSUES, List.of(Map.of(ISSUE_REASON, "r"))),
        "missing_required",
        ISSUES + "[0]." + ISSUE_VALUE);
  }

  private interface Change {
    void apply(Map<String, Object> e);
  }

  private static void assertRefused(
      TargetLayout layout, Change change, String reason, String path) {
    Map<String, Object> e = entity();
    change.apply(e);
    TargetLayout.Refusal r = assertThrows(TargetLayout.Refusal.class, () -> layout.conform(e));
    assertEquals(reason, r.reason(), r.getMessage());
    assertEquals(path, r.path(), r.getMessage());
  }

  @Test
  void aLayoutKeywordFdpDoesNotCheckIsRefused() {
    ObjectMapper json = JsonTrees.mapper();
    IllegalArgumentException ex =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                TargetLayout.of(
                    json.readTree(
                        "{\"type\":\"object\",\"properties\":{\"a\":{\"type\":\"string\",\"anyOf\":[]}}}")));
    assertTrue(ex.getMessage().contains("anyOf"), ex.getMessage());
  }

  @Test
  void everyRowIsConformedOrRefusedNeverDropped() throws Exception {
    Schema in = RecordRows.schema(FtmEntityRecord.class);
    Row good = RecordRows.row(record(ID, Map.of(NAME, List.of("Alex Example"))));
    Row bad = RecordRows.row(record("short", Map.of()));
    Pipeline p = Pipeline.create(PipelineOptionsFactory.create());
    PCollectionTuple out =
        p.apply(Create.of(good, bad).withRowSchema(in))
            .apply(ConformToLayout.of(layout(), "conform_test"));
    PAssert.that(
            out.get(ConformToLayout.RECORDS)
                .apply(
                    "Ids",
                    MapElements.into(TypeDescriptors.strings())
                        .via(r -> RecordRows.read(r, FtmEntityRecord.class).id())))
        .containsInAnyOrder(ID);
    PAssert.that(
            out.get(ConformToLayout.REFUSED)
                .apply(
                    "Reasons",
                    MapElements.into(TypeDescriptors.strings())
                        .via(r -> Refusals.read(r).reason() + "@" + Refusals.read(r).field())))
        .containsInAnyOrder("pattern_mismatch@id");
    p.run().waitUntilFinish();
  }

  @Test
  void thePlannerChecksTheInputAgainstTheLayoutAndTheDigest() throws Exception {
    BindingCatalogue catalogue =
        BindingCatalogue.standard()
            .with(ConformToLayout.DESCRIPTOR, ConformToLayout.inference(locations()));
    String yaml =
        """
        pipeline:
          transforms:
            - type: Create
              name: Rows
              config:
                elements:
                  - {id: "%s", schema: "Person", %s}
            - type: ConformToLayout
              name: Entities
              input: Rows
              config:
                layout: {uri: "%s", sha256: "%s"}
                error_handling: {output: refused}
        """;
    String sha = layoutSha();

    Outcome<ExecutionPlan> extra =
        plan(catalogue, yaml.formatted(ID, "colour: red", LAYOUT_URI, sha));
    assertTrue(extra.isFailure());
    assertTrue(messages(extra).contains("[colour]"), messages(extra));

    Outcome<ExecutionPlan> missing =
        plan(catalogue, yaml.formatted(ID, "datasets: [x]", LAYOUT_URI, sha));
    assertTrue(missing.isFailure());
    assertTrue(messages(missing).contains("required properties"), messages(missing));

    Outcome<ExecutionPlan> wrongDigest =
        plan(catalogue, yaml.formatted(ID, "datasets: [x]", LAYOUT_URI, "0".repeat(64)));
    assertTrue(wrongDigest.isFailure());
    assertTrue(messages(wrongDigest).contains("SHA-256"), messages(wrongDigest));
  }

  @Test
  void thePlannedOutputIsTheLayoutsSchema() throws Exception {
    Schema rows =
        Schema.builder()
            .addStringField("id")
            .addStringField("schema")
            .addMapField("properties", FieldType.STRING, FieldType.array(FieldType.STRING))
            .addArrayField("datasets", FieldType.STRING)
            .addMapField("profile", FieldType.STRING, FieldType.STRING)
            .addArrayField("source_data", FieldType.STRING)
            .build();
    BindingDescriptor fixedRows =
        new BindingDescriptor("FixedRows", "test.fixed-rows", "1.0.0", true, false, false, "sdk");
    BindingCatalogue catalogue =
        BindingCatalogue.standard()
            .with(
                fixedRows,
                context ->
                    Map.of(
                        "main",
                        new CollectionContract(
                            SchemaConverter.fromBeamSchema(rows),
                            Boundedness.BOUNDED,
                            context.windowing())))
            .with(ConformToLayout.DESCRIPTOR, ConformToLayout.inference(locations()));
    String yaml =
        """
        pipeline:
          transforms:
            - type: FixedRows
              name: Rows
            - type: ConformToLayout
              name: Entities
              input: Rows
              config:
                layout: {uri: "%s", sha256: "%s"}
                error_handling: {output: refused}
        """
            .formatted(LAYOUT_URI, layoutSha());
    PlannedNode node =
        plan(catalogue, yaml).orThrow().nodes().stream()
            .filter(n -> n.type().equals("ConformToLayout"))
            .findFirst()
            .orElseThrow();
    assertEquals(layout().propertyNames(), node.outputs().get("main").schema().fieldNames());
    assertEquals(
        SchemaConverter.fromBeamSchema(layout().beamSchema()), node.outputs().get("main").schema());
    assertEquals(
        List.of("failed_record", "reason", "field", "detail"),
        node.outputs().get("refused").schema().fieldNames());
  }

  private static Outcome<ExecutionPlan> plan(BindingCatalogue catalogue, String yaml) {
    var doc = new YamlParser().parse(Source.text(yaml, "conform.yaml")).orThrow().document();
    return new PipelinePlanner(catalogue).plan(doc);
  }

  private static String messages(Outcome<?> outcome) {
    List<String> all = new ArrayList<>();
    outcome.diagnostics().forEach(d -> all.add(d.message()));
    all.sort(Comparator.naturalOrder());
    return String.join(" | ", all);
  }
}
