package com.forwardmeasure.dataprocessing.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import com.forwardmeasure.core.followthemoney.FtmNames;
import com.forwardmeasure.dataprocessing.api.Backend;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ErrorPolicy;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.Locations;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecord;
import com.forwardmeasure.dataprocessing.compiler.DeclarativeSteps;
import com.forwardmeasure.dataprocessing.compiler.FdpCompiler;
import com.forwardmeasure.dataprocessing.connectors.files.layout.ReadWithLayoutBinding;
import com.forwardmeasure.dataprocessing.connectors.files.layout.SourceLayout;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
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
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CompiledPipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.junit.jupiter.api.Test;

/**
 * A customer master export to FollowTheMoney entities, through FDP's planner and compiler, on
 * synthetic rows: the sample client location's layout and mapping (no client's name, no values).
 */
class CustomerMasterFtmEntitiesTest {
  // Extensions the mapping (fdp-locations platform/mappings) declares beside FtM's properties.
  private static final String UID = "uid";

  static final Path SAMPLE =
      Path.of("..", "fdp-locations", "samples", "customer-master").toAbsolutePath().normalize();

  /** The export's header: the layout's 42 columns, four written again, then a trailing '|'. */
  static final List<String> REPEATED =
      List.of(
          "ENTITYS_FULL_NAME",
          "ENTITY_LOCATION_1_COUNTRY",
          "ENTITY_LOCATION_1_CITY",
          "ENTITY_LOCATION_1_STATE_PROVINCE");

  static String line(List<String> columns, Map<String, String> cells) {
    List<String> out = new ArrayList<>();
    for (String c : columns) out.add(cells.getOrDefault(c, ""));
    for (String c : REPEATED) out.add(cells.getOrDefault("again:" + c, cells.getOrDefault(c, "")));
    return String.join("|", out) + "|";
  }

  @Test
  void syntheticCustomerMasterRowsBecomeFollowTheMoneyEntities() throws Exception {
    List<String> columns =
        SourceLayout.parse(Files.readString(SAMPLE.resolve("layouts/customer-master-v2.yaml")))
            .record()
            .beamSchema()
            .getFieldNames();
    Path inputs = Path.of("target", "customer-master-ftm-test").toAbsolutePath();
    Files.createDirectories(inputs);
    Path file = inputs.resolve("synthetic-customer-master.csv");
    List<String> header = new ArrayList<>(columns);
    header.addAll(REPEATED);
    List<String> lines = new ArrayList<>();
    lines.add(String.join("|", header) + "|");
    lines.add(
        line(
            columns,
            cells(
                "ENTITYS_UNIQUE_ID",
                "C-1",
                "ENTITYS_TYPE",
                "Individual",
                "ENTITYS_FULL_NAME",
                "Jordan Sample",
                "ENTITY_FIRST_NAME",
                "Jordan",
                "ENTITY_LAST_NAME",
                "Sample",
                "DATE_OF_BIRTH_DATE_OF_INCORPORATION",
                "19800215",
                "COUNTRY_OF_CITIZENSHIP_INCORPORATION",
                "United States",
                "ENTITY_LOCATION_1_CITY",
                "Sampletown",
                "ENTITY_LOCATION_1_COUNTRY",
                "Canada",
                "ENTITY_PUBLIC_IDENTIFIER",
                "{PPT}A1234567; {SSN}XXX-XX-1234",
                "LAST_UPDATED_DATE",
                "2026-03-30")));
    lines.add(
        line(
            columns,
            cells(
                "ENTITYS_UNIQUE_ID",
                "C-2",
                "ENTITYS_TYPE",
                "Mutual Fund",
                "ENTITYS_FULL_NAME",
                "Sample Growth Fund",
                "ENTITY_PUBLIC_IDENTIFIER",
                "{LEI}5493000SAMPLE00000X; {GIIN}SAMPLE.00000.SL.840")));
    lines.add(
        line(
            columns,
            cells(
                "ENTITYS_UNIQUE_ID",
                "C-3",
                "ENTITYS_TYPE",
                "Government",
                "ENTITYS_FULL_NAME",
                "Sample Treasury")));
    lines.add(
        line(
            columns,
            cells(
                "ENTITYS_UNIQUE_ID",
                "C-4",
                "ENTITYS_TYPE",
                "Trust (Corp & Ind)",
                "ENTITYS_FULL_NAME",
                "Sample Family Trust")));
    lines.add(
        line(
            columns,
            cells(
                "ENTITYS_UNIQUE_ID",
                "C-5",
                "ENTITYS_TYPE",
                "No Such Type",
                "ENTITYS_FULL_NAME",
                "Unlisted Party")));
    lines.add(
        line(
            columns,
            cells(
                "ENTITYS_UNIQUE_ID",
                "C-6",
                "ENTITYS_TYPE",
                "Bank",
                "ENTITYS_FULL_NAME",
                "First Name",
                "again:ENTITYS_FULL_NAME",
                "Other Name")));
    Files.writeString(file, String.join("\n", lines) + "\n", StandardCharsets.UTF_8);

    Locations locations =
        Locations.of(
            List.of(
                new Locations.Location(
                    "platform", WorldCheckFtmEntitiesTest.PLATFORM.toString(), Set.of("*")),
                new Locations.Location("client", SAMPLE.toString(), Set.of("tenant-a")),
                new Locations.Location("inputs", inputs.toString(), Set.of("tenant-a"))));
    DeclarativeSteps steps =
        new DeclarativeSteps(
            locations, PackLoader.load(), new ReadWithLayoutBinding.InputPolicy(List.of()));
    String yaml =
        """
        pipeline:
          transforms:
            - type: ReadWithLayout
              name: ReadCustomerMaster
              config:
                layout: {uri: "location://client/layouts/customer-master-v2.yaml", sha256: "%s"}
                input: {uri: "location://inputs/synthetic-customer-master.csv", sha256: "%s"}
                error_handling: {output: refused}
            - type: EntityMapping
              name: Entities
              input: {cm: ReadCustomerMaster}
              config:
                mapping: {uri: "location://client/mappings/customer-master-ftm-v1.yaml", sha256: "%s"}
                layout: {uri: "location://platform/layouts/ftm-entity-v1.json", sha256: "%s"}
                error_handling: {output: refused}
        """
            .formatted(
                WorldCheckFtmEntitiesTest.sha(SAMPLE.resolve("layouts/customer-master-v2.yaml")),
                WorldCheckFtmEntitiesTest.sha(file),
                WorldCheckFtmEntitiesTest.sha(
                    SAMPLE.resolve("mappings/customer-master-ftm-v1.yaml")),
                WorldCheckFtmEntitiesTest.sha(
                    WorldCheckFtmEntitiesTest.PLATFORM.resolve("layouts/ftm-entity-v1.json")));
    FdpExecutionPlan plan =
        new FdpPlanner(FdpPlanner.standardCatalogue(), null, steps)
            .plan(
                new PipelineSpec(
                    FdpPlanner.API_VERSION,
                    "customer-master-ftm",
                    "tenant-a",
                    ExecutionMode.BOUNDED,
                    DeliverySemantics.AT_LEAST_ONCE,
                    new ErrorPolicy("refused", 1.0, false),
                    1,
                    yaml,
                    Backend.AUTO));
    CompiledPipeline compiled =
        FdpCompiler.withBindings(steps.bindings("tenant-a"))
            .compile(plan, PipelineOptionsFactory.create());

    PAssert.that(
            WorldCheckFtmEntitiesTest.json(
                compiled.rows(OutputRef.main("Entities")).orThrow(), "EntitiesJson"))
        .satisfies(
            all -> {
              Map<String, FtmEntityRecord> byUid = new TreeMap<>();
              for (String s : all) {
                FtmEntityRecord n = WorldCheckFtmEntitiesTest.entity(s);
                byUid.put(n.extensions().get(UID).get(0), n);
              }
              assertEquals(Set.of("C-1", "C-2", "C-3", "C-4"), byUid.keySet(), all::toString);
              FtmEntityRecord person = byUid.get("C-1");
              Map<String, List<String>> p = person.properties();
              assertEquals(FtmNames.Schema.PERSON, person.schema());
              assertEquals(List.of("Jordan Sample"), p.get(FtmNames.Property.NAME));
              assertEquals(List.of("1980-02-15"), p.get(FtmNames.Property.BIRTH_DATE));
              assertEquals(List.of("us"), p.get(FtmNames.Property.CITIZENSHIP));
              assertEquals(List.of("ca"), p.get(FtmNames.Property.COUNTRY));
              assertEquals(List.of("Sampletown, Canada"), p.get(FtmNames.Property.ADDRESS));
              assertEquals(List.of("A1234567"), p.get(FtmNames.Property.PASSPORT_NUMBER));
              assertFalse(
                  p.containsKey(FtmNames.Property.ID_NUMBER), "a masked SSN is no idNumber");
              assertEquals(List.of("2026-03-30"), p.get(FtmNames.Property.MODIFIED_AT));
              FtmEntityRecord fund = byUid.get("C-2");
              assertEquals(FtmNames.Schema.COMPANY, fund.schema());
              assertEquals("organization", fund.profile().kind());
              assertEquals(
                  List.of("5493000SAMPLE00000X"),
                  fund.properties().get(FtmNames.Property.LEI_CODE));
              assertEquals(
                  List.of("SAMPLE.00000.SL.840"),
                  fund.properties().get(FtmNames.Property.GII_NUMBER));
              assertEquals(
                  List.of("mutual_fund"), fund.properties().get(FtmNames.Property.CLASSIFICATION));
              assertEquals(FtmNames.Schema.PUBLIC_BODY, byUid.get("C-3").schema());
              FtmEntityRecord trust = byUid.get("C-4");
              assertEquals(FtmNames.Schema.ORGANIZATION, trust.schema());
              assertEquals("trust", trust.profile().kind());
              assertEquals(List.of("trust"), trust.properties().get(FtmNames.Property.LEGAL_FORM));
              return null;
            });
    PAssert.that(
            reasons(compiled.rows(OutputRef.of("Entities", "refused")).orThrow(), "MapRefusals"))
        .containsInAnyOrder("no_schema");
    PAssert.that(
            reasons(
                compiled.rows(OutputRef.of("ReadCustomerMaster", "refused")).orThrow(),
                "ReadRefusals"))
        .containsInAnyOrder("duplicate_column_differs");
    compiled.pipeline().run().waitUntilFinish();
  }

  static PCollection<String> reasons(PCollection<Row> rows, String label) {
    return rows.apply(
        label, MapElements.into(TypeDescriptors.strings()).via(r -> OfacFtmEntitiesTest.reason(r)));
  }

  static Map<String, String> cells(String... kv) {
    Map<String, String> m = new HashMap<>();
    for (int i = 0; i < kv.length; i += 2) m.put(kv[i], kv[i + 1]);
    return m;
  }
}
