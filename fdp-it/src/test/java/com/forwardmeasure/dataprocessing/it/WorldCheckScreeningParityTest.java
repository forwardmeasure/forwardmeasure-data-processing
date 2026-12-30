package com.forwardmeasure.dataprocessing.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.dataprocessing.api.steps.ScreeningDocumentRecord;
import com.forwardmeasure.dataprocessing.api.steps.ScreeningDocumentRecordIdentifiersInner;
import com.forwardmeasure.dataprocessing.compiler.DeclarativeSteps;
import com.forwardmeasure.dataprocessing.compiler.FdpCompiler;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CompiledPipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.junit.jupiter.api.Test;

/**
 * World-Check on FDP gives the screening documents Entity Intelligence gives today. The synthetic
 * rows of {@code parity/worldcheck-parity-rows.tsv} go through FDP (ReadWithLayout, EntityMapping
 * with the platform's World-Check mapping, ScreeningDocuments) and are compared, document by
 * document, with {@code parity/worldcheck-fei-documents.json}: what Entity Intelligence's ingestion
 * (worker-common SimpleSourceRows, the v2 World-Check contract) makes of the same rows. That file
 * is written by FEI's FdpWorldCheckParityGoldenTest; regenerate it after changing the rows or FEI's
 * mapping (the command is in that test's documentation).
 *
 * <p>The comparison ignores only what differs by representation, not by content:
 *
 * <ul>
 *   <li>a field or member that is null is the same as one that is absent (FEI leaves nulls out;
 *       FDP's documents are rows of the layout, with every field);
 *   <li>an empty source cell: FEI keeps it as {@code ""}, FDP's source layout reads it as null
 *       ({@code null_literals: ['']}); both are left out of {@code source_data} before comparing;
 *   <li>identifiers are compared in (scheme, match_value) order: FEI keeps the cells' order, FDP
 *       joins each holder's Identification entities by key, which has no order.
 * </ul>
 */
class WorldCheckScreeningParityTest {

  static final Path PARITY =
      Path.of("src", "test", "resources", "parity").toAbsolutePath().normalize();
  static final ObjectMapper JSON = new ObjectMapper();

  @Test
  void fdpGivesEntityIntelligencesScreeningDocuments() throws Exception {
    Path inputs = Path.of("target", "worldcheck-parity-test").toAbsolutePath();
    Files.createDirectories(inputs);
    Path file = inputs.resolve("synthetic-world-check.tsv");
    Files.copy(
        PARITY.resolve("worldcheck-parity-rows.tsv"), file, StandardCopyOption.REPLACE_EXISTING);
    DeclarativeSteps steps = WorldCheckFtmEntitiesTest.steps(inputs);
    String more =
        """
            - type: ScreeningDocuments
              name: Documents
              input: {entities: Entities}
              config:
                layout: {uri: "location://platform/layouts/screening-document-v2.json", sha256: "%s"}
                # FtM's country also has the countries of the record's locations; the screening
                # field is the COUNTRIES column alone (the extension), even when it is empty.
                extensions_only: [countries]
                error_handling: {output: refused}
        """
            .formatted(
                WorldCheckFtmEntitiesTest.sha(
                    WorldCheckFtmEntitiesTest.PLATFORM.resolve(
                        "layouts/screening-document-v2.json")));
    FdpExecutionPlan plan =
        WorldCheckFtmEntitiesTest.plan(steps, WorldCheckFtmEntitiesTest.pipelineYaml(file, more));
    CompiledPipeline compiled =
        FdpCompiler.withBindings(steps.bindings("tenant-a"))
            .compile(plan, PipelineOptionsFactory.create());
    PCollection<Row> documents = compiled.rows(OutputRef.main("Documents")).orThrow();

    ParityGolden golden =
        ContractJson.read(
            JsonTrees.read(Files.readAllBytes(PARITY.resolve("worldcheck-fei-documents.json"))),
            ParityGolden.class);
    Map<String, JsonNode> expected = new TreeMap<>();
    List<String> refusedByFei = new ArrayList<>();
    for (ParityRecord r : golden.records()) {
      if (r.document() != null && !r.document().isNull())
        expected.put(r.uid(), normal(r.document()));
      else refusedByFei.add(r.uid());
    }
    assertFalse(expected.isEmpty(), "the golden file has documents");
    assertFalse(refusedByFei.isEmpty(), "the rows include one Entity Intelligence refuses");

    PAssert.that(WorldCheckFtmEntitiesTest.json(documents, "DocumentsJson"))
        .satisfies(
            all -> {
              Map<String, JsonNode> actual = new TreeMap<>();
              for (String s : all) {
                JsonNode d = normal(WorldCheckFtmEntitiesTest.tree(s));
                actual.put(d.path(UID).asText(), d);
              }
              assertEquals(expected.keySet(), actual.keySet(), "the same records are documents");
              for (String uid : expected.keySet()) {
                JsonNode want = expected.get(uid);
                JsonNode got = actual.get(uid);
                List<String> fields = new ArrayList<>();
                want.fieldNames().forEachRemaining(fields::add);
                got.fieldNames()
                    .forEachRemaining(
                        f -> {
                          if (!fields.contains(f)) fields.add(f);
                        });
                for (String f : fields) {
                  assertEquals(
                      want.get(f),
                      got.get(f),
                      () -> "record " + uid + " field " + f + "\nFEI: " + want + "\nFDP: " + got);
                }
              }
              return null;
            });
    compiled.pipeline().run().waitUntilFinish();
    for (String uid : refusedByFei) assertTrue(!expected.containsKey(uid));
  }

  /**
   * Entity Intelligence's screening documents for the parity rows (worldcheck-fei-documents.json,
   * written by its FdpWorldCheckParityGoldenTest).
   */
  @JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
  record ParityGolden(String generatedBy, List<ParityRecord> records) {}

  /** One row: its document, or the code it was refused with, and the reasons of values left out. */
  @JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
  record ParityRecord(
      String uid, String status, JsonNode document, String failureCode, List<String> refusals) {}

  static final String UID = ContractJson.name(ScreeningDocumentRecord::uid);
  static final String SOURCE_DATA = ContractJson.name(ScreeningDocumentRecord::sourceData);
  static final String IDENTIFIERS = ContractJson.name(ScreeningDocumentRecord::identifiers);

  /** The document without nulls, empty source cells, and with identifiers in a fixed order. */
  static JsonNode normal(JsonNode document) {
    JsonNode d = withoutNulls(document.deepCopy());
    if (d.get(SOURCE_DATA) instanceof ObjectNode source) {
      Iterator<Map.Entry<String, JsonNode>> it = source.properties().iterator();
      while (it.hasNext()) {
        JsonNode v = it.next().getValue();
        if (v.isTextual() && v.textValue().isEmpty()) it.remove();
      }
    }
    if (d.get(IDENTIFIERS) instanceof ArrayNode ids) {
      List<JsonNode> sorted = new ArrayList<>();
      ids.forEach(sorted::add);
      sorted.sort(
          Comparator.comparing(
              (JsonNode i) -> {
                ScreeningDocumentRecordIdentifiersInner id =
                    ContractJson.readKnown(i, ScreeningDocumentRecordIdentifiersInner.class);
                return id.scheme() + "\u0000" + id.matchValue();
              }));
      ids.removeAll();
      sorted.forEach(ids::add);
    }
    return d;
  }

  static JsonNode withoutNulls(JsonNode n) {
    if (n instanceof ObjectNode o) {
      Iterator<Map.Entry<String, JsonNode>> it = o.properties().iterator();
      while (it.hasNext()) {
        Map.Entry<String, JsonNode> e = it.next();
        if (e.getValue().isNull()) it.remove();
        else withoutNulls(e.getValue());
      }
    } else if (n instanceof ArrayNode a) {
      a.forEach(WorldCheckScreeningParityTest::withoutNulls);
    }
    return n;
  }
}
