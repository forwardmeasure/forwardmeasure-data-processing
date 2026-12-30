package com.forwardmeasure.dataprocessing.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.core.followthemoney.FtmNames;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecord;
import com.forwardmeasure.dataprocessing.api.steps.ScreeningDocumentRecord;
import com.forwardmeasure.dataprocessing.compiler.DeclarativeSteps;
import com.forwardmeasure.dataprocessing.compiler.FdpCompiler;
import com.forwardmeasure.dataprocessing.connectors.sinks.WriteWithConstraintsBinding;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CompiledPipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.hc.core5.http.HttpHost;
import org.junit.jupiter.api.Test;
import org.opensearch.client.json.jackson.JacksonJsonpMapper;
import org.opensearch.client.opensearch.OpenSearchClient;
import org.opensearch.client.opensearch._types.SortOrder;
import org.opensearch.client.opensearch._types.query_dsl.Query;
import org.opensearch.client.opensearch.core.search.Hit;
import org.opensearch.client.opensearch.core.search.HitsMetadata;
import org.opensearch.client.opensearch.indices.IndexState;
import org.opensearch.client.transport.httpclient5.ApacheHttpClient5TransportBuilder;
import org.opensearch.testcontainers.OpenSearchContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * Synthetic World-Check rows to FollowTheMoney entities in OpenSearch, through FDP's planner,
 * compiler and the {@code WriteWithConstraints} sink, with the platform's FtM entity index.
 */
@Testcontainers(disabledWithoutDocker = true)
class WorldCheckFtmOpenSearchIT {

  @Container
  static final OpenSearchContainer<?> OPENSEARCH =
      new OpenSearchContainer<>(
              DockerImageName.parse("forwardmeasure/opensearch:3.10.1")
                  .asCompatibleSubstituteFor("opensearchproject/opensearch"))
          .withEnv("DISABLE_SECURITY_PLUGIN", "true");

  static final String ID = ContractJson.name(FtmEntityRecord::id);
  static final String PROPERTIES = ContractJson.name(FtmEntityRecord::properties);
  static final String UID = ContractJson.name(ScreeningDocumentRecord::uid);

  /** The exact-value subfield OpenSearch's dynamic mapping gives a text field. */
  static final String KEYWORD = ".keyword";

  static final String INDEX = "worldcheck-ftm-it";
  // Entity Intelligence prepares its screening index from the population's ingestion contract
  // before a run; here it is made with OpenSearch's own field mapping, without date detection
  // (a World-Check date may be a year or a month alone).
  static final String SCREENING_INDEX = "refpop-worldcheck-it";

  @Test
  void worldCheckEntitiesAreIndexedAsFollowTheMoneyEntities() throws Exception {
    String base = OPENSEARCH.getHttpHostAddress();
    OpenSearchClient client = client(base);
    // The platform's FtM entity index, as the deployment defines it.
    IndexState index =
        read(WorldCheckFtmEntitiesTest.PLATFORM.resolve("indexes/ftm-entities-v1.json"));
    assertTrue(
        client
            .indices()
            .create(c -> c.index(INDEX).settings(index.settings()).mappings(index.mappings()))
            .acknowledged());
    assertTrue(
        client
            .indices()
            .create(c -> c.index(SCREENING_INDEX).mappings(m -> m.dateDetection(false)))
            .acknowledged());
    Path inputs = Path.of("target", "worldcheck-ftm-it").toAbsolutePath();
    Path file = WorldCheckFtmEntitiesTest.writeInput(inputs);
    DeclarativeSteps steps = WorldCheckFtmEntitiesTest.steps(inputs);
    String sink =
        """
            - type: WriteWithConstraints
              name: EntityIndex
              input: Entities
              config:
                sink: {kind: opensearch, id: id, url: "%s", index: %s, request_timeout: PT60S}
                batching: {max_records: 2, max_bytes: 8388608, max_linger: PT1S}
                concurrency: {writers: 2}
                rate: {records_per_second: 1000}
                error_handling: {output: rejected_by_sink}
            - type: ScreeningDocuments
              name: Documents
              input: {entities: Entities}
              config:
                layout: {uri: "location://platform/layouts/screening-document-v2.json", sha256: "%s"}
                extensions_only: [countries]
                error_handling: {output: refused}
            - type: WriteWithConstraints
              name: ScreeningIndex
              input: Documents
              config:
                sink: {kind: opensearch, id: uid, url: "%s", index: %s, request_timeout: PT60S}
                batching: {max_records: 2, max_bytes: 8388608, max_linger: PT1S}
                concurrency: {writers: 2}
                rate: {records_per_second: 1000}
                error_handling: {output: rejected_by_sink}
        """
            .formatted(
                base,
                INDEX,
                WorldCheckFtmEntitiesTest.sha(
                    WorldCheckFtmEntitiesTest.PLATFORM.resolve(
                        "layouts/screening-document-v2.json")),
                base,
                SCREENING_INDEX);
    FdpExecutionPlan plan =
        WorldCheckFtmEntitiesTest.plan(steps, WorldCheckFtmEntitiesTest.pipelineYaml(file, sink));

    Map<String, NodeBinding> bindings = new LinkedHashMap<>(steps.bindings("tenant-a"));
    bindings.putAll(WriteWithConstraintsBinding.all(SecretResolver.fromMap(Map.of())));
    CompiledPipeline compiled =
        FdpCompiler.withBindings(bindings).compile(plan, PipelineOptionsFactory.create());
    PAssert.that(compiled.rows(OutputRef.of("EntityIndex", "rejected_by_sink")).orThrow()).empty();
    PAssert.that(compiled.rows(OutputRef.of("Documents", "refused")).orThrow()).empty();
    PAssert.that(compiled.rows(OutputRef.of("ScreeningIndex", "rejected_by_sink")).orThrow())
        .empty();
    PipelineResult.State state = compiled.pipeline().run().waitUntilFinish();
    assertEquals(PipelineResult.State.DONE, state);

    client.indices().refresh(r -> r.index(INDEX));
    HitsMetadata<JsonNode> hits =
        client
            .search(
                q ->
                    q.index(INDEX)
                        .size(100)
                        .sort(o -> o.field(by -> by.field(ID).order(SortOrder.Asc))),
                JsonNode.class)
            .hits();
    // Three subjects, two links, and the person's two passports.
    assertEquals(7, hits.total().value(), hits::toString);
    Map<String, Integer> bySchema = new TreeMap<>();
    for (Hit<JsonNode> h : hits.hits()) {
      FtmEntityRecord entity = source(h, FtmEntityRecord.class);
      bySchema.merge(entity.schema(), 1, Integer::sum);
      assertEquals(h.id(), entity.id());
    }
    assertEquals(
        Map.of(
            FtmNames.Schema.ORGANIZATION, 1,
            FtmNames.Schema.PASSPORT, 2,
            FtmNames.Schema.PERSON, 1,
            FtmNames.Schema.UNKNOWN_LINK, 2,
            FtmNames.Schema.VESSEL, 1),
        bySchema);

    Query named =
        Query.of(
            m ->
                m.match(
                    t ->
                        t.field(property(FtmNames.Property.NAME))
                            .query(v -> v.stringValue("alex example"))));
    Query pep =
        Query.of(
            m ->
                m.term(
                    t ->
                        t.field(property(FtmNames.Property.TOPICS))
                            .value(v -> v.stringValue("role.pep"))));
    Query french =
        Query.of(
            m ->
                m.term(
                    t ->
                        t.field(property(FtmNames.Property.CITIZENSHIP))
                            .value(v -> v.stringValue("fr"))));
    HitsMetadata<JsonNode> person =
        client
            .search(
                q -> q.index(INDEX).query(all -> all.bool(b -> b.must(named, pep, french))),
                JsonNode.class)
            .hits();
    assertEquals(1, person.total().value(), person::toString);
    assertEquals(
        FtmNames.Schema.PERSON, source(person.hits().get(0), FtmEntityRecord.class).schema());

    // One screening document per subject, keyed by its World-Check UID, with the fields Entity
    // Intelligence's recall reads.
    client.indices().refresh(r -> r.index(SCREENING_INDEX));
    HitsMetadata<JsonNode> docs =
        client
            .search(
                q ->
                    q.index(SCREENING_INDEX)
                        .size(100)
                        .sort(o -> o.field(by -> by.field(UID + KEYWORD).order(SortOrder.Asc))),
                JsonNode.class)
            .hits();
    Map<String, ScreeningDocumentRecord.EntityKindEnum> kinds = new TreeMap<>();
    Map<String, ScreeningDocumentRecord> byUid = new TreeMap<>();
    for (Hit<JsonNode> h : docs.hits()) {
      ScreeningDocumentRecord d = source(h, ScreeningDocumentRecord.class);
      assertEquals(h.id(), d.uid(), d::toString);
      kinds.put(d.uid(), d.entityKind());
      byUid.put(d.uid(), d);
    }
    assertEquals(
        Map.of(
            "1001", ScreeningDocumentRecord.EntityKindEnum.PERSON,
            "1002", ScreeningDocumentRecord.EntityKindEnum.ORGANIZATION,
            "1003", ScreeningDocumentRecord.EntityKindEnum.PHYSICAL_ASSET),
        kinds,
        docs::toString);
    assertTrue(!byUid.get("1001").names().isEmpty(), byUid.get("1001")::toString);
    assertEquals(2, byUid.get("1001").identifiers().size(), byUid.get("1001")::toString);
    // The vessel's IMO number and MMSI, which are its own properties, are its identifiers.
    assertEquals(2, byUid.get("1003").identifiers().size(), byUid.get("1003")::toString);
  }

  /** A hit's stored document, read as the contract reads it (dates included). */
  private static <T> T source(Hit<JsonNode> hit, Class<T> type) {
    return ContractJson.read(hit.source(), type);
  }

  /** A field of an entity's FtM properties, as the index maps it. */
  private static String property(String name) {
    return PROPERTIES + "." + name;
  }

  /** OpenSearch's typed client for the container, reading and writing JSON as the platform does. */
  static OpenSearchClient client(String base) throws java.net.URISyntaxException {
    return new OpenSearchClient(
        ApacheHttpClient5TransportBuilder.builder(HttpHost.create(base))
            .setMapper(new JacksonJsonpMapper(JsonTrees.mapper()))
            .build());
  }

  /** An index definition file (settings and mappings), as OpenSearch's own model of an index. */
  static IndexState read(Path definition) throws java.io.IOException {
    JacksonJsonpMapper mapper = new JacksonJsonpMapper(JsonTrees.mapper());
    try (var in = Files.newInputStream(definition);
        var parser = mapper.jsonProvider().createParser(in)) {
      return IndexState._DESERIALIZER.deserialize(parser, mapper);
    }
  }
}
