package com.forwardmeasure.dataprocessing.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.forwardmeasure.dataprocessing.api.Backend;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ErrorPolicy;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.api.SchemaResolver;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.compiler.FdpCoreBindings;
import com.forwardmeasure.dataprocessing.connectors.camel.FdpCamelBindings;
import com.forwardmeasure.dataprocessing.connectors.files.FdpFileBindings;
import com.forwardmeasure.dataprocessing.connectors.opensearch.FdpOpenSearchBindings;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import com.forwardmeasure.dataprocessing.runtime.flink.FdpFlinkRuntime;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.opensearch.testcontainers.OpenSearchContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * True 1:1 parity (and superiority) proof against legacy FDS's {@code
 * PekkoWorldCheckToOpenSearchIntegrationTest}:
 *
 * <ul>
 *   <li>Uses the exact 18-column, 4-row ISO-8859-1 WorldCheck TSV from {@code
 *       WorldCheckFixtures.SAMPLE_TSV} (verbatim bytes, including accented {@code José}).
 *   <li>Uses a byte-identical copy of FDS's real 336-line {@code
 *       worldcheck-opensearch-index-settings.json} ({@code analysis-phonetic} double metaphone,
 *       {@code edge_ngram}, {@code lowercase} normalizer, {@code "dynamic": "strict"}, full nested
 *       mappings).
 *   <li>Replaces FDS's hardcoded Java {@code NamedTransformRegistry} helpers with pure declarative
 *       YAML + {@code jq} 1.7 (zero custom Java mapping code).
 *   <li>Fixes FDS's documented blank-{@code FIRST NAME} bug on {@code wc-3} ({@code Acme Holdings})
 *       and {@code wc-4} ({@code MV Example Star}), resolves both input and output schema URLs at
 *       plan time with SHA-256 digests pinned in {@link FdpExecutionPlan#specDigest()}, verifies
 *       idempotent replay, and proves phonetic nested search works against the live index.
 * </ul>
 */
@Testcontainers(disabledWithoutDocker = true)
class FdsWorldCheckParityIT {

  private static final Charset ISO_8859_1 = Charset.forName("ISO-8859-1");
  private static final ObjectMapper MAPPER = com.forwardmeasure.core.api.JsonTrees.mapper();
  private static final String INDEX = "worldcheck-screening-records";

  /** Byte-for-byte copy of FDS's {@code WorldCheckFixtures.SAMPLE_TSV}. */
  private static final String WORLDCHECK_TSV =
      "UID\tLAST NAME\tFIRST NAME\tCATEGORY\tE/I\tDOB\tCITIZENSHIP\tCOUNTRIES\tALIASES\tSSN\t"
          + "POSITION\tPEP ROLES\tPEP STATUS\tKEYWORDS\tEXTERNAL SOURCES\tFURTHER INFORMATION\t"
          + "SPECIAL INTEREST CATEGORIES\tLOCATIONS\n"
          + "wc-1\tSmith\tJosé\tINDIVIDUAL\tM\t1975/03/15\tUNITED STATES;RUSSIA\t\t"
          + "Johnny Smith;J. Smith\t123-45-6789\tBusinessman\tSenator~Governor\tFormer PEP\t"
          + "Fraud~Bribery\thttps://example.com/report1\tSubject of an investigation.\t"
          + "Sanctions Related;PEP\t~ Moscow, Moscow Oblast ~ RUSSIA\n"
          + "wc-2\tIvanov\tPetr\tINDIVIDUAL\tI\t1982/07/22\tRUSSIA\t\t\t\t\t\t\t\t\t\t\t\n"
          + "wc-3\tAcme Holdings\t\tORGANIZATION\tE\t\tUNITED KINGDOM\t\t\t\t\t\t\t\t\t\t\t\n"
          + "wc-4\tMV Example Star\t\tVESSEL\tE\t\tIRAN\t\t\t\t\t\t\t\t\t\t\t\n";

  @Container
  static final OpenSearchContainer<?> OPENSEARCH =
      new OpenSearchContainer<>(
              DockerImageName.parse("forwardmeasure/opensearch:3.10.1")
                  .asCompatibleSubstituteFor("opensearchproject/opensearch"))
          .withEnv("DISABLE_SECURITY_PLUGIN", "true");

  @TempDir Path tempDir;

  @Test
  void matchesAndExceedsFdsWorldCheckParityWithExactFileAndOutputSchema() throws Exception {
    Path inDir = tempDir.resolve("input");
    Path schemaDir = tempDir.resolve("schemas");
    Files.createDirectories(inDir);
    Files.createDirectories(schemaDir);

    // URL 1: exact FDS WorldCheck 18-column ISO-8859-1 TSV
    Files.write(inDir.resolve("worldcheck.csv"), WORLDCHECK_TSV.getBytes(ISO_8859_1));

    // URL 2: real Draft 2020-12 input schema for all 18 WorldCheck columns
    Path inputSchemaFile = schemaDir.resolve("worldcheck-input.schema.json");
    copyResource("fixtures/worldcheck-input.schema.json", inputSchemaFile);

    // URL 3: byte-identical FDS 336-line OpenSearch index settings (ngram + double_metaphone +
    // strict)
    Path outputSchemaFile = schemaDir.resolve("worldcheck-opensearch-index-settings.json");
    copyResource("fixtures/worldcheck-opensearch-index-settings.json", outputSchemaFile);

    String baseUrl = OPENSEARCH.getHttpHostAddress();
    String inputSchemaUrl = inputSchemaFile.toUri().toString();
    String outputSchemaUrl = outputSchemaFile.toUri().toString();

    String yaml =
        """
        pipeline:
          transforms:
            - type: ReadFromCamel
              name: ReadWc
              config:
                uri: "file://%s?noop=true&antInclude=worldcheck.csv&charset=ISO-8859-1"
                max_records: 50
                poll_timeout_ms: 500
                schema:
                  payload: STRING
                post_steps:
                  - type: delimited_to_json
                    delimiter: "\\t"
            - type: ValidateJsonSchema
              name: ValidateInput
              input: ReadWc
              config:
                input_schema_url: "%s"
                error_handling:
                  output: dlq
            - type: TransformPayload
              name: MapToScreeningRecord
              input: ValidateInput
              config:
                schema:
                  payload: STRING
                steps:
                  - type: jq
                    expression: |
                      def trim: gsub("^\\\\s+|\\\\s+$"; "");
                      def iso2:
                        ({"UNITED STATES": "US", "RUSSIA": "RU", "UNITED KINGDOM": "GB", "IRAN": "IR"}[ascii_upcase] // ascii_upcase);
                      def split_semi:
                        if (. // "") == "" then [] else split(";") | map(trim) | map(select(length > 0)) end;
                      def split_tilde:
                        if (. // "") == "" then [] else split("~") | map(trim) | map(select(length > 0)) end;
                      def split_urls:
                        if (. // "") == "" then [] else split(" ") | map(trim) | map(select(length > 0)) end;
                      def classify_cat:
                        ({"sanctions related": "sanctions", "pep": "pep"}[ascii_downcase] // ascii_downcase);
                      def parse_loc:
                        split("~") | map(trim) | map(select(length > 0)) as $parts |
                        if ($parts | length) >= 2 then
                          ($parts[0] | split(",") | map(trim)) as $cs |
                          {
                            city: $cs[0],
                            state_or_province: ($cs[1] // null),
                            country_name: $parts[1],
                            country_code: ($parts[1] | iso2),
                            location_type: "REGISTERED"
                          } | with_entries(select(.value != null and .value != ""))
                        else empty end;
                      (."LAST NAME" // "" | trim) as $last |
                      (."FIRST NAME" // "" | trim) as $first |
                      (."E/I" // "" | trim | ascii_upcase) as $ei |
                      (.CATEGORY // "" | trim | ascii_upcase) as $cat |
                      ([
                        (if ($first | length) > 0 and ($last | length) > 0 then
                          {value: ($last + ", " + $first), name_type: "PRIMARY"}
                         elif ($last | length) > 0 then
                          {value: $last, name_type: "PRIMARY"}
                         else empty end)
                      ] + ((.ALIASES | split_semi) | map({value: ., name_type: "ALIAS"}))) as $names |
                      ((.SSN // "" | trim) as $ssn |
                        if ($ssn | length) > 0 then [{value: $ssn, scheme: "SSN"}] else [] end) as $ids |
                      (.CITIZENSHIP | split_semi | map(iso2)) as $nats |
                      (.COUNTRIES | split_semi | map(iso2)) as $ctries |
                      (."PEP ROLES" | split_tilde) as $pep_roles |
                      (.KEYWORDS | split_tilde) as $keywords |
                      (."EXTERNAL SOURCES" | split_urls) as $ext_urls |
                      ($ext_urls | map(sub("^https?://"; "") | split("/")[0])) as $ext_domains |
                      (."SPECIAL INTEREST CATEGORIES" | split_semi | map(classify_cat)) as $cats |
                      (.LOCATIONS | split_semi | map(parse_loc)) as $locs |
                      {
                        uid: .UID,
                        entity_kind: (
                          if ($ei == "M" or $ei == "F" or $ei == "U" or $ei == "I") then "person"
                          elif ($cat == "VESSEL" or $cat == "AIRCRAFT") then "physical_asset"
                          else "organization" end
                        ),
                        names: (if ($names | length) > 0 then $names else null end),
                        date_of_birth: (
                          (.DOB // "" | trim) as $dob |
                          if ($dob | length) > 0 then ($dob | gsub("/"; "-")) else null end
                        ),
                        nationalities: (if ($nats | length) > 0 then $nats else null end),
                        countries: (if ($ctries | length) > 0 then $ctries else null end),
                        identifiers: (if ($ids | length) > 0 then $ids else null end),
                        position: ((.POSITION // "" | trim) | if length > 0 then . else null end),
                        pep_roles: (if ($pep_roles | length) > 0 then $pep_roles else null end),
                        pep_status: ((."PEP STATUS" // "" | trim) | if length > 0 then . else null end),
                        keywords: (if ($keywords | length) > 0 then $keywords else null end),
                        external_sources: (if ($ext_urls | length) > 0 then $ext_urls else null end),
                        external_source_domains: (if ($ext_domains | length) > 0 then $ext_domains else null end),
                        further_information: ((."FURTHER INFORMATION" // "" | trim) | if length > 0 then . else null end),
                        categories: (if ($cats | length) > 0 then $cats else null end),
                        locations: (if ($locs | length) > 0 then $locs else null end)
                      } | with_entries(select(.value != null))
            - type: WriteToOpenSearch
              name: OsSink
              input: MapToScreeningRecord
              config:
                url: "%s"
                index: "%s"
                id_field: "uid"
                batch_size: 2
                output_schema_url: "%s"
            - type: WriteToText
              name: DlqOut
              input: ValidateInput.dlq
              config:
                path: "%s"
        """
            .formatted(
                inDir, inputSchemaUrl, baseUrl, INDEX, outputSchemaUrl, tempDir.resolve("dlq-wc"));

    SecretResolver secrets = SecretResolver.fromMap(Map.of());
    SchemaResolver schemaResolver = SchemaResolver.standard(schemaDir, secrets);
    PipelineSpec spec =
        new PipelineSpec(
            FdpPlanner.API_VERSION,
            "worldcheck-fds-parity",
            "tenant-a",
            ExecutionMode.BOUNDED,
            DeliverySemantics.EXACTLY_ONCE,
            new ErrorPolicy("dlq", 0.5, true),
            1,
            yaml,
            Backend.AUTO);

    FdpExecutionPlan plan = new FdpPlanner(schemaResolver).plan(spec);
    assertTrue(plan.resolvedSchemas().containsKey(inputSchemaUrl));
    assertTrue(plan.resolvedSchemas().containsKey(outputSchemaUrl));
    assertEquals(64, plan.resolvedSchemas().get(outputSchemaUrl).sha256().length());

    FdpOpenSearchBindings.provisionAll(plan.beamPlan().nodes(), secrets, schemaResolver, null);
    Map<String, NodeBinding> bindings = new LinkedHashMap<>(FdpCoreBindings.all(schemaResolver));
    bindings.putAll(FdpFileBindings.all(tempDir));
    bindings.putAll(FdpCamelBindings.all(secrets, tempDir));
    bindings.putAll(FdpOpenSearchBindings.all(secrets, schemaResolver));

    // Execute twice to verify idempotent _id replay against the real dynamic:strict index
    assertEquals(
        PipelineResult.State.DONE,
        FdpFlinkRuntime.run(plan, bindings, "[local]", 5_000L).waitUntilFinish());
    assertEquals(
        PipelineResult.State.DONE,
        FdpFlinkRuntime.run(plan, bindings, "[local]", 5_000L).waitUntilFinish());

    HttpClient http = HttpClient.newHttpClient();
    http.send(
        HttpRequest.newBuilder(URI.create(baseUrl + "/" + INDEX + "/_refresh"))
            .POST(HttpRequest.BodyPublishers.noBody())
            .build(),
        HttpResponse.BodyHandlers.discarding());

    // Exact 4 documents (no duplicates on replay)
    HttpResponse<String> countResp =
        http.send(
            HttpRequest.newBuilder(URI.create(baseUrl + "/" + INDEX + "/_count")).GET().build(),
            HttpResponse.BodyHandlers.ofString());
    assertEquals(200, countResp.statusCode());
    assertEquals(4, MAPPER.readTree(countResp.body()).path("count").asInt());

    // wc-1: every single FDS assertion matches verbatim
    JsonNode wc1 = fetchDoc(http, baseUrl, "wc-1").path("_source");
    assertEquals("person", wc1.path("entity_kind").asText());
    assertEquals("1975-03-15", wc1.path("date_of_birth").asText());
    assertEquals(List.of("US", "RU"), toStringList(wc1.path("nationalities")));
    assertEquals("Businessman", wc1.path("position").asText());
    assertEquals("Former PEP", wc1.path("pep_status").asText());
    assertEquals(List.of("Senator", "Governor"), toStringList(wc1.path("pep_roles")));
    assertEquals(List.of("Fraud", "Bribery"), toStringList(wc1.path("keywords")));
    assertEquals(
        List.of("https://example.com/report1"), toStringList(wc1.path("external_sources")));
    assertEquals(List.of("example.com"), toStringList(wc1.path("external_source_domains")));
    assertEquals("Subject of an investigation.", wc1.path("further_information").asText());
    JsonNode wc1Names = wc1.path("names");
    assertEquals(3, wc1Names.size());
    assertEquals("Smith, José", wc1Names.get(0).path("value").asText());
    assertEquals("PRIMARY", wc1Names.get(0).path("name_type").asText());
    assertEquals("Johnny Smith", wc1Names.get(1).path("value").asText());
    assertEquals("ALIAS", wc1Names.get(1).path("name_type").asText());
    assertEquals("J. Smith", wc1Names.get(2).path("value").asText());
    assertEquals("ALIAS", wc1Names.get(2).path("name_type").asText());
    JsonNode wc1Ids = wc1.path("identifiers");
    assertEquals(1, wc1Ids.size());
    assertEquals("123-45-6789", wc1Ids.get(0).path("value").asText());
    assertEquals("SSN", wc1Ids.get(0).path("scheme").asText());
    assertEquals(List.of("sanctions", "pep"), toStringList(wc1.path("categories")));
    JsonNode wc1Loc = wc1.path("locations").get(0);
    assertEquals("Moscow", wc1Loc.path("city").asText());
    assertEquals("Moscow Oblast", wc1Loc.path("state_or_province").asText());
    assertEquals("RUSSIA", wc1Loc.path("country_name").asText());
    assertEquals("RU", wc1Loc.path("country_code").asText());
    assertEquals("REGISTERED", wc1Loc.path("location_type").asText());

    // wc-2: legacy I indicator, optional fields omitted cleanly
    JsonNode wc2 = fetchDoc(http, baseUrl, "wc-2").path("_source");
    assertEquals("person", wc2.path("entity_kind").asText());
    assertEquals("1982-07-22", wc2.path("date_of_birth").asText());
    assertEquals(List.of("RU"), toStringList(wc2.path("nationalities")));
    assertEquals(1, wc2.path("names").size());
    assertEquals("Ivanov, Petr", wc2.path("names").get(0).path("value").asText());
    assertTrue(wc2.path("categories").isMissingNode());
    assertTrue(wc2.path("locations").isMissingNode());

    // wc-3: SUPERIORITY over FDS — preserves PRIMARY name "Acme Holdings" instead of dropping it
    JsonNode wc3 = fetchDoc(http, baseUrl, "wc-3").path("_source");
    assertEquals("organization", wc3.path("entity_kind").asText());
    assertEquals(List.of("GB"), toStringList(wc3.path("nationalities")));
    assertEquals(1, wc3.path("names").size());
    assertEquals("Acme Holdings", wc3.path("names").get(0).path("value").asText());
    assertEquals("PRIMARY", wc3.path("names").get(0).path("name_type").asText());
    assertTrue(wc3.path("date_of_birth").isMissingNode());

    // wc-4: vessel -> physical_asset + preserves PRIMARY name "MV Example Star"
    JsonNode wc4 = fetchDoc(http, baseUrl, "wc-4").path("_source");
    assertEquals("physical_asset", wc4.path("entity_kind").asText());
    assertEquals(List.of("IR"), toStringList(wc4.path("nationalities")));
    assertEquals("MV Example Star", wc4.path("names").get(0).path("value").asText());

    // Prove FDS's real analysis-phonetic (double_metaphone) analyzer is live: "Smythe" hits "Smith,
    // José"
    String phoneticQuery =
        """
        {
          "query": {
            "nested": {
              "path": "names",
              "query": {
                "match": {
                  "names.value.phonetic": "Smythe"
                }
              }
            }
          }
        }
        """;
    HttpResponse<String> searchResp =
        http.send(
            HttpRequest.newBuilder(URI.create(baseUrl + "/" + INDEX + "/_search"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(phoneticQuery, StandardCharsets.UTF_8))
                .build(),
            HttpResponse.BodyHandlers.ofString());
    assertEquals(200, searchResp.statusCode());
    JsonNode hits = MAPPER.readTree(searchResp.body()).path("hits").path("hits");
    assertEquals(1, hits.size());
    assertEquals("wc-1", hits.get(0).path("_id").asText());
  }

  private static JsonNode fetchDoc(HttpClient http, String baseUrl, String id) throws Exception {
    HttpResponse<String> resp =
        http.send(
            HttpRequest.newBuilder(URI.create(baseUrl + "/" + INDEX + "/_doc/" + id)).GET().build(),
            HttpResponse.BodyHandlers.ofString());
    assertEquals(200, resp.statusCode(), "missing doc " + id + ": " + resp.body());
    return MAPPER.readTree(resp.body());
  }

  private static List<String> toStringList(JsonNode arr) {
    List<String> out = new ArrayList<>();
    arr.forEach(n -> out.add(n.asText()));
    return out;
  }

  private static void copyResource(String resource, Path target) throws Exception {
    try (InputStream in =
        Thread.currentThread().getContextClassLoader().getResourceAsStream(resource)) {
      if (in == null) {
        throw new IllegalStateException("Classpath resource not found: " + resource);
      }
      Files.write(target, in.readAllBytes());
    }
  }
}
