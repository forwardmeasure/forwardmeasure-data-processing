package com.forwardmeasure.dataprocessing.transforms.screening;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.core.followthemoney.FtmModel;
import com.forwardmeasure.dataprocessing.api.Locations;
import com.forwardmeasure.dataprocessing.api.RunCounter;
import com.forwardmeasure.dataprocessing.api.RunCounterReason;
import com.forwardmeasure.dataprocessing.api.RunCounters;
import com.forwardmeasure.dataprocessing.api.StepSettings;
import com.forwardmeasure.dataprocessing.api.StepTypes;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecord;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecordProfile;
import com.forwardmeasure.dataprocessing.api.steps.ScreeningDocumentRecord;
import com.forwardmeasure.dataprocessing.api.steps.ScreeningDocumentsConfig;
import com.forwardmeasure.dataprocessing.transforms.ConformToLayout;
import com.forwardmeasure.dataprocessing.transforms.Refusals;
import com.forwardmeasure.dataprocessing.transforms.TargetLayout;
import com.forwardmeasure.platform.entityprofiles.CatalogueRefused;
import com.forwardmeasure.platform.entityprofiles.EntityProfileCatalogue;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.RowsAsJson;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.SchemaConverter;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingDescriptor;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.CollectionContract;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.OutputInference;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.join.CoGbkResult;
import org.apache.beam.sdk.transforms.join.CoGroupByKey;
import org.apache.beam.sdk.transforms.join.KeyedPCollectionTuple;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;

/**
 * {@code ScreeningDocuments}: FollowTheMoney entities, as FDP's entity mappings make them, to
 * Entity Intelligence's screening documents (screening-document-schema-v2), so that a reference
 * population mapped once to FtM is screened as it is today. The step is provider-free: it reads FtM
 * properties, the entity's profile, the entity profile catalogue, and extensions the mapping gave
 * under a screening field's own name.
 *
 * <pre>{@code
 * - type: ScreeningDocuments
 *   name: Documents
 *   input: {entities: Entities}
 *   config:
 *     layout: {uri: "location://platform/layouts/screening-document-v2.json", sha256: "..."}
 *     catalogue: {uri: "location://tenant/catalogue/extension.yaml", sha256: "..."}  # optional
 *     extensions_only: [countries]  # optional: these fields never fall back to FtM properties
 *     error_handling: {output: refused}
 * }</pre>
 *
 * <p>Which entities are documents: an entity whose profile is an entity profile (person,
 * organization, ...). An entity whose schema is an FtM edge, or whose profile kind is {@code
 * relationship} or {@code fact}, is not one and is counted under {@code skipped.<kind>}. An
 * Identification-family entity, or one profiled as an {@code identifier}, joins its holder (a
 * GroupByKey on the holder's id) and gives the holder an identifier. An entity without a profile
 * kind, an identifier without a holder, or one whose holder is not a document of this run, is
 * refused with its reason.
 *
 * <p>Each field (E: an extension of the screening field's own name, which, when present, wins):
 *
 * <ul>
 *   <li>uid: E {@code uid}, else the FtM id;
 *   <li>entity_kind, entity_subtype: profile.kind, profile.subtype;
 *   <li>listing_categories: E, each once;
 *   <li>names: PRIMARY {@code lastName, firstName} (or the one given, or the first name), other
 *       names, aliases and previous names ALIAS, weak aliases LOW_QUALITY; each once without case
 *       (FEI CanonicalFieldTransforms.names);
 *   <li>dates, date_details: E {@code dates}, else birthDate and incorporationDate; every date once
 *       at its precision, dates the DAY ones (FEI precision_ymd_dates, exact_ymd_dates);
 *   <li>nationalities: E, else nationality and citizenship (or their extensions); countries: E,
 *       else country; upper case, each once (FEI parse_semicolon_iso2_list);
 *   <li>locations: E, one JSON object per location with the screening keys; each once;
 *       location_country_codes: E, else each location's country code once;
 *   <li>identifiers: see {@link ScreeningDocumentBuilder}; refused values are counted under {@code
 *       issues.<reason>} (FEI WorldCheckKinds.qualify, ScreeningDocuments.keepProfileIdentifiers);
 *   <li>source_data: the first source row's cells, less FDP's {@code _source} and {@code _offset};
 *   <li>title, position, place_of_birth, further_information: E, else title, position, birthPlace,
 *       notes; update_category, editor, pep_status: E;
 *   <li>source_categories, source_subcategories, company_ids, linked_record_ids, pep_roles,
 *       special_interest_categories: E as given; keywords: E, else keywords; categories: E once;
 *   <li>external_sources: E, else sourceUrl, once each; external_source_domains: E, else their
 *       hosts (FEI extract_url_domains);
 *   <li>age: E as a non-negative integer; deceased: E as yes or no (FEI optional_*); entered_date,
 *       updated_date, age_as_of_date: E, else createdAt, modifiedAt; the first DAY date.
 * </ul>
 *
 * Each document is built as the layout's own record ({@link ScreeningDocumentRecord}, generated
 * from the layout) and conformed to the layout ({@link TargetLayout#conform}); one that does not
 * fit is refused with the reason. A row that is not an entity of layouts/ftm-entity-v1.json is
 * refused as {@code invalid_entity}. Counters are in {@code fdp.step.<step>}.
 */
public final class ScreeningDocuments {

  public static final String YAML_TYPE = StepTypes.SCREENING_DOCUMENTS;
  public static final String INPUT = StepTypes.SCREENING_DOCUMENTS_INPUT;

  public static final BindingDescriptor DESCRIPTOR =
      new BindingDescriptor(
          YAML_TYPE, "fdp.screening.documents", "1.0.0", false, false, true, "sdk");

  /** The screening fields that fall back to FtM properties when the extension is absent. */
  public static final Set<String> FALLBACK_FIELDS =
      Set.of(
          ScreeningDocumentBuilder.DATES,
          ScreeningDocumentBuilder.NATIONALITIES,
          ScreeningDocumentBuilder.COUNTRIES,
          ScreeningDocumentBuilder.LOCATION_COUNTRY_CODES,
          ScreeningDocumentBuilder.TITLE,
          ScreeningDocumentBuilder.POSITION,
          ScreeningDocumentBuilder.PLACE_OF_BIRTH,
          ScreeningDocumentBuilder.FURTHER_INFORMATION,
          ScreeningDocumentBuilder.KEYWORDS,
          ScreeningDocumentBuilder.EXTERNAL_SOURCES,
          ScreeningDocumentBuilder.EXTERNAL_SOURCE_DOMAINS,
          ScreeningDocumentBuilder.ENTERED_DATE,
          ScreeningDocumentBuilder.UPDATED_DATE);

  /** The catalogue's profile kinds of the entities that are no document of their own. */
  static final String RELATIONSHIP_KIND = "relationship";

  static final String FACT_KIND = "fact";

  /** Where a refused entity's holder, and its id, are in the entity. */
  static final String HOLDER_PATH =
      ContractJson.name(FtmEntityRecord::properties) + "." + ScreeningDocumentBuilder.Ftm.HOLDER;

  static final String ID_PATH = ContractJson.name(FtmEntityRecord::id);

  /** The kinds a document may have: the layout's entity kinds. */
  static final Set<String> KINDS =
      java.util.Arrays.stream(ScreeningDocumentRecord.EntityKindEnum.values())
          .map(ScreeningDocumentRecord.EntityKindEnum::value)
          .collect(java.util.stream.Collectors.toCollection(java.util.TreeSet::new));

  static final String KIND_PATH =
      ContractJson.name(FtmEntityRecord::profile)
          + "."
          + ContractJson.name(FtmEntityRecordProfile::kind);

  private ScreeningDocuments() {}

  /** The step's configuration: the target layout and the catalogue extension's bytes, if any. */
  public record Config(
      TargetLayout layout,
      byte[] catalogueExtension,
      String catalogueSource,
      Set<String> extensionsOnly)
      implements Serializable {
    private static final long serialVersionUID = 1L;

    /** The platform catalogue, with the extension when the step names one. */
    EntityProfileCatalogue catalogue() {
      EntityProfileCatalogue platform = EntityProfileCatalogue.load();
      return catalogueExtension == null
          ? platform
          : platform.extend(catalogueExtension, catalogueSource);
    }
  }

  /** Reads and checks a step's config: every key known, documents pinned by SHA-256. */
  public static Config config(JsonNode config, Locations.ForTenant locations) {
    if (config == null)
      throw new IllegalArgumentException("ScreeningDocuments needs a config with a layout");
    ScreeningDocumentsConfig settings = StepSettings.read(config, ScreeningDocumentsConfig.class);
    Locations.Reference layoutRef = Locations.Reference.of(settings.layout());
    TargetLayout layout;
    try {
      layout = TargetLayout.of(JsonTrees.read(locations.read(layoutRef)));
    } catch (IllegalArgumentException ex) {
      throw new IllegalArgumentException(layoutRef.uri() + " is not valid JSON", ex);
    }
    ConformToLayout.checkInput(
        layout, List.copyOf(ContractJson.names(ScreeningDocumentRecord.class)));
    byte[] extension = null;
    String source = null;
    if (settings.catalogue() != null) {
      Locations.Reference ref = Locations.Reference.of(settings.catalogue());
      extension = locations.read(ref);
      source = ref.uri();
    }
    Set<String> only = new java.util.TreeSet<>();
    for (String field : settings.extensionsOnly()) {
      if (!FALLBACK_FIELDS.contains(field)) {
        throw new IllegalArgumentException(
            ContractJson.name(ScreeningDocumentsConfig::extensionsOnly)
                + ": '"
                + field
                + "' is not a screening field with an FtM fallback "
                + new java.util.TreeSet<>(FALLBACK_FIELDS));
      }
      only.add(field);
    }
    Config c = new Config(layout, extension, source, Set.copyOf(only));
    try {
      c.catalogue();
    } catch (CatalogueRefused refused) {
      throw new IllegalArgumentException(
          ContractJson.name(ScreeningDocumentsConfig::catalogue)
              + ": "
              + source
              + " is refused: "
              + refused.getMessage(),
          refused);
    }
    return c;
  }

  /** The planner's view: one input of FtM entities, the documents, and the refused records. */
  public static OutputInference inference(Locations.ForTenant locations) {
    return context -> {
      if (context.errorOutput() == null) {
        throw new IllegalArgumentException(
            "error_handling.output is required: every refused record must be kept");
      }
      if (context.errorOutput().equals(OutputRef.MAIN)) {
        throw new IllegalArgumentException("error_handling.output may not be named main");
      }
      CollectionContract input = input(context.inputs());
      List<String> fields = input.schema().fieldNames();
      for (String f : FtmEntity.FIELDS) {
        if (!fields.contains(f)) {
          throw new IllegalArgumentException(
              "input '"
                  + INPUT
                  + "' must be FollowTheMoney entities (layouts/ftm-entity-v1.json); it has no"
                  + " field '"
                  + f
                  + "'");
        }
      }
      Config config = config(context.config(), locations);
      Map<String, CollectionContract> out = new LinkedHashMap<>();
      out.put(
          OutputRef.MAIN,
          new CollectionContract(
              SchemaConverter.fromBeamSchema(config.layout().beamSchema()),
              input.boundedness(),
              input.window()));
      out.put(
          context.errorOutput(),
          new CollectionContract(
              SchemaConverter.fromBeamSchema(Refusals.SCHEMA),
              input.boundedness(),
              input.window()));
      return out;
    };
  }

  private static <T> T input(Map<String, T> inputs) {
    if (inputs.size() != 1 || !inputs.containsKey(INPUT)) {
      throw new IllegalArgumentException(
          "ScreeningDocuments takes one input named '"
              + INPUT
              + "' (input: {entities: <step>}); it has "
              + inputs.keySet());
    }
    return inputs.get(INPUT);
  }

  /** The runtime binding. */
  public static NodeBinding binding(Locations.ForTenant locations) {
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return DESCRIPTOR;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        if (node.declaredErrorOutput() == null) {
          throw new IllegalArgumentException("ScreeningDocuments needs error_handling.output");
        }
        Config config = config(node.config(), locations);
        Result r = expand(node.beamLabel(), node.nodeId(), config, input(inputs));
        Map<String, PCollection<Row>> out = new LinkedHashMap<>();
        out.put(OutputRef.MAIN, r.documents());
        out.put(node.declaredErrorOutput(), r.refused());
        return out;
      }
    };
  }

  /** The step's outputs. */
  public record Result(PCollection<Row> documents, PCollection<Row> refused) {}

  static final TupleTag<KV<String, Row>> HOLDERS = new TupleTag<>("holders") {};
  static final TupleTag<KV<String, Row>> IDENTIFICATIONS = new TupleTag<>("identifications") {};
  static final TupleTag<Row> REFUSED = new TupleTag<>("refused") {};
  static final TupleTag<Row> DOCUMENTS = new TupleTag<>("documents") {};
  static final TupleTag<Row> HOLDER_ROWS = new TupleTag<>("holder") {};
  static final TupleTag<Row> IDENTIFICATION_ROWS = new TupleTag<>("identification") {};

  /** Builds the step on the entities' pipeline. */
  public static Result expand(String label, String step, Config config, PCollection<Row> entities) {
    Schema schema = entities.getSchema();
    KvCoder<String, Row> coder = KvCoder.of(StringUtf8Coder.of(), RowCoder.of(schema));
    PCollectionTuple classified =
        entities.apply(
            label + "/Classify",
            ParDo.of(new ClassifyFn(config, step))
                .withOutputTags(HOLDERS, TupleTagList.of(IDENTIFICATIONS).and(REFUSED)));
    PCollection<KV<String, Row>> holders = classified.get(HOLDERS).setCoder(coder);
    PCollection<KV<String, Row>> identifications = classified.get(IDENTIFICATIONS).setCoder(coder);
    PCollectionTuple built =
        KeyedPCollectionTuple.of(HOLDER_ROWS, holders)
            .and(IDENTIFICATION_ROWS, identifications)
            .apply(label + "/ByHolder", CoGroupByKey.create())
            .apply(
                label + "/Build",
                ParDo.of(new BuildFn(config, step))
                    .withOutputTags(DOCUMENTS, TupleTagList.of(REFUSED)));
    PCollection<Row> documents = built.get(DOCUMENTS).setRowSchema(config.layout().beamSchema());
    List<PCollection<Row>> refused = new ArrayList<>();
    refused.add(classified.get(REFUSED).setRowSchema(Refusals.SCHEMA));
    refused.add(built.get(REFUSED).setRowSchema(Refusals.SCHEMA));
    return new Result(
        documents,
        PCollectionList.of(refused)
            .apply(label + "/Refused", Flatten.pCollections())
            .setRowSchema(Refusals.SCHEMA));
  }

  /** Sends each entity to its holder's group, or skips or refuses it. */
  static final class ClassifyFn extends DoFn<Row, KV<String, Row>> {
    private static final long serialVersionUID = 1L;

    private final Config config;
    private final String namespace;
    private transient ScreeningDocumentBuilder builder;

    ClassifyFn(Config config, String step) {
      this.config = config;
      this.namespace = RunCounters.step(step);
    }

    @Setup
    public void setup() {
      builder = new ScreeningDocumentBuilder(config.catalogue(), FtmModel.pinned());
    }

    @ProcessElement
    public void process(@Element Row row, MultiOutputReceiver out) {
      Metrics.counter(namespace, RunCounter.ENTITIES.getValue()).inc();
      FtmEntity e;
      try {
        e = FtmEntity.of(row);
      } catch (FtmEntity.NotAnEntity notAnEntity) {
        refuse(out, row, "invalid_entity", null, notAnEntity.getMessage());
        return;
      }
      if (ScreeningDocumentBuilder.IDENTIFIER_KIND.equals(e.kind())
          || builder.isIdentification(e.schema())) {
        List<String> holders = e.property(ScreeningDocumentBuilder.Ftm.HOLDER);
        if (holders.isEmpty()) {
          refuse(out, row, "no_holder", HOLDER_PATH, "the identifier names no holder");
          return;
        }
        Metrics.counter(namespace, RunCounter.IDENTIFICATIONS.getValue()).inc();
        for (String h : holders) out.get(IDENTIFICATIONS).output(KV.of(h.strip(), row));
        return;
      }
      if (builder.isEdge(e.schema()) || RELATIONSHIP_KIND.equals(e.kind())) {
        Metrics.counter(namespace, RunCounters.reason(RunCounterReason.SKIPPED, RELATIONSHIP_KIND))
            .inc();
        return;
      }
      if (FACT_KIND.equals(e.kind())) {
        Metrics.counter(namespace, RunCounters.reason(RunCounterReason.SKIPPED, FACT_KIND)).inc();
        return;
      }
      out.get(HOLDERS).output(KV.of(e.id(), row));
    }

    private void refuse(
        MultiOutputReceiver out, Row row, String reason, String field, String detail) {
      Metrics.counter(namespace, RunCounters.reason(RunCounterReason.REFUSED, reason)).inc();
      out.get(REFUSED).output(Refusals.row(RowsAsJson.toJsonText(row), reason, field, detail));
    }
  }

  /** One holder and its identifications to a document. */
  static final class BuildFn extends DoFn<KV<String, CoGbkResult>, Row> {
    private static final long serialVersionUID = 1L;

    private final Config config;
    private final String namespace;
    private transient ScreeningDocumentBuilder builder;

    BuildFn(Config config, String step) {
      this.config = config;
      this.namespace = RunCounters.step(step);
    }

    @Setup
    public void setup() {
      builder = new ScreeningDocumentBuilder(config.catalogue(), FtmModel.pinned());
    }

    @ProcessElement
    public void process(@Element KV<String, CoGbkResult> group, MultiOutputReceiver out) {
      List<Row> holders = new ArrayList<>();
      group.getValue().getAll(HOLDER_ROWS).forEach(holders::add);
      List<Row> identifications = new ArrayList<>();
      group.getValue().getAll(IDENTIFICATION_ROWS).forEach(identifications::add);
      if (holders.size() != 1) {
        String reason = holders.isEmpty() ? "holder_not_found" : "duplicate_id";
        String detail =
            holders.isEmpty()
                ? "the holder " + group.getKey() + " is not a document of this run"
                : holders.size() + " entities have the id " + group.getKey();
        for (Row r : holders.isEmpty() ? identifications : holders) {
          Metrics.counter(namespace, RunCounters.reason(RunCounterReason.REFUSED, reason)).inc();
          out.get(REFUSED)
              .output(
                  Refusals.row(
                      RowsAsJson.toJsonText(r),
                      reason,
                      holders.isEmpty() ? HOLDER_PATH : ID_PATH,
                      detail));
        }
        return;
      }
      List<FtmEntity> ids = new ArrayList<>();
      for (Row r : identifications) ids.add(FtmEntity.of(r));
      FtmEntity holder = FtmEntity.of(holders.get(0));
      if (!KINDS.contains(holder.kind())) {
        refuse(
            out,
            holders.get(0),
            "not_in_enum",
            KIND_PATH,
            "the kind '" + holder.kind() + "' is not one of " + KINDS);
        return;
      }
      ScreeningDocumentBuilder.Built built =
          builder.build(holder.extensionsOnly(config.extensionsOnly()), ids);
      for (String issue : built.issues())
        Metrics.counter(namespace, RunCounters.reason(RunCounterReason.ISSUES, issue)).inc();
      // Entity Intelligence leaves an empty field out of its documents; so does the layout's row.
      Map<String, Object> document = ContractJson.members(built.document());
      document.values().removeIf(v -> v instanceof List<?> l && l.isEmpty());
      try {
        out.get(DOCUMENTS).output(config.layout().conform(document));
        Metrics.counter(namespace, RunCounter.DOCUMENTS.getValue()).inc();
      } catch (TargetLayout.Refusal r) {
        Metrics.counter(namespace, RunCounters.reason(RunCounterReason.REFUSED, r.reason())).inc();
        out.get(REFUSED)
            .output(
                Refusals.row(
                    ContractJson.write(built.document()).toString(),
                    r.reason(),
                    r.path(),
                    r.getMessage()));
      }
    }

    private void refuse(
        MultiOutputReceiver out, Row row, String reason, String field, String detail) {
      Metrics.counter(namespace, RunCounters.reason(RunCounterReason.REFUSED, reason)).inc();
      out.get(REFUSED).output(Refusals.row(RowsAsJson.toJsonText(row), reason, field, detail));
    }
  }
}
