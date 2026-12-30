package com.forwardmeasure.dataprocessing.transforms.entity;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.LinearYamlFactory;
import com.forwardmeasure.core.followthemoney.FtmModel;
import com.forwardmeasure.core.followthemoney.FtmSchema;
import com.forwardmeasure.dataprocessing.api.Locations;
import com.forwardmeasure.dataprocessing.api.RunCounterReason;
import com.forwardmeasure.dataprocessing.api.RunCounters;
import com.forwardmeasure.dataprocessing.api.StepSettings;
import com.forwardmeasure.dataprocessing.api.StepTypes;
import com.forwardmeasure.dataprocessing.api.steps.EntityMappingConfig;
import com.forwardmeasure.dataprocessing.api.steps.EntityMappingDocument;
import com.forwardmeasure.dataprocessing.transforms.ConformToLayout;
import com.forwardmeasure.dataprocessing.transforms.Refusals;
import com.forwardmeasure.dataprocessing.transforms.TargetLayout;
import com.forwardmeasure.dataprocessing.transforms.entity.EntityMappingSpec.Block;
import com.forwardmeasure.dataprocessing.transforms.entity.EntityMappingSpec.Query;
import com.forwardmeasure.dataprocessing.transforms.entity.EntityMappingSpec.Value;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.RecordRows;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.SchemaConverter;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingDescriptor;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.Boundedness;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.CollectionContract;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ErrorRow;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.OutputInference;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.extensions.yaml.frontend.sql.FunctionPacks;
import org.apache.beam.sdk.extensions.yaml.frontend.sql.SqlBindings;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTagList;

/**
 * {@code EntityMapping} (design 3.3.1): FollowTheMoney-style entity mappings, compiled into Beam
 * SQL, an assembly step, a merge of each entity's fragments, and {@code ConformToLayout}.
 *
 * <p>Outputs:
 *
 * <ul>
 *   <li>{@code main}: one record of the target layout per entity, its fragments merged;
 *   <li>the declared error output: every refused row or entity, with its reason ({@link Refusals});
 *   <li>{@value #SKIPPED}: every selected row that made no entity for a block, with the reason
 *       ({@code no_key}, {@code required_missing}).
 * </ul>
 *
 * A query's {@code where}, {@code filters} and {@code filters_not} choose the rows it maps, as in
 * FollowTheMoney; a row a query does not choose is not that query's, and is not reported by it. One
 * more case, by definition: a block with {@code explode} makes one entity per value, so a row with
 * no values makes none for that block.
 *
 * <p>Joins across inputs (FollowTheMoney's {@code database} queries) are written as a {@code Sql}
 * step before the mapping.
 */
public final class EntityMapping {

  public static final String YAML_TYPE = StepTypes.ENTITY_MAPPING;
  public static final String SKIPPED = "skipped";

  /** The reason a row is refused for when a mapping function failed on it. */
  public static final String FUNCTION_FAILED = "function_failed";

  public static final String CORE_PACK = "fdp.core@1";

  public static final BindingDescriptor DESCRIPTOR =
      new BindingDescriptor(YAML_TYPE, "fdp.entity.mapping", "1.0.0", false, false, true, "sdk");

  private static final ObjectMapper JSON = new ObjectMapper();

  private EntityMapping() {}

  /** The planner's view: every block's query is planned, and the layout and model are checked. */
  public static OutputInference inference(FunctionPacks packs, Locations.ForTenant locations) {
    return context -> {
      if (context.errorOutput() == null) {
        throw new IllegalArgumentException(
            "error_handling.output is required: every refused record must be kept");
      }
      if (context.errorOutput().equals(SKIPPED) || context.errorOutput().equals(OutputRef.MAIN)) {
        throw new IllegalArgumentException(
            "error_handling.output may not be named " + context.errorOutput());
      }
      EntityMappingSpec spec = EntityMappingSpec.of(resolveConfig(context.config(), locations));
      TargetLayout layout = layout(spec, locations);
      checkLayout(spec, layout);
      checkModel(spec);
      Boundedness boundedness = Boundedness.BOUNDED;
      CollectionContract any = null;
      for (Query q : spec.queries()) {
        CollectionContract input = context.inputs().get(q.input());
        if (input == null) {
          throw new IllegalArgumentException(
              "query input '"
                  + q.input()
                  + "' is not an input of the step; inputs: "
                  + context.inputs().keySet());
        }
        any = input;
        if (input.boundedness() == Boundedness.UNBOUNDED) boundedness = Boundedness.UNBOUNDED;
        Schema schema = SchemaConverter.toBeamSchema(input.schema());
        for (Block b : q.entities().values()) {
          EntitySql.Compiled compiled = EntitySql.compile(spec, q, b, schema);
          try {
            SqlBindings.outputSchema(
                compiled.sql(), packs, functions(spec), Map.of(EntitySql.TABLE, schema));
          } catch (IllegalArgumentException ex) {
            throw new IllegalArgumentException(
                "entity block '" + b.name() + "': " + ex.getMessage(), ex);
          }
        }
      }
      Map<String, CollectionContract> out = new LinkedHashMap<>();
      out.put(
          OutputRef.MAIN,
          new CollectionContract(
              SchemaConverter.fromBeamSchema(layout.beamSchema()), boundedness, any.window()));
      CollectionContract refusals =
          new CollectionContract(
              SchemaConverter.fromBeamSchema(Refusals.SCHEMA), boundedness, any.window());
      out.put(context.errorOutput(), refusals);
      out.put(SKIPPED, refusals);
      return out;
    };
  }

  /** The runtime binding. */
  public static NodeBinding binding(FunctionPacks packs, Locations.ForTenant locations) {
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return DESCRIPTOR;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        if (node.declaredErrorOutput() == null) {
          throw new IllegalArgumentException("EntityMapping needs error_handling.output");
        }
        EntityMappingSpec spec = EntityMappingSpec.of(resolveConfig(node.config(), locations));
        TargetLayout layout = layout(spec, locations);
        checkLayout(spec, layout);
        Result r = expand(pipeline, node.beamLabel(), node.nodeId(), spec, layout, packs, inputs);
        Map<String, PCollection<Row>> out = new LinkedHashMap<>();
        out.put(OutputRef.MAIN, r.entities());
        out.put(node.declaredErrorOutput(), r.refused());
        out.put(SKIPPED, r.skipped());
        return out;
      }
    };
  }

  /** A row whose function failed, as a refusal with the function's message; counted. */
  static final class FunctionFailureFn extends org.apache.beam.sdk.transforms.DoFn<Row, Row> {
    private static final long serialVersionUID = 1L;
    private final String namespace;

    FunctionFailureFn(String namespace) {
      this.namespace = namespace;
    }

    @ProcessElement
    public void process(@Element Row e, OutputReceiver<Row> out) {
      org.apache.beam.sdk.metrics.Metrics.counter(
              namespace, RunCounters.reason(RunCounterReason.REFUSED, FUNCTION_FAILED))
          .inc();
      ErrorRow error = RecordRows.read(e, ErrorRow.class);
      out.output(Refusals.row(error.failedRecord(), FUNCTION_FAILED, null, error.errorMessage()));
    }
  }

  /** The step's three outputs. */
  public record Result(
      PCollection<Row> entities, PCollection<Row> refused, PCollection<Row> skipped) {}

  /** Builds the step on {@code pipeline}. */
  public static Result expand(
      Pipeline pipeline,
      String label,
      String step,
      EntityMappingSpec spec,
      TargetLayout layout,
      FunctionPacks packs,
      Map<String, PCollection<Row>> inputs) {
    List<PCollection<KV<String, Row>>> fragments = new ArrayList<>();
    List<PCollection<Row>> refused = new ArrayList<>();
    List<PCollection<Row>> skipped = new ArrayList<>();
    for (Query q : spec.queries()) {
      PCollection<Row> input = inputs.get(q.input());
      if (input == null) {
        throw new IllegalArgumentException(
            "query input '"
                + q.input()
                + "' is not an input of the step; inputs: "
                + inputs.keySet());
      }
      for (Block b : q.entities().values()) {
        String blockLabel = label + "/" + b.name();
        EntitySql.Compiled compiled = EntitySql.compile(spec, q, b, input.getSchema());
        Map<String, PCollection<Row>> sql =
            SqlBindings.apply(
                pipeline,
                blockLabel + "/Query",
                compiled.sql(),
                packs,
                functions(spec),
                Map.of(EntitySql.TABLE, input),
                true);
        PCollectionTuple assembled =
            sql.get(OutputRef.MAIN)
                .apply(
                    blockLabel + "/Assemble",
                    ParDo.of(new EntityAssembly.AssembleFn(compiled.plan(), step))
                        .withOutputTags(
                            EntityAssembly.FRAGMENTS,
                            TupleTagList.of(EntityAssembly.SKIPPED).and(EntityAssembly.REFUSED)));
        fragments.add(
            assembled
                .get(EntityAssembly.FRAGMENTS)
                .setCoder(KvCoder.of(StringUtf8Coder.of(), RowCoder.of(EntityAssembly.FRAGMENT))));
        skipped.add(assembled.get(EntityAssembly.SKIPPED).setRowSchema(Refusals.SCHEMA));
        refused.add(assembled.get(EntityAssembly.REFUSED).setRowSchema(Refusals.SCHEMA));
        refused.add(
            sql.get(SqlBindings.ERRORS)
                .apply(
                    blockLabel + "/FunctionFailures",
                    ParDo.of(new FunctionFailureFn(RunCounters.block(step, b.name()))))
                .setRowSchema(Refusals.SCHEMA));
      }
    }
    PCollectionTuple merged =
        PCollectionList.of(fragments)
            .apply(label + "/AllFragments", Flatten.pCollections())
            .apply(label + "/ByEntity", GroupByKey.create())
            .apply(
                label + "/Merge",
                ParDo.of(new EntityAssembly.MergeFn(step))
                    .withOutputTags(
                        EntityAssembly.ENTITIES, TupleTagList.of(EntityAssembly.REFUSED)));
    PCollection<Row> entities =
        merged.get(EntityAssembly.ENTITIES).setRowSchema(EntityAssembly.FRAGMENT);
    refused.add(merged.get(EntityAssembly.REFUSED).setRowSchema(Refusals.SCHEMA));
    PCollectionTuple conformed =
        entities.apply(label + "/Conform", ConformToLayout.of(layout, step));
    refused.add(conformed.get(ConformToLayout.REFUSED));
    return new Result(
        conformed.get(ConformToLayout.RECORDS),
        PCollectionList.of(refused)
            .apply(label + "/Refused", Flatten.pCollections())
            .setRowSchema(Refusals.SCHEMA),
        PCollectionList.of(skipped)
            .apply(label + "/Skipped", Flatten.pCollections())
            .setRowSchema(Refusals.SCHEMA));
  }

  /**
   * The step's settings with its mapping document's members, if it pins one: {@code mapping: {uri,
   * sha256}} names a YAML document in a location that holds the mapping's {@code dataset}, {@code
   * functions} and {@code queries}, as FollowTheMoney keeps mappings in files of their own. A
   * member may be given in the step or in the document, not in both.
   */
  public static EntityMappingConfig resolveConfig(JsonNode config, Locations.ForTenant locations) {
    if (config == null) throw new IllegalArgumentException("EntityMapping needs a config");
    EntityMappingConfig step = StepSettings.read(config, EntityMappingConfig.class);
    if (step.mapping() == null) return step;
    Locations.Reference ref = Locations.Reference.of(step.mapping());
    EntityMappingDocument document;
    try {
      document =
          StepSettings.read(
              LinearYamlFactory.mapper().readTree(locations.read(ref)),
              EntityMappingDocument.class);
    } catch (IOException | IllegalArgumentException invalid) {
      throw new IllegalArgumentException(
          ref.uri() + " is not an entity mapping document: " + invalid.getMessage(), invalid);
    }
    return new EntityMappingConfig(
        null,
        either(
            step.dataset(),
            document.dataset(),
            ContractJson.name(EntityMappingConfig::dataset),
            ref),
        step.layout(),
        either(
            step.functions(),
            document.functions(),
            ContractJson.name(EntityMappingConfig::functions),
            ref),
        either(
            step.queries(),
            document.queries(),
            ContractJson.name(EntityMappingConfig::queries),
            ref),
        step.errorHandling());
  }

  private static <T> T either(T inStep, T inDocument, String name, Locations.Reference ref) {
    // A list left out is read as an empty one, so an empty list is not given.
    if (inStep instanceof java.util.Collection<?> list && list.isEmpty()) inStep = null;
    if (inDocument instanceof java.util.Collection<?> list && list.isEmpty()) inDocument = null;
    if (inStep != null && inDocument != null)
      throw new IllegalArgumentException(
          "'" + name + "' is given both in the step and in " + ref.uri());
    return inStep != null ? inStep : inDocument;
  }

  /** The packs the generated queries use: the step's own, and fdp.core. */
  static List<String> functions(EntityMappingSpec spec) {
    List<String> out = new ArrayList<>(spec.functions());
    if (!out.contains(CORE_PACK)) out.add(0, CORE_PACK);
    return out;
  }

  static TargetLayout layout(EntityMappingSpec spec, Locations.ForTenant locations) {
    try {
      return TargetLayout.of(JSON.readTree(locations.read(spec.layout())));
    } catch (IOException ex) {
      throw new IllegalArgumentException(spec.layout().uri() + " is not valid JSON", ex);
    }
  }

  /**
   * The layout must take every fragment field, and a required profile needs the kind of every block
   * that is not a fragment (a fragment adds to an entity another block profiles).
   */
  static void checkLayout(EntityMappingSpec spec, TargetLayout layout) {
    ConformToLayout.checkInput(layout, EntityAssembly.FRAGMENT.getFieldNames());
    if (layout.requiredProperties().contains("profile")) {
      for (Block b : spec.blocks().values()) {
        if (b.kind() == null && !b.fragment()) {
          throw new IllegalArgumentException(
              "entity block '" + b.name() + "' has no profile.kind, which the layout requires");
        }
      }
    }
  }

  /**
   * Checks what is known before any row is read: a literal schema exists and is not abstract
   * (unless the block is a fragment), its properties exist on it, and an entity reference names a
   * property of type entity.
   */
  static void checkModel(EntityMappingSpec spec) {
    FtmModel ftm = FtmModel.pinned();
    for (Block b : spec.blocks().values()) {
      Value schemaValue = b.schema();
      if (schemaValue.literals() == null || schemaValue.literals().size() != 1) continue;
      String schema = schemaValue.literals().get(0);
      Optional<FtmSchema> s = ftm.schema(schema);
      if (s.isEmpty()) {
        throw new IllegalArgumentException(
            "entity block '"
                + b.name()
                + "': "
                + schema
                + " is not a FollowTheMoney "
                + FtmModel.VERSION
                + " schema");
      }
      if (s.get().isAbstract() && !b.fragment()) {
        throw new IllegalArgumentException(
            "entity block '"
                + b.name()
                + "': "
                + schema
                + " is abstract; only a block marked fragment: true may add to an entity"
                + " under an abstract schema");
      }
      for (Map.Entry<String, Value> p : b.properties().entrySet()) {
        var prop = ftm.property(schema, p.getKey());
        if (prop.isEmpty()) {
          throw new IllegalArgumentException(
              "entity block '" + b.name() + "': " + schema + " has no property " + p.getKey());
        }
        if (p.getValue().entity() != null && !"entity".equals(prop.get().type())) {
          throw new IllegalArgumentException(
              "entity block '"
                  + b.name()
                  + "': "
                  + schema
                  + "."
                  + p.getKey()
                  + " is not an entity property");
        }
        if (p.getValue().entity() != null) {
          Block target = spec.blocks().get(p.getValue().entity());
          Value ts = target.schema();
          if (ts.literals() != null
              && ts.literals().size() == 1
              && !ftm.accepts(schema, p.getKey(), ts.literals().get(0))) {
            throw new IllegalArgumentException(
                "entity block '"
                    + b.name()
                    + "': "
                    + schema
                    + "."
                    + p.getKey()
                    + " takes "
                    + prop.get().range()
                    + ", not "
                    + ts.literals().get(0));
          }
        }
      }
    }
  }

  /** Reads a step's settings, its mapping given in the step. */
  public static EntityMappingSpec spec(JsonNode config) {
    return EntityMappingSpec.of(StepSettings.read(config, EntityMappingConfig.class));
  }
}
