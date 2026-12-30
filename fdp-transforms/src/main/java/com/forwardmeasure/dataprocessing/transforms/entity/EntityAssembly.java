package com.forwardmeasure.dataprocessing.transforms.entity;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.followthemoney.FtmModel;
import com.forwardmeasure.core.followthemoney.FtmProperty;
import com.forwardmeasure.dataprocessing.api.RunCounter;
import com.forwardmeasure.dataprocessing.api.RunCounterReason;
import com.forwardmeasure.dataprocessing.api.RunCounters;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecord;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecordIssuesInner;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecordProfile;
import com.forwardmeasure.dataprocessing.transforms.Refusals;
import com.forwardmeasure.dataprocessing.transforms.entity.EntitySql.Plan;
import com.forwardmeasure.dataprocessing.transforms.entity.EntitySql.Slot;
import com.forwardmeasure.dataprocessing.transforms.packs.core.CorePack;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.RecordRows;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.RowsAsJson;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;

/**
 * Turns a block's query rows into entity fragments, and merges the fragments of one entity.
 *
 * <p>A fragment has the FollowTheMoney entity's fields as maps and lists ({@link #FRAGMENT}); the
 * step's {@code ConformToLayout} makes it the layout's typed record. Every row is either a
 * fragment, skipped with its reason ({@code no_key}, {@code required_missing}), or refused with its
 * reason.
 */
final class EntityAssembly {

  static final TupleTag<KV<String, Row>> FRAGMENTS = new TupleTag<>("fragments") {};
  static final TupleTag<Row> SKIPPED = new TupleTag<>("skipped") {};
  static final TupleTag<Row> REFUSED = new TupleTag<>("refused") {};
  static final TupleTag<Row> ENTITIES = new TupleTag<>("entities") {};

  /** The entity's members, by their names in the layout ({@link FtmEntityRecord}). */
  static final String ID = ContractJson.name(FtmEntityRecord::id);

  static final String SCHEMA = ContractJson.name(FtmEntityRecord::schema);
  static final String PROPERTIES = ContractJson.name(FtmEntityRecord::properties);
  static final String DATASETS = ContractJson.name(FtmEntityRecord::datasets);
  static final String PROFILE = ContractJson.name(FtmEntityRecord::profile);
  static final String KIND = ContractJson.name(FtmEntityRecordProfile::kind);
  static final String SUBTYPE = ContractJson.name(FtmEntityRecordProfile::subtype);
  static final String EXTENSIONS = ContractJson.name(FtmEntityRecord::extensions);
  static final String ISSUES = ContractJson.name(FtmEntityRecord::issues);
  static final String ISSUE_PROPERTY = ContractJson.name(FtmEntityRecordIssuesInner::property);
  static final String ISSUE_REASON = ContractJson.name(FtmEntityRecordIssuesInner::reason);
  static final String ISSUE_VALUE = ContractJson.name(FtmEntityRecordIssuesInner::value);
  static final String SOURCE_DATA = ContractJson.name(FtmEntityRecord::sourceData);

  /**
   * An entity, or a fragment of one, as a row: {@link FtmEntityRecord}'s, except that a fragment
   * may give no profile (a block marked {@code fragment: true}).
   */
  static final Schema FRAGMENT = withNullableProfile(RecordRows.schema(FtmEntityRecord.class));

  static final Schema PROFILE_ROW = RecordRows.schema(FtmEntityRecordProfile.class);
  static final Schema ISSUE_ROW = RecordRows.schema(FtmEntityRecordIssuesInner.class);

  private static Schema withNullableProfile(Schema entity) {
    Schema.Builder b = Schema.builder();
    for (Schema.Field f : entity.getFields()) {
      b.addField(f.getName().equals(PROFILE) ? f.withNullable(true) : f);
    }
    return b.build();
  }

  /** The entity or fragment as a row of {@link #FRAGMENT}. */
  static Row fragment(
      String id,
      String schema,
      Map<String, List<String>> properties,
      List<String> datasets,
      Row profile,
      Map<String, List<String>> extensions,
      List<Row> issues,
      List<String> sources) {
    return Row.withSchema(FRAGMENT)
        .withFieldValue(ID, id)
        .withFieldValue(SCHEMA, schema)
        .withFieldValue(PROPERTIES, properties)
        .withFieldValue(DATASETS, datasets)
        .withFieldValue(PROFILE, profile)
        .withFieldValue(EXTENSIONS, extensions)
        .withFieldValue(ISSUES, issues)
        .withFieldValue(SOURCE_DATA, sources)
        .build();
  }

  /** An issue of the entity: a value left out of a property, and why. */
  static Row issue(String property, String reason, String value) {
    return Row.withSchema(ISSUE_ROW)
        .withFieldValue(ISSUE_PROPERTY, property)
        .withFieldValue(ISSUE_REASON, reason)
        .withFieldValue(ISSUE_VALUE, value)
        .build();
  }

  private EntityAssembly() {}

  /** One block's query rows to fragments. */
  static final class AssembleFn extends DoFn<Row, KV<String, Row>> {
    private static final long serialVersionUID = 1L;

    private final Plan plan;
    private final String namespace;

    AssembleFn(Plan plan, String step) {
      this.plan = plan;
      this.namespace = RunCounters.block(step, plan.block());
    }

    @ProcessElement
    public void process(@Element Row row, MultiOutputReceiver out) {
      String source = sourceJson(row);
      String id = row.getString(EntitySql.ID);
      if (id == null) {
        skip(out, source, "no_key", null);
        return;
      }
      List<Row> issues = new ArrayList<>();
      String schema;
      String kind;
      String subtype;
      try {
        schema = single(row.getValue(EntitySql.SCHEMA), SCHEMA, issues);
        kind = single(row.getValue(EntitySql.KIND), PROFILE + "." + KIND, issues);
        subtype = single(row.getValue(EntitySql.SUBTYPE), PROFILE + "." + SUBTYPE, issues);
      } catch (SeveralValues e) {
        refuse(out, source, "several_values", e.getMessage(), "the value has more than one part");
        return;
      }
      if (schema == null) {
        refuse(out, source, "no_schema", SCHEMA, "the row gives no FollowTheMoney schema");
        return;
      }
      Map<String, List<String>> properties = new LinkedHashMap<>();
      for (Slot s : plan.properties()) {
        List<String> values = values(row.getValue(s.column()), s, s.name(), issues);
        if (values.isEmpty() && s.required()) {
          skip(out, source, "required_missing", PROPERTIES + "." + s.name());
          return;
        }
        if (!values.isEmpty())
          properties.computeIfAbsent(s.name(), k -> new ArrayList<>()).addAll(values);
      }
      Map<String, List<String>> extensions = new LinkedHashMap<>();
      for (Slot s : plan.extensions()) {
        List<String> values =
            values(row.getValue(s.column()), s, EXTENSIONS + "." + s.name(), issues);
        if (values.isEmpty() && s.required()) {
          skip(out, source, "required_missing", EXTENSIONS + "." + s.name());
          return;
        }
        if (!values.isEmpty())
          extensions.computeIfAbsent(s.name(), k -> new ArrayList<>()).addAll(values);
      }
      // A block marked fragment: true gives no kind, and so no profile.
      Row profile =
          kind == null
              ? null
              : Row.withSchema(PROFILE_ROW)
                  .withFieldValue(KIND, kind)
                  .withFieldValue(SUBTYPE, subtype)
                  .build();
      Row fragment =
          fragment(
              id,
              schema,
              properties,
              List.of(plan.dataset()),
              profile,
              extensions,
              issues,
              List.of(source));
      Metrics.counter(namespace, RunCounter.FRAGMENTS.getValue()).inc();
      out.get(FRAGMENTS).output(KV.of(id, fragment));
    }

    private String sourceJson(Row row) {
      ObjectNode json =
          com.fasterxml.jackson.databind.node.JsonNodeFactory.withExactBigDecimals(true)
              .objectNode();
      for (String c : plan.sourceColumns()) {
        json.set(c, RowsAsJson.value(row.getValue(c), row.getSchema().getField(c).getType()));
      }
      return json.toString();
    }

    private void skip(MultiOutputReceiver out, String source, String reason, String field) {
      Metrics.counter(namespace, RunCounters.reason(RunCounterReason.SKIPPED, reason)).inc();
      out.get(SKIPPED).output(Refusals.row(source, reason, field, "entity block " + plan.block()));
    }

    private void refuse(
        MultiOutputReceiver out, String source, String reason, String field, String detail) {
      Metrics.counter(namespace, RunCounters.reason(RunCounterReason.REFUSED, reason)).inc();
      out.get(REFUSED)
          .output(
              Refusals.row(source, reason, field, detail + " (entity block " + plan.block() + ")"));
    }
  }

  /**
   * A single value; the converted part of a {@code {values, unresolved}} map, the rest an issue.
   */
  private static String single(Object value, String field, List<Row> issues) throws SeveralValues {
    List<String> values = values(value, null, field, issues);
    if (values.size() > 1) throw new SeveralValues(field);
    return values.isEmpty() ? null : values.get(0);
  }

  /** The values a property column holds: text, a list of text, or {values, unresolved}. */
  @SuppressWarnings("unchecked")
  private static List<String> values(Object value, Slot slot, String property, List<Row> issues) {
    List<String> out = new ArrayList<>();
    if (value == null) return out;
    if (value instanceof String s) {
      if (!s.isBlank()) out.add(s);
      return out;
    }
    if (value instanceof Iterable<?> list) {
      for (Object o : list) if (o != null && !o.toString().isBlank()) out.add(o.toString());
      return out;
    }
    if (value instanceof Map<?, ?> parts) {
      for (Map.Entry<?, ?> e : parts.entrySet()) {
        String key = String.valueOf(e.getKey());
        if (!(e.getValue() instanceof Iterable<?> items)) {
          throw new IllegalStateException(
              property + ": part '" + key + "' is not a list; a function must return lists");
        }
        for (Object o : items) {
          if (o == null) continue;
          if (key.equals(CorePack.VALUES)) {
            out.add(o.toString());
          } else {
            String reason =
                key.equals(CorePack.UNRESOLVED)
                    ? (slot == null ? CorePack.UNRESOLVED : slot.unresolvedReason())
                    : key;
            issues.add(issue(property, reason, o.toString()));
          }
        }
      }
      return out;
    }
    throw new IllegalStateException(
        property
            + " is a "
            + value.getClass().getSimpleName()
            + "; expected text, a list, or a map of lists");
  }

  private static final class SeveralValues extends Exception {
    private static final long serialVersionUID = 1L;

    SeveralValues(String field) {
      super(field, null, false, false);
    }
  }

  /**
   * Merges the fragments of one entity, then checks it against FollowTheMoney: the schema exists
   * and is not abstract, every property is the schema's own or inherited, and a value of a closed
   * type (gender, topic) is one FollowTheMoney allows. A value that is not allowed moves to the
   * entity's issues with its reason; it is never dropped.
   */
  static final class MergeFn extends DoFn<KV<String, Iterable<Row>>, Row> {
    private static final long serialVersionUID = 1L;

    private final String namespace;
    private transient FtmModel ftm;

    MergeFn(String step) {
      this.namespace = RunCounters.step(step);
    }

    @Setup
    public void setup() {
      ftm = FtmModel.pinned();
    }

    @ProcessElement
    public void process(@Element KV<String, Iterable<Row>> group, MultiOutputReceiver out) {
      List<Row> fragments = new ArrayList<>();
      group.getValue().forEach(fragments::add);
      fragments.sort(Comparator.comparing(r -> String.join("\n", r.<String>getArray(SOURCE_DATA))));
      String record =
          fragments.size() == 1 ? RowsAsJson.toJsonText(fragments.get(0)) : mergedJson(fragments);

      String schema = null;
      Row profile = null;
      Map<String, List<String>> properties = new LinkedHashMap<>();
      Map<String, List<String>> extensions = new LinkedHashMap<>();
      Set<String> datasets = new TreeSet<>();
      List<Row> issues = new ArrayList<>();
      List<String> sources = new ArrayList<>();
      for (Row f : fragments) {
        String s = f.getString(SCHEMA);
        if (schema == null || ftm.isA(s, schema)) {
          schema = s;
        } else if (!ftm.isA(schema, s)) {
          refuse(out, record, "schema_conflict", SCHEMA, "fragments are " + schema + " and " + s);
          return;
        }
        Row p = f.getRow(PROFILE);
        if (p == null) {
          // a fragment that gives no profile (a block marked fragment: true) adds none
        } else if (profile == null) {
          profile = p;
        } else if (!Objects.equals(profile, p)) {
          refuse(
              out, record, "profile_conflict", PROFILE, "fragments are " + profile + " and " + p);
          return;
        }
        f.<String, Iterable<String>>getMap(PROPERTIES)
            .forEach(
                (k, v) -> v.forEach(properties.computeIfAbsent(k, x -> new ArrayList<>())::add));
        Map<String, Iterable<String>> given = f.getMap(EXTENSIONS);
        if (given != null) {
          given.forEach(
              (k, v) -> v.forEach(extensions.computeIfAbsent(k, x -> new ArrayList<>())::add));
        }
        f.<String>getArray(DATASETS).forEach(datasets::add);
        Iterable<Row> givenIssues = f.getArray(ISSUES);
        if (givenIssues != null) givenIssues.forEach(issues::add);
        f.<String>getArray(SOURCE_DATA).forEach(sources::add);
      }
      Optional<com.forwardmeasure.core.followthemoney.FtmSchema> ftmSchema = ftm.schema(schema);
      if (ftmSchema.isEmpty()) {
        refuse(
            out, record, "unknown_ftm_schema", SCHEMA, schema + " is not a FollowTheMoney schema");
        return;
      }
      if (ftmSchema.get().isAbstract()) {
        refuse(
            out,
            record,
            "abstract_schema",
            SCHEMA,
            "only fragments with the abstract schema "
                + schema
                + " were found: no row gives the entity a concrete schema");
        return;
      }
      for (Map.Entry<String, List<String>> p : new ArrayList<>(properties.entrySet())) {
        Optional<FtmProperty> prop = ftm.property(schema, p.getKey());
        if (prop.isEmpty()) {
          refuse(
              out,
              record,
              "unknown_ftm_property",
              PROPERTIES + "." + p.getKey(),
              schema + " has no property " + p.getKey());
          return;
        }
        Optional<Set<String>> allowed = ftm.allowedValues(prop.get().type());
        if (allowed.isPresent()) {
          List<String> kept = new ArrayList<>();
          for (String v : p.getValue()) {
            if (allowed.get().contains(v)) {
              kept.add(v);
            } else {
              issues.add(issue(p.getKey(), "not_allowed_value", v));
            }
          }
          if (kept.isEmpty()) properties.remove(p.getKey());
          else properties.put(p.getKey(), kept);
        }
      }
      // Only fragments without a profile leave it null: the layout's own rules decide whether
      // that is allowed.
      Metrics.counter(namespace, RunCounter.ENTITIES.getValue()).inc();
      if (fragments.size() > 1)
        Metrics.counter(namespace, RunCounter.MERGED_FRAGMENTS.getValue()).inc(fragments.size());
      out.get(ENTITIES)
          .output(
              fragment(
                  group.getKey(),
                  schema,
                  properties,
                  new ArrayList<>(datasets),
                  profile,
                  extensions,
                  issues,
                  sources));
    }

    private static String mergedJson(List<Row> fragments) {
      com.fasterxml.jackson.databind.node.ArrayNode all =
          com.fasterxml.jackson.databind.node.JsonNodeFactory.instance.arrayNode();
      fragments.forEach(f -> all.add(RowsAsJson.toJson(f)));
      return all.toString();
    }

    private void refuse(
        MultiOutputReceiver out, String record, String reason, String field, String detail) {
      Metrics.counter(namespace, RunCounters.reason(RunCounterReason.REFUSED, reason)).inc();
      out.get(REFUSED).output(Refusals.row(record, reason, field, detail));
    }
  }
}
