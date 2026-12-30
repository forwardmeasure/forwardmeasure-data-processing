package com.forwardmeasure.dataprocessing.transforms.entity;

import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.dataprocessing.api.Locations;
import com.forwardmeasure.dataprocessing.api.MappingTerm;
import com.forwardmeasure.dataprocessing.api.steps.EntityMappingConfig;
import com.forwardmeasure.dataprocessing.api.steps.MappingBlock;
import com.forwardmeasure.dataprocessing.api.steps.MappingExplode;
import com.forwardmeasure.dataprocessing.api.steps.MappingProfile;
import com.forwardmeasure.dataprocessing.api.steps.MappingQuery;
import com.forwardmeasure.dataprocessing.api.steps.MappingValue;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * An {@code EntityMapping} step's configuration (design 3.3.1): FollowTheMoney's mapping shape,
 * checked strictly. Every key is known, and every reference resolves, or the step is refused at
 * planning.
 *
 * <pre>{@code
 * dataset: worldcheck
 * layout: {uri: "location://platform/layouts/ftm-entity-v1.json", sha256: "..."}
 * functions: [fdp.core@1, fdp.worldcheck@1]
 * queries:
 *   - input: wc                     # an input of the step, by name
 *     where: "wc_flag = 'Y'"        # optional SQL condition over the input's columns
 *     filters: {COLUMN: value}      # optional: rows where COLUMN equals value
 *     filters_not: {COLUMN: value}  # optional: rows where COLUMN does not equal value
 *     entities:
 *       subject:
 *         schema: Person            # a FollowTheMoney schema, or {sql: "..."}
 *         keys: [UID]
 *         key_literal: subject      # default: the block's name
 *         explode: {column: LINKED TO, split: ";", as: linked_uid}
 *         # or explode: {sql: "wc_identifiers(t.`PASSPORTS`, ...)", as: ident}: one entity per
 *         # element of the array an SQL expression gives; values read it as x.`ident`
 *         profile: {kind: {literal: person}, subtype: {sql: "..."}}
 *         properties:
 *           name: {columns: [FIRST NAME, LAST NAME], join: " ", required: true}
 *           alias: {column: ALIASES, split: ";"}
 *           birthDate: {column: DOB, date: {format: "yyyy/MM/dd", split: ";"}}
 *           nationality: {column: CITIZENSHIP, country: {split: ";"}}
 *           subject: {entity: subject, keys: [linked_uid]}
 *         extensions:
 *           some_fact: {column: X}
 * }</pre>
 */
public record EntityMappingSpec(
    String dataset, Locations.Reference layout, List<String> functions, List<Query> queries)
    implements Serializable {

  /** One query: an input, which of its rows, and the entities each row makes. */
  public record Query(
      String input,
      String where,
      Map<String, String> filters,
      Map<String, String> filtersNot,
      Map<String, Block> entities)
      implements Serializable {}

  /** One entity block. */
  public record Block(
      String name,
      Value schema,
      List<String> keys,
      String keyLiteral,
      Explode explode,
      Value kind,
      Value subtype,
      Map<String, Value> properties,
      Map<String, Value> extensions,
      boolean fragment)
      implements Serializable {}

  /**
   * One entity per value: of a column split by a separator, or of the array of text an SQL
   * expression over the row ({@code t.`COLUMN`}) gives. In {@code sql} values the value is {@code
   * x.`<as>`}; in keys and columns it is {@code <as>}.
   */
  public record Explode(String column, String split, String sql, String as)
      implements Serializable {}

  /** How a value is made. Exactly one of the source members is set. */
  public record Value(
      String column,
      List<String> columns,
      String join,
      String split,
      List<String> literals,
      String dateFormat,
      String dateSplit,
      boolean country,
      String countrySplit,
      String entity,
      List<String> entityKeys,
      String sql,
      String unresolvedReason,
      boolean required)
      implements Serializable {

    static Value literal(String text) {
      return new Value(
          null,
          null,
          null,
          null,
          List.of(text),
          null,
          null,
          false,
          null,
          null,
          null,
          null,
          null,
          false);
    }
  }

  /** Reads and checks a step's settings, with its mapping document's members in them. */
  public static EntityMappingSpec of(EntityMappingConfig config) {
    String datasetName = ContractJson.name(EntityMappingConfig::dataset);
    String queriesName = ContractJson.name(EntityMappingConfig::queries);
    if (config.dataset() == null)
      throw new IllegalArgumentException(
          datasetName + " is required, in the step or in its mapping document");
    if (!config.dataset().matches("[a-z][a-z0-9_.-]*"))
      throw new IllegalArgumentException(
          datasetName
              + " '"
              + config.dataset()
              + "' must be lower-case letters, digits, '.', '_' or '-'");
    Locations.Reference layout = Locations.Reference.of(config.layout());
    List<String> functions = config.functions() == null ? List.of() : config.functions();
    List<MappingQuery> queries = config.queries();
    if (queries == null || queries.isEmpty())
      throw new IllegalArgumentException(queriesName + " must list at least one query");
    List<Query> out = new ArrayList<>();
    Set<String> blockNames = new java.util.HashSet<>();
    for (int i = 0; i < queries.size(); i++) {
      Query q = query(queries.get(i), queriesName + "[" + i + "]");
      for (String name : q.entities().keySet()) {
        if (!blockNames.add(name)) {
          throw new IllegalArgumentException("entity block '" + name + "' is defined twice");
        }
      }
      out.add(q);
    }
    EntityMappingSpec spec =
        new EntityMappingSpec(config.dataset(), layout, List.copyOf(functions), List.copyOf(out));
    spec.checkReferences();
    return spec;
  }

  /** Every block, by name. */
  public Map<String, Block> blocks() {
    Map<String, Block> all = new LinkedHashMap<>();
    for (Query q : queries) all.putAll(q.entities());
    return all;
  }

  private void checkReferences() {
    java.util.Set<String> names = new java.util.HashSet<>();
    for (Query q : queries) {
      for (String name : q.entities().keySet()) {
        if (!names.add(name)) {
          throw new IllegalArgumentException(
              "entity block '"
                  + name
                  + "' is named in more than one query; name each block once (blocks with the"
                  + " same key_literal and keys make the same entity)");
        }
      }
    }
    Map<String, Block> all = blocks();
    for (Block b : all.values()) {
      for (Map.Entry<String, Value> p : b.properties().entrySet())
        refCheck(all, b, p.getKey(), p.getValue());
      for (Map.Entry<String, Value> p : b.extensions().entrySet())
        refCheck(all, b, p.getKey(), p.getValue());
    }
  }

  private static void refCheck(Map<String, Block> all, Block b, String prop, Value v) {
    if (v.entity() == null) return;
    Block target = all.get(v.entity());
    if (target == null) {
      throw new IllegalArgumentException(
          "entity block '"
              + b.name()
              + "' property '"
              + prop
              + "' refers to unknown block '"
              + v.entity()
              + "'");
    }
    int keys = v.entityKeys() == null ? b.keys().size() : v.entityKeys().size();
    if (v.entityKeys() == null
        && !target.name().equals(b.name())
        && !target.keys().equals(b.keys())) {
      throw new IllegalArgumentException(
          "entity block '"
              + b.name()
              + "' property '"
              + prop
              + "' refers to '"
              + target.name()
              + "', whose keys differ: give keys: [...] from this row");
    }
    if (keys != target.keys().size()) {
      throw new IllegalArgumentException(
          "entity block '"
              + b.name()
              + "' property '"
              + prop
              + "' gives "
              + keys
              + " keys; '"
              + target.name()
              + "' has "
              + target.keys().size());
    }
  }

  private static Query query(MappingQuery q, String path) {
    String entitiesName = path + "." + ContractJson.name(MappingQuery::entities);
    if (q.entities() == null || q.entities().isEmpty())
      throw new IllegalArgumentException(entitiesName + " must define at least one entity");
    Map<String, Block> blocks = new LinkedHashMap<>();
    for (Map.Entry<String, MappingBlock> e : q.entities().entrySet()) {
      if (!e.getKey().matches("[a-z][a-z0-9_]*")) {
        throw new IllegalArgumentException(
            entitiesName
                + ": block name '"
                + e.getKey()
                + "' must be lower-case letters, digits and '_'");
      }
      blocks.put(e.getKey(), block(e.getKey(), e.getValue(), entitiesName + "." + e.getKey()));
    }
    return new Query(
        q.input(), q.where(), Map.copyOf(q.filters()), Map.copyOf(q.filtersNot()), blocks);
  }

  private static Block block(String name, MappingBlock b, String path) {
    if (b.schema() == null)
      throw new IllegalArgumentException(
          path + "." + ContractJson.name(MappingBlock::schema) + " is required");
    if (b.keys().isEmpty())
      throw new IllegalArgumentException(
          path + "." + ContractJson.name(MappingBlock::keys) + " must name at least one column");
    MappingExplode x = b.explode();
    Explode explode = x == null ? null : new Explode(x.column(), x.split(), x.sql(), x.as());
    MappingProfile profile = b.profile();
    if (profile != null && profile.kind() == null)
      throw new IllegalArgumentException(
          path
              + "."
              + ContractJson.name(MappingBlock::profile)
              + "."
              + ContractJson.name(MappingProfile::kind)
              + " is required");
    return new Block(
        name,
        term(b.schema()),
        List.copyOf(b.keys()),
        b.keyLiteral() != null ? b.keyLiteral() : name,
        explode,
        profile == null ? null : term(profile.kind()),
        profile == null || profile.subtype() == null ? null : term(profile.subtype()),
        values(b.properties()),
        values(b.extensions()),
        Boolean.TRUE.equals(b.fragment()));
  }

  private static Map<String, Value> values(Map<String, MappingValue> given) {
    Map<String, Value> out = new LinkedHashMap<>();
    given.forEach((property, value) -> out.put(property, value(value)));
    return out;
  }

  private static Value term(MappingTerm term) {
    return term.text() != null ? Value.literal(term.text()) : value(term.value());
  }

  private static List<String> given(List<String> list) {
    return list == null || list.isEmpty() ? null : List.copyOf(list);
  }

  /** The value as the mapping compiles it; the generated record has checked it already. */
  private static Value value(MappingValue v) {
    // A list left out is read as an empty one: an empty list is not given.
    List<String> literals = v.literal() != null ? List.of(v.literal()) : given(v.literals());
    return new Value(
        v.column(),
        given(v.columns()),
        v.join(),
        v.split(),
        literals,
        v.date() == null ? null : v.date().format(),
        v.date() == null ? null : v.date().split(),
        v.country() != null,
        v.country() == null ? null : v.country().split(),
        v.entity(),
        given(v.keys()),
        v.sql(),
        v.unresolvedReason(),
        Boolean.TRUE.equals(v.required()));
  }
}
