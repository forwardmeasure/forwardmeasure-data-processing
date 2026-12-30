package com.forwardmeasure.dataprocessing.transforms.entity;

import com.forwardmeasure.dataprocessing.transforms.entity.EntityMappingSpec.Block;
import com.forwardmeasure.dataprocessing.transforms.entity.EntityMappingSpec.Explode;
import com.forwardmeasure.dataprocessing.transforms.entity.EntityMappingSpec.Query;
import com.forwardmeasure.dataprocessing.transforms.entity.EntityMappingSpec.Value;
import com.forwardmeasure.dataprocessing.transforms.packs.core.CorePack;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.extensions.yaml.frontend.sql.BeamSqlText;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.JoinConditionType;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.JoinType;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlBasicTypeNameSpec;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlDataTypeSpec;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlFunctionCategory;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlIdentifier;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlJoin;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlLiteral;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlNode;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlNodeList;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlSelect;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlUnresolvedFunction;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.type.SqlTypeName;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.util.SqlBasicVisitor;

/**
 * Compiles one entity block of an {@link EntityMappingSpec} into one Beam SQL query, and the plan
 * that turns the query's rows into entity fragments.
 *
 * <p>The query is built as a Calcite tree, never spliced together as text: every column it reads is
 * an identifier resolved against the input's row type (the layout's), every value from the mapping
 * is a literal, every function is the function pack's. The mapping's own SQL ({@code where}, a
 * value's or an explode's {@code sql}) is parsed into the same tree, and each column it names is
 * resolved the same way. Calcite writes the text only for {@code SqlTransform}, quoting every
 * identifier and literal.
 *
 * <p>The query reads the block's input as the table {@value #TABLE} and keeps the rows its query's
 * {@code where}, {@code filters} and {@code filters_not} select. Its columns are the entity id, the
 * schema, the profile, one column per property and extension, and every input column as read (for
 * {@code source_data}). Generated columns start with {@value #PREFIX}, which no input column may.
 */
final class EntitySql {

  static final String TABLE = "src";
  static final String PREFIX = "__fdp_";
  static final String ID = PREFIX + "id";
  static final String SCHEMA = PREFIX + "schema";
  static final String KIND = PREFIX + "kind";
  static final String SUBTYPE = PREFIX + "subtype";

  /** The query's names for the input row and the exploded row, which the mapping's SQL uses. */
  static final String ROW = "t";

  static final String EXPLODED = "x";

  private static final SqlParserPos POS = SqlParserPos.ZERO;

  /** What each generated column is. */
  record Slot(String name, String column, String unresolvedReason, boolean required)
      implements Serializable {}

  /** How the assembly reads one block's query rows. */
  record Plan(
      String dataset,
      String block,
      List<Slot> properties,
      List<Slot> extensions,
      List<String> sourceColumns)
      implements Serializable {}

  /** A compiled block. */
  record Compiled(String sql, Plan plan) {}

  private final EntityMappingSpec spec;
  private final Query query;
  private final Block block;
  private final Schema input;

  private EntitySql(EntityMappingSpec spec, Query query, Block block, Schema input) {
    this.spec = spec;
    this.query = query;
    this.block = block;
    this.input = input;
  }

  static Compiled compile(EntityMappingSpec spec, Query query, Block block, Schema input) {
    for (String name : input.getFieldNames()) {
      if (name.startsWith(PREFIX)) {
        throw new IllegalArgumentException(
            "input column '" + name + "' uses the prefix " + PREFIX + ", which FDP reserves");
      }
    }
    return new EntitySql(spec, query, block, input).build();
  }

  private Compiled build() {
    Map<String, Block> blocks = spec.blocks();
    List<SqlNode> select = new ArrayList<>();
    List<SqlNode> keys = new ArrayList<>();
    for (String k : block.keys()) keys.add(column(k));
    select.add(as(entityKey(block.keyLiteral(), keys), ID));
    select.add(as(value(block.schema(), blocks), SCHEMA));
    select.add(as(block.kind() == null ? noValue() : value(block.kind(), blocks), KIND));
    select.add(as(block.subtype() == null ? noValue() : value(block.subtype(), blocks), SUBTYPE));
    List<Slot> properties = new ArrayList<>();
    int i = 0;
    for (Map.Entry<String, Value> p : block.properties().entrySet()) {
      String col = PREFIX + "p" + i++;
      select.add(as(value(p.getValue(), blocks), col));
      properties.add(new Slot(p.getKey(), col, reason(p.getValue()), p.getValue().required()));
    }
    List<Slot> extensions = new ArrayList<>();
    i = 0;
    for (Map.Entry<String, Value> e : block.extensions().entrySet()) {
      String col = PREFIX + "e" + i++;
      select.add(as(value(e.getValue(), blocks), col));
      extensions.add(new Slot(e.getKey(), col, reason(e.getValue()), e.getValue().required()));
    }
    for (String name : input.getFieldNames()) select.add(as(rowColumn(name), name));

    SqlNode from = as(new SqlIdentifier(TABLE, POS), ROW);
    Explode explode = block.explode();
    if (explode != null) {
      String exploded = explode.as();
      if (input.hasField(exploded) || exploded.startsWith(PREFIX)) {
        throw new IllegalArgumentException(
            "block '"
                + block.name()
                + "' explode.as '"
                + exploded
                + "' clashes with an input column");
      }
      SqlNode array =
          explode.sql() != null
              ? authored(explode.sql(), "explode.sql")
              : function(
                  CorePack.SPLIT_VALUES, inputColumn(explode.column()), text(explode.split()));
      SqlNode unnest =
          SqlStdOperatorTable.AS.createCall(
              POS,
              SqlStdOperatorTable.UNNEST.createCall(POS, array),
              new SqlIdentifier(EXPLODED, POS),
              new SqlIdentifier(exploded, POS));
      from =
          new SqlJoin(
              POS,
              from,
              SqlLiteral.createBoolean(false, POS),
              JoinType.CROSS.symbol(POS),
              unnest,
              JoinConditionType.NONE.symbol(POS),
              null);
    }
    SqlSelect sql =
        new SqlSelect(
            POS,
            null,
            new SqlNodeList(select, POS),
            from,
            condition(),
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null);
    return new Compiled(
        BeamSqlText.text(sql),
        new Plan(
            spec.dataset(),
            block.name(),
            List.copyOf(properties),
            List.copyOf(extensions),
            List.copyOf(input.getFieldNames())));
  }

  /** The rows the query keeps, or null for every row. */
  private SqlNode condition() {
    List<SqlNode> parts = new ArrayList<>();
    if (query.where() != null) parts.add(authored(query.where(), "where"));
    query
        .filters()
        .forEach(
            (c, v) -> parts.add(SqlStdOperatorTable.EQUALS.createCall(POS, column(c), text(v))));
    query
        .filtersNot()
        .forEach(
            (c, v) ->
                parts.add(
                    SqlStdOperatorTable.OR.createCall(
                        POS,
                        SqlStdOperatorTable.IS_NULL.createCall(POS, column(c)),
                        SqlStdOperatorTable.NOT_EQUALS.createCall(POS, column(c), text(v)))));
    if (parts.isEmpty()) return null;
    SqlNode out = parts.get(0);
    for (int i = 1; i < parts.size(); i++)
      out = SqlStdOperatorTable.AND.createCall(POS, out, parts.get(i));
    return out;
  }

  private SqlNode value(Value v, Map<String, Block> blocks) {
    if (v.sql() != null) return authored(v.sql(), "sql");
    if (v.literals() != null) {
      List<SqlNode> literals = new ArrayList<>();
      for (String l : v.literals()) literals.add(text(l));
      return function(CorePack.VALUES_OF, array(literals));
    }
    if (v.entity() != null) {
      Block target = blocks.get(v.entity());
      List<SqlNode> keys = new ArrayList<>();
      for (String k : v.entityKeys() == null ? block.keys() : v.entityKeys()) keys.add(column(k));
      return function(CorePack.VALUES_OF, array(List.of(entityKey(target.keyLiteral(), keys))));
    }
    if (v.columns() != null) {
      List<SqlNode> columns = new ArrayList<>();
      for (String c : v.columns()) columns.add(column(c));
      SqlNode array = array(columns);
      return v.join() == null
          ? function(CorePack.VALUES_OF, array)
          : function(
              CorePack.VALUES_OF,
              array(List.of(function(CorePack.JOIN_VALUES, text(v.join()), array))));
    }
    SqlNode c = column(v.column());
    if (v.dateFormat() != null)
      return function(CorePack.DATES_OF, c, nullableText(v.dateSplit()), text(v.dateFormat()));
    if (v.country()) return function(CorePack.COUNTRIES_OF, c, nullableText(v.countrySplit()));
    if (v.split() != null) return function(CorePack.SPLIT_VALUES, c, text(v.split()));
    return function(CorePack.VALUES_OF, array(List.of(c)));
  }

  private static String reason(Value v) {
    if (v.dateFormat() != null) return CorePack.UNPARSED_DATE;
    if (v.country()) return CorePack.UNRESOLVED_COUNTRY;
    if (v.unresolvedReason() != null) return v.unresolvedReason();
    return CorePack.UNRESOLVED;
  }

  private SqlNode entityKey(String keyLiteral, List<SqlNode> keys) {
    return function(CorePack.ENTITY_KEY, text(spec.dataset()), text(keyLiteral), array(keys));
  }

  /** No value: one null, as the pack's values_of reads it. */
  private static SqlNode noValue() {
    return function(CorePack.VALUES_OF, array(List.of(nullText())));
  }

  /** A column of the row as text: an input column, or the exploded value. */
  private SqlNode column(String name) {
    if (block.explode() != null && block.explode().as().equals(name)) return exploded(name);
    return inputColumn(name);
  }

  private SqlNode inputColumn(String name) {
    requireInputColumn(name);
    SqlNode ref = rowColumn(name);
    return input.getField(name).getType().getTypeName() == Schema.TypeName.STRING
        ? ref
        : SqlStdOperatorTable.CAST.createCall(POS, ref, varchar());
  }

  private void requireInputColumn(String name) {
    if (!input.hasField(name)) {
      throw new IllegalArgumentException(
          "block '"
              + block.name()
              + "' uses column '"
              + name
              + "', which input '"
              + query.input()
              + "' does not have; its columns are "
              + input.getFieldNames());
    }
  }

  private static SqlNode rowColumn(String name) {
    return new SqlIdentifier(List.of(ROW, name), POS);
  }

  private static SqlNode exploded(String name) {
    return new SqlIdentifier(List.of(EXPLODED, name), POS);
  }

  /**
   * The mapping's own SQL as a tree, each column it names resolved against the input's row type (or
   * the exploded value), so a misspelt column is refused here with the block's name.
   */
  private SqlNode authored(String sql, String member) {
    SqlNode node;
    try {
      node = BeamSqlText.expression(sql);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          "block '" + block.name() + "' " + member + ": " + e.getMessage(), e);
    }
    node.accept(
        new SqlBasicVisitor<Void>() {
          @Override
          public Void visit(SqlIdentifier id) {
            resolve(id);
            return null;
          }
        });
    return node;
  }

  private void resolve(SqlIdentifier id) {
    List<String> names = id.names;
    String first = names.get(0);
    String exploded = block.explode() == null ? null : block.explode().as();
    if (names.size() > 1 && first.equals(ROW)) {
      requireInputColumn(names.get(1));
    } else if (names.size() > 1 && first.equals(EXPLODED)) {
      if (!names.get(1).equals(exploded))
        throw new IllegalArgumentException(
            "block '"
                + block.name()
                + "' uses the exploded column '"
                + names.get(1)
                + "', but its explode is "
                + (exploded == null ? "not set" : "'" + exploded + "'"));
    } else if (!first.equals(exploded)) {
      requireInputColumn(first);
    }
  }

  private static SqlNode function(String name, SqlNode... operands) {
    return new SqlUnresolvedFunction(
            new SqlIdentifier(name, POS),
            null,
            null,
            null,
            null,
            SqlFunctionCategory.USER_DEFINED_FUNCTION)
        .createCall(POS, operands);
  }

  private static SqlNode array(List<SqlNode> items) {
    return SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR.createCall(POS, items);
  }

  private static SqlNode as(SqlNode node, String name) {
    return SqlStdOperatorTable.AS.createCall(POS, node, new SqlIdentifier(name, POS));
  }

  private static SqlNode text(String value) {
    return SqlLiteral.createCharString(value, POS);
  }

  private static SqlNode nullableText(String value) {
    return value == null ? nullText() : text(value);
  }

  private static SqlNode nullText() {
    return SqlStdOperatorTable.CAST.createCall(POS, SqlLiteral.createNull(POS), varchar());
  }

  private static SqlDataTypeSpec varchar() {
    return new SqlDataTypeSpec(new SqlBasicTypeNameSpec(SqlTypeName.VARCHAR, POS), POS);
  }
}
