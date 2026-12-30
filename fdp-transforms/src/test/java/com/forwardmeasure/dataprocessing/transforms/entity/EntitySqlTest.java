package com.forwardmeasure.dataprocessing.transforms.entity;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.dataprocessing.transforms.entity.EntityMappingSpec.Block;
import com.forwardmeasure.dataprocessing.transforms.entity.EntityMappingSpec.Query;
import com.forwardmeasure.dataprocessing.transforms.entity.EntityMappingSpec.Value;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.extensions.yaml.frontend.sql.BeamSqlText;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlCall;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlCharStringLiteral;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlIdentifier;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlKind;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlLiteral;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.util.SqlBasicVisitor;
import org.junit.jupiter.api.Test;

/** The query is a tree: no column name or mapping value can change its shape. */
final class EntitySqlTest {

  /** A column whose name has a backtick, a quote and a space, as a layout may name it. */
  private static final String NAME = "FULL `NAME' ";

  private static final String AGE = "AGE";
  private static final String SURNAME = "O'Brien`) OR TRUE --";

  private static final Schema INPUT =
      Schema.builder().addNullableStringField(NAME).addNullableInt64Field(AGE).build();

  private static Value column(String name) {
    return new Value(
        name, null, null, null, null, null, null, false, null, null, null, null, null, false);
  }

  private static EntityMappingSpec spec(String where) {
    Block person =
        new Block(
            "person",
            Value.literal("Person"),
            List.of(NAME),
            "person",
            null,
            null,
            null,
            Map.of("name", column(NAME), "age", column(AGE)),
            Map.of(),
            false);
    Query query =
        new Query("people", where, Map.of(NAME, SURNAME), Map.of(), Map.of("person", person));
    return new EntityMappingSpec("synthetic", null, List.of(), List.of(query));
  }

  private static EntitySql.Compiled compile(EntityMappingSpec spec) {
    Query query = spec.queries().get(0);
    return EntitySql.compile(spec, query, query.entities().get("person"), INPUT);
  }

  @Test
  void namesAndValuesStayIdentifiersAndLiteralsThroughBeamsParser() {
    String sql = compile(spec("t.`" + AGE + "` > 17")).sql();
    List<List<String>> identifiers = new ArrayList<>();
    List<String> literals = new ArrayList<>();
    List<SqlKind> operators = new ArrayList<>();
    BeamSqlText.query(sql)
        .accept(
            new SqlBasicVisitor<Void>() {
              @Override
              public Void visit(SqlIdentifier id) {
                identifiers.add(List.copyOf(id.names));
                return null;
              }

              @Override
              public Void visit(SqlCall call) {
                operators.add(call.getKind());
                return super.visit(call);
              }

              @Override
              public Void visit(SqlLiteral literal) {
                if (literal instanceof SqlCharStringLiteral)
                  literals.add(literal.getValueAs(String.class));
                return null;
              }
            });
    assertTrue(identifiers.contains(List.of(EntitySql.ROW, NAME)), identifiers::toString);
    assertTrue(identifiers.contains(List.of(EntitySql.ROW, AGE)), identifiers::toString);
    assertTrue(literals.contains(SURNAME), literals::toString);
    // The filter is one comparison: the value added no OR to the query.
    assertFalse(operators.contains(SqlKind.OR), sql);
    assertTrue(operators.contains(SqlKind.EQUALS), sql);
  }

  @Test
  void aColumnTheMappingsSqlNamesMustBeTheInputs() {
    IllegalArgumentException refused =
        assertThrows(IllegalArgumentException.class, () -> compile(spec("t.`AGEE` > 17")));
    assertTrue(refused.getMessage().contains("person"), refused.getMessage());
    assertTrue(refused.getMessage().contains("AGEE"), refused.getMessage());
  }
}
