package com.forwardmeasure.dataprocessing.connectors.jdbc;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.dataprocessing.api.SecretRef;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.SchemaConverter;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingDescriptor;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.io.jdbc.JdbcIO;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;

/**
 * External user-configured JDBC source/sink bindings backed by Apache Beam {@link JdbcIO}.
 *
 * <p>Note: Per ForwardMeasure engineering standards (§18), platform control-plane persistence
 * (launcher admissions, run status) NEVER uses raw JDBC/SQL — it lives exclusively in {@code
 * fdp-launcher-jpa} using {@code forwardmeasure-jpa-core} Criteria queries over Hibernate static
 * metamodels ({@code Entity_}). This connector exists solely for user-declared external data
 * sources/sinks, and forbids inline passwords (must use {@link SecretRef}).
 */
public final class FdpJdbcBindings {

  private FdpJdbcBindings() {}

  public static Map<String, NodeBinding> all(SecretResolver secrets) {
    Map<String, NodeBinding> map = new LinkedHashMap<>();
    NodeBinding read = readFromJdbc(secrets);
    NodeBinding write = writeToJdbc(secrets);
    map.put(read.descriptor().yamlType(), read);
    map.put(write.descriptor().yamlType(), write);
    return map;
  }

  public static NodeBinding readFromJdbc(SecretResolver secrets) {
    BindingDescriptor desc =
        new BindingDescriptor("ReadFromJdbc", "fdp.jdbc.read", "1.0.0", true, false, true, "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        JsonNode cfg = node.config();
        String url = required(cfg, "jdbc_url", node.nodeId());
        String username = required(cfg, "username", node.nodeId());
        String passwordRef = required(cfg, "password", node.nodeId());
        String query = required(cfg, "query", node.nodeId());
        String password = secrets.resolve(new SecretRef(passwordRef));
        Schema outSchema = SchemaConverter.toBeamSchema(node.outputs().get("main").schema());

        PCollection<Row> rows =
            pipeline
                .apply(
                    node.beamLabel(),
                    JdbcIO.<Row>read()
                        .withDataSourceConfiguration(
                            JdbcIO.DataSourceConfiguration.create("org.postgresql.Driver", url)
                                .withUsername(username)
                                .withPassword(password))
                        .withQuery(query)
                        .withRowMapper(new ResultSetToRowMapper(outSchema)))
                .setRowSchema(outSchema);
        return Map.of("main", rows);
      }
    };
  }

  public static NodeBinding writeToJdbc(SecretResolver secrets) {
    BindingDescriptor desc =
        new BindingDescriptor("WriteToJdbc", "fdp.jdbc.write", "1.0.0", false, true, true, "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        JsonNode cfg = node.config();
        String url = required(cfg, "jdbc_url", node.nodeId());
        String username = required(cfg, "username", node.nodeId());
        String passwordRef = required(cfg, "password", node.nodeId());
        String statement = required(cfg, "statement", node.nodeId());
        List<String> columns = new ArrayList<>();
        cfg.path("columns").forEach(c -> columns.add(c.asText()));
        String password = secrets.resolve(new SecretRef(passwordRef));
        PCollection<Row> in = inputs.values().iterator().next();

        in.apply(
            node.beamLabel(),
            JdbcIO.<Row>write()
                .withDataSourceConfiguration(
                    JdbcIO.DataSourceConfiguration.create("org.postgresql.Driver", url)
                        .withUsername(username)
                        .withPassword(password))
                .withStatement(statement)
                .withPreparedStatementSetter(new RowStatementSetter(columns)));
        return Map.of();
      }
    };
  }

  private static String required(JsonNode cfg, String key, String nodeId) {
    String val = cfg.path(key).asText("");
    if (val.isBlank()) {
      throw new IllegalArgumentException(
          "JDBC binding requires non-blank '" + key + "' at " + nodeId);
    }
    return val;
  }

  private static final class ResultSetToRowMapper implements JdbcIO.RowMapper<Row> {
    private final Schema outSchema;

    ResultSetToRowMapper(Schema outSchema) {
      this.outSchema = outSchema;
    }

    @Override
    public Row mapRow(ResultSet rs) throws Exception {
      ResultSetMetaData meta = rs.getMetaData();
      int cols = meta.getColumnCount();
      Row.Builder rb = Row.withSchema(outSchema);
      for (int i = 0; i < outSchema.getFieldCount(); i++) {
        Schema.Field field = outSchema.getField(i);
        String fieldName = field.getName();
        Object value = null;
        for (int c = 1; c <= cols; c++) {
          if (meta.getColumnLabel(c).equalsIgnoreCase(fieldName)) {
            value = rs.getObject(c);
            break;
          }
        }
        if (value == null) {
          rb.addValue(field.getType().getNullable() ? null : defaultFor(field.getType()));
        } else {
          rb.addValue(coerce(value, field.getType()));
        }
      }
      return rb.build();
    }

    private static Object defaultFor(Schema.FieldType type) {
      return switch (type.getTypeName()) {
        case INT64 -> 0L;
        case INT32 -> 0;
        case DOUBLE -> 0.0d;
        case BOOLEAN -> false;
        default -> "";
      };
    }

    private static Object coerce(Object value, Schema.FieldType type) {
      return switch (type.getTypeName()) {
        case INT64 -> value instanceof Number n ? n.longValue() : Long.parseLong(value.toString());
        case INT32 -> value instanceof Number n ? n.intValue() : Integer.parseInt(value.toString());
        case DOUBLE ->
            value instanceof Number n ? n.doubleValue() : Double.parseDouble(value.toString());
        case BOOLEAN ->
            value instanceof Boolean b ? b : Boolean.parseBoolean(value.toString());
        default -> value.toString();
      };
    }
  }

  private static final class RowStatementSetter implements JdbcIO.PreparedStatementSetter<Row> {
    private final List<String> columns;

    RowStatementSetter(List<String> columns) {
      this.columns = List.copyOf(columns);
    }

    @Override
    public void setParameters(Row row, PreparedStatement ps) throws Exception {
      for (int i = 0; i < columns.size(); i++) {
        Object val = row.getValue(columns.get(i));
        ps.setObject(i + 1, val);
      }
    }
  }
}
