package com.forwardmeasure.dataprocessing.migrations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import liquibase.Liquibase;
import liquibase.database.Database;
import liquibase.database.DatabaseFactory;
import liquibase.database.jvm.JdbcConnection;
import liquibase.resource.ClassLoaderResourceAccessor;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Changeset {@code fdp-002-pipeline-run-backend-and-outcome} on a database that already holds runs:
 * the existing runs are converted (they asked for no runner and ran on Beam on Flink 2.2), the new
 * columns are then required, and an outcome is accepted only on an ended run.
 */
@Testcontainers
final class PipelineRunBackendMigrationTest {

  @Container
  static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17-alpine");

  private static final String SCHEMA = "fdp";

  private static Connection admin() throws SQLException {
    return DriverManager.getConnection(
        POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
  }

  private static String insert(long id, String state, String extraColumns, String extraValues) {
    return "INSERT INTO fdp.pipeline_run (id, uuid, tenant_id, correlation_id, pipeline_name,"
        + " execution_mode, spec_digest, request_fingerprint, pipeline_yaml,"
        + " resolved_schemas_json, delivery, parallelism, error_output, max_error_ratio,"
        + " include_offending_value, state, dispatch_state, created_at, updated_at"
        + extraColumns
        + ") VALUES ("
        + id
        + ", gen_random_uuid(), 'tenant-a', 'corr-"
        + id
        + "', 'worldcheck', 'BOUNDED', '"
        + "a".repeat(64)
        + "', '"
        + "b".repeat(64)
        + "', 'pipeline: {}', '{}', 'AT_LEAST_ONCE', 1, 'dlq', 0.0, false, '"
        + state
        + "', 'DISPATCHED', now(), now()"
        + extraValues
        + ")";
  }

  @Test
  void existingRunsAreConvertedAndTheNewColumnsAreThenEnforced() throws Exception {
    // the schema as deployed before this change: fdp-001 only, holding two runs
    try (Connection conn = admin();
        Statement st = conn.createStatement()) {
      st.execute("CREATE SCHEMA " + SCHEMA);
      conn.setSchema(SCHEMA);
      Database database =
          DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(conn));
      database.setDefaultSchemaName(SCHEMA);
      database.setLiquibaseSchemaName(SCHEMA);
      // closing Liquibase closes its connection, so the runs are written on another
      try (Liquibase liquibase =
          new Liquibase(
              FdpMigrationsMain.CHANGELOG_PATH, new ClassLoaderResourceAccessor(), database)) {
        liquibase.update(1, "");
      }
    }
    try (Connection conn = admin();
        Statement st = conn.createStatement()) {
      st.execute(insert(1, "SUCCEEDED", "", ""));
      st.execute(insert(2, "RUNNING", "", ""));
    }

    // the release: every changeset the migrations job applies
    FdpMigrationsMain.migrateAsAdministrator(
        POSTGRES.getJdbcUrl(),
        POSTGRES.getUsername(),
        POSTGRES.getPassword(),
        "fdp_runtime",
        "fdp-runtime-password",
        SCHEMA);

    try (Connection conn = admin();
        Statement st = conn.createStatement()) {
      try (ResultSet rs =
          st.executeQuery(
              "SELECT id, requested_backend, backend, outcome_json FROM fdp.pipeline_run"
                  + " ORDER BY id")) {
        for (long id : new long[] {1, 2}) {
          assertTrue(rs.next());
          assertEquals(id, rs.getLong("id"));
          assertEquals("AUTO", rs.getString("requested_backend"));
          assertEquals("beam-flink-2.2", rs.getString("backend"));
          assertNull(rs.getString("outcome_json"));
        }
      }
      try (ResultSet rs =
          st.executeQuery(
              "SELECT count(*) FROM fdp.databasechangelog WHERE id ="
                  + " 'fdp-002-pipeline-run-backend-and-outcome'")) {
        assertTrue(rs.next());
        assertEquals(1, rs.getInt(1));
      }

      // a new run must say both runners
      SQLException noBackend =
          assertThrows(SQLException.class, () -> st.execute(insert(3, "ACCEPTED", "", "")));
      assertEquals("23502", noBackend.getSQLState(), noBackend.getMessage());
      st.execute(
          insert(3, "ACCEPTED", ", requested_backend, backend", ", 'SPARK', 'beam-spark-4.2'"));
      SQLException unknownBackend =
          assertThrows(
              SQLException.class,
              () ->
                  st.execute(
                      insert(
                          4, "ACCEPTED", ", requested_backend, backend", ", 'AUTO', 'beam-dask'")));
      assertEquals("23514", unknownBackend.getSQLState(), unknownBackend.getMessage());

      // an outcome only on an ended run
      st.execute("UPDATE fdp.pipeline_run SET outcome_json = '{\"state\":\"DONE\"}' WHERE id = 1");
      SQLException outcomeWhileRunning =
          assertThrows(
              SQLException.class,
              () -> st.execute("UPDATE fdp.pipeline_run SET outcome_json = '{}' WHERE id = 2"));
      assertEquals("23514", outcomeWhileRunning.getSQLState(), outcomeWhileRunning.getMessage());
    }
  }
}
