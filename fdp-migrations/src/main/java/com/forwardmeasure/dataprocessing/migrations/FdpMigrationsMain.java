package com.forwardmeasure.dataprocessing.migrations;

import com.forwardmeasure.jpa.liquibase.PostgresRoleAndSchemaBootstrap;
import com.forwardmeasure.jpa.tenancy.FunctionalSchema;
import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.List;
import java.util.Objects;
import java.util.logging.Logger;
import javax.sql.DataSource;
import liquibase.Contexts;
import liquibase.LabelExpression;
import liquibase.Liquibase;
import liquibase.database.Database;
import liquibase.database.DatabaseFactory;
import liquibase.database.jvm.JdbcConnection;
import liquibase.resource.ClassLoaderResourceAccessor;
import org.slf4j.LoggerFactory;

/**
 * Single-mode administrator Liquibase migration runner for FDP's {@link FunctionalSchema} (default
 * {@code fdp}), supporting both standalone dedicated-database deployments and shared-database
 * distinct-schema deployments via the shared {@link PostgresRoleAndSchemaBootstrap} helper in
 * {@code forwardmeasure-jpa-liquibase}.
 */
public final class FdpMigrationsMain {

  public static final String CHANGELOG_PATH = "db/changelog/fdp-changelog.xml";
  public static final FunctionalSchema DEFAULT_SCHEMA = FunctionalSchema.of("fdp");
  private static final List<String> TABLES = List.of("pipeline_run");
  private static final List<String> SEQUENCES = List.of("pipeline_run_id_seq");
  private static final org.slf4j.Logger LOG = LoggerFactory.getLogger(FdpMigrationsMain.class);

  private FdpMigrationsMain() {}

  public static void main(String[] args) throws Exception {
    String jdbcUrl = requiredEnv("FDP_DB_JDBC_URL");
    String adminUsername = requiredEnv("FDP_MIGRATIONS_DB_USERNAME");
    String adminPassword = requiredEnv("FDP_MIGRATIONS_DB_PASSWORD");
    String runtimeUsername = requiredEnv("DB_USERNAME");
    String runtimePassword = requiredEnv("DB_PASSWORD");
    String schema = optionalEnv("FDP_DB_SCHEMA", DEFAULT_SCHEMA.schemaName());
    migrateAsAdministrator(
        jdbcUrl, adminUsername, adminPassword, runtimeUsername, runtimePassword, schema);
  }

  public static void migrateAsAdministrator(
      String jdbcUrl,
      String adminUsername,
      String adminPassword,
      String runtimeUsername,
      String runtimePassword,
      String schemaName)
      throws Exception {
    Objects.requireNonNull(jdbcUrl, "jdbcUrl");
    Objects.requireNonNull(adminUsername, "adminUsername");
    Objects.requireNonNull(adminPassword, "adminPassword");
    FunctionalSchema schema = FunctionalSchema.of(schemaName);
    DataSource admin = new DriverManagerDataSource(jdbcUrl, adminUsername, adminPassword);
    LOG.info(
        "Applying FDP Liquibase XML changelog {} into schema {} at {} (runtime role {})",
        CHANGELOG_PATH,
        schema,
        sanitizeUrl(jdbcUrl),
        runtimeUsername);
    PostgresRoleAndSchemaBootstrap.ensureRuntimeRole(admin, runtimeUsername, runtimePassword);
    PostgresRoleAndSchemaBootstrap.ensureSchema(admin, schema);
    try (Connection conn = admin.getConnection()) {
      conn.setSchema(schema.schemaName());
      Database database =
          DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(conn));
      database.setDefaultSchemaName(schema.schemaName());
      database.setLiquibaseSchemaName(schema.schemaName());
      try (Liquibase liquibase =
          new Liquibase(CHANGELOG_PATH, new ClassLoaderResourceAccessor(), database)) {
        liquibase.update(new Contexts(), new LabelExpression());
      }
    }
    PostgresRoleAndSchemaBootstrap.grantRuntimeDml(
        admin, schema, runtimeUsername, TABLES, SEQUENCES);
    LOG.info("FDP migrations and runtime grants complete for schema {}.", schema);
  }

  private static String sanitizeUrl(String url) {
    int q = url.indexOf('?');
    return q > 0 ? url.substring(0, q) : url;
  }

  private static String optionalEnv(String name, String defaultValue) {
    String value = System.getenv(name);
    return (value == null || value.isBlank()) ? defaultValue : value.trim();
  }

  private static String requiredEnv(String name) {
    String value = System.getenv(name);
    if (value == null || value.isBlank()) {
      throw new IllegalStateException("Missing required environment variable: " + name);
    }
    return value.trim();
  }

  private record DriverManagerDataSource(String url, String username, String password)
      implements DataSource {
    @Override
    public Connection getConnection() throws SQLException {
      return DriverManager.getConnection(url, username, password);
    }

    @Override
    public Connection getConnection(String suppliedUsername, String suppliedPassword)
        throws SQLException {
      return DriverManager.getConnection(url, suppliedUsername, suppliedPassword);
    }

    @Override
    public PrintWriter getLogWriter() throws SQLException {
      return DriverManager.getLogWriter();
    }

    @Override
    public void setLogWriter(PrintWriter output) throws SQLException {
      DriverManager.setLogWriter(output);
    }

    @Override
    public void setLoginTimeout(int seconds) throws SQLException {
      DriverManager.setLoginTimeout(seconds);
    }

    @Override
    public int getLoginTimeout() throws SQLException {
      return DriverManager.getLoginTimeout();
    }

    @Override
    public Logger getParentLogger() throws SQLFeatureNotSupportedException {
      throw new SQLFeatureNotSupportedException();
    }

    @Override
    public <T> T unwrap(Class<T> type) throws SQLException {
      throw new SQLException("Not a wrapper");
    }

    @Override
    public boolean isWrapperFor(Class<?> type) {
      return false;
    }
  }
}
