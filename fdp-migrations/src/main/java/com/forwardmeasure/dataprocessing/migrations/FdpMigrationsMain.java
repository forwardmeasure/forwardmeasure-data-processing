package com.forwardmeasure.dataprocessing.migrations;

import com.forwardmeasure.jpa.liquibase.TenantRegistry;
import com.forwardmeasure.jpa.liquibase.TenantSchemaMigrator;
import com.forwardmeasure.jpa.tenancy.TenantSchema;
import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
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
 * Cloud-neutral Liquibase migration runner matching ForwardMeasure platform conventions ({@code
 * forwardmeasure-jpa-liquibase}'s {@link TenantSchemaMigrator} + XML changelog with {@code
 * dbms="postgresql"} and strict {@code CHECK} constraints).
 *
 * <p>Supports:
 *
 * <ul>
 *   <li><b>Tenant-schema mode ({@code public} or {@code t_<32-hex>}):</b> delegates directly to
 *       {@link TenantSchemaMigrator#migrate(TenantSchema)}.
 *   <li><b>Dedicated product schema (e.g. {@code fdp}):</b> runs the same XML changelog inside the
 *       isolated schema ({@code defaultSchemaName} + {@code liquibaseSchemaName}).
 *   <li><b>Multi-tenant control-plane fan-out:</b> when {@code FDP_CONTROL_PLANE_JDBC_URL} is set,
 *       reads registered tenant databases from {@link TenantRegistry} and migrates each tenant's
 *       schema.
 * </ul>
 */
public final class FdpMigrationsMain {

  public static final String CHANGELOG_PATH = "db/changelog/fdp-changelog.xml";
  public static final String DEFAULT_SCHEMA = "fdp";
  private static final org.slf4j.Logger LOG = LoggerFactory.getLogger(FdpMigrationsMain.class);

  private FdpMigrationsMain() {}

  public static void main(String[] args) throws Exception {
    String username = requiredEnv("DB_USERNAME");
    String password = requiredEnv("DB_PASSWORD");
    String schema = optionalEnv("FDP_DB_SCHEMA", DEFAULT_SCHEMA);
    String controlPlaneUrl = System.getenv("FDP_CONTROL_PLANE_JDBC_URL");
    if (controlPlaneUrl != null && !controlPlaneUrl.isBlank()) {
      migrateAllTenants(controlPlaneUrl.trim(), username, password, schema);
      return;
    }
    String jdbcUrl = requiredEnv("FDP_DB_JDBC_URL");
    migrate(jdbcUrl, username, password, schema);
  }

  public static void migrate(String jdbcUrl, String username, String password) throws Exception {
    migrate(jdbcUrl, username, password, DEFAULT_SCHEMA);
  }

  public static void migrate(String jdbcUrl, String username, String password, String schemaName)
      throws Exception {
    Objects.requireNonNull(jdbcUrl, "jdbcUrl");
    Objects.requireNonNull(username, "username");
    Objects.requireNonNull(password, "password");
    String schema = validateSchema(schemaName);
    LOG.info(
        "Applying FDP Liquibase XML changelog {} into schema {} at {}",
        CHANGELOG_PATH,
        schema,
        sanitizeUrl(jdbcUrl));
    ensureSchema(jdbcUrl, username, password, schema);
    if (isTenantSchemaName(schema)) {
      DataSource ds = new DriverManagerDataSource(jdbcUrl, username, password);
      TenantSchemaMigrator migrator =
          new TenantSchemaMigrator(ds, CHANGELOG_PATH, FdpMigrationsMain.class.getClassLoader());
      migrator.migrate(new TenantSchema(schema));
    } else {
      try (Connection conn = DriverManager.getConnection(jdbcUrl, username, password)) {
        Database database =
            DatabaseFactory.getInstance()
                .findCorrectDatabaseImplementation(new JdbcConnection(conn));
        database.setDefaultSchemaName(schema);
        database.setLiquibaseSchemaName(schema);
        try (Liquibase liquibase =
            new Liquibase(CHANGELOG_PATH, new ClassLoaderResourceAccessor(), database)) {
          liquibase.update(new Contexts(), new LabelExpression());
        }
      }
    }
    LOG.info("FDP Liquibase migrations complete for schema {}.", schema);
  }

  public static void migrateAllTenants(
      String controlPlaneJdbcUrl, String username, String password, String schemaName)
      throws Exception {
    Objects.requireNonNull(controlPlaneJdbcUrl, "controlPlaneJdbcUrl");
    DataSource controlPlane = new DriverManagerDataSource(controlPlaneJdbcUrl, username, password);
    TenantRegistry registry =
        new TenantRegistry(controlPlane, FdpMigrationsMain.class.getClassLoader());
    for (TenantRegistry.TenantRecord record : registry.list()) {
      String tenantUrl = tenantJdbcUrl(controlPlaneJdbcUrl, record.database().value());
      LOG.info("Migrating tenant {} database {}", record.alias(), record.database().value());
      migrate(tenantUrl, username, password, schemaName);
    }
  }

  /**
   * Replaces only the database name segment in a PostgreSQL JDBC URL while preserving query
   * parameters (e.g. {@code ?sslmode=verify-full&sslrootcert=...}).
   */
  public static String tenantJdbcUrl(String controlPlaneJdbcUrl, String databaseName) {
    Objects.requireNonNull(controlPlaneJdbcUrl, "controlPlaneJdbcUrl");
    Objects.requireNonNull(databaseName, "databaseName");
    int q = controlPlaneJdbcUrl.indexOf('?');
    String base = q >= 0 ? controlPlaneJdbcUrl.substring(0, q) : controlPlaneJdbcUrl;
    String query = q >= 0 ? controlPlaneJdbcUrl.substring(q) : "";
    int lastSlash = base.lastIndexOf('/');
    if (lastSlash < 0) {
      throw new IllegalArgumentException(
          "FDP_CONTROL_PLANE_JDBC_URL must be a JDBC URL with a database name: "
              + sanitizeUrl(controlPlaneJdbcUrl));
    }
    return base.substring(0, lastSlash + 1) + databaseName + query;
  }

  private static boolean isTenantSchemaName(String schema) {
    return "public".equals(schema) || schema.matches("^t_[0-9a-f]{32}$");
  }

  private static void ensureSchema(String jdbcUrl, String username, String password, String schema)
      throws SQLException {
    try (Connection conn = DriverManager.getConnection(jdbcUrl, username, password);
        Statement st = conn.createStatement()) {
      st.execute("CREATE SCHEMA IF NOT EXISTS " + schema);
    }
  }

  private static String validateSchema(String schema) {
    if (schema == null || !schema.matches("^[a-z][a-z0-9_]{0,62}$")) {
      throw new IllegalArgumentException("Invalid PostgreSQL schema identifier: " + schema);
    }
    return schema;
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
