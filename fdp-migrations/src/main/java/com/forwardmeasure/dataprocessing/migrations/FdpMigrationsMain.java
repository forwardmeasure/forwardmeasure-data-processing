package com.forwardmeasure.dataprocessing.migrations;

import java.sql.Connection;
import java.sql.DriverManager;
import java.util.Objects;
import liquibase.Contexts;
import liquibase.LabelExpression;
import liquibase.Liquibase;
import liquibase.database.Database;
import liquibase.database.DatabaseFactory;
import liquibase.database.jvm.JdbcConnection;
import liquibase.resource.ClassLoaderResourceAccessor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Cloud-neutral standalone Liquibase migration runner matching {@code
 * forwardmeasure-data-processing-helm-chart}'s {@code migration-job.yaml} ({@code FDP_DB_JDBC_URL},
 * {@code DB_USERNAME}, {@code DB_PASSWORD}).
 */
public final class FdpMigrationsMain {

  public static final String CHANGELOG_PATH = "db/changelog/fdp-changelog.yaml";
  private static final Logger LOG = LoggerFactory.getLogger(FdpMigrationsMain.class);

  private FdpMigrationsMain() {}

  public static void main(String[] args) throws Exception {
    String jdbcUrl = requiredEnv("FDP_DB_JDBC_URL");
    String username = requiredEnv("DB_USERNAME");
    String password = requiredEnv("DB_PASSWORD");
    migrate(jdbcUrl, username, password);
  }

  public static void migrate(String jdbcUrl, String username, String password) throws Exception {
    Objects.requireNonNull(jdbcUrl, "jdbcUrl");
    Objects.requireNonNull(username, "username");
    Objects.requireNonNull(password, "password");
    LOG.info("Applying FDP Liquibase changelog {} to {}", CHANGELOG_PATH, sanitizeUrl(jdbcUrl));
    try (Connection conn = DriverManager.getConnection(jdbcUrl, username, password)) {
      Database database =
          DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(conn));
      try (Liquibase liquibase =
          new Liquibase(CHANGELOG_PATH, new ClassLoaderResourceAccessor(), database)) {
        liquibase.update(new Contexts(), new LabelExpression());
      }
    }
    LOG.info("FDP Liquibase migrations complete.");
  }

  private static String sanitizeUrl(String url) {
    int q = url.indexOf('?');
    return q > 0 ? url.substring(0, q) : url;
  }

  private static String requiredEnv(String name) {
    String value = System.getenv(name);
    if (value == null || value.isBlank()) {
      throw new IllegalStateException("Missing required environment variable: " + name);
    }
    return value;
  }
}
