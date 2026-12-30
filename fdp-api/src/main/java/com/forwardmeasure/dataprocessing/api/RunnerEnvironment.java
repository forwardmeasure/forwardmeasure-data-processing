package com.forwardmeasure.dataprocessing.api;

import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

/**
 * The settings of an FDP process: a runner's, which FDP's operator sets on every pod of a run, or
 * the operator's own, which FDP's chart sets. Nothing is assumed: a setting the process needs and
 * was not given stops it at once, naming it, rather than running with a value nobody chose.
 */
public final class RunnerEnvironment {

  // A run's settings: FDP's operator sets each on the pods of a run, and the runners read them.
  public static final String RUN_ID = "FDP_RUN_ID";
  public static final String EXPECTED_DIGEST = "FDP_EXPECTED_DIGEST";
  public static final String TENANT_ID = "FDP_TENANT_ID";
  public static final String PIPELINE_NAME = "FDP_PIPELINE_NAME";
  public static final String EXECUTION_MODE = "FDP_EXECUTION_MODE";
  public static final String DELIVERY = "FDP_DELIVERY";
  public static final String ERROR_OUTPUT = "FDP_ERROR_OUTPUT";
  public static final String MAX_ERROR_RATIO = "FDP_MAX_ERROR_RATIO";
  public static final String INCLUDE_OFFENDING_VALUE = "FDP_INCLUDE_OFFENDING_VALUE";
  public static final String PIPELINE_YAML_PATH = "FDP_PIPELINE_YAML_PATH";
  public static final String RESOLVED_SCHEMAS_PATH = "FDP_RESOLVED_SCHEMAS_PATH";
  public static final String ALLOWED_SETTINGS_ROOT = "FDP_ALLOWED_SETTINGS_ROOT";
  public static final String PARALLELISM = "FDP_PARALLELISM";
  public static final String REQUESTED_BACKEND = "FDP_REQUESTED_BACKEND";
  public static final String LOWERING_BACKEND = "FDP_LOWERING_BACKEND";
  public static final String CHECKPOINT_INTERVAL_MS = "FDP_CHECKPOINT_INTERVAL_MS";
  public static final String SECRETS_DIR = "FDP_SECRETS_DIR";
  public static final String POD_NAME = "FDP_POD_NAME";
  public static final String POD_IP = "FDP_POD_IP";
  public static final String SPARK_CONF_PATH = "FDP_SPARK_CONF_PATH";
  public static final String PULSAR_SERVICE_URL = "FDP_PULSAR_SERVICE_URL";
  public static final String PULSAR_AUTH_TOKEN_FILE = "FDP_PULSAR_AUTH_TOKEN_FILE";
  public static final String PULSAR_AUTH_TOKEN = "FDP_PULSAR_AUTH_TOKEN";
  public static final String PULSAR_TLS_TRUST_CERTS_FILE_PATH =
      "FDP_PULSAR_TLS_TRUST_CERTS_FILE_PATH";
  public static final String SPARK_MASTER = "FDP_SPARK_MASTER";
  public static final String FLINK_MASTER = "FDP_FLINK_MASTER";
  public static final String ALLOWED_DATA_ROOT = "FDP_ALLOWED_DATA_ROOT";

  private final Function<String, String> variables;
  private final String setBy;

  private RunnerEnvironment(Function<String, String> variables, String setBy) {
    this.variables = Objects.requireNonNull(variables, "variables");
    this.setBy = Objects.requireNonNull(setBy, "setBy");
  }

  /** A runner's environment, which FDP's operator sets. */
  public static RunnerEnvironment system() {
    return system("FDP's operator sets it on every pod of a run");
  }

  /**
   * The process environment.
   *
   * @param setBy who sets the settings, for the message naming a missing one
   */
  public static RunnerEnvironment system(String setBy) {
    return new RunnerEnvironment(System::getenv, setBy);
  }

  /** Fixed settings, for tests. */
  public static RunnerEnvironment of(Map<String, String> variables) {
    Map<String, String> copy = Map.copyOf(variables);
    return new RunnerEnvironment(copy::get, "the test sets it");
  }

  /** The setting, or empty when it is not set or blank. */
  public Optional<String> optional(String name) {
    String value = variables.apply(name);
    return value == null || value.isBlank() ? Optional.empty() : Optional.of(value.strip());
  }

  /** The setting; one that is not set stops the runner. */
  public String required(String name) {
    return optional(name)
        .orElseThrow(() -> new IllegalStateException(name + " is not set: " + setBy));
  }

  /** The command-line value when given, otherwise the required setting. */
  public String required(Map<String, String> commandLine, String option, String name) {
    String given = commandLine.get(option);
    return given != null && !given.isBlank() ? given.strip() : required(name);
  }

  /**
   * The run's secrets: those mounted under {@code FDP_SECRETS_DIR}, or, when the run was given no
   * secrets, a resolver that refuses every {@code secret://} reference, saying so.
   */
  public SecretResolver secrets() {
    Optional<String> dir = optional(SECRETS_DIR);
    if (dir.isPresent()) return FileBackedSecretResolver.of(Path.of(dir.get()));
    return ref -> {
      throw new IllegalArgumentException(
          "No secrets are mounted in this run (FDP_SECRETS_DIR is not set), so "
              + ref.uri()
              + " cannot be resolved: the operator mounts a tenant's run secrets when its"
              + " runSecrets.folders are set");
    };
  }
}
