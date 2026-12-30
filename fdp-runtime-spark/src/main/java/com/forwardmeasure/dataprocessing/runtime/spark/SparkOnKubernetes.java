package com.forwardmeasure.dataprocessing.runtime.spark;

import com.forwardmeasure.dataprocessing.api.RunnerEnvironment;
import java.io.IOException;
import java.io.Reader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.TreeMap;
import org.apache.spark.SparkConf;

/**
 * The Spark configuration of a run's driver on Kubernetes, in client mode: the runner's Job pod is
 * the driver, and it starts its executors as pods.
 *
 * <p>The operator writes the run's settings into the plan ConfigMap ({@code spark.properties}: the
 * master, namespace, image, executor service account, pod template, executor count, cores and
 * memory, and the driver's Service address and ports). Two settings only the driver's own pod knows
 * come from the downward API: its pod name ({@code spark.kubernetes.driver.pod.name}, so the
 * executor pods are owned by the driver pod and go with it) and its address ({@code
 * spark.driver.bindAddress}).
 *
 * <p>Beam 2.78's Spark runner builds its own {@link SparkConf} from system properties alone (its
 * {@code SparkContextFactory.createSparkContext}: {@code new SparkConf()}, the master, the jars to
 * stage, the application name, Kryo), and Spark reads {@code spark-defaults.conf} only through
 * {@code spark-submit}. So the runner creates the context from this configuration and hands it to
 * Beam ({@code SparkContextOptions.setProvidedSparkContext}). That also keeps Beam from staging the
 * driver's class path to the executors, which already run the same image.
 */
public final class SparkOnKubernetes {

  /** The plan file the operator writes the driver's Spark settings to. */
  public static final String CONF_PATH_VARIABLE = RunnerEnvironment.SPARK_CONF_PATH;

  /** The driver pod's name (downward API {@code metadata.name}). */
  public static final String POD_NAME_VARIABLE = RunnerEnvironment.POD_NAME;

  /** The driver pod's address (downward API {@code status.podIP}). */
  public static final String POD_IP_VARIABLE = RunnerEnvironment.POD_IP;

  private SparkOnKubernetes() {}

  /** Whether {@code master} is a Kubernetes master URL. */
  public static boolean isKubernetes(String master) {
    return master != null && master.startsWith("k8s://");
  }

  /**
   * The driver's configuration: the settings in {@code properties}, then this pod's name and
   * address. The master in the file must be {@code master}, the one the runner was started with.
   */
  public static SparkConf conf(String master, Path properties, String podName, String podIp) {
    Objects.requireNonNull(master, "master");
    if (!isKubernetes(master)) {
      throw new IllegalArgumentException("Not a Kubernetes master: " + master);
    }
    if (properties == null) {
      throw new IllegalStateException(
          "Spark master "
              + master
              + " needs the run's Spark settings, but "
              + CONF_PATH_VARIABLE
              + " is not set");
    }
    if (podName == null || podName.isBlank()) {
      throw new IllegalStateException(
          POD_NAME_VARIABLE
              + " is not set: the executor pods could not be owned by the driver pod, and would"
              + " outlive it");
    }
    if (podIp == null || podIp.isBlank()) {
      throw new IllegalStateException(
          POD_IP_VARIABLE + " is not set: the driver has no address to listen on");
    }
    Map<String, String> settings = read(properties);
    String fileMaster = settings.get("spark.master");
    if (!master.equals(fileMaster)) {
      throw new IllegalStateException(
          properties
              + " names Spark master "
              + fileMaster
              + ", but the runner was started for "
              + master);
    }
    for (String required :
        new String[] {
          "spark.kubernetes.namespace",
          "spark.kubernetes.container.image",
          "spark.driver.host",
          "spark.driver.port",
          "spark.driver.blockManager.port",
          "spark.executor.instances"
        }) {
      if (settings.get(required) == null || settings.get(required).isBlank()) {
        throw new IllegalStateException(properties + " does not set " + required);
      }
    }
    SparkConf conf = new SparkConf(false);
    settings.forEach(conf::set);
    conf.set("spark.kubernetes.driver.pod.name", podName);
    conf.set("spark.driver.bindAddress", podIp);
    return conf;
  }

  /** The settings in a properties file, in key order. */
  static Map<String, String> read(Path properties) {
    Properties loaded = new Properties();
    try (Reader in = Files.newBufferedReader(properties, StandardCharsets.UTF_8)) {
      loaded.load(in);
    } catch (IOException ex) {
      throw new UncheckedIOException("Cannot read the run's Spark settings " + properties, ex);
    }
    Map<String, String> out = new TreeMap<>();
    for (String key : loaded.stringPropertyNames()) {
      if (!key.startsWith("spark.")) {
        throw new IllegalStateException(
            properties + " holds '" + key + "', which is not a Spark setting");
      }
      out.put(key, loaded.getProperty(key));
    }
    return out;
  }
}
