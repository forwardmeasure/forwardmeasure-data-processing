package com.forwardmeasure.dataprocessing.runtime.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.dataprocessing.api.RunnerEnvironment;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.spark.SparkConf;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

/** The Spark driver's configuration on Kubernetes: the operator's settings and its own pod's. */
final class SparkOnKubernetesTest {

  private static final String MASTER = "k8s://https://kubernetes.default.svc";
  private static final String SETTINGS =
      String.join(
          "\n",
          "spark.master=" + MASTER,
          "spark.submit.deployMode=client",
          "spark.kubernetes.namespace=fdp",
          "spark.kubernetes.container.image=docker.io/forwardmeasure/fdp-spark-runner@sha256\\:5",
          "spark.driver.host=fdp-run-driver.fdp.svc",
          "spark.driver.port=7078",
          "spark.driver.blockManager.port=7079",
          "spark.executor.instances=3",
          "spark.kubernetes.executor.podTemplateFile=/etc/fdp/plan/spark-executor-pod-template.yaml",
          "");

  private static Path file(TestInfo test, String text) throws IOException {
    Path dir =
        Path.of("target", "spark-on-kubernetes", test.getTestMethod().orElseThrow().getName());
    Files.createDirectories(dir);
    Path file = dir.resolve("spark.properties");
    Files.writeString(file, text, StandardCharsets.UTF_8);
    return file;
  }

  @Test
  void theOperatorsSettingsAndThePodsOwnMakeTheDriversConfiguration(TestInfo test)
      throws IOException {
    SparkConf conf =
        SparkOnKubernetes.conf(MASTER, file(test, SETTINGS), "fdp-run-abcde", "10.4.0.7");
    assertEquals(MASTER, conf.get("spark.master"));
    assertEquals("client", conf.get("spark.submit.deployMode"));
    assertEquals(
        "docker.io/forwardmeasure/fdp-spark-runner@sha256:5",
        conf.get("spark.kubernetes.container.image"));
    assertEquals("fdp-run-driver.fdp.svc", conf.get("spark.driver.host"));
    assertEquals("fdp-run-abcde", conf.get("spark.kubernetes.driver.pod.name"));
    assertEquals("10.4.0.7", conf.get("spark.driver.bindAddress"));
    assertEquals("3", conf.get("spark.executor.instances"));
  }

  @Test
  void aSettingsFileForAnotherMasterIsRefused(TestInfo test) throws IOException {
    Path f = file(test, SETTINGS.replace(MASTER, "k8s://https://elsewhere"));
    IllegalStateException ex =
        assertThrows(
            IllegalStateException.class, () -> SparkOnKubernetes.conf(MASTER, f, "p", "10.0.0.1"));
    assertTrue(ex.getMessage().contains("k8s://https://elsewhere"), ex.getMessage());
  }

  @Test
  void everyRequiredSettingAndThePodsOwnAreRequired(TestInfo test) throws IOException {
    Path missing = file(test, SETTINGS.replace("spark.driver.host=fdp-run-driver.fdp.svc\n", ""));
    IllegalStateException noHost =
        assertThrows(
            IllegalStateException.class,
            () -> SparkOnKubernetes.conf(MASTER, missing, "p", "10.0.0.1"));
    assertTrue(noHost.getMessage().contains("spark.driver.host"), noHost.getMessage());

    Path ok = file(test, SETTINGS);
    assertTrue(
        assertThrows(
                IllegalStateException.class,
                () -> SparkOnKubernetes.conf(MASTER, ok, "", "10.0.0.1"))
            .getMessage()
            .contains(RunnerEnvironment.POD_NAME));
    assertTrue(
        assertThrows(
                IllegalStateException.class, () -> SparkOnKubernetes.conf(MASTER, ok, "p", null))
            .getMessage()
            .contains(RunnerEnvironment.POD_IP));
    assertTrue(
        assertThrows(
                IllegalStateException.class, () -> SparkOnKubernetes.conf(MASTER, null, "p", "1"))
            .getMessage()
            .contains(RunnerEnvironment.SPARK_CONF_PATH));
    assertThrows(
        IllegalArgumentException.class, () -> SparkOnKubernetes.conf("local[2]", ok, "p", "1"));
  }

  @Test
  void aNonSparkKeyIsRefused(TestInfo test) throws IOException {
    Path f = file(test, SETTINGS + "java.home=/x\n");
    IllegalStateException ex =
        assertThrows(
            IllegalStateException.class, () -> SparkOnKubernetes.conf(MASTER, f, "p", "10.0.0.1"));
    assertTrue(ex.getMessage().contains("java.home"), ex.getMessage());
  }

  @Test
  void onlyK8sMastersAreKubernetes() {
    assertTrue(SparkOnKubernetes.isKubernetes(MASTER));
    assertFalse(SparkOnKubernetes.isKubernetes("local[2]"));
    assertFalse(SparkOnKubernetes.isKubernetes(null));
  }
}
