package com.forwardmeasure.dataprocessing.operator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fabric8.kubernetes.api.model.GenericKubernetesResource;
import io.fabric8.kubernetes.client.KubernetesClient;
import java.lang.reflect.Proxy;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Unit tests for rendered FlinkDeployment podTemplate environment settings (Codex V1 / S1). */
final class Fabric8WorkloadApplierTest {

  @Test
  @SuppressWarnings("unchecked")
  void flinkDeploymentPodTemplateExportsPulsarServiceUrlAndAuthTokenFileForJmAndTm() {
    String pulsarUrl = "pulsar://pulsar-cluster-broker.pulsar.svc.cluster.local:6650";
    KubernetesClient unusedClient =
        (KubernetesClient)
            Proxy.newProxyInstance(
                KubernetesClient.class.getClassLoader(),
                new Class<?>[] {KubernetesClient.class},
                (proxy, method, args) -> {
                  throw new UnsupportedOperationException("No K8s API call expected: " + method);
                });
    Fabric8WorkloadApplier applier =
        new Fabric8WorkloadApplier(
            unusedClient,
            "fdp-runner",
            "local:///opt/fdp/runner.jar",
            "gcr.io/example/fdp-flink:1",
            "v1_20",
            pulsarUrl,
            "pulsar-client");

    GenericKubernetesResource resource =
        applier.buildFlinkDeploymentResource(
            "forwardmeasure-data-processing",
            "fdp-stream-1",
            "fdp-plan-1",
            Map.of("runId", "run-1", "expectedDigest", "sha256:abc", "parallelism", 2));

    Map<String, Object> spec = (Map<String, Object>) resource.getAdditionalProperties().get("spec");
    assertNotNull(spec);
    Map<String, String> flinkConf = (Map<String, String>) spec.get("flinkConfiguration");
    assertEquals(pulsarUrl, flinkConf.get("fdp.pulsar.serviceUrl"));

    // spec.podTemplate applies to both JobManager and TaskManager pods in Flink Kubernetes Operator
    Map<String, Object> podTemplate = (Map<String, Object>) spec.get("podTemplate");
    Map<String, Object> podSpec = (Map<String, Object>) podTemplate.get("spec");
    List<Map<String, Object>> containers = (List<Map<String, Object>>) podSpec.get("containers");
    assertEquals(1, containers.size());
    assertEquals("flink-main-container", containers.get(0).get("name"));

    List<Map<String, Object>> envList = (List<Map<String, Object>>) containers.get(0).get("env");
    Map<String, String> env = new LinkedHashMap<>();
    for (Map<String, Object> entry : envList) {
      env.put(String.valueOf(entry.get("name")), String.valueOf(entry.get("value")));
    }
    assertEquals(pulsarUrl, env.get("FDP_PULSAR_SERVICE_URL"));
    assertEquals("/var/run/secrets/pulsar/token", env.get("FDP_PULSAR_AUTH_TOKEN_FILE"));
    assertTrue(
        ((List<Map<String, Object>>) podSpec.get("volumes"))
            .stream().anyMatch(v -> "pulsar-client".equals(v.get("name"))));
  }

  @Test
  @SuppressWarnings("unchecked")
  void flinkDeploymentPodTemplateExportsPulsarTlsTrustCertsWhenUsingPulsarSsl() {
    String tlsUrl = "pulsar+ssl://pulsar-cluster-broker.pulsar.svc.cluster.local:6651";
    KubernetesClient unusedClient =
        (KubernetesClient)
            Proxy.newProxyInstance(
                KubernetesClient.class.getClassLoader(),
                new Class<?>[] {KubernetesClient.class},
                (proxy, method, args) -> {
                  throw new UnsupportedOperationException("No K8s API call expected: " + method);
                });
    Fabric8WorkloadApplier applier =
        new Fabric8WorkloadApplier(
            unusedClient,
            "fdp-runner",
            "local:///opt/fdp/runner.jar",
            "gcr.io/example/fdp-flink:1",
            "v1_20",
            tlsUrl,
            "pulsar-client");

    GenericKubernetesResource resource =
        applier.buildFlinkDeploymentResource(
            "forwardmeasure-data-processing",
            "fdp-stream-tls",
            "fdp-plan-tls",
            Map.of("runId", "run-tls", "expectedDigest", "sha256:abc", "parallelism", 2));

    Map<String, Object> spec = (Map<String, Object>) resource.getAdditionalProperties().get("spec");
    Map<String, Object> podSpec =
        (Map<String, Object>) ((Map<String, Object>) spec.get("podTemplate")).get("spec");
    List<Map<String, Object>> containers = (List<Map<String, Object>>) podSpec.get("containers");
    List<Map<String, Object>> envList = (List<Map<String, Object>>) containers.get(0).get("env");
    Map<String, String> env = new LinkedHashMap<>();
    for (Map<String, Object> entry : envList) {
      env.put(String.valueOf(entry.get("name")), String.valueOf(entry.get("value")));
    }
    assertEquals(tlsUrl, env.get("FDP_PULSAR_SERVICE_URL"));
    assertEquals("/var/run/secrets/pulsar/token", env.get("FDP_PULSAR_AUTH_TOKEN_FILE"));
    assertEquals("/var/run/secrets/pulsar/ca.crt", env.get("FDP_PULSAR_TLS_TRUST_CERTS_FILE_PATH"));
  }
}
