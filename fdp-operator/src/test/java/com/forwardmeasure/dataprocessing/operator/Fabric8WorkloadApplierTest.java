package com.forwardmeasure.dataprocessing.operator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.dataprocessing.api.RunnerEnvironment;
import io.fabric8.kubernetes.api.model.Container;
import io.fabric8.kubernetes.api.model.EnvVar;
import io.fabric8.kubernetes.api.model.GenericKubernetesResource;
import io.fabric8.kubernetes.api.model.PodTemplateSpec;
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
            "pulsar-client",
            null,
            RunLocations.none(),
            RunSecrets.none(),
            SparkBatchJobManifestTest.FLINK_DEPLOYMENTS);
    GenericKubernetesResource resource =
        applier.buildFlinkDeploymentResource(
            "forwardmeasure-data-processing",
            "fdp-stream-1",
            "fdp-plan-1",
            new RunManifest(
                "FlinkDeployment",
                Map.of(),
                null,
                null,
                null,
                null,
                null,
                2,
                "beam-flink-2.2",
                "AUTO",
                "tenant-a",
                "stream",
                "dlq",
                0.0,
                false,
                "run-1",
                "sha256:abc",
                null,
                null,
                null,
                null,
                null,
                null,
                "CONTINUOUS",
                "AT_LEAST_ONCE"));

    Map<String, Object> spec = (Map<String, Object>) resource.getAdditionalProperties().get("spec");
    assertNotNull(spec);
    Map<String, String> flinkConf = (Map<String, String>) spec.get("flinkConfiguration");
    assertEquals(pulsarUrl, flinkConf.get("fdp.pulsar.serviceUrl"));

    // spec.podTemplate applies to both JobManager and TaskManager pods in Flink Kubernetes Operator
    PodTemplateSpec podTemplate = SparkBatchJobManifestTest.podTemplate(spec);
    List<Container> containers = podTemplate.getSpec().getContainers();
    assertEquals(1, containers.size());
    assertEquals(Fabric8WorkloadApplier.FLINK_MAIN_CONTAINER, containers.get(0).getName());

    Map<String, String> env = new LinkedHashMap<>();
    for (EnvVar entry : containers.get(0).getEnv()) env.put(entry.getName(), entry.getValue());
    assertEquals(pulsarUrl, env.get(RunnerEnvironment.PULSAR_SERVICE_URL));
    assertEquals(
        "/var/run/secrets/pulsar/token", env.get(RunnerEnvironment.PULSAR_AUTH_TOKEN_FILE));
    assertTrue(
        podTemplate.getSpec().getVolumes().stream()
            .anyMatch(v -> "pulsar-client".equals(v.getName())));
  }
}
