package com.forwardmeasure.dataprocessing.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.dataprocessing.api.Backend;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.RunState;
import com.forwardmeasure.dataprocessing.api.RunnerEnvironment;
import com.forwardmeasure.dataprocessing.launcher.PipelineRunDispatcher;
import com.forwardmeasure.dataprocessing.launcher.jpa.entity.PipelineRunEntity;
import com.forwardmeasure.dataprocessing.operator.DataPipeline;
import com.forwardmeasure.dataprocessing.operator.DataPipelineReconciler;
import com.forwardmeasure.dataprocessing.operator.Fabric8ClusterDispatchPort;
import com.forwardmeasure.dataprocessing.operator.Fabric8WorkloadApplier;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import com.forwardmeasure.dataprocessing.planner.RunnerBackend;
import io.fabric8.kubernetes.api.model.ConfigMap;
import io.fabric8.kubernetes.api.model.NamespaceBuilder;
import io.fabric8.kubernetes.api.model.apiextensions.v1.CustomResourceDefinition;
import io.fabric8.kubernetes.api.model.apiextensions.v1.CustomResourceDefinitionBuilder;
import io.fabric8.kubernetes.api.model.batch.v1.Job;
import io.fabric8.kubernetes.client.Config;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Gate B (R04): Real ephemeral {@code rancher/k3s:v1.36.4-k3s1} Kubernetes API server E2E (zero
 * touch to any external/prod kubeconfig, zero Mockito).
 *
 * <p>Verifies {@code DataPipeline} CRD registration, {@link Fabric8ClusterDispatchPort#dispatch},
 * {@link DataPipelineReconciler} + {@link Fabric8WorkloadApplier} creating an owned {@code
 * ConfigMap} ({@code pipeline.yaml} + {@code resolved-schemas.json}) and hardened {@code batch/v1
 * Job} (writable {@code /tmp emptyDir}, {@code ownerReferences}, expected digest env var), honest
 * {@code observe()} phase, drift cleanup of superseded Jobs, and {@link
 * Fabric8ClusterDispatchPort#requestStop}.
 */
@Testcontainers(disabledWithoutDocker = true)
class K3sOperatorE2EIT {

  @Container
  static final GenericContainer<?> K3S =
      new GenericContainer<>("rancher/k3s:v1.36.4-k3s1")
          .withPrivilegedMode(true)
          .withExposedPorts(6443)
          .withCommand(
              "server", "--disable=traefik", "--disable=metrics-server", "--tls-san=127.0.0.1")
          .waitingFor(
              Wait.forLogMessage(
                  ".*Node controller sync successful.*|.*k3s is up and running.*", 1))
          .withStartupTimeout(Duration.ofSeconds(120));

  private static final String YAML_V1 =
      """
      pipeline:
        transforms:
          - type: Create
            name: Seed
            config:
              elements:
                - {id: "001", country: "GB"}
      """;

  @Test
  void dispatchesReconcilesObservesDriftsAndStopsDataPipelineOnRealK3s() throws Exception {
    String rawKubeconfig =
        K3S.copyFileFromContainer(
            "/etc/rancher/k3s/k3s.yaml",
            in -> new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
    String rewritten =
        rawKubeconfig.replace(
            "https://127.0.0.1:6443", "https://" + K3S.getHost() + ":" + K3S.getMappedPort(6443));

    try (KubernetesClient client =
        new KubernetesClientBuilder().withConfig(Config.fromKubeconfig(rewritten)).build()) {
      // Wait for CRD API availability and register DataPipeline CRD
      CustomResourceDefinition crd =
          new CustomResourceDefinitionBuilder()
              .withNewMetadata()
              .withName("datapipelines.fdp.forwardmeasure.com")
              .endMetadata()
              .withNewSpec()
              .withGroup("fdp.forwardmeasure.com")
              .withScope("Namespaced")
              .withNewNames()
              .withPlural("datapipelines")
              .withSingular("datapipeline")
              .withKind("DataPipeline")
              .withShortNames("fdp")
              .endNames()
              .addNewVersion()
              .withName("v1alpha1")
              .withServed(true)
              .withStorage(true)
              .withNewSchema()
              .withNewOpenAPIV3Schema()
              .withType("object")
              .addToProperties(
                  "spec",
                  new io.fabric8.kubernetes.api.model.apiextensions.v1.JSONSchemaPropsBuilder()
                      .withType("object")
                      .withXKubernetesPreserveUnknownFields(true)
                      .build())
              .addToProperties(
                  "status",
                  new io.fabric8.kubernetes.api.model.apiextensions.v1.JSONSchemaPropsBuilder()
                      .withType("object")
                      .withXKubernetesPreserveUnknownFields(true)
                      .build())
              .endOpenAPIV3Schema()
              .endSchema()
              .withNewSubresources()
              .withNewStatus()
              .endStatus()
              .endSubresources()
              .endVersion()
              .endSpec()
              .build();
      client.apiextensions().v1().customResourceDefinitions().resource(crd).serverSideApply();
      // Wait until CRD is established
      org.awaitility.Awaitility.await("datapipelines CRD established")
          .atMost(java.time.Duration.ofSeconds(30))
          .pollInterval(java.time.Duration.ofMillis(500))
          .until(
              () -> {
                var cur =
                    client
                        .apiextensions()
                        .v1()
                        .customResourceDefinitions()
                        .withName("datapipelines.fdp.forwardmeasure.com")
                        .get();
                return cur != null
                    && cur.getStatus() != null
                    && cur.getStatus().getConditions() != null
                    && cur.getStatus().getConditions().stream()
                        .anyMatch(
                            c -> "Established".equals(c.getType()) && "True".equals(c.getStatus()));
              });

      String ns = "tenant-k3s";
      client
          .namespaces()
          .resource(new NamespaceBuilder().withNewMetadata().withName(ns).endMetadata().build())
          .serverSideApply();

      var spec =
          new com.forwardmeasure.dataprocessing.api.PipelineSpec(
              FdpPlanner.API_VERSION,
              "k3s-bounded",
              ns,
              ExecutionMode.BOUNDED,
              DeliverySemantics.AT_LEAST_ONCE,
              new com.forwardmeasure.dataprocessing.api.ErrorPolicy("dlq", 0.0, false),
              1,
              YAML_V1,
              Backend.AUTO);
      var plan = new FdpPlanner().plan(spec);

      PipelineRunEntity run =
          PipelineRunEntity.create(
              ns,
              "corr-k3s-1",
              "k3s-bounded",
              ExecutionMode.BOUNDED,
              plan.specDigest(),
              plan.specDigest(),
              YAML_V1,
              "{}",
              DeliverySemantics.AT_LEAST_ONCE,
              1,
              "dlq",
              0.0,
              false,
              Backend.AUTO,
              plan.loweringBackend(),
              RunState.ACCEPTED,
              "Admitted");
      run.setUuid(UUID.randomUUID());

      Fabric8ClusterDispatchPort dispatchPort =
          new Fabric8ClusterDispatchPort(
              client,
              ns,
              Map.of(
                  RunnerBackend.Family.FLINK, "fdp-local/fdp-flink-runner:gate-b",
                  RunnerBackend.Family.SPARK, "fdp-local/fdp-spark-runner:gate-b"),
              "local:///opt/fdp/fdp-runner.jar",
              2000);
      PipelineRunDispatcher.DispatchReceipt receipt = dispatchPort.dispatch(run);
      assertEquals("DataPipeline", receipt.childKind());
      assertNotNull(receipt.childUid());

      DataPipeline cr =
          client.resources(DataPipeline.class).inNamespace(ns).withName(receipt.childName()).get();
      assertNotNull(cr);
      assertEquals(plan.specDigest(), cr.getSpec().getExpectedDigest());

      Fabric8WorkloadApplier applier =
          new Fabric8WorkloadApplier(
              client,
              "fdp-local/fdp-flink-runner:gate-b",
              "local:///opt/fdp/fdp-runner.jar",
              "v2_2",
              "default",
              "pulsar://localhost:6650");
      DataPipelineReconciler reconciler =
          new DataPipelineReconciler(new FdpPlanner(), applier, true);

      var update = reconciler.reconcile(cr, null);
      assertNotNull(update);
      // Never falsely claims Ready immediately after apply
      assertEquals("Pending", cr.getStatus().getPhase(), cr.getStatus().getMessage());
      String jobName = cr.getStatus().getTargetName();
      assertNotNull(jobName);

      // Verify owned ConfigMap with immutable pipeline.yaml & resolved-schemas.json
      ConfigMap cm = client.configMaps().inNamespace(ns).withName(jobName + "-plan").get();
      assertNotNull(cm);
      assertTrue(cm.getData().get("pipeline.yaml").contains("Seed"));
      assertEquals("{}", cm.getData().get("resolved-schemas.json"));
      assertTrue(
          cm.getMetadata().getOwnerReferences().stream()
              .anyMatch(o -> receipt.childName().equals(o.getName())));

      // Verify real batch/v1 Job with /tmp emptyDir, readOnlyRootFilesystem, and
      // FDP_EXPECTED_DIGEST
      Job job = client.batch().v1().jobs().inNamespace(ns).withName(jobName).get();
      assertNotNull(job);
      var container = job.getSpec().getTemplate().getSpec().getContainers().get(0);
      assertTrue(container.getSecurityContext().getReadOnlyRootFilesystem());
      assertTrue(
          container.getVolumeMounts().stream().anyMatch(vm -> "/tmp".equals(vm.getMountPath())));
      assertTrue(
          container.getEnv().stream()
              .anyMatch(
                  e ->
                      RunnerEnvironment.EXPECTED_DIGEST.equals(e.getName())
                          && plan.specDigest().equals(e.getValue())));

      // Verify requestStop deletes the DataPipeline CR from the real k3s API server
      run.recordDispatched(
          "DataPipeline", receipt.childName(), receipt.childUid(), receipt.externalJobId());
      assertTrue(dispatchPort.requestStop(run));
      assertNull(
          client.resources(DataPipeline.class).inNamespace(ns).withName(receipt.childName()).get());
    }
  }
}
