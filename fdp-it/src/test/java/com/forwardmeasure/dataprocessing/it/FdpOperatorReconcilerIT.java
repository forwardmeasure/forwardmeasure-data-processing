package com.forwardmeasure.dataprocessing.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.dataprocessing.operator.DataPipeline;
import com.forwardmeasure.dataprocessing.operator.DataPipelineReconciler;
import com.forwardmeasure.dataprocessing.operator.DataPipelineSpec;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Verifies kube-native DataPipeline CRD reconciliation: BOUNDED->Job, CONTINUOUS->FlinkDeployment, drift, and Invalid status. */
class FdpOperatorReconcilerIT {

  private static final String VALID_YAML = """
      pipeline:
        transforms:
          - type: Create
            name: Seed
            config:
              elements:
                - {id: "001", country: "GB"}
      """;

  @Test
  void reconcilesBoundedToJobContinuousToFlinkDeploymentAndHandlesDriftAndInvalidSpec() {
    List<String> applied = new ArrayList<>();
    DataPipelineReconciler reconciler =
        new DataPipelineReconciler(
            new FdpPlanner(),
            (ns, kind, name, manifest) -> applied.add(ns + "/" + kind + "/" + name));

    DataPipeline bounded = resource("orders-batch", "ns-a", "tenant-a", "BOUNDED", VALID_YAML, 2);
    reconciler.reconcile(bounded, null);
    assertEquals("Ready", bounded.getStatus().getPhase());
    assertEquals("Job", bounded.getStatus().getTargetKind());
    assertEquals("beam-flink-2.2", bounded.getStatus().getLoweringBackend());
    assertEquals(1, applied.size());

    // Re-reconcile same digest -> no redundant apply
    reconciler.reconcile(bounded, null);
    assertEquals(1, applied.size());
    assertEquals("Up to date", bounded.getStatus().getMessage());

    // Mutate parallelism -> digest drifts -> re-applies
    bounded.getSpec().setParallelism(4);
    reconciler.reconcile(bounded, null);
    assertEquals(2, applied.size());

    // CONTINUOUS -> FlinkDeployment
    DataPipeline continuous = resource("orders-stream", "ns-a", "tenant-a", "CONTINUOUS", VALID_YAML, 2);
    reconciler.reconcile(continuous, null);
    assertEquals("Ready", continuous.getStatus().getPhase());
    assertEquals("FlinkDeployment", continuous.getStatus().getTargetKind());

    // Invalid spec (plaintext secret) -> Invalid status, never applied
    int before = applied.size();
    DataPipeline invalid =
        resource(
            "bad-pipe",
            "ns-a",
            "tenant-a",
            "BOUNDED",
            """
            pipeline:
              transforms:
                - type: ReadFromJdbc
                  name: Src
                  config:
                    jdbc_url: "jdbc:postgresql://localhost/db"
                    username: "u"
                    password: "plaintext-password"
                    query: "select 1"
            """,
            1);
    reconciler.reconcile(invalid, null);
    assertEquals("Invalid", invalid.getStatus().getPhase());
    assertTrue(invalid.getStatus().getMessage().contains("secret://"));
    assertEquals(before, applied.size());
  }

  private static DataPipeline resource(
      String name, String ns, String tenant, String mode, String yaml, int parallelism) {
    DataPipeline dp = new DataPipeline();
    dp.setMetadata(new ObjectMetaBuilder().withName(name).withNamespace(ns).build());
    DataPipelineSpec spec = new DataPipelineSpec();
    spec.setTenantId(tenant);
    spec.setExecutionMode(mode);
    spec.setParallelism(parallelism);
    spec.setImageRef("ghcr.io/forwardmeasure/fdp-runtime-flink:0.1.0");
    spec.setPipelineYaml(yaml);
    dp.setSpec(spec);
    return dp;
  }
}
