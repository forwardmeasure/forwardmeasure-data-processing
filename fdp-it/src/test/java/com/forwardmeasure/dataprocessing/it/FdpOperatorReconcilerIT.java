package com.forwardmeasure.dataprocessing.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.dataprocessing.operator.DataPipeline;
import com.forwardmeasure.dataprocessing.operator.DataPipelineReconciler;
import com.forwardmeasure.dataprocessing.operator.DataPipelineSpec;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * Verifies honest kube-native DataPipeline CRD reconciliation:
 *
 * <ul>
 *   <li>BOUNDED -> Job, CONTINUOUS -> FlinkDeployment carrying plan YAML and expected digest.
 *   <li>Reports observed child status (Pending -> Running -> Succeeded), never fake Ready on apply.
 *   <li>Image-only bump triggers re-apply via deploymentRevision.
 *   <li>Never silently reruns a terminal bounded Job.
 *   <li>Transient infrastructure failures propagate for JOSDK retry instead of setting Invalid.
 *   <li>Rejects namespace/tenant mismatch when {@code enforceNamespaceTenant} is enabled.
 * </ul>
 */
class FdpOperatorReconcilerIT {

  private static final String VALID_YAML =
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
  void reconcilesHonestlyObservesChildStatusHandlesImageBumpAndRetriesTransientErrors() {
    List<String> applied = new ArrayList<>();
    List<String> deleted = new ArrayList<>();
    AtomicReference<String> childPhase = new AtomicReference<>("Pending");
    AtomicBoolean failTransient = new AtomicBoolean(false);
    DataPipelineReconciler.WorkloadApplier applier =
        new DataPipelineReconciler.WorkloadApplier() {
          @Override
          public void apply(
              String ns, String kind, String name, Map<String, Object> manifest) {
            if (failTransient.get()) {
              throw new IllegalStateException("Temporary Kubernetes API 503");
            }
            assertTrue(String.valueOf(manifest.get("pipelineYaml")).contains("Seed"));
            assertTrue(String.valueOf(manifest.get("expectedDigest")).length() == 64);
            applied.add(ns + "/" + kind + "/" + name);
          }

          @Override
          public DataPipelineReconciler.ObservedChild observe(
              String ns, String kind, String name) {
            return new DataPipelineReconciler.ObservedChild(
                childPhase.get(), "uid-" + name, "job-" + name, "Observed " + childPhase.get());
          }

          @Override
          public void delete(String ns, String kind, String name) {
            deleted.add(ns + "/" + kind + "/" + name);
          }
        };

    DataPipelineReconciler reconciler =
        new DataPipelineReconciler(new FdpPlanner(), applier, true);

    DataPipeline bounded = resource("orders-batch", "tenant-a", "tenant-a", "BOUNDED", VALID_YAML, 2);
    reconciler.reconcile(bounded, null);
    assertEquals("Pending", bounded.getStatus().getPhase());
    assertEquals("Job", bounded.getStatus().getTargetKind());
    assertEquals("beam-flink-2.2", bounded.getStatus().getLoweringBackend());
    assertEquals(1, applied.size());

    // Observe Running then Succeeded without redundant apply
    childPhase.set("Running");
    reconciler.reconcile(bounded, null);
    assertEquals("Running", bounded.getStatus().getPhase());
    assertEquals(1, applied.size());

    childPhase.set("Succeeded");
    reconciler.reconcile(bounded, null);
    assertEquals("Succeeded", bounded.getStatus().getPhase());
    // Re-reconcile terminal Job -> never reruns
    reconciler.reconcile(bounded, null);
    assertEquals(1, applied.size());

    // Image-only bump changes deploymentRevision -> triggers re-apply
    childPhase.set("Pending");
    bounded.getSpec().setImageRef("ghcr.io/forwardmeasure/fdp-runtime-flink:0.2.0");
    reconciler.reconcile(bounded, null);
    assertEquals(2, applied.size());

    // CONTINUOUS -> FlinkDeployment
    DataPipeline continuous =
        resource("orders-stream", "tenant-a", "tenant-a", "CONTINUOUS", VALID_YAML, 2);
    reconciler.reconcile(continuous, null);
    assertEquals("Pending", continuous.getStatus().getPhase());
    assertEquals("FlinkDeployment", continuous.getStatus().getTargetKind());

    // Transient API failure propagates for JOSDK retry (does NOT mark Invalid)
    failTransient.set(true);
    DataPipeline transientDp =
        resource("retry-pipe", "tenant-a", "tenant-a", "BOUNDED", VALID_YAML, 1);
    assertThrows(IllegalStateException.class, () -> reconciler.reconcile(transientDp, null));
    failTransient.set(false);

    // Namespace/tenant mismatch -> Invalid, never applied
    int before = applied.size();
    DataPipeline crossTenant =
        resource("bad-ns", "other-ns", "tenant-a", "BOUNDED", VALID_YAML, 1);
    reconciler.reconcile(crossTenant, null);
    assertEquals("Invalid", crossTenant.getStatus().getPhase());
    assertEquals(before, applied.size());

    // Plaintext secret -> Invalid, never applied
    DataPipeline invalid =
        resource(
            "bad-pipe",
            "tenant-a",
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
