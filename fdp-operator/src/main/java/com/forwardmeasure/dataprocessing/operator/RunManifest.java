package com.forwardmeasure.dataprocessing.operator;

import java.util.Map;

/**
 * What the reconciler hands its {@link DataPipelineReconciler.WorkloadApplier} for one run: what
 * the run is, for whom, what it runs and how. A setting the DataPipeline leaves out is null, and
 * the applier then takes the operator's own setting, or refuses the run when there is none.
 *
 * @param targetKind the workload the run becomes: a FlinkDeployment or a Job
 * @param labels the labels every object of the run carries
 * @param ownerName the DataPipeline that owns the run's objects, when it has a uid
 * @param ownerUid that DataPipeline's uid
 * @param image the runner image; blank for the operator's Flink image
 * @param jarUri the runner jar; blank for the operator's
 * @param entryClass the runner's main class
 * @param backend the runner the plan was lowered for, as RunnerBackend names it
 * @param requestedBackend the backend the run asked for
 * @param errorOutput the output refused records go to
 * @param resolvedSchemasJson the schemas the plan resolved, as JSON text
 * @param checkpointDir a continuous run's checkpoints; blank for none
 */
public record RunManifest(
    String targetKind,
    Map<String, String> labels,
    String ownerName,
    String ownerUid,
    String image,
    String jarUri,
    String entryClass,
    int parallelism,
    String backend,
    String requestedBackend,
    String tenantId,
    String pipelineName,
    String errorOutput,
    double maxErrorRatio,
    boolean includeOffendingValue,
    String runId,
    String expectedDigest,
    String pipelineYaml,
    String resolvedSchemasJson,
    String checkpointDir,
    String jobManagerMemory,
    String taskManagerMemory,
    String upgradeMode,
    String executionMode,
    String delivery) {

  public RunManifest {
    labels = labels == null ? Map.of() : Map.copyOf(labels);
  }
}
