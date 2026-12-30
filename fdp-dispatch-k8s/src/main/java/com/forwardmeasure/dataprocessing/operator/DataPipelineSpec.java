package com.forwardmeasure.dataprocessing.operator;

import com.forwardmeasure.dataprocessing.api.Backend;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;

/** Spec section of the {@code DataPipeline} Kubernetes custom resource. */
public class DataPipelineSpec {
  private String runId;
  private String pipelineName;
  private String tenantId;
  private String executionMode = ExecutionMode.BOUNDED.name();
  private String delivery = DeliverySemantics.AT_LEAST_ONCE.name();
  private int parallelism = 1;
  private String imageRef;
  private String jarUri;
  private String entryClass = "com.forwardmeasure.dataprocessing.runtime.flink.FdpRunnerMain";
  private String expectedDigest;
  private String resolvedSchemasJson;
  private String checkpointDir;
  private String jobManagerMemory = "1024m";
  private String taskManagerMemory = "2048m";
  private String upgradeMode = "last-state";
  private String dlqOutput = "dlq";
  private double maxErrorRatio = 0.01;
  private boolean includeOffendingValue = false;
  private String pipelineYaml;

  /** The runner the run's spec asked for: AUTO, FLINK or SPARK. */
  private String requestedBackend = Backend.AUTO.name();

  /**
   * The runner the launcher resolved at admission (beam-flink-2.2, flink-2.2-cep, beam-spark-4.2):
   * the operator and the runner run the pipeline there, whatever their own planning would choose.
   */
  private String loweringBackend;

  public String getRunId() {
    return runId;
  }

  public void setRunId(String runId) {
    this.runId = runId;
  }

  public String getPipelineName() {
    return pipelineName;
  }

  public void setPipelineName(String pipelineName) {
    this.pipelineName = pipelineName;
  }

  public String getTenantId() {
    return tenantId;
  }

  public void setTenantId(String tenantId) {
    this.tenantId = tenantId;
  }

  public String getExecutionMode() {
    return executionMode;
  }

  public void setExecutionMode(String executionMode) {
    this.executionMode = executionMode;
  }

  public String getDelivery() {
    return delivery;
  }

  public void setDelivery(String delivery) {
    this.delivery = delivery;
  }

  public int getParallelism() {
    return parallelism;
  }

  public void setParallelism(int parallelism) {
    this.parallelism = parallelism;
  }

  public String getImageRef() {
    return imageRef;
  }

  public void setImageRef(String imageRef) {
    this.imageRef = imageRef;
  }

  public String getJarUri() {
    return jarUri;
  }

  public void setJarUri(String jarUri) {
    this.jarUri = jarUri;
  }

  public String getEntryClass() {
    return entryClass;
  }

  public void setEntryClass(String entryClass) {
    this.entryClass = entryClass;
  }

  public String getExpectedDigest() {
    return expectedDigest;
  }

  public void setExpectedDigest(String expectedDigest) {
    this.expectedDigest = expectedDigest;
  }

  public String getResolvedSchemasJson() {
    return resolvedSchemasJson;
  }

  public void setResolvedSchemasJson(String resolvedSchemasJson) {
    this.resolvedSchemasJson = resolvedSchemasJson;
  }

  public String getCheckpointDir() {
    return checkpointDir;
  }

  public void setCheckpointDir(String checkpointDir) {
    this.checkpointDir = checkpointDir;
  }

  public String getJobManagerMemory() {
    return jobManagerMemory;
  }

  public void setJobManagerMemory(String jobManagerMemory) {
    this.jobManagerMemory = jobManagerMemory;
  }

  public String getTaskManagerMemory() {
    return taskManagerMemory;
  }

  public void setTaskManagerMemory(String taskManagerMemory) {
    this.taskManagerMemory = taskManagerMemory;
  }

  public String getUpgradeMode() {
    return upgradeMode;
  }

  public void setUpgradeMode(String upgradeMode) {
    this.upgradeMode = upgradeMode;
  }

  public String getDlqOutput() {
    return dlqOutput;
  }

  public void setDlqOutput(String dlqOutput) {
    this.dlqOutput = dlqOutput;
  }

  public double getMaxErrorRatio() {
    return maxErrorRatio;
  }

  public void setMaxErrorRatio(double maxErrorRatio) {
    this.maxErrorRatio = maxErrorRatio;
  }

  public boolean isIncludeOffendingValue() {
    return includeOffendingValue;
  }

  public void setIncludeOffendingValue(boolean includeOffendingValue) {
    this.includeOffendingValue = includeOffendingValue;
  }

  public String getPipelineYaml() {
    return pipelineYaml;
  }

  public void setPipelineYaml(String pipelineYaml) {
    this.pipelineYaml = pipelineYaml;
  }

  public String getRequestedBackend() {
    return requestedBackend;
  }

  public void setRequestedBackend(String requestedBackend) {
    this.requestedBackend = requestedBackend;
  }

  public String getLoweringBackend() {
    return loweringBackend;
  }

  public void setLoweringBackend(String loweringBackend) {
    this.loweringBackend = loweringBackend;
  }
}
