package com.forwardmeasure.dataprocessing.operator;

import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;

/** Spec section of the {@code DataPipeline} Kubernetes custom resource. */
public class DataPipelineSpec {
  private String tenantId;
  private String executionMode = ExecutionMode.BOUNDED.name();
  private String delivery = DeliverySemantics.EXACTLY_ONCE.name();
  private int parallelism = 2;
  private String imageRef;
  private String dlqOutput = "dlq";
  private double maxErrorRatio = 0.01;
  private String pipelineYaml;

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

  public String getPipelineYaml() {
    return pipelineYaml;
  }

  public void setPipelineYaml(String pipelineYaml) {
    this.pipelineYaml = pipelineYaml;
  }
}
