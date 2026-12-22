package com.forwardmeasure.dataprocessing.operator;

/** Observed status of a {@code DataPipeline} custom resource. */
public class DataPipelineStatus {
  private String phase;
  private String observedDigest;
  private String targetKind;
  private String targetName;
  private String loweringBackend;
  private String message;

  public String getPhase() {
    return phase;
  }

  public void setPhase(String phase) {
    this.phase = phase;
  }

  public String getObservedDigest() {
    return observedDigest;
  }

  public void setObservedDigest(String observedDigest) {
    this.observedDigest = observedDigest;
  }

  public String getTargetKind() {
    return targetKind;
  }

  public void setTargetKind(String targetKind) {
    this.targetKind = targetKind;
  }

  public String getTargetName() {
    return targetName;
  }

  public void setTargetName(String targetName) {
    this.targetName = targetName;
  }

  public String getLoweringBackend() {
    return loweringBackend;
  }

  public void setLoweringBackend(String loweringBackend) {
    this.loweringBackend = loweringBackend;
  }

  public String getMessage() {
    return message;
  }

  public void setMessage(String message) {
    this.message = message;
  }
}
