package com.forwardmeasure.dataprocessing.operator;

/** Observed status of a {@code DataPipeline} custom resource. */
public class DataPipelineStatus {
  private String phase;
  private String observedDigest;
  private String deploymentRevision;
  private Long observedGeneration;
  private String targetKind;
  private String targetName;
  private String childUid;
  private String externalJobId;
  private String loweringBackend;
  private String lastTransitionAt;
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

  public String getDeploymentRevision() {
    return deploymentRevision;
  }

  public void setDeploymentRevision(String deploymentRevision) {
    this.deploymentRevision = deploymentRevision;
  }

  public Long getObservedGeneration() {
    return observedGeneration;
  }

  public void setObservedGeneration(Long observedGeneration) {
    this.observedGeneration = observedGeneration;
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

  public String getChildUid() {
    return childUid;
  }

  public void setChildUid(String childUid) {
    this.childUid = childUid;
  }

  public String getExternalJobId() {
    return externalJobId;
  }

  public void setExternalJobId(String externalJobId) {
    this.externalJobId = externalJobId;
  }

  public String getLoweringBackend() {
    return loweringBackend;
  }

  public void setLoweringBackend(String loweringBackend) {
    this.loweringBackend = loweringBackend;
  }

  public String getLastTransitionAt() {
    return lastTransitionAt;
  }

  public void setLastTransitionAt(String lastTransitionAt) {
    this.lastTransitionAt = lastTransitionAt;
  }

  public String getMessage() {
    return message;
  }

  public void setMessage(String message) {
    this.message = message;
  }
}
