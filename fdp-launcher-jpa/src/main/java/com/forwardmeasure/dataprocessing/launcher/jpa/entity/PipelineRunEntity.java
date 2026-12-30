package com.forwardmeasure.dataprocessing.launcher.jpa.entity;

import com.forwardmeasure.dataprocessing.api.Backend;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.RunState;
import com.forwardmeasure.jpa.core.entity.AuditedEntity;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.SequenceGenerator;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;

/**
 * Durable pipeline run admission and dispatch record obeying ForwardMeasure persistence standards
 * (§18): extends {@link AuditedEntity} with sequence-generated ID, immutable request fingerprint,
 * executable YAML snapshot, pinned resolved schemas JSON, the runner asked for and the runner
 * resolved at admission, dispatch state machine, observed child workload metadata, and the outcome
 * the runner reported once the run ended.
 */
@Entity
@Table(
    name = "pipeline_run",
    uniqueConstraints = {
      @UniqueConstraint(
          name = "uk_pipeline_run_tenant_correlation",
          columnNames = {"tenant_id", "correlation_id"})
    })
public class PipelineRunEntity extends AuditedEntity<Long> {
  private static final long serialVersionUID = 1L;

  public enum DispatchState {
    PENDING,
    DISPATCHED,
    CANCEL_REQUESTED,
    STOPPED
  }

  @Id
  @GeneratedValue(strategy = GenerationType.SEQUENCE, generator = "pipeline_run_ids")
  @SequenceGenerator(
      name = "pipeline_run_ids",
      sequenceName = "pipeline_run_id_seq",
      allocationSize = 1)
  private Long id;

  @Column(name = "tenant_id", nullable = false, updatable = false, length = 128)
  private String tenantId;

  @Column(name = "correlation_id", nullable = false, updatable = false, length = 256)
  private String correlationId;

  @Column(name = "pipeline_name", nullable = false, updatable = false, length = 256)
  private String pipelineName;

  @Enumerated(EnumType.STRING)
  @Column(name = "execution_mode", nullable = false, updatable = false, length = 32)
  private ExecutionMode executionMode;

  @Column(name = "spec_digest", nullable = false, updatable = false, length = 64)
  private String specDigest;

  @Column(name = "request_fingerprint", nullable = false, updatable = false, length = 64)
  private String requestFingerprint;

  @Column(name = "pipeline_yaml", nullable = false, updatable = false, columnDefinition = "text")
  private String pipelineYaml;

  @Column(
      name = "resolved_schemas_json",
      nullable = false,
      updatable = false,
      columnDefinition = "text")
  private String resolvedSchemasJson;

  @Enumerated(EnumType.STRING)
  @Column(name = "delivery", nullable = false, updatable = false, length = 32)
  private DeliverySemantics delivery;

  @Column(name = "parallelism", nullable = false, updatable = false)
  private Integer parallelism;

  @Column(name = "error_output", nullable = false, updatable = false, length = 128)
  private String errorOutput;

  @Column(name = "max_error_ratio", nullable = false, updatable = false)
  private Double maxErrorRatio;

  @Column(name = "include_offending_value", nullable = false, updatable = false)
  private Boolean includeOffendingValue;

  /** The runner the spec asked for (AUTO, FLINK or SPARK). */
  @Enumerated(EnumType.STRING)
  @Column(name = "requested_backend", nullable = false, updatable = false, length = 16)
  private Backend requestedBackend;

  /** The runner resolved at admission: beam-flink-2.2, flink-2.2-cep or beam-spark-4.2. */
  @Column(name = "backend", nullable = false, updatable = false, length = 32)
  private String backend;

  /**
   * The outcome the runner wrote to its termination message, as it wrote it; set only once the run
   * is terminal.
   */
  @Column(name = "outcome_json", columnDefinition = "text")
  private String outcomeJson;

  @Enumerated(EnumType.STRING)
  @Column(name = "state", nullable = false, length = 32)
  private RunState state;

  @Enumerated(EnumType.STRING)
  @Column(name = "dispatch_state", nullable = false, length = 32)
  private DispatchState dispatchState = DispatchState.PENDING;

  @Column(name = "child_kind", length = 64)
  private String childKind;

  @Column(name = "child_name", length = 256)
  private String childName;

  @Column(name = "child_uid", length = 128)
  private String childUid;

  @Column(name = "external_job_id", length = 128)
  private String externalJobId;

  @Column(name = "message", columnDefinition = "text")
  private String message;

  public PipelineRunEntity() {}

  public static PipelineRunEntity create(
      String tenantId,
      String correlationId,
      String pipelineName,
      ExecutionMode executionMode,
      String specDigest,
      String requestFingerprint,
      String pipelineYaml,
      String resolvedSchemasJson,
      DeliverySemantics delivery,
      Integer parallelism,
      String errorOutput,
      Double maxErrorRatio,
      Boolean includeOffendingValue,
      Backend requestedBackend,
      String backend,
      RunState state,
      String message) {
    PipelineRunEntity entity = new PipelineRunEntity();
    entity.tenantId = tenantId;
    entity.correlationId = correlationId;
    entity.pipelineName = pipelineName;
    entity.executionMode = executionMode;
    entity.specDigest = specDigest;
    entity.requestFingerprint = requestFingerprint;
    entity.pipelineYaml = pipelineYaml;
    entity.resolvedSchemasJson = resolvedSchemasJson;
    entity.delivery = delivery;
    entity.parallelism = parallelism;
    entity.errorOutput = errorOutput;
    entity.maxErrorRatio = maxErrorRatio;
    entity.includeOffendingValue = includeOffendingValue;
    entity.requestedBackend = requestedBackend == null ? Backend.AUTO : requestedBackend;
    entity.backend = java.util.Objects.requireNonNull(backend, "backend");
    entity.state = state;
    entity.dispatchState = DispatchState.PENDING;
    entity.message = message;
    return entity;
  }

  public boolean isTerminal() {
    return state == RunState.SUCCEEDED || state == RunState.FAILED || state == RunState.CANCELLED;
  }

  /** Transitions state while strictly preserving terminal outcomes. */
  public boolean transitionTo(RunState next, String message) {
    if (isTerminal()) {
      return false;
    }
    this.state = next;
    this.message = message;
    if (isTerminal()) {
      this.dispatchState = DispatchState.STOPPED;
    }
    return true;
  }

  /**
   * Honest cancellation state machine: never overwrites terminal runs; immediately cancels only
   * runs that were never dispatched, otherwise marks {@code CANCEL_REQUESTED} until the controller
   * confirms the workload has stopped.
   */
  public boolean requestCancel(String reason) {
    if (isTerminal()) {
      return false;
    }
    if (dispatchState == DispatchState.PENDING && state == RunState.ACCEPTED) {
      this.state = RunState.CANCELLED;
      this.dispatchState = DispatchState.STOPPED;
      this.message = reason == null ? "Cancelled before dispatch" : reason;
      return true;
    }
    this.state = RunState.CANCEL_REQUESTED;
    this.dispatchState = DispatchState.CANCEL_REQUESTED;
    this.message = reason == null ? "Cancellation requested; awaiting worker termination" : reason;
    return true;
  }

  public void recordDispatched(String childKind, String childName, String childUid, String jobId) {
    if (isTerminal()) {
      return;
    }
    this.childKind = childKind;
    this.childName = childName;
    this.childUid = childUid;
    this.externalJobId = jobId;
    if (this.dispatchState == DispatchState.PENDING) {
      this.dispatchState = DispatchState.DISPATCHED;
    }
  }

  /**
   * Records the outcome the runner reported. Only a terminal run has one (design F12: no partial
   * counts presented as final), and it is recorded once.
   */
  public void recordOutcome(String outcomeJson) {
    java.util.Objects.requireNonNull(outcomeJson, "outcomeJson");
    if (!isTerminal()) {
      throw new IllegalStateException(
          "Run " + getUuid() + " is " + state + "; an outcome is recorded only once it has ended");
    }
    if (this.outcomeJson == null) {
      this.outcomeJson = outcomeJson;
    }
  }

  public void confirmStopped(String reason) {
    if (isTerminal()) {
      return;
    }
    this.state = RunState.CANCELLED;
    this.dispatchState = DispatchState.STOPPED;
    this.message = reason == null ? "Workload termination confirmed" : reason;
  }

  @Override
  public Long getId() {
    return id;
  }

  @Override
  public void setId(Long id) {
    this.id = id;
  }

  public String getTenantId() {
    return tenantId;
  }

  public String getCorrelationId() {
    return correlationId;
  }

  public String getPipelineName() {
    return pipelineName;
  }

  public ExecutionMode getExecutionMode() {
    return executionMode;
  }

  public String getSpecDigest() {
    return specDigest;
  }

  public String getRequestFingerprint() {
    return requestFingerprint;
  }

  public String getPipelineYaml() {
    return pipelineYaml;
  }

  public String getResolvedSchemasJson() {
    return resolvedSchemasJson;
  }

  public DeliverySemantics getDelivery() {
    return delivery;
  }

  public Integer getParallelism() {
    return parallelism;
  }

  public String getErrorOutput() {
    return errorOutput;
  }

  public Double getMaxErrorRatio() {
    return maxErrorRatio;
  }

  public Boolean getIncludeOffendingValue() {
    return includeOffendingValue;
  }

  public Backend getRequestedBackend() {
    return requestedBackend;
  }

  public String getBackend() {
    return backend;
  }

  public String getOutcomeJson() {
    return outcomeJson;
  }

  public RunState getState() {
    return state;
  }

  public DispatchState getDispatchState() {
    return dispatchState;
  }

  public String getChildKind() {
    return childKind;
  }

  public String getChildName() {
    return childName;
  }

  public String getChildUid() {
    return childUid;
  }

  public String getExternalJobId() {
    return externalJobId;
  }

  public String getMessage() {
    return message;
  }
}
