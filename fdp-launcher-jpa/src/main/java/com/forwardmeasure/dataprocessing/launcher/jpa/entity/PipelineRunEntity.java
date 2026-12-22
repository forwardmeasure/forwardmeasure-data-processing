package com.forwardmeasure.dataprocessing.launcher.jpa.entity;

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
 * Durable pipeline run admission record obeying ForwardMeasure persistence standards (§18): extends
 * {@link AuditedEntity} with sequence-generated ID and immutable admission digest.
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

  @Enumerated(EnumType.STRING)
  @Column(name = "state", nullable = false, length = 32)
  private RunState state;

  @Column(name = "message", columnDefinition = "text")
  private String message;

  public PipelineRunEntity() {}

  public static PipelineRunEntity create(
      String tenantId,
      String correlationId,
      String pipelineName,
      ExecutionMode executionMode,
      String specDigest,
      RunState state,
      String message) {
    PipelineRunEntity entity = new PipelineRunEntity();
    entity.tenantId = tenantId;
    entity.correlationId = correlationId;
    entity.pipelineName = pipelineName;
    entity.executionMode = executionMode;
    entity.specDigest = specDigest;
    entity.state = state;
    entity.message = message;
    return entity;
  }

  public void transitionTo(RunState next, String message) {
    this.state = next;
    this.message = message;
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

  public RunState getState() {
    return state;
  }

  public String getMessage() {
    return message;
  }
}
