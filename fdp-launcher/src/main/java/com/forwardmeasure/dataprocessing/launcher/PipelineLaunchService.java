package com.forwardmeasure.dataprocessing.launcher;

import com.forwardmeasure.authzen.ActiveOrganization;
import com.forwardmeasure.authzen.AuthorizationRequest;
import com.forwardmeasure.authzen.AuthorizationService;
import com.forwardmeasure.dataprocessing.api.LaunchRequest;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.api.RunAccepted;
import com.forwardmeasure.dataprocessing.api.RunState;
import com.forwardmeasure.dataprocessing.api.RunStatus;
import com.forwardmeasure.dataprocessing.api.ValidationResult;
import com.forwardmeasure.dataprocessing.launcher.auth.DataProcessingAuthorizationAction;
import com.forwardmeasure.dataprocessing.launcher.auth.DataProcessingAuthorizationResources;
import com.forwardmeasure.dataprocessing.launcher.jpa.entity.PipelineRunEntity;
import com.forwardmeasure.dataprocessing.launcher.jpa.repository.PipelineRunRepository;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import jakarta.transaction.Transactional;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Framework-neutral admission and idempotency service over {@link PipelineRunRepository}, guarded
 * on every operation by ForwardMeasure AuthZEN ({@link AuthorizationService}). Zero {@code
 * EntityManager} access here (technical-vision §16.1 / §18).
 */
@Singleton
@Transactional
public class PipelineLaunchService {

  public static final class CorrelationIdReusedException extends RuntimeException {
    private final String correlationId;

    public CorrelationIdReusedException(String correlationId) {
      super("Correlation ID already admitted with different spec digest: " + correlationId);
      this.correlationId = correlationId;
    }

    public String correlationId() {
      return correlationId;
    }
  }

  private final FdpPlanner planner;
  private final PipelineRunRepository runs;
  private final AuthorizationService authorization;

  @Inject
  public PipelineLaunchService(
      FdpPlanner planner, PipelineRunRepository runs, AuthorizationService authorization) {
    this.planner = Objects.requireNonNull(planner, "planner");
    this.runs = Objects.requireNonNull(runs, "runs");
    this.authorization = Objects.requireNonNull(authorization, "authorization");
  }

  public ValidationResult validate(ActiveOrganization organization, PipelineSpec spec) {
    Objects.requireNonNull(organization, "organization");
    Objects.requireNonNull(spec, "spec");
    authorization.requireAuthorized(
        new AuthorizationRequest(
            organization,
            DataProcessingAuthorizationResources.pipeline(spec.name()),
            DataProcessingAuthorizationAction.PIPELINE_VALIDATE,
            UUID.randomUUID(),
            Map.of()));
    FdpExecutionPlan plan = planner.plan(spec);
    return new ValidationResult(
        plan.specDigest(), plan.executionMode(), plan.loweringBackend(), plan.containsCep());
  }

  public RunAccepted admit(ActiveOrganization organization, LaunchRequest request) {
    Objects.requireNonNull(organization, "organization");
    Objects.requireNonNull(request, "request");
    authorization.requireAuthorized(
        new AuthorizationRequest(
            organization,
            DataProcessingAuthorizationResources.pipelineRun(request.correlationId()),
            DataProcessingAuthorizationAction.PIPELINE_RUN_LAUNCH,
            UUID.randomUUID(),
            Map.of("pipeline_name", request.spec().name())));

    String tenantId = organization.tenantId().value().toString();
    FdpExecutionPlan plan = planner.plan(request.spec());

    Optional<PipelineRunEntity> existing =
        runs.findByCorrelationId(tenantId, request.correlationId());
    if (existing.isPresent()) {
      PipelineRunEntity prev = existing.get();
      if (!prev.getSpecDigest().equals(plan.specDigest())) {
        throw new CorrelationIdReusedException(request.correlationId());
      }
      return toAccepted(prev, true);
    }

    PipelineRunEntity created =
        PipelineRunEntity.create(
            tenantId,
            request.correlationId(),
            request.spec().name(),
            plan.executionMode(),
            plan.specDigest(),
            RunState.ACCEPTED,
            "Admitted for " + plan.loweringBackend());
    runs.persistAndFlush(created);
    return toAccepted(created, false);
  }

  public Optional<RunStatus> status(ActiveOrganization organization, String runUuid) {
    Objects.requireNonNull(organization, "organization");
    authorization.requireAuthorized(
        new AuthorizationRequest(
            organization,
            DataProcessingAuthorizationResources.pipelineRun(runUuid),
            DataProcessingAuthorizationAction.PIPELINE_RUN_READ,
            UUID.randomUUID(),
            Map.of()));
    UUID uuid = parseUuid(runUuid);
    if (uuid == null) {
      return Optional.empty();
    }
    return runs.findByTenantAndUuid(organization.tenantId().value().toString(), uuid)
        .map(PipelineLaunchService::toStatus);
  }

  public boolean cancel(ActiveOrganization organization, String runUuid) {
    Objects.requireNonNull(organization, "organization");
    authorization.requireAuthorized(
        new AuthorizationRequest(
            organization,
            DataProcessingAuthorizationResources.pipelineRun(runUuid),
            DataProcessingAuthorizationAction.PIPELINE_RUN_CANCEL,
            UUID.randomUUID(),
            Map.of()));
    UUID uuid = parseUuid(runUuid);
    if (uuid == null) {
      return false;
    }
    Optional<PipelineRunEntity> found =
        runs.lockByTenantAndUuid(organization.tenantId().value().toString(), uuid);
    if (found.isEmpty()) {
      return false;
    }
    PipelineRunEntity entity = found.get();
    entity.transitionTo(RunState.CANCELLED, "Cancellation requested");
    runs.flush();
    return true;
  }

  private static RunAccepted toAccepted(PipelineRunEntity e, boolean replayed) {
    OffsetDateTime at =
        e.getCreatedAt() == null ? OffsetDateTime.now(ZoneOffset.UTC) : e.getCreatedAt();
    return new RunAccepted(
        e.getUuid().toString(),
        e.getCorrelationId(),
        e.getTenantId(),
        e.getSpecDigest(),
        e.getState(),
        at,
        replayed);
  }

  private static RunStatus toStatus(PipelineRunEntity e) {
    OffsetDateTime created =
        e.getCreatedAt() == null ? OffsetDateTime.now(ZoneOffset.UTC) : e.getCreatedAt();
    OffsetDateTime updated = e.getUpdatedAt() == null ? created : e.getUpdatedAt();
    return new RunStatus(
        e.getUuid().toString(),
        e.getCorrelationId(),
        e.getTenantId(),
        e.getPipelineName(),
        e.getExecutionMode(),
        e.getSpecDigest(),
        e.getState(),
        e.getMessage(),
        created,
        updated);
  }

  private static UUID parseUuid(String raw) {
    try {
      return UUID.fromString(raw);
    } catch (IllegalArgumentException ex) {
      return null;
    }
  }
}
