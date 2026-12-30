package com.forwardmeasure.dataprocessing.launcher;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.forwardmeasure.authzen.ActiveOrganization;
import com.forwardmeasure.authzen.AuthorizationRequest;
import com.forwardmeasure.authzen.AuthorizationService;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.dataprocessing.api.LaunchRequest;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.api.RunAccepted;
import com.forwardmeasure.dataprocessing.api.RunState;
import com.forwardmeasure.dataprocessing.api.RunStatus;
import com.forwardmeasure.dataprocessing.api.SpecDigest;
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
 * Framework-neutral admission, idempotency, and durable snapshot service over {@link
 * PipelineRunRepository}, guarded on every operation by ForwardMeasure AuthZEN ({@link
 * AuthorizationService}). Zero {@code EntityManager} access here (technical-vision §16.1 / §18).
 *
 * <p>Enforces:
 *
 * <ul>
 *   <li>Single tenant identity: {@code spec.tenant_id} must match the authenticated organization.
 *   <li>Immutable replay: checks {@code request_fingerprint} BEFORE re-resolving mutable schemas.
 *   <li>Durable dispatch snapshot: persists {@code pipeline_yaml}, pinned {@code
 *       resolved_schemas_json}, delivery, parallelism, and error policy inside the admission row.
 *   <li>Honest cancellation: never overwrites terminal runs; transitions dispatched runs to {@code
 *       CANCEL_REQUESTED} until the controller confirms termination.
 * </ul>
 */
@Singleton
public class PipelineLaunchService {

  public static final class CorrelationIdReusedException extends RuntimeException {
    private final String correlationId;

    public CorrelationIdReusedException(String correlationId) {
      super("Correlation ID already admitted with different request fingerprint: " + correlationId);
      this.correlationId = correlationId;
    }

    public String correlationId() {
      return correlationId;
    }
  }

  private static final ObjectMapper MAPPER = JsonTrees.mapper();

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
    enforceTenantMatchesOrg(organization, spec);
    authorization.requireAuthorized(
        new AuthorizationRequest(
            organization,
            DataProcessingAuthorizationResources.pipeline(spec.name()),
            DataProcessingAuthorizationAction.PIPELINE_VALIDATE,
            UUID.randomUUID(),
            Map.of()));
    FdpExecutionPlan plan = planner.plan(spec);
    return new ValidationResult(
        plan.specDigest(),
        plan.executionMode(),
        plan.loweringBackend(),
        plan.backendReason(),
        plan.containsCep());
  }

  @Transactional
  public RunAccepted admit(ActiveOrganization organization, LaunchRequest request) {
    Objects.requireNonNull(organization, "organization");
    Objects.requireNonNull(request, "request");
    if (request.correlationId() == null
        || request.correlationId().isBlank()
        || request.correlationId().length() > 256) {
      throw new IllegalArgumentException("correlation_id must be non-blank and <= 256 characters");
    }
    PipelineSpec spec = Objects.requireNonNull(request.spec(), "spec");
    String tenantId = enforceTenantMatchesOrg(organization, spec);
    authorization.requireAuthorized(
        new AuthorizationRequest(
            organization,
            DataProcessingAuthorizationResources.pipelineRun(request.correlationId()),
            DataProcessingAuthorizationAction.PIPELINE_RUN_LAUNCH,
            UUID.randomUUID(),
            Map.of("pipeline_name", spec.name())));

    // Check immutable request fingerprint BEFORE resolving mutable remote schemas
    String requestFingerprint = SpecDigest.sha256(spec);
    Optional<PipelineRunEntity> existing =
        runs.findByCorrelationId(tenantId, request.correlationId());
    if (existing.isPresent()) {
      return replayOrConflict(existing.get(), request.correlationId(), requestFingerprint);
    }

    FdpExecutionPlan plan = planner.plan(spec);
    String resolvedSchemasJson = serializeResolvedSchemas(plan);
    PipelineRunEntity created =
        PipelineRunEntity.create(
            tenantId,
            request.correlationId(),
            spec.name(),
            plan.executionMode(),
            plan.specDigest(),
            requestFingerprint,
            spec.pipelineYaml(),
            resolvedSchemasJson,
            spec.delivery(),
            spec.parallelism(),
            spec.errors().output(),
            spec.errors().maxErrorRatio(),
            spec.errors().includeOffendingValue(),
            spec.backend(),
            plan.loweringBackend(),
            RunState.ACCEPTED,
            "Admitted for "
                + plan.loweringBackend()
                + " ("
                + plan.backendReason()
                + "); dispatch pending");
    // Let PersistenceException propagate so the container rolls back the aborted PostgreSQL TX;
    // PipelineRunResource retries lookup in a fresh transaction via findExistingReplay(...).
    runs.persistAndFlush(created);
    return toAccepted(created, false);
  }

  /** Looks up the winning admission in a fresh transaction after a concurrent unique-key race. */
  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public Optional<RunAccepted> findExistingReplay(
      ActiveOrganization organization, LaunchRequest request) {
    Objects.requireNonNull(organization, "organization");
    Objects.requireNonNull(request, "request");
    PipelineSpec spec = Objects.requireNonNull(request.spec(), "spec");
    String tenantId = enforceTenantMatchesOrg(organization, spec);
    String requestFingerprint = SpecDigest.sha256(spec);
    return runs.findByCorrelationId(tenantId, request.correlationId())
        .map(prev -> replayOrConflict(prev, request.correlationId(), requestFingerprint));
  }

  @Transactional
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

  @Transactional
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
    if (entity.requestCancel("Cancellation requested")) {
      runs.flush();
    }
    return true;
  }

  private static String enforceTenantMatchesOrg(ActiveOrganization org, PipelineSpec spec) {
    String authTenant = org.tenantId().value().toString();
    if (spec.tenantId() != null
        && !spec.tenantId().isBlank()
        && !authTenant.equals(spec.tenantId())) {
      throw new IllegalArgumentException(
          "spec.tenant_id '"
              + spec.tenantId()
              + "' does not match authenticated organization '"
              + authTenant
              + "'");
    }
    return authTenant;
  }

  private static RunAccepted replayOrConflict(
      PipelineRunEntity prev, String correlationId, String requestFingerprint) {
    String prevFp =
        prev.getRequestFingerprint() != null ? prev.getRequestFingerprint() : prev.getSpecDigest();
    if (!prevFp.equals(requestFingerprint)) {
      throw new CorrelationIdReusedException(correlationId);
    }
    return toAccepted(prev, true);
  }

  private static String serializeResolvedSchemas(FdpExecutionPlan plan) {
    try {
      return MAPPER.writeValueAsString(plan.resolvedSchemas());
    } catch (JsonProcessingException ex) {
      throw new IllegalStateException("Failed to serialize resolved schemas", ex);
    }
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

  /**
   * The API view of a run. The outcome is given only once the run is terminal (design F12): a run
   * still going has no outcome, and counts are never presented before they are final.
   */
  static RunStatus toStatus(PipelineRunEntity e) {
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
        updated,
        e.getBackend(),
        e.isTerminal() && e.getOutcomeJson() != null
            ? RunOutcomes.fromTerminationMessage(e.getOutcomeJson())
            : null);
  }

  private static UUID parseUuid(String raw) {
    try {
      return UUID.fromString(raw);
    } catch (IllegalArgumentException ex) {
      return null;
    }
  }
}
