package com.forwardmeasure.dataprocessing.launcher.micronaut;

import com.forwardmeasure.authzen.ActiveOrganization;
import com.forwardmeasure.authzen.AuthorizationService;
import com.forwardmeasure.dataprocessing.api.LaunchRequest;
import com.forwardmeasure.dataprocessing.api.RunAccepted;
import com.forwardmeasure.dataprocessing.api.RunStatus;
import com.forwardmeasure.dataprocessing.launcher.PipelineLaunchService;
import com.forwardmeasure.dataprocessing.launcher.jpa.repository.PipelineRunRepository;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import io.micronaut.context.annotation.Replaces;
import io.micronaut.transaction.annotation.Transactional;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import java.util.Optional;

/**
 * Micronaut compile-time AOP subclass of {@link PipelineLaunchService} so each DB call gets its own
 * fresh transaction (including {@code REQUIRES_NEW} replay lookup after a PostgreSQL unique-key
 * race).
 */
@Singleton
@Replaces(PipelineLaunchService.class)
public class MicronautPipelineLaunchService extends PipelineLaunchService {

  @Inject
  public MicronautPipelineLaunchService(
      FdpPlanner planner, PipelineRunRepository runs, AuthorizationService authorization) {
    super(planner, runs, authorization);
  }

  @Override
  @Transactional(
      propagation = io.micronaut.transaction.TransactionDefinition.Propagation.REQUIRES_NEW)
  public RunAccepted admit(ActiveOrganization organization, LaunchRequest request) {
    return super.admit(organization, request);
  }

  @Override
  @Transactional(
      propagation = io.micronaut.transaction.TransactionDefinition.Propagation.REQUIRES_NEW)
  public Optional<RunAccepted> findExistingReplay(
      ActiveOrganization organization, LaunchRequest request) {
    return super.findExistingReplay(organization, request);
  }

  @Override
  @Transactional
  public Optional<RunStatus> status(ActiveOrganization organization, String runUuid) {
    return super.status(organization, runUuid);
  }

  @Override
  @Transactional
  public boolean cancel(ActiveOrganization organization, String runUuid) {
    return super.cancel(organization, runUuid);
  }
}
