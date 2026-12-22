package com.forwardmeasure.dataprocessing.launcher.quarkus;

import com.forwardmeasure.authzen.ActiveOrganizationProvider;
import com.forwardmeasure.authzen.AuthorizationService;
import com.forwardmeasure.dataprocessing.launcher.PipelineLaunchService;
import com.forwardmeasure.dataprocessing.launcher.PipelineRunResource;
import com.forwardmeasure.dataprocessing.launcher.jpa.repository.PipelineRunRepository;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;

/**
 * Thin Quarkus CDI wiring over the unmodified, framework-neutral {@link PipelineLaunchService},
 * {@link PipelineRunResource}, and {@link PipelineRunRepository} (technical-vision §20).
 *
 * <p>Deployment leaves supply the verified-JWT {@link ActiveOrganizationProvider} and real AuthZEN
 * {@link AuthorizationService} beans alongside {@code forwardmeasure-platform-quarkus-security} for
 * RFC 9457 error responses.
 */
@ApplicationScoped
public class QuarkusFdpBindings {

  @Produces
  @ApplicationScoped
  FdpPlanner fdpPlanner() {
    return new FdpPlanner();
  }

  @Produces
  @ApplicationScoped
  PipelineLaunchService pipelineLaunchService(
      FdpPlanner planner, PipelineRunRepository runs, AuthorizationService authorization) {
    return new PipelineLaunchService(planner, runs, authorization);
  }

  @Produces
  @ApplicationScoped
  PipelineRunResource pipelineRunResource(
      PipelineLaunchService service, ActiveOrganizationProvider organizations) {
    return new PipelineRunResource(service, organizations);
  }
}
