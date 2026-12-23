package com.forwardmeasure.dataprocessing.launcher.micronaut;

import com.forwardmeasure.authzen.ActiveOrganizationProvider;
import com.forwardmeasure.dataprocessing.api.LaunchRequest;
import com.forwardmeasure.dataprocessing.launcher.PipelineLaunchService;
import com.forwardmeasure.dataprocessing.launcher.PipelineRunResource;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import jakarta.transaction.Transactional;
import jakarta.ws.rs.core.Response;

/**
 * Micronaut compile-time discovery edge for the framework-neutral {@link PipelineRunResource}. HTTP
 * metadata is inherited from its JAX-RS annotations via {@code micronaut-jaxrs-server}.
 *
 * <p>{@code @Transactional} is declared on the DB-backed overrides here because precompiled {@code
 * PipelineLaunchService} carries no Micronaut compile-time AOP interceptors.
 */
@Singleton
public class MicronautPipelineRunResource extends PipelineRunResource {

  @Inject
  public MicronautPipelineRunResource(
      PipelineLaunchService service, ActiveOrganizationProvider organizations) {
    super(service, organizations);
  }

  @Override
  public Response createPipelineRun(LaunchRequest request) {
    return super.createPipelineRun(request);
  }

  @Override
  @Transactional
  public Response getPipelineRun(String runId) {
    return super.getPipelineRun(runId);
  }

  @Override
  @Transactional
  public Response cancelPipelineRun(String runId) {
    return super.cancelPipelineRun(runId);
  }
}
