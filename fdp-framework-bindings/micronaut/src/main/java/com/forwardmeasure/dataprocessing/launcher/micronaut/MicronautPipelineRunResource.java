package com.forwardmeasure.dataprocessing.launcher.micronaut;

import com.forwardmeasure.authzen.ActiveOrganizationProvider;
import com.forwardmeasure.dataprocessing.launcher.PipelineLaunchService;
import com.forwardmeasure.dataprocessing.launcher.PipelineRunResource;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;

/**
 * Micronaut compile-time discovery edge for the framework-neutral {@link PipelineRunResource}. HTTP
 * metadata is inherited from its JAX-RS annotations via {@code micronaut-jaxrs-server}.
 */
@Singleton
public final class MicronautPipelineRunResource extends PipelineRunResource {

  @Inject
  public MicronautPipelineRunResource(
      PipelineLaunchService service, ActiveOrganizationProvider organizations) {
    super(service, organizations);
  }
}
