package com.forwardmeasure.dataprocessing.launcher.spring;

import com.forwardmeasure.authzen.ActiveOrganizationProvider;
import com.forwardmeasure.authzen.AuthorizationService;
import com.forwardmeasure.dataprocessing.launcher.PipelineLaunchService;
import com.forwardmeasure.dataprocessing.launcher.PipelineRunResource;
import com.forwardmeasure.dataprocessing.launcher.jpa.repository.PipelineRunRepository;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import jakarta.inject.Singleton;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.FilterType;

/**
 * Thin Spring wiring over the unmodified, framework-neutral {@link PipelineLaunchService}, {@link
 * PipelineRunResource}, and {@link PipelineRunRepository} (technical-vision §20).
 *
 * <p>Scans {@code com.forwardmeasure.dataprocessing.launcher.jpa.repository} for JSR-330 {@link
 * Singleton} repositories matching the FDS Spring binding pattern. Deployment leaves register
 * {@link PipelineRunResource} with Jersey and supply {@link ActiveOrganizationProvider} and {@link
 * AuthorizationService}.
 */
@Configuration(proxyBeanMethods = false)
@ComponentScan(
    basePackages = "com.forwardmeasure.dataprocessing.launcher.jpa.repository",
    useDefaultFilters = false,
    includeFilters = @ComponentScan.Filter(type = FilterType.ANNOTATION, classes = Singleton.class))
public class SpringFdpBindingsConfiguration {

  @Bean
  FdpPlanner fdpPlanner() {
    return new FdpPlanner();
  }

  @Bean
  PipelineLaunchService pipelineLaunchService(
      FdpPlanner planner, PipelineRunRepository runs, AuthorizationService authorization) {
    return new PipelineLaunchService(planner, runs, authorization);
  }

  @Bean
  PipelineRunResource pipelineRunResource(
      PipelineLaunchService service, ActiveOrganizationProvider organizations) {
    return new PipelineRunResource(service, organizations);
  }
}
