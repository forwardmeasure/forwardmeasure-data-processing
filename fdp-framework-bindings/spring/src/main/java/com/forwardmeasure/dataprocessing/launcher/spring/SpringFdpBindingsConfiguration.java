package com.forwardmeasure.dataprocessing.launcher.spring;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.forwardmeasure.authzen.ActiveOrganizationProvider;
import com.forwardmeasure.authzen.AuthorizationService;
import com.forwardmeasure.authzen.client.AuthzenAuthorizationFactory;
import com.forwardmeasure.dataprocessing.launcher.PipelineLaunchService;
import com.forwardmeasure.dataprocessing.launcher.PipelineRunResource;
import com.forwardmeasure.dataprocessing.launcher.jpa.repository.PipelineRunRepository;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import jakarta.inject.Singleton;
import java.net.URI;
import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.FilterType;
import org.springframework.context.annotation.Lazy;

/**
 * Thin Spring wiring over the unmodified, framework-neutral {@link PipelineLaunchService}, {@link
 * PipelineRunResource}, and {@link PipelineRunRepository} (technical-vision §20).
 *
 * <p>Scans {@code com.forwardmeasure.dataprocessing.launcher.jpa.repository} for JSR-330 {@link
 * Singleton} repositories and wires the fail-closed Keycloak AuthZEN {@link AuthorizationService}
 * lazily via {@code fdp.authorization.*} (env {@code FDP_AUTHORIZATION_*}).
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
  @Lazy
  AuthorizationService authorizationService(
      ObjectMapper mapper,
      @Value("${fdp.authorization.issuer}") URI issuer,
      @Value("${fdp.authorization.client-id}") String clientId,
      @Value("${fdp.authorization.client-secret}") String clientSecret,
      @Value("${fdp.authorization.request-timeout:PT5S}") Duration requestTimeout,
      @Value("${fdp.authorization.decision-ttl:PT5S}") Duration decisionTtl,
      @Value("${fdp.authorization.maximum-cache-entries:10000}") int cacheEntries,
      @Value("${fdp.authorization.policy-version:v1}") String policyVersion) {
    return AuthzenAuthorizationFactory.create(
        mapper,
        issuer,
        clientId,
        clientSecret,
        requestTimeout,
        decisionTtl,
        cacheEntries,
        policyVersion);
  }

  @Bean
  PipelineLaunchService pipelineLaunchService(
      FdpPlanner planner, PipelineRunRepository runs, AuthorizationService authorization) {
    return new PipelineLaunchService(planner, runs, authorization);
  }

  @Bean
  ActiveOrganizationProvider activeOrganizationProvider(
      @Value("${fdp.authorization.organization-client-id}") String organizationClientId) {
    return new SpringActiveOrganizationProvider(organizationClientId);
  }

  @Bean
  PipelineRunResource pipelineRunResource(
      PipelineLaunchService service, ActiveOrganizationProvider organizations) {
    return new PipelineRunResource(service, organizations);
  }
}
