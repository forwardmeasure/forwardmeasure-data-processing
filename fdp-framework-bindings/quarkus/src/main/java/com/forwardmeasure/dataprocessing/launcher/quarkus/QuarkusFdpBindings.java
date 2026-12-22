package com.forwardmeasure.dataprocessing.launcher.quarkus;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.forwardmeasure.authzen.ActiveOrganizationProvider;
import com.forwardmeasure.authzen.AuthorizationService;
import com.forwardmeasure.authzen.client.AuthzenAuthorizationFactory;
import com.forwardmeasure.dataprocessing.launcher.PipelineLaunchService;
import com.forwardmeasure.dataprocessing.launcher.PipelineRunResource;
import com.forwardmeasure.dataprocessing.launcher.jpa.repository.PipelineRunRepository;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import io.quarkus.arc.profile.UnlessBuildProfile;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;
import java.net.URI;
import java.time.Duration;
import org.eclipse.microprofile.config.inject.ConfigProperty;

/**
 * Thin Quarkus CDI wiring over the unmodified, framework-neutral {@link PipelineLaunchService},
 * {@link PipelineRunResource}, and {@link PipelineRunRepository} (technical-vision §20).
 *
 * <p>Wires the fail-closed Keycloak AuthZEN {@link AuthorizationService} via {@code
 * fdp.authorization.*} (env {@code FDP_AUTHORIZATION_*}, excluded under the {@code test} profile).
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
  @UnlessBuildProfile("test")
  AuthorizationService authorizationService(
      ObjectMapper mapper,
      @ConfigProperty(name = "fdp.authorization.issuer") URI issuer,
      @ConfigProperty(name = "fdp.authorization.client-id") String clientId,
      @ConfigProperty(name = "fdp.authorization.client-secret") String clientSecret,
      @ConfigProperty(name = "fdp.authorization.request-timeout", defaultValue = "PT5S")
          Duration requestTimeout,
      @ConfigProperty(name = "fdp.authorization.decision-ttl", defaultValue = "PT5S")
          Duration decisionTtl,
      @ConfigProperty(name = "fdp.authorization.maximum-cache-entries", defaultValue = "10000")
          int cacheEntries,
      @ConfigProperty(name = "fdp.authorization.policy-version", defaultValue = "v1")
          String policyVersion) {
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
