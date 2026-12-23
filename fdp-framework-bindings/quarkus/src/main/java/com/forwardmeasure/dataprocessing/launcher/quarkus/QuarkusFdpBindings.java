package com.forwardmeasure.dataprocessing.launcher.quarkus;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.forwardmeasure.authzen.ActiveOrganizationProvider;
import com.forwardmeasure.authzen.AuthorizationService;
import com.forwardmeasure.authzen.client.AuthzenAuthorizationFactory;
import com.forwardmeasure.dataprocessing.api.FileBackedSecretResolver;
import com.forwardmeasure.dataprocessing.api.SchemaResolver;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.launcher.PipelineLaunchService;
import com.forwardmeasure.dataprocessing.launcher.PipelineRunResource;
import com.forwardmeasure.dataprocessing.launcher.jpa.repository.PipelineRunRepository;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import io.quarkus.arc.profile.UnlessBuildProfile;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;
import org.eclipse.microprofile.config.inject.ConfigProperty;

/**
 * Thin Quarkus CDI wiring over the unmodified, framework-neutral {@link PipelineLaunchService},
 * {@link PipelineRunResource}, and {@link PipelineRunRepository} (technical-vision §20).
 *
 * <p>Wires a production file-backed {@link SecretResolver}, root-confined {@link SchemaResolver},
 * and the fail-closed Keycloak AuthZEN {@link AuthorizationService}.
 */
@ApplicationScoped
public class QuarkusFdpBindings {

  @Produces
  @ApplicationScoped
  SecretResolver secretResolver(
      @ConfigProperty(name = "fdp.secrets.dir", defaultValue = "/var/run/fdp/secrets")
          String secretsDir) {
    return FileBackedSecretResolver.of(Path.of(secretsDir));
  }

  @Produces
  @ApplicationScoped
  SchemaResolver schemaResolver(
      SecretResolver secrets,
      @ConfigProperty(name = "fdp.schemas.allowed-root", defaultValue = "/etc/fdp/schemas")
          String allowedRoot,
      @ConfigProperty(name = "fdp.schemas.allowed-hosts", defaultValue = "")
          String allowedHostsRaw,
      @ConfigProperty(name = "fdp.schemas.apicurio-plain-http", defaultValue = "false")
          boolean apicurioPlainHttp) {
    Set<String> hosts =
        Arrays.stream(allowedHostsRaw.split(","))
            .map(String::trim)
            .filter(s -> !s.isEmpty())
            .collect(Collectors.toUnmodifiableSet());
    return SchemaResolver.standard(Path.of(allowedRoot), secrets, apicurioPlainHttp, hosts);
  }

  @Produces
  @ApplicationScoped
  FdpPlanner fdpPlanner(SchemaResolver schemaResolver) {
    return new FdpPlanner(schemaResolver);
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
