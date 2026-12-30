package com.forwardmeasure.dataprocessing.launcher.spring;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.forwardmeasure.authzen.ActiveOrganizationProvider;
import com.forwardmeasure.authzen.AuthorizationService;
import com.forwardmeasure.authzen.client.AuthzenAuthorizationFactory;
import com.forwardmeasure.dataprocessing.api.FileBackedSecretResolver;
import com.forwardmeasure.dataprocessing.api.SchemaResolver;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.launcher.PipelineLaunchService;
import com.forwardmeasure.dataprocessing.launcher.PipelineRunDispatcher;
import com.forwardmeasure.dataprocessing.launcher.PipelineRunResource;
import com.forwardmeasure.dataprocessing.launcher.ScheduledPipelineRunDispatcher;
import com.forwardmeasure.dataprocessing.launcher.jpa.repository.PipelineRunRepository;
import com.forwardmeasure.dataprocessing.operator.Fabric8ClusterDispatchPort;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import com.forwardmeasure.dataprocessing.planner.RunnerBackend;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import jakarta.inject.Singleton;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.glassfish.jersey.server.ResourceConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.jersey.autoconfigure.ResourceConfigCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.FilterType;
import org.springframework.context.annotation.Lazy;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.web.SecurityFilterChain;

/**
 * Thin Spring wiring over the unmodified, framework-neutral {@link PipelineLaunchService}, {@link
 * PipelineRunResource}, and {@link PipelineRunRepository} (technical-vision §20).
 *
 * <p>Wires a production file-backed {@link SecretResolver}, root-confined {@link SchemaResolver},
 * and fail-closed Keycloak AuthZEN {@link AuthorizationService}.
 */
@Configuration(proxyBeanMethods = false)
@ComponentScan(
    basePackages = "com.forwardmeasure.dataprocessing.launcher.jpa.repository",
    useDefaultFilters = false,
    includeFilters = @ComponentScan.Filter(type = FilterType.ANNOTATION, classes = Singleton.class))
public class SpringFdpBindingsConfiguration {

  @Bean
  SecretResolver secretResolver(
      @Value("${fdp.secrets.dir:/var/run/fdp/secrets}") String secretsDir) {
    return FileBackedSecretResolver.of(Path.of(secretsDir));
  }

  @Bean
  SchemaResolver schemaResolver(
      SecretResolver secrets,
      @Value("${fdp.schemas.allowed-root:/etc/fdp/schemas}") String allowedRoot,
      @Value("${fdp.schemas.allowed-hosts:}") String allowedHostsRaw,
      @Value("${fdp.schemas.apicurio-plain-http:false}") boolean apicurioPlainHttp) {
    Set<String> hosts =
        Arrays.stream(allowedHostsRaw.split(","))
            .map(String::trim)
            .filter(s -> !s.isEmpty())
            .collect(Collectors.toUnmodifiableSet());
    return SchemaResolver.standard(Path.of(allowedRoot), secrets, apicurioPlainHttp, hosts);
  }

  @Bean
  FdpPlanner fdpPlanner(
      SchemaResolver schemaResolver,
      @Value("${fdp.planner.spark-threshold-bytes:1073741824}") long sparkThresholdBytes) {
    return new FdpPlanner(schemaResolver, sparkThresholdBytes);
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

  @Bean(destroyMethod = "close")
  @ConditionalOnProperty(name = "fdp.dispatch.enabled", havingValue = "true")
  KubernetesClient fdpKubernetesClient() {
    return new KubernetesClientBuilder().build();
  }

  @Bean
  @ConditionalOnProperty(name = "fdp.dispatch.enabled", havingValue = "true")
  PipelineRunDispatcher fdpPipelineRunDispatcher(
      PipelineRunRepository runs,
      KubernetesClient client,
      @Value("${fdp.dispatch.namespace}") String namespace,
      @Value("${fdp.dispatch.runner-image}") String runnerImage,
      @Value("${fdp.dispatch.spark-runner-image}") String sparkRunnerImage,
      @Value("${fdp.dispatch.jar-uri}") String jarUri,
      @Value("${fdp.dispatch.outcome-log-lines}") int outcomeLogLines) {
    Fabric8ClusterDispatchPort port =
        new Fabric8ClusterDispatchPort(
            client,
            namespace,
            Map.of(
                RunnerBackend.Family.FLINK, runnerImage,
                RunnerBackend.Family.SPARK, sparkRunnerImage),
            jarUri,
            outcomeLogLines);
    return new PipelineRunDispatcher(runs, port);
  }

  @Bean(initMethod = "start", destroyMethod = "close")
  @ConditionalOnProperty(name = "fdp.dispatch.enabled", havingValue = "true")
  ScheduledPipelineRunDispatcher fdpDispatcher(
      PipelineRunDispatcher dispatcher,
      @Value("${fdp.dispatch.poll-interval}") Duration pollInterval,
      @Value("${fdp.dispatch.batch-size}") int batchSize) {
    return new ScheduledPipelineRunDispatcher(dispatcher, pollInterval, batchSize);
  }

  @Bean
  ResourceConfig resourceConfig() {
    return new ResourceConfig();
  }

  @Bean
  ResourceConfigCustomizer fdpResourceConfigCustomizer(PipelineRunResource resource) {
    return config -> config.register(resource);
  }

  @Bean
  SecurityFilterChain fdpSecurity(HttpSecurity http) throws Exception {
    return http.csrf(csrf -> csrf.disable())
        .authorizeHttpRequests(
            requests ->
                requests
                    .requestMatchers("/actuator/health/**")
                    .permitAll()
                    .anyRequest()
                    .authenticated())
        .oauth2ResourceServer(resourceServer -> resourceServer.jwt(Customizer.withDefaults()))
        .build();
  }
}
