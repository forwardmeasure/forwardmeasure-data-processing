package com.forwardmeasure.dataprocessing.launcher.micronaut;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.forwardmeasure.authzen.AuthorizationService;
import com.forwardmeasure.authzen.client.AuthzenAuthorizationFactory;
import com.forwardmeasure.dataprocessing.api.Backend;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ErrorPolicy;
import com.forwardmeasure.dataprocessing.api.ErrorRecord;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.FileBackedSecretResolver;
import com.forwardmeasure.dataprocessing.api.LaunchRequest;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.api.RunAccepted;
import com.forwardmeasure.dataprocessing.api.RunOutcome;
import com.forwardmeasure.dataprocessing.api.RunState;
import com.forwardmeasure.dataprocessing.api.RunStatus;
import com.forwardmeasure.dataprocessing.api.SchemaResolver;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.api.ValidationResult;
import com.forwardmeasure.dataprocessing.launcher.PipelineLaunchService;
import com.forwardmeasure.dataprocessing.launcher.jpa.repository.PipelineRunRepository;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import com.forwardmeasure.openworkflow.common.model.Problem;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Value;
import io.micronaut.core.annotation.Introspected;
import io.micronaut.serde.annotation.SerdeImport;
import jakarta.inject.Singleton;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Thin Micronaut wiring over the unmodified, framework-neutral {@link PipelineLaunchService} and
 * {@link PipelineRunRepository} (technical-vision §20).
 *
 * <p>Registers compile-time {@link Introspected} and {@link SerdeImport} metadata for every
 * reachable {@code fdp-api} record/enum and shared RFC 9457 {@link Problem}, and wires the
 * fail-closed Keycloak AuthZEN {@link AuthorizationService} via {@code fdp.authorization.*}.
 */
@Factory
@Introspected(
    classes = {
      LaunchRequest.class,
      PipelineSpec.class,
      ErrorPolicy.class,
      ExecutionMode.class,
      DeliverySemantics.class,
      RunState.class,
      RunAccepted.class,
      RunStatus.class,
      ValidationResult.class,
      ErrorRecord.class,
      Backend.class,
      RunOutcome.class,
      Problem.class
    })
@SerdeImport(LaunchRequest.class)
@SerdeImport(PipelineSpec.class)
@SerdeImport(ErrorPolicy.class)
@SerdeImport(ExecutionMode.class)
@SerdeImport(DeliverySemantics.class)
@SerdeImport(RunState.class)
@SerdeImport(RunAccepted.class)
@SerdeImport(RunStatus.class)
@SerdeImport(ValidationResult.class)
@SerdeImport(ErrorRecord.class)
@SerdeImport(Backend.class)
@SerdeImport(RunOutcome.class)
@SerdeImport(Problem.class)
public class MicronautFdpBindingsFactory {

  @Singleton
  SecretResolver secretResolver(
      @Value("${fdp.secrets.dir:/var/run/fdp/secrets}") String secretsDir) {
    return FileBackedSecretResolver.of(Path.of(secretsDir));
  }

  @Singleton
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

  @Singleton
  FdpPlanner fdpPlanner(
      SchemaResolver schemaResolver,
      @Value("${fdp.planner.spark-threshold-bytes:1073741824}") long sparkThresholdBytes) {
    return new FdpPlanner(schemaResolver, sparkThresholdBytes);
  }

  @Singleton
  ObjectMapper objectMapper() {
    return com.forwardmeasure.core.api.JsonTrees.mapper();
  }

  @Singleton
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
}
