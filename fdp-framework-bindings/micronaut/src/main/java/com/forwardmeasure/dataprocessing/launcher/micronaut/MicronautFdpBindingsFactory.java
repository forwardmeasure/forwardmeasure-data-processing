package com.forwardmeasure.dataprocessing.launcher.micronaut;

import com.forwardmeasure.authzen.AuthorizationService;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ErrorPolicy;
import com.forwardmeasure.dataprocessing.api.ErrorRecord;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.LaunchRequest;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.api.RunAccepted;
import com.forwardmeasure.dataprocessing.api.RunState;
import com.forwardmeasure.dataprocessing.api.RunStatus;
import com.forwardmeasure.dataprocessing.api.ValidationResult;
import com.forwardmeasure.dataprocessing.launcher.PipelineLaunchService;
import com.forwardmeasure.dataprocessing.launcher.jpa.repository.PipelineRunRepository;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import com.forwardmeasure.openworkflow.common.model.Problem;
import io.micronaut.context.annotation.Factory;
import io.micronaut.core.annotation.Introspected;
import io.micronaut.serde.annotation.SerdeImport;
import jakarta.inject.Singleton;

/**
 * Thin Micronaut wiring over the unmodified, framework-neutral {@link PipelineLaunchService} and
 * {@link PipelineRunRepository} (technical-vision §20).
 *
 * <p>Registers compile-time {@link Introspected} and {@link SerdeImport} metadata for every
 * reachable {@code fdp-api} record/enum and shared RFC 9457 {@link Problem}, so {@code
 * micronaut-jaxrs-server} can bind requests and serialize responses without adding Micronaut
 * annotations to {@code fdp-api}.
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
@SerdeImport(Problem.class)
public class MicronautFdpBindingsFactory {

  @Singleton
  FdpPlanner fdpPlanner() {
    return new FdpPlanner();
  }

  @Singleton
  PipelineLaunchService pipelineLaunchService(
      FdpPlanner planner, PipelineRunRepository runs, AuthorizationService authorization) {
    return new PipelineLaunchService(planner, runs, authorization);
  }
}
