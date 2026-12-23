package com.forwardmeasure.dataprocessing.launcher.micronaut;

import com.forwardmeasure.dataprocessing.launcher.PipelineRunDispatcher;
import com.forwardmeasure.dataprocessing.launcher.jpa.repository.PipelineRunRepository;
import io.micronaut.transaction.TransactionDefinition;
import io.micronaut.transaction.annotation.Transactional;
import java.util.Objects;

/**
 * Micronaut compile-time AOP transactional step for {@link PipelineRunDispatcher#reconcileOnce}.
 */
@jakarta.inject.Singleton
public class MicronautFdpDispatchStep {

  private final PipelineRunRepository runs;

  public MicronautFdpDispatchStep(PipelineRunRepository runs) {
    this.runs = Objects.requireNonNull(runs, "runs");
  }

  @Transactional(propagation = TransactionDefinition.Propagation.REQUIRES_NEW)
  public int reconcileOnce(PipelineRunDispatcher.ClusterDispatchPort port, int batchSize) {
    return new PipelineRunDispatcher(runs, port).reconcileOnce(batchSize);
  }
}
