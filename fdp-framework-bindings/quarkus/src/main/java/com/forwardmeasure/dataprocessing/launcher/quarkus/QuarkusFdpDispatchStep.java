package com.forwardmeasure.dataprocessing.launcher.quarkus;

import com.forwardmeasure.dataprocessing.launcher.PipelineRunDispatcher;
import com.forwardmeasure.dataprocessing.launcher.jpa.repository.PipelineRunRepository;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.transaction.Transactional;
import java.util.Objects;

/**
 * CDI-managed transactional wrapper around {@link PipelineRunDispatcher} so scheduled ticks always
 * execute inside a real JTA transaction.
 */
@ApplicationScoped
public class QuarkusFdpDispatchStep {

  private final PipelineRunRepository runs;

  public QuarkusFdpDispatchStep(PipelineRunRepository runs) {
    this.runs = Objects.requireNonNull(runs, "runs");
  }

  @Transactional(Transactional.TxType.REQUIRES_NEW)
  public int reconcileOnce(PipelineRunDispatcher.ClusterDispatchPort port, int batchSize) {
    return new PipelineRunDispatcher(runs, port).reconcileOnce(batchSize);
  }
}
