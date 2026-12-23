package com.forwardmeasure.dataprocessing.launcher;

import com.forwardmeasure.dataprocessing.api.RunState;
import com.forwardmeasure.dataprocessing.launcher.jpa.entity.PipelineRunEntity;
import com.forwardmeasure.dataprocessing.launcher.jpa.repository.PipelineRunRepository;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Framework-neutral durable dispatch loop closing the admission-to-cluster gap (Codex #1 / Claude
 * §1.1): polls {@link PipelineRunEntity.DispatchState#PENDING}, {@link
 * PipelineRunEntity.DispatchState#DISPATCHED}, and {@link
 * PipelineRunEntity.DispatchState#CANCEL_REQUESTED} rows and delegates execution, observation, and
 * termination to a {@link ClusterDispatchPort} (implemented in Kubernetes by managing {@code
 * DataPipeline} CRs).
 */
@Transactional
public class PipelineRunDispatcher {

  public interface ClusterDispatchPort {
    DispatchReceipt dispatch(PipelineRunEntity run);

    boolean requestStop(PipelineRunEntity run);

    default Optional<ObservedStatus> observe(PipelineRunEntity run) {
      return Optional.empty();
    }
  }

  public record DispatchReceipt(
      String childKind, String childName, String childUid, String externalJobId) {}

  public record ObservedStatus(RunState state, String message, String externalJobId) {}

  private final PipelineRunRepository runs;
  private final ClusterDispatchPort cluster;

  /** Protected no-arg constructor for CDI/AOP subclass proxies and wrappers. */
  protected PipelineRunDispatcher() {
    this.runs = null;
    this.cluster = null;
  }

  @Inject
  public PipelineRunDispatcher(PipelineRunRepository runs, ClusterDispatchPort cluster) {
    this.runs = Objects.requireNonNull(runs, "runs");
    this.cluster = Objects.requireNonNull(cluster, "cluster");
  }

  /**
   * Dispatches up to {@code batchSize} pending runs, observes up to {@code batchSize} dispatched
   * runs, and confirms up to {@code batchSize} cancellations.
   */
  public int reconcileOnce(int batchSize) {
    int handled = 0;
    List<PipelineRunEntity> pending =
        runs.findByDispatchState(PipelineRunEntity.DispatchState.PENDING, batchSize);
    for (PipelineRunEntity run : pending) {
      if (run.isTerminal()) {
        continue;
      }
      DispatchReceipt receipt = cluster.dispatch(run);
      run.recordDispatched(
          receipt.childKind(), receipt.childName(), receipt.childUid(), receipt.externalJobId());
      run.transitionTo(
          run.getState(),
          "Dispatched to "
              + receipt.childKind()
              + " "
              + receipt.childName()
              + "; awaiting running status");
      handled++;
    }

    List<PipelineRunEntity> dispatched =
        runs.findByDispatchState(PipelineRunEntity.DispatchState.DISPATCHED, batchSize);
    for (PipelineRunEntity run : dispatched) {
      if (run.isTerminal()) {
        continue;
      }
      Optional<ObservedStatus> observed = cluster.observe(run);
      if (observed.isPresent()) {
        ObservedStatus status = observed.get();
        if (status.state() != null && status.state() != run.getState()) {
          run.transitionTo(status.state(), status.message());
          handled++;
        } else if (status.message() != null && !status.message().equals(run.getMessage())) {
          run.transitionTo(run.getState(), status.message());
          handled++;
        }
      }
    }

    List<PipelineRunEntity> cancels =
        runs.findByDispatchState(PipelineRunEntity.DispatchState.CANCEL_REQUESTED, batchSize);
    for (PipelineRunEntity run : cancels) {
      if (cluster.requestStop(run)) {
        run.confirmStopped("Workload termination confirmed by cluster controller");
        handled++;
      }
    }
    if (handled > 0) {
      runs.flush();
    }
    return handled;
  }
}
