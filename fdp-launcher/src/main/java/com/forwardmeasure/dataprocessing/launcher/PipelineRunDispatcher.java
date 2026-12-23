package com.forwardmeasure.dataprocessing.launcher;

import com.forwardmeasure.dataprocessing.api.RunState;
import com.forwardmeasure.dataprocessing.launcher.jpa.entity.PipelineRunEntity;
import com.forwardmeasure.dataprocessing.launcher.jpa.repository.PipelineRunRepository;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import jakarta.transaction.Transactional;
import java.util.List;
import java.util.Objects;

/**
 * Framework-neutral durable dispatch loop closing the admission-to-cluster gap (Codex #1 / Claude
 * §1.1): polls {@link PipelineRunEntity.DispatchState#PENDING} and {@link
 * PipelineRunEntity.DispatchState#CANCEL_REQUESTED} rows and delegates execution/termination to a
 * {@link ClusterDispatchPort} (implemented in Kubernetes by creating/deleting {@code DataPipeline}
 * CRs).
 */
@Singleton
@Transactional
public class PipelineRunDispatcher {

  public interface ClusterDispatchPort {
    DispatchReceipt dispatch(PipelineRunEntity run);

    boolean requestStop(PipelineRunEntity run);
  }

  public record DispatchReceipt(
      String childKind, String childName, String childUid, String externalJobId) {}

  private final PipelineRunRepository runs;
  private final ClusterDispatchPort cluster;

  @Inject
  public PipelineRunDispatcher(PipelineRunRepository runs, ClusterDispatchPort cluster) {
    this.runs = Objects.requireNonNull(runs, "runs");
    this.cluster = Objects.requireNonNull(cluster, "cluster");
  }

  /** Dispatches up to {@code batchSize} pending runs and confirms up to {@code batchSize} cancels. */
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
          "Dispatched to " + receipt.childKind() + " " + receipt.childName() + "; awaiting running status");
      handled++;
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
