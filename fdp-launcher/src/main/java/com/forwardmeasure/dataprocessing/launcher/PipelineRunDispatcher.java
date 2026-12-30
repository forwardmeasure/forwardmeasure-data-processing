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

  /**
   * What the cluster reports about a dispatched run. Once the run has ended, {@code
   * terminationMessage} is what its runner wrote to its Kubernetes termination message (the run
   * outcome), or {@code null} with {@code noTerminationMessage} saying why there is none.
   */
  public record ObservedStatus(
      RunState state,
      String message,
      String externalJobId,
      String terminationMessage,
      String noTerminationMessage) {

    /** A run still going, or one whose cluster port reads no termination message. */
    public ObservedStatus(RunState state, String message, String externalJobId) {
      this(state, message, externalJobId, null, null);
    }
  }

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
          if (isTerminal(status.state())) {
            finish(run, status);
          } else {
            run.transitionTo(status.state(), status.message());
          }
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

  private static boolean isTerminal(RunState state) {
    return state == RunState.SUCCEEDED || state == RunState.FAILED || state == RunState.CANCELLED;
  }

  /**
   * Ends {@code run} in the observed terminal state with the outcome its runner reported. A
   * termination message that is not a run outcome is not stored, and the run's message says why, as
   * it does when there is none: the run never shows counts it did not get, and never hides that it
   * got none.
   */
  private static void finish(PipelineRunEntity run, ObservedStatus status) {
    String outcome = status.terminationMessage();
    String noOutcome = null;
    if (outcome == null) {
      noOutcome =
          status.noTerminationMessage() == null
              ? "the cluster reported no termination message"
              : status.noTerminationMessage();
    } else {
      try {
        RunOutcomes.fromTerminationMessage(outcome);
      } catch (IllegalArgumentException invalid) {
        noOutcome =
            "the runner's termination message is not a run outcome: " + invalid.getMessage();
        outcome = null;
      }
    }
    String message = status.message();
    if (noOutcome != null) {
      message = (message == null ? "" : message + "; ") + "no run outcome: " + noOutcome;
    }
    if (run.transitionTo(status.state(), message) && outcome != null) {
      run.recordOutcome(outcome);
    }
  }
}
