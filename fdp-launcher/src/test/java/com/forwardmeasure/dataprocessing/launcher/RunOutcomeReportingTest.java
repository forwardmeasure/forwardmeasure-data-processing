package com.forwardmeasure.dataprocessing.launcher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.dataprocessing.api.Backend;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.RunOutcome;
import com.forwardmeasure.dataprocessing.api.RunState;
import com.forwardmeasure.dataprocessing.api.RunStatus;
import com.forwardmeasure.dataprocessing.launcher.jpa.entity.PipelineRunEntity;
import com.forwardmeasure.dataprocessing.launcher.jpa.repository.PipelineRunRepository;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * The run outcome from the runner's termination message to {@link RunStatus#outcome()}: parsed in
 * both of the runner's forms, stored when the run ends, refused with its reason otherwise, and
 * shown only on a terminal state.
 */
final class RunOutcomeReportingTest {

  private static final Map<String, Map<String, Long>> COUNTS =
      Map.of("fdp", Map.of("records_read", 12L, "records_written", 11L));

  private static final String WHOLE =
      ContractJson.write(new RunOutcome("DONE", "beam-spark-4.2", COUNTS, false, null)).toString();

  private static final String IN_LOG =
      ContractJson.write(new RunOutcome("DONE", "beam-flink-2.2", null, true, 9123L)).toString();

  private static final String COUNTERS = ContractJson.name(RunOutcome::counters);
  private static final String OUTCOME_BYTES = ContractJson.name(RunOutcome::outcomeBytes);

  /** A member no run outcome has. */
  private static final String NOT_A_MEMBER = "extra";

  /** {@code outcome} as a tree, to make it into one that is not a run outcome. */
  private static ObjectNode tree(RunOutcome outcome) {
    return (ObjectNode) ContractJson.write(outcome);
  }

  private static PipelineRunEntity run() {
    PipelineRunEntity run =
        PipelineRunEntity.create(
            "tenant-a",
            "corr-1",
            "worldcheck-import",
            ExecutionMode.BOUNDED,
            "a".repeat(64),
            "b".repeat(64),
            "pipeline:\n  transforms: []\n",
            "{}",
            DeliverySemantics.AT_LEAST_ONCE,
            1,
            "dlq",
            0.0,
            false,
            Backend.AUTO,
            "beam-spark-4.2",
            RunState.ACCEPTED,
            "accepted");
    run.recordDispatched("DataPipeline", "dp-1", "uid-1", "job-1");
    run.setUuid(UUID.randomUUID());
    return run;
  }

  /** Observes {@code run} once with {@code status}, as the dispatcher's loop does. */
  private static void observe(PipelineRunEntity run, PipelineRunDispatcher.ObservedStatus status) {
    PipelineRunRepository repo =
        new PipelineRunRepository() {
          @Override
          public List<PipelineRunEntity> findByDispatchState(
              PipelineRunEntity.DispatchState dispatchState, int limit) {
            return dispatchState == PipelineRunEntity.DispatchState.DISPATCHED
                ? List.of(run)
                : List.of();
          }

          @Override
          public void flush() {}
        };
    PipelineRunDispatcher.ClusterDispatchPort port =
        new PipelineRunDispatcher.ClusterDispatchPort() {
          @Override
          public PipelineRunDispatcher.DispatchReceipt dispatch(PipelineRunEntity r) {
            throw new AssertionError("Should not re-dispatch");
          }

          @Override
          public boolean requestStop(PipelineRunEntity r) {
            throw new AssertionError("Should not stop");
          }

          @Override
          public Optional<PipelineRunDispatcher.ObservedStatus> observe(PipelineRunEntity r) {
            return Optional.of(status);
          }
        };
    new PipelineRunDispatcher(repo, port).reconcileOnce(10);
  }

  @Test
  void parsesTheWholeOutcome() {
    RunOutcome outcome = RunOutcomes.fromTerminationMessage(WHOLE);
    assertEquals("DONE", outcome.runnerState());
    assertEquals("beam-spark-4.2", outcome.backend());
    assertEquals(COUNTS, outcome.counters());
    assertFalse(outcome.outcomeInLog());
    assertNull(outcome.outcomeBytes());
  }

  @Test
  void parsesTheMarkerOfAnOutcomeKeptInTheLog() {
    RunOutcome outcome = RunOutcomes.fromTerminationMessage(IN_LOG);
    assertTrue(outcome.outcomeInLog());
    assertEquals(9123L, outcome.outcomeBytes());
    assertEquals("beam-flink-2.2", outcome.backend());
    assertTrue(outcome.counters().isEmpty());
  }

  @Test
  void refusesMessagesThatAreNotARunOutcomeSayingWhy() {
    RunOutcome whole = new RunOutcome("DONE", "b", Map.of("fdp", Map.of("n", 1L)), false, null);
    ObjectNode noCounters = tree(whole);
    noCounters.remove(COUNTERS);
    ObjectNode fraction = tree(whole);
    ((ObjectNode) fraction.get(COUNTERS).get("fdp")).put("n", 1.5);
    ObjectNode inLogWithoutSize = tree(new RunOutcome("DONE", "b", null, true, 1L));
    inLogWithoutSize.remove(OUTCOME_BYTES);
    ObjectNode unknown = tree(whole);
    unknown.put(NOT_A_MEMBER, 1);
    Map<String, String> cases =
        Map.of(
            "",
            "empty",
            "Killed",
            "not JSON",
            "[1]",
            "not a JSON object",
            noCounters.toString(),
            "no " + COUNTERS,
            fraction.toString(),
            "not a whole number",
            inLogWithoutSize.toString(),
            OUTCOME_BYTES,
            unknown.toString(),
            NOT_A_MEMBER);
    cases.forEach(
        (message, why) -> {
          IllegalArgumentException ex =
              assertThrows(
                  IllegalArgumentException.class,
                  () -> RunOutcomes.fromTerminationMessage(message),
                  message);
          assertTrue(ex.getMessage().contains(why), message + " -> " + ex.getMessage());
        });
  }

  @Test
  void aFinishedRunKeepsItsOutcomeAndShowsIt() {
    PipelineRunEntity run = run();
    observe(
        run,
        new PipelineRunDispatcher.ObservedStatus(
            RunState.SUCCEEDED, "Job completed", "job-1", WHOLE, null));
    assertEquals(RunState.SUCCEEDED, run.getState());
    assertEquals("Job completed", run.getMessage());
    assertEquals(WHOLE, run.getOutcomeJson());
    RunStatus status = PipelineLaunchService.toStatus(run);
    assertEquals("beam-spark-4.2", status.backend());
    assertEquals(RunOutcomes.fromTerminationMessage(WHOLE), status.outcome());
  }

  @Test
  void anOutcomeKeptInTheLogIsShownAsSuch() {
    PipelineRunEntity run = run();
    observe(
        run,
        new PipelineRunDispatcher.ObservedStatus(
            RunState.SUCCEEDED, "Job completed", "job-1", IN_LOG, null));
    RunOutcome outcome = PipelineLaunchService.toStatus(run).outcome();
    assertTrue(outcome.outcomeInLog());
    assertEquals(9123L, outcome.outcomeBytes());
  }

  @Test
  void aRunWithoutATerminationMessageSaysWhy() {
    PipelineRunEntity run = run();
    observe(
        run,
        new PipelineRunDispatcher.ObservedStatus(
            RunState.FAILED,
            "Job failed",
            "job-1",
            null,
            "runner container of pod p-1 exited with code 137 (OOMKilled) without writing an"
                + " outcome"));
    assertEquals(RunState.FAILED, run.getState());
    assertEquals(
        "Job failed; no run outcome: runner container of pod p-1 exited with code 137 (OOMKilled)"
            + " without writing an outcome",
        run.getMessage());
    assertNull(run.getOutcomeJson());
    assertNull(PipelineLaunchService.toStatus(run).outcome());
  }

  @Test
  void aTerminationMessageThatIsNotAnOutcomeIsNotStoredAndTheMessageSaysWhy() {
    PipelineRunEntity run = run();
    observe(
        run,
        new PipelineRunDispatcher.ObservedStatus(
            RunState.FAILED, "Job failed", "job-1", "Exception in thread main", null));
    assertNull(run.getOutcomeJson());
    assertTrue(
        run.getMessage()
            .startsWith(
                "Job failed; no run outcome: the runner's termination message is not a run"
                    + " outcome: the termination message is not JSON"),
        run.getMessage());
  }

  @Test
  void aRunStillGoingShowsNoOutcomeAndCannotRecordOne() {
    PipelineRunEntity run = run();
    observe(run, new PipelineRunDispatcher.ObservedStatus(RunState.RUNNING, "Running", "job-1"));
    assertEquals(RunState.RUNNING, run.getState());
    assertNull(PipelineLaunchService.toStatus(run).outcome());
    assertEquals("beam-spark-4.2", PipelineLaunchService.toStatus(run).backend());
    IllegalStateException ex =
        assertThrows(IllegalStateException.class, () -> run.recordOutcome(WHOLE));
    assertTrue(ex.getMessage().contains("RUNNING"), ex.getMessage());
  }
}
