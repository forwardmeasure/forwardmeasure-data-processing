package com.forwardmeasure.dataprocessing.launcher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.dataprocessing.api.Backend;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.RunState;
import com.forwardmeasure.dataprocessing.launcher.jpa.entity.PipelineRunEntity;
import com.forwardmeasure.dataprocessing.launcher.jpa.repository.PipelineRunRepository;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

final class ScheduledPipelineRunDispatcherTest {

  @Test
  void reconcileOnceObservesDispatchedRunsAndTransitionsToTerminal() {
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
            "beam-flink-2.2",
            RunState.ACCEPTED,
            "accepted");
    run.recordDispatched("DataPipeline", "dp-1", "uid-1", "job-1");

    AtomicInteger flushed = new AtomicInteger();
    PipelineRunRepository fakeRepo =
        new PipelineRunRepository() {
          @Override
          public List<PipelineRunEntity> findByDispatchState(
              PipelineRunEntity.DispatchState dispatchState, int limit) {
            return dispatchState == PipelineRunEntity.DispatchState.DISPATCHED
                ? List.of(run)
                : List.of();
          }

          @Override
          public void flush() {
            flushed.incrementAndGet();
          }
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
            return Optional.of(
                new PipelineRunDispatcher.ObservedStatus(
                    RunState.SUCCEEDED, "Job completed", "job-1"));
          }
        };

    PipelineRunDispatcher dispatcher = new PipelineRunDispatcher(fakeRepo, port);
    int handled = dispatcher.reconcileOnce(10);

    assertEquals(1, handled);
    assertEquals(1, flushed.get());
    assertEquals(RunState.SUCCEEDED, run.getState());
    assertEquals(PipelineRunEntity.DispatchState.STOPPED, run.getDispatchState());
    assertEquals(
        "Job completed; no run outcome: the cluster reported no termination message",
        run.getMessage());
  }

  @Test
  void schedulerContinuesAfterTransientFailure() throws Exception {
    AtomicInteger calls = new AtomicInteger();
    CountDownLatch recovered = new CountDownLatch(1);
    PipelineRunDispatcher flaky =
        new PipelineRunDispatcher() {
          @Override
          public int reconcileOnce(int batchSize) {
            int n = calls.incrementAndGet();
            if (n == 1) {
              throw new IllegalStateException("transient API timeout");
            }
            recovered.countDown();
            return 0;
          }
        };

    try (ScheduledPipelineRunDispatcher scheduler =
        new ScheduledPipelineRunDispatcher(flaky, Duration.ofMillis(100), 5)) {
      scheduler.start();
      assertTrue(recovered.await(3, TimeUnit.SECONDS));
    }
    assertFalse(calls.get() < 2);
  }
}
