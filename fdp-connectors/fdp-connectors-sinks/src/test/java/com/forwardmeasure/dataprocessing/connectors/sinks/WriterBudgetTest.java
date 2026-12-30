package com.forwardmeasure.dataprocessing.connectors.sinks;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The rate budget and adaptive slowdown on a fake clock: exact, no waiting. */
class WriterBudgetTest {

  static final double EPS = 1e-6;
  static final SinkConstraints.Adaptive ADAPTIVE =
      new SinkConstraints.Adaptive(List.of("429"), 0.5, 0.05, 0.01, true);

  @Test
  void recordRateHoldsExactlyAfterTheInitialSecond() throws Exception {
    FakeClock clock = new FakeClock();
    WriterBudget b = new WriterBudget(100, null, ADAPTIVE, clock);
    for (int i = 0; i < 10; i++) {
      b.acquire(10, 0);
    }
    assertEquals(0.0, clock.seconds(), EPS, "one second of budget is available at once");
    for (int i = 0; i < 20; i++) {
      b.acquire(10, 0);
      assertEquals(0.1 * (i + 1), clock.seconds(), EPS);
    }
  }

  @Test
  void byteRateBindsWhenItIsTheTighterBudget() throws Exception {
    FakeClock clock = new FakeClock();
    WriterBudget b = new WriterBudget(100, 1000.0, ADAPTIVE, clock);
    for (int i = 0; i < 10; i++) {
      b.acquire(1, 500);
    }
    assertEquals(4.0, clock.seconds(), EPS);
  }

  @Test
  void aBatchLargerThanTheBucketIsGrantedAndPaidForAfterwards() throws Exception {
    FakeClock clock = new FakeClock();
    WriterBudget b = new WriterBudget(100, null, ADAPTIVE, clock);
    b.acquire(250, 0);
    assertEquals(0.0, clock.seconds(), EPS);
    b.acquire(10, 0);
    assertEquals(1.6, clock.seconds(), EPS);
  }

  @Test
  void overloadCutsTheBudgetAndItRecoversAdditively() {
    FakeClock clock = new FakeClock();
    WriterBudget b = new WriterBudget(100, null, ADAPTIVE, clock);
    assertEquals(1.0, b.fraction(), EPS);
    b.onOverload();
    assertEquals(0.5, b.fraction(), EPS);
    clock.advance(Duration.ofSeconds(5));
    assertEquals(0.75, b.fraction(), EPS);
    b.onOverload();
    assertEquals(0.375, b.fraction(), EPS);
    clock.advance(Duration.ofSeconds(20));
    assertEquals(1.0, b.fraction(), EPS);
    for (int i = 0; i < 20; i++) {
      b.onOverload();
    }
    assertEquals(0.01, b.fraction(), EPS, "never below min_fraction");
    assertEquals(22, b.cuts());
  }

  @Test
  void afterACutGrantsSlowToTheReducedRate() throws Exception {
    FakeClock plain = new FakeClock();
    WriterBudget full = new WriterBudget(100, null, ADAPTIVE, plain);
    full.acquire(100, 0);
    full.acquire(30, 0);
    assertEquals(0.3, plain.seconds(), EPS);

    FakeClock clock = new FakeClock();
    WriterBudget cut = new WriterBudget(100, null, ADAPTIVE, clock);
    cut.acquire(100, 0);
    cut.onOverload();
    cut.acquire(30, 0);
    // The wait is computed at the cut rate (50/s): 0.6 s. By then the fraction has recovered to
    // 0.53, so the integral of the budget is 100 x (0.5 x 0.6 + 0.025 x 0.36) = 30.9 >= 30.
    assertEquals(0.6, clock.seconds(), EPS);
  }

  @Test
  void retryAfterPausesTheWriter() throws Exception {
    FakeClock clock = new FakeClock();
    WriterBudget b = new WriterBudget(100, null, ADAPTIVE, clock);
    b.pauseFor(Duration.ofSeconds(2));
    b.acquire(1, 0);
    assertEquals(2.0, clock.seconds(), EPS);
    b.acquire(1, 0);
    assertEquals(2.0, clock.seconds(), EPS, "the pause is over");
  }
}
