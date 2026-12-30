package com.forwardmeasure.dataprocessing.connectors.sinks;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Semaphore;

/**
 * The writers of one sink step inside one JVM: per writer (shard), the gate that bounds its batches
 * in flight and its {@link WriterBudget}.
 *
 * <p>Records are keyed to shards before {@code GroupIntoBatches}, so a runner processes each shard
 * in one place. Within a JVM, several copies of the write function may still receive batches of the
 * same shard (the direct runner does this); this registry gives them one shared gate and budget per
 * shard, keyed by the step's instance token. Entries are reference-counted by {@code @Setup} and
 * {@code @Teardown}.
 */
final class ShardRegistry {

  /** One writer's shared state. */
  record Shard(Semaphore inFlight, WriterBudget budget) {}

  private static final class Entry {
    final Shard[] shards;
    int refs;

    Entry(Shard[] shards) {
      this.shards = shards;
    }
  }

  private static final Map<String, Entry> STEPS = new HashMap<>();

  private ShardRegistry() {}

  /** Returns the shards of the step {@code token}, creating them on first use. */
  static synchronized Shard[] acquire(String token, SinkConstraints c, SinkClock clock) {
    Entry e = STEPS.get(token);
    if (e == null) {
      int writers = c.concurrency().writers();
      Shard[] shards = new Shard[writers];
      for (int i = 0; i < writers; i++) {
        shards[i] =
            new Shard(
                new Semaphore(c.effectiveInFlightPerWriter(), true),
                new WriterBudget(
                    c.rate().recordsPerWriter(writers),
                    c.rate().bytesPerWriter(writers),
                    c.adaptive(),
                    clock));
      }
      e = new Entry(shards);
      STEPS.put(token, e);
    }
    e.refs++;
    return e.shards;
  }

  /** Releases one use of the step {@code token}. */
  static synchronized void release(String token) {
    Entry e = STEPS.get(token);
    if (e != null && --e.refs <= 0) {
      STEPS.remove(token);
    }
  }
}
