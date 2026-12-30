package com.forwardmeasure.dataprocessing.connectors.sinks;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * An in-memory sink kind for pipeline tests. State lives in a static registry by key, because the
 * runner serializes the writer factory.
 *
 * <ul>
 *   <li>A document containing {@code "reject":true} is refused permanently ({@code
 *       mapper_parsing_exception}).
 *   <li>An id in {@link #flaky} fails transiently that many times first.
 *   <li>{@link #alwaysTransient} fails every record with 503.
 * </ul>
 */
final class MemorySink {

  static final Map<String, MemorySink> SINKS = new ConcurrentHashMap<>();

  final String key = UUID.randomUUID().toString();
  final Map<String, String> docs = new ConcurrentHashMap<>();
  final Map<String, List<String>> writesById = new ConcurrentHashMap<>();
  final AtomicInteger inFlight = new AtomicInteger();
  final AtomicInteger maxInFlight = new AtomicInteger();
  final AtomicInteger calls = new AtomicInteger();
  final AtomicInteger perKeyViolations = new AtomicInteger();
  final Set<String> idsInFlight = ConcurrentHashMap.newKeySet();
  final List<long[]> grants = Collections.synchronizedList(new ArrayList<>());
  final Map<String, AtomicInteger> flaky = new ConcurrentHashMap<>();
  volatile long writeDelayMillis;
  volatile boolean alwaysTransient;

  static MemorySink create() {
    MemorySink s = new MemorySink();
    SINKS.put(s.key, s);
    return s;
  }

  SinkWriterFactory factory() {
    return new Factory(key);
  }

  /** A sink kind named {@code memory} that writes here. */
  SinkKind kind() {
    String k = key;
    return new SinkKind() {
      @Override
      public String kind() {
        return "memory";
      }

      @Override
      public SinkWriterFactory configure(String sinkName, JsonNode sinkConfig) {
        if (sinkConfig.size() != 0) {
          throw new IllegalArgumentException("memory sink takes no keys: " + sinkConfig);
        }
        return new Factory(k);
      }
    };
  }

  record Factory(String key) implements SinkWriterFactory {
    @Override
    public SinkWriter open(SecretResolver secrets) {
      MemorySink sink = SINKS.get(key);
      return new SinkWriter() {
        @Override
        public BatchResult write(List<SinkRecord> batch) throws InterruptedException {
          return sink.write(batch);
        }

        @Override
        public void close() {}
      };
    }
  }

  BatchResult write(List<SinkRecord> batch) throws InterruptedException {
    calls.incrementAndGet();
    int now = inFlight.incrementAndGet();
    maxInFlight.accumulateAndGet(now, Math::max);
    grants.add(new long[] {System.nanoTime(), batch.size()});
    Set<String> ids = new LinkedHashSet<>();
    for (SinkRecord r : batch) {
      ids.add(r.id());
    }
    List<String> mine = new ArrayList<>();
    for (String id : ids) {
      if (idsInFlight.add(id)) {
        mine.add(id);
      } else {
        perKeyViolations.incrementAndGet();
      }
    }
    try {
      if (writeDelayMillis > 0) {
        Thread.sleep(writeDelayMillis);
      }
      List<RecordOutcome> out = new ArrayList<>();
      for (SinkRecord r : batch) {
        String doc = r.documentText();
        if (alwaysTransient) {
          out.add(RecordOutcome.transientFailure("503", "HTTP 503 from the memory sink"));
        } else if (doc.contains("\"reject\":true")) {
          out.add(
              RecordOutcome.permanent(
                  "mapper_parsing_exception", "failed to parse field [reject] of " + r.id()));
        } else if (flaky.containsKey(r.id()) && flaky.get(r.id()).getAndDecrement() > 0) {
          out.add(RecordOutcome.transientFailure("503", "flaky " + r.id()));
        } else {
          docs.put(r.id(), doc);
          writesById
              .computeIfAbsent(r.id(), x -> Collections.synchronizedList(new ArrayList<>()))
              .add(doc);
          out.add(RecordOutcome.written());
        }
      }
      return new BatchResult(out, Set.of(), Optional.empty());
    } finally {
      idsInFlight.removeAll(mine);
      inFlight.decrementAndGet();
    }
  }
}
