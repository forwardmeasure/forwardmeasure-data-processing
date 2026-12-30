package com.forwardmeasure.dataprocessing.connectors.sinks;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;

/** Collects the rows of a PCollection into memory, for assertions after the run. */
final class Collected {
  private static final Map<String, ConcurrentLinkedQueue<Row>> ROWS = new ConcurrentHashMap<>();

  private Collected() {}

  static String collect(PCollection<Row> rows) {
    String key = UUID.randomUUID().toString();
    ROWS.put(key, new ConcurrentLinkedQueue<>());
    rows.apply("Collect", ParDo.of(new CollectFn(key)));
    return key;
  }

  static List<Row> rows(String key) {
    return List.copyOf(ROWS.get(key));
  }

  private static final class CollectFn extends DoFn<Row, Void> {
    private final String key;

    CollectFn(String key) {
      this.key = key;
    }

    @ProcessElement
    public void process(@Element Row row) {
      ROWS.get(key).add(row);
    }
  }
}
