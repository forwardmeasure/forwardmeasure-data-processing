package com.forwardmeasure.dataprocessing.connectors.sinks;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.beam.runners.direct.DirectRunner;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.metrics.MetricNameFilter;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.MetricsFilter;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;

/** Shared helpers. */
final class TestSupport {
  private static final ObjectMapper YAML = new ObjectMapper(new YAMLFactory());

  private TestSupport() {}

  static JsonNode yaml(String text) {
    try {
      return YAML.readTree(text);
    } catch (Exception ex) {
      throw new IllegalArgumentException("Bad test YAML: " + text, ex);
    }
  }

  static PipelineOptions options() {
    PipelineOptions options = PipelineOptionsFactory.create();
    options.setRunner(DirectRunner.class);
    return options;
  }

  /** Counter values of the sink step {@code sinkName}, by metric name. */
  static Map<String, Long> counters(PipelineResult result, String sinkName) {
    Map<String, Long> out = new HashMap<>();
    for (MetricResult<Long> c :
        result
            .metrics()
            .queryMetrics(
                MetricsFilter.builder()
                    .addNameFilter(MetricNameFilter.inNamespace(SinkMetrics.namespace(sinkName)))
                    .build())
            .getCounters()) {
      out.merge(c.getName().getName(), c.getCommitted(), Long::sum);
    }
    return out;
  }

  /** The first throwable of type {@code type} in the cause chain, or null. */
  static <T extends Throwable> T causeOf(Throwable t, Class<T> type) {
    return Stream.iterate(t, x -> x != null, Throwable::getCause)
        .filter(type::isInstance)
        .map(type::cast)
        .findFirst()
        .orElse(null);
  }
}
