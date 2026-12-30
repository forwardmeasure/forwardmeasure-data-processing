package com.forwardmeasure.dataprocessing.connectors.sinks;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * A kind of sink ({@code sink.kind} in the YAML): OpenSearch now; JDBC, Kafka or Pulsar, object
 * storage and HTTP later. A kind reads its own keys of the {@code sink:} block and returns the
 * factory for its writer.
 */
public interface SinkKind {

  /** The {@code sink.kind} value this kind answers to, such as {@code opensearch}. */
  String kind();

  /**
   * Checks the kind's own configuration at compile time and returns the writer recipe. Must not
   * resolve secrets or touch the network.
   *
   * @param sinkName the step's name, for messages
   * @param sinkConfig the {@code sink:} block without the engine's keys ({@code kind}, {@code id})
   * @throws IllegalArgumentException when the configuration is wrong, naming the key
   */
  SinkWriterFactory configure(String sinkName, JsonNode sinkConfig);
}
