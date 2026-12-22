package com.forwardmeasure.dataprocessing.connectors.kafka;

import java.util.Map;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.io.kafka.KafkaBindings;

/**
 * Strictly compartmentalized opt-in Apache Kafka transport connector. Runs on the unified Flink 2.2
 * engine via Beam {@code KafkaIO} — intentionally introduces no Kafka Streams runtime.
 */
public final class FdpKafkaBindings {
  private FdpKafkaBindings() {}

  public static Map<String, NodeBinding> all() {
    return KafkaBindings.all();
  }
}
