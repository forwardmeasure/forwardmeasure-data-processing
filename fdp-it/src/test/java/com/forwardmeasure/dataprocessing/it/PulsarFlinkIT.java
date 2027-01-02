package com.forwardmeasure.dataprocessing.it;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.forwardmeasure.dataprocessing.api.Backend;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ErrorPolicy;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.connectors.pulsar.FdpPulsarBindings;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import com.forwardmeasure.dataprocessing.runtime.flink.FdpFlinkRuntime;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.apache.beam.sdk.PipelineResult;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionType;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.pulsar.PulsarContainer;

/**
 * Default backbone integration test: real Testcontainers Apache Pulsar + Apache Flink 2.2.1
 * chaining <b>two</b> compiled Beam YAML pipelines ({@code in -> mid -> out}) proving keyed
 * metadata and raw payloads (including {@code =}, Unicode, and duplicate legitimate events) survive
 * multiple hops without {@code key=value} double-encoding corruption.
 */
@Testcontainers(disabledWithoutDocker = true)
class PulsarFlinkIT {

  // The Pulsar image the platform pins, by its digest.
  @Container
  static final PulsarContainer PULSAR =
      new PulsarContainer(
          com.forwardmeasure.testcontainers.pulsar.PulsarContainerConfiguration.DEFAULT_IMAGE);

  @Test
  void chainsTwoFdpPipelinesBetweenRealPulsarTopicsPreservingKeysAndRawPayloads() throws Exception {
    String suffix = UUID.randomUUID().toString();
    String inTopic = "persistent://public/default/fdp-in-" + suffix;
    String midTopic = "persistent://public/default/fdp-mid-" + suffix;
    String outTopic = "persistent://public/default/fdp-out-" + suffix;
    String serviceUrl = PULSAR.getPulsarBrokerUrl();

    try (PulsarClient client = PulsarClient.builder().serviceUrl(serviceUrl).build();
        Producer<byte[]> producer = client.newProducer().topic(inTopic).create()) {
      producer.newMessage().key("001").value("GB".getBytes(StandardCharsets.UTF_8)).send();
      producer.newMessage().key("002").value("CA=José".getBytes(StandardCharsets.UTF_8)).send();
      producer.newMessage().key("003").value("FR".getBytes(StandardCharsets.UTF_8)).send();
      producer.newMessage().key("002").value("CA=José".getBytes(StandardCharsets.UTF_8)).send();
      producer.flush();
    }

    String stage1Yaml =
        """
        pipeline:
          transforms:
            - type: ReadFromPulsar
              name: Ingest
              config:
                service_url: "%s"
                topic: "%s"
                max_num_records: 4
                polling_timeout_ms: 2000
            - type: Filter
              name: KeepTarget
              input: Ingest
              config:
                keep: "value == 'GB' || value == 'CA=José'"
            - type: WriteToPulsar
              name: Publish
              input: KeepTarget
              config:
                service_url: "%s"
                topic: "%s"
        """
            .formatted(serviceUrl, inTopic, serviceUrl, midTopic);

    // Stage 2 reads Stage 1's output with the EXACT same filter — would fail if key=value corrupted
    // body
    String stage2Yaml =
        """
        pipeline:
          transforms:
            - type: ReadFromPulsar
              name: Ingest2
              config:
                service_url: "%s"
                topic: "%s"
                max_num_records: 3
                polling_timeout_ms: 2000
            - type: Filter
              name: KeepTarget2
              input: Ingest2
              config:
                keep: "value == 'GB' || value == 'CA=José'"
            - type: WriteToPulsar
              name: Publish2
              input: KeepTarget2
              config:
                service_url: "%s"
                topic: "%s"
        """
            .formatted(serviceUrl, midTopic, serviceUrl, outTopic);

    FdpPlanner planner = new FdpPlanner();
    PipelineSpec spec1 = spec("pulsar-hop-1", stage1Yaml);
    PipelineSpec spec2 = spec("pulsar-hop-2", stage2Yaml);
    FdpExecutionPlan plan1 = planner.plan(spec1);
    FdpExecutionPlan plan2 = planner.plan(spec2);

    assertEquals(
        PipelineResult.State.DONE,
        FdpFlinkRuntime.run(plan1, FdpPulsarBindings.all(), "[local]", 5_000L).waitUntilFinish());
    assertEquals(
        PipelineResult.State.DONE,
        FdpFlinkRuntime.run(plan2, FdpPulsarBindings.all(), "[local]", 5_000L).waitUntilFinish());

    List<String> received = new ArrayList<>();
    try (PulsarClient client = PulsarClient.builder().serviceUrl(serviceUrl).build();
        Consumer<byte[]> consumer =
            client
                .newConsumer()
                .topic(outTopic)
                .subscriptionName("verify-" + suffix)
                .subscriptionType(SubscriptionType.Exclusive)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe()) {
      await()
          .atMost(Duration.ofSeconds(20))
          .pollInterval(Duration.ofMillis(200))
          .untilAsserted(
              () -> {
                Message<byte[]> msg =
                    consumer.receive(150, java.util.concurrent.TimeUnit.MILLISECONDS);
                if (msg != null) {
                  received.add(
                      msg.getKey() + "|" + new String(msg.getValue(), StandardCharsets.UTF_8));
                  consumer.acknowledge(msg);
                }
                assertEquals(
                    List.of("001|GB", "002|CA=José", "002|CA=José"),
                    received.stream().sorted().toList());
              });
    }
  }

  private static PipelineSpec spec(String name, String yaml) {
    return new PipelineSpec(
        FdpPlanner.API_VERSION,
        name,
        "tenant-a",
        ExecutionMode.BOUNDED,
        DeliverySemantics.AT_LEAST_ONCE,
        new ErrorPolicy("dlq", 0.0, true),
        1,
        yaml,
        Backend.AUTO);
  }
}
