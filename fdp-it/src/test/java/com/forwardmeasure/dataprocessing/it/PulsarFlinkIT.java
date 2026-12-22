package com.forwardmeasure.dataprocessing.it;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;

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
 * Default backbone integration test: real Testcontainers Apache Pulsar + Apache Flink 2.2.1 running
 * a compiled Beam YAML {@code ReadFromPulsar -> Filter -> WriteToPulsar} pipeline.
 */
@Testcontainers(disabledWithoutDocker = true)
class PulsarFlinkIT {

  @Container
  static final PulsarContainer PULSAR = new PulsarContainer("apachepulsar/pulsar:4.0.1");

  @Test
  void transformsEventsBetweenRealPulsarTopicsOnFlink22() throws Exception {
    String suffix = UUID.randomUUID().toString();
    String inTopic = "persistent://public/default/fdp-in-" + suffix;
    String outTopic = "persistent://public/default/fdp-out-" + suffix;
    String serviceUrl = PULSAR.getPulsarBrokerUrl();

    try (PulsarClient client = PulsarClient.builder().serviceUrl(serviceUrl).build();
        Producer<byte[]> producer = client.newProducer().topic(inTopic).create()) {
      for (String msg : List.of("001=GB", "002=CA", "003=FR", "002=CA")) {
        producer.send(msg.getBytes(StandardCharsets.UTF_8));
      }
      producer.flush();
    }

    String yaml = """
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
              name: KeepCommonwealth
              input: Ingest
              config:
                keep: "value == 'GB' || value == 'CA'"
            - type: WriteToPulsar
              name: Publish
              input: KeepCommonwealth
              config:
                service_url: "%s"
                topic: "%s"
        """.formatted(serviceUrl, inTopic, serviceUrl, outTopic);

    PipelineSpec spec =
        new PipelineSpec(
            FdpPlanner.API_VERSION,
            "pulsar-filter",
            "tenant-a",
            ExecutionMode.BOUNDED,
            DeliverySemantics.EXACTLY_ONCE,
            new ErrorPolicy("dlq", 0.0, true),
            1,
            yaml);

    FdpExecutionPlan plan = new FdpPlanner().plan(spec);
    PipelineResult res = FdpFlinkRuntime.run(plan, FdpPulsarBindings.all(), "[local]", 5_000L);
    assertEquals(PipelineResult.State.DONE, res.waitUntilFinish());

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
                Message<byte[]> msg = consumer.receive(150, java.util.concurrent.TimeUnit.MILLISECONDS);
                if (msg != null) {
                  received.add(new String(msg.getValue(), StandardCharsets.UTF_8));
                  consumer.acknowledge(msg);
                }
                assertEquals(List.of("001=GB", "002=CA", "002=CA"), received.stream().sorted().toList());
              });
    }
  }
}
