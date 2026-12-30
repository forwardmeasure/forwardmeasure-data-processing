package com.forwardmeasure.dataprocessing.it;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.dataprocessing.api.Backend;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ErrorPolicy;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.connectors.kafka.FdpKafkaBindings;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import com.forwardmeasure.dataprocessing.runtime.flink.FdpFlinkRuntime;
import com.forwardmeasure.dataprocessing.runtime.spark.FdpSparkRuntime;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.beam.sdk.PipelineResult;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Proves the strictly compartmentalized opt-in Kafka connector runs on the unified Flink 2.2.1
 * engine (no Kafka Streams).
 */
@Testcontainers(disabledWithoutDocker = true)
class KafkaOptInConnectorIT {

  @Container static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka-native:3.8.0");

  @Test
  void runsOptInKafkaConnectorOnUnifiedFlink22Engine() throws Exception {
    String inTopic = "fdp-k-in-" + UUID.randomUUID();
    String outTopic = "fdp-k-out-" + UUID.randomUUID();
    String bootstrap = KAFKA.getBootstrapServers();

    Properties pProps = new Properties();
    pProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    pProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    pProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    try (KafkaProducer<String, String> producer = new KafkaProducer<>(pProps)) {
      producer.send(new ProducerRecord<>(inTopic, "001", "GB")).get();
      producer.send(new ProducerRecord<>(inTopic, "002", "CA")).get();
      producer.send(new ProducerRecord<>(inTopic, "003", "DE")).get();
      producer.flush();
    }

    String yaml =
        """
        pipeline:
          transforms:
            - type: ReadFromKafka
              name: Ingest
              config:
                bootstrap_servers: "%s"
                topic: "%s"
                auto_offset_reset: earliest
                max_num_records: 3
            - type: Filter
              name: KeepGbCa
              input: Ingest
              config:
                keep: "value == 'GB' || value == 'CA'"
            - type: WriteToKafka
              name: Publish
              input: KeepGbCa
              config:
                bootstrap_servers: "%s"
                topic: "%s"
        """
            .formatted(bootstrap, inTopic, bootstrap, outTopic);

    PipelineSpec spec =
        new PipelineSpec(
            FdpPlanner.API_VERSION,
            "kafka-optin",
            "tenant-a",
            ExecutionMode.BOUNDED,
            DeliverySemantics.AT_LEAST_ONCE,
            new ErrorPolicy("dlq", 0.0, true),
            2,
            yaml,
            Backend.AUTO);

    FdpExecutionPlan plan = new FdpPlanner().plan(spec);
    PipelineResult res = FdpFlinkRuntime.run(plan, FdpKafkaBindings.all(), "[local]", 5_000L);
    assertEquals(PipelineResult.State.DONE, res.waitUntilFinish());

    Properties cProps = new Properties();
    cProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    cProps.put(ConsumerConfig.GROUP_ID_CONFIG, "fdp-k-verify-" + UUID.randomUUID());
    cProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    cProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    cProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

    List<String> received = new ArrayList<>();
    try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(cProps)) {
      consumer.subscribe(List.of(outTopic));
      await()
          .atMost(Duration.ofSeconds(20))
          .pollInterval(Duration.ofMillis(200))
          .untilAsserted(
              () -> {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
                records.forEach(r -> received.add(r.key() + "=" + r.value()));
                assertEquals(List.of("001=GB", "002=CA"), received.stream().sorted().toList());
              });
    }
  }

  @Test
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  void runsBoundedToLatestOffsetsOnFlinkAndSparkAndRejectsUnboundedOnSpark() throws Exception {
    String inTopic = "fdp-k-bounded-in-" + UUID.randomUUID();
    String flinkOut = "fdp-k-bounded-flink-out-" + UUID.randomUUID();
    String sparkOut = "fdp-k-bounded-spark-out-" + UUID.randomUUID();
    String bootstrap = KAFKA.getBootstrapServers();

    Properties aProps = new Properties();
    aProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    try (AdminClient admin = AdminClient.create(aProps)) {
      admin.createTopics(List.of(new NewTopic(inTopic, 3, (short) 1))).all().get();
    }

    Properties pProps = new Properties();
    pProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    pProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    pProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    try (KafkaProducer<String, String> producer = new KafkaProducer<>(pProps)) {
      producer.send(new ProducerRecord<>(inTopic, 0, "p0", "GB")).get();
      producer.send(new ProducerRecord<>(inTopic, 1, "p1", "CA")).get();
      producer.send(new ProducerRecord<>(inTopic, 2, "p2", "US")).get();
      producer.flush();
    }

    String boundedTemplate =
        """
        pipeline:
          transforms:
            - type: ReadFromKafka
              name: Ingest
              config:
                bootstrap_servers: "%s"
                topic: "%s"
                auto_offset_reset: earliest
                bounded_to_latest_offsets: true
            - type: WriteToKafka
              name: Publish
              input: Ingest
              config:
                bootstrap_servers: "%s"
                topic: "%s"
        """;

    // 1. Flink 2.2.1 bounded snapshot (no max_num_records, no max_read_time)
    FdpExecutionPlan flinkPlan =
        new FdpPlanner()
            .plan(
                new PipelineSpec(
                    FdpPlanner.API_VERSION,
                    "kafka-bounded-flink",
                    "tenant-a",
                    ExecutionMode.BOUNDED,
                    DeliverySemantics.AT_LEAST_ONCE,
                    new ErrorPolicy("dlq", 0.0, false),
                    2,
                    boundedTemplate.formatted(bootstrap, inTopic, bootstrap, flinkOut),
                    Backend.AUTO));
    assertEquals(
        PipelineResult.State.DONE,
        FdpFlinkRuntime.run(flinkPlan, FdpKafkaBindings.all(), "[local]", 5_000L)
            .waitUntilFinish());
    assertTopicEquals(bootstrap, flinkOut, List.of("p0=GB", "p1=CA", "p2=US"));

    // 2. Classic Spark 4.2.1 bounded snapshot via KafkaBoundedOffsetSource
    FdpExecutionPlan sparkPlan =
        new FdpPlanner()
            .plan(
                new PipelineSpec(
                    FdpPlanner.API_VERSION,
                    "kafka-bounded-spark",
                    "tenant-a",
                    ExecutionMode.BOUNDED,
                    DeliverySemantics.AT_LEAST_ONCE,
                    new ErrorPolicy("dlq", 0.0, false),
                    2,
                    boundedTemplate.formatted(bootstrap, inTopic, bootstrap, sparkOut),
                    Backend.AUTO));
    assertEquals(
        PipelineResult.State.DONE,
        FdpSparkRuntime.run(sparkPlan, FdpKafkaBindings.all(), "local[2]").waitUntilFinish());
    assertTopicEquals(bootstrap, sparkOut, List.of("p0=GB", "p1=CA", "p2=US"));

    // 3. Spark rejects UNBOUNDED ReadFromKafka cleanly before submission via RunnerCapabilities
    String unboundedYaml =
        """
        pipeline:
          transforms:
            - type: ReadFromKafka
              name: Ingest
              config:
                bootstrap_servers: "%s"
                topic: "%s"
        """
            .formatted(bootstrap, inTopic);
    FdpExecutionPlan unboundedPlan =
        new FdpPlanner()
            .plan(
                new PipelineSpec(
                    FdpPlanner.API_VERSION,
                    "kafka-unbounded-spark",
                    "tenant-a",
                    ExecutionMode.BOUNDED,
                    DeliverySemantics.AT_LEAST_ONCE,
                    new ErrorPolicy("dlq", 0.0, false),
                    2,
                    unboundedYaml,
                    Backend.AUTO));
    IllegalArgumentException rejected =
        assertThrows(
            IllegalArgumentException.class,
            () -> FdpSparkRuntime.optionsFor(unboundedPlan, "local[2]"));
    assertTrue(rejected.getMessage().contains("RUNNER_001"), rejected.getMessage());
  }

  private static void assertTopicEquals(String bootstrap, String topic, List<String> expected) {
    Properties cProps = new Properties();
    cProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    cProps.put(ConsumerConfig.GROUP_ID_CONFIG, "fdp-k-verify-" + UUID.randomUUID());
    cProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    cProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    cProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    List<String> received = new ArrayList<>();
    try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(cProps)) {
      consumer.subscribe(List.of(topic));
      await()
          .atMost(Duration.ofSeconds(20))
          .pollInterval(Duration.ofMillis(200))
          .untilAsserted(
              () -> {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
                records.forEach(r -> received.add(r.key() + "=" + r.value()));
                assertEquals(expected, received.stream().sorted().toList());
              });
    }
  }
}
