package com.forwardmeasure.dataprocessing.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.dataprocessing.api.Backend;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ErrorPolicy;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.cep.CepRuleSpec;
import com.forwardmeasure.dataprocessing.cep.FdpCepYamlBridge;
import com.forwardmeasure.dataprocessing.cep.FlinkCepNfaCompiler;
import com.forwardmeasure.dataprocessing.cep.FlinkCepNfaCompiler.TransactionEvent;
import com.forwardmeasure.dataprocessing.cep.GenericSequenceRuleSpec;
import com.forwardmeasure.dataprocessing.cep.MatchRecognizeSqlCompiler;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.cep.CEP;
import org.apache.flink.cep.PatternSelectFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;

/**
 * Phase 2 CEP verification on real Apache Flink 2.2.1 (MATCH_RECOGNIZE SQL compiler + flink-cep
 * NFA).
 */
class FdpCepIT {

  @Test
  void compilesInjectionProofMatchRecognizeSqlAndDeterministicCloudEventId() {
    CepRuleSpec spec =
        new CepRuleSpec(
            "structuring-v1",
            "1.0.0",
            "transactions",
            "account_id",
            "event_time",
            Duration.ofMinutes(15),
            1000,
            3,
            10,
            8000.0,
            10000.0,
            "country");

    String sql = MatchRecognizeSqlCompiler.compileStructuringQuery(spec);
    assertTrue(sql.contains("MATCH_RECOGNIZE"));
    assertTrue(sql.contains("PATTERN (SMALL_TX{3,10} CROSS_BORDER) WITHIN INTERVAL '900' SECOND"));
    assertTrue(sql.contains("AFTER MATCH SKIP PAST LAST ROW"));

    String id1 = spec.cloudEventId("acct-1", Instant.EPOCH, Instant.EPOCH.plusSeconds(120));
    String id2 = spec.cloudEventId("acct-1", Instant.EPOCH, Instant.EPOCH.plusSeconds(120));
    assertEquals(id1, id2);
    assertEquals(64, id1.length());

    // Reject SQL-injection attempt in identifier
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new CepRuleSpec(
                "bad",
                "1.0",
                "tx; DROP TABLE users;--",
                "account_id",
                "event_time",
                Duration.ofMinutes(5),
                100,
                2,
                5,
                100,
                500,
                "country"));
  }

  @Test
  void executesNativeFlink22CepPatternAndDetectsRapidStructuringAlert() throws Exception {
    CepRuleSpec spec =
        new CepRuleSpec(
            "structuring-nfa",
            "1.0.0",
            "transactions",
            "account_id",
            "event_time",
            Duration.ofMinutes(15),
            500,
            3,
            5,
            8000.0,
            10000.0,
            "country");

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);

    long base = 1_700_000_000_000L;
    List<TransactionEvent> input =
        List.of(
            new TransactionEvent("acct-1", 9000, "US", base + 1_000),
            new TransactionEvent("acct-1", 8500, "US", base + 2_000),
            new TransactionEvent("acct-1", 9200, "US", base + 3_000),
            new TransactionEvent("acct-1", 9500, "GB", base + 4_000), // matches!
            new TransactionEvent("acct-2", 9000, "US", base + 1_000),
            new TransactionEvent("acct-2", 8500, "US", base + 2_000)); // incomplete (only 2)

    DataStream<TransactionEvent> stream =
        env.fromData(input)
            .assignTimestampsAndWatermarks(
                WatermarkStrategy.<TransactionEvent>forMonotonousTimestamps()
                    .withTimestampAssigner((e, ts) -> e.eventTimeMs()))
            .keyBy(TransactionEvent::accountId);

    List<String> alerts = new ArrayList<>();
    CEP.pattern(stream, FlinkCepNfaCompiler.compilePattern(spec))
        .select(
            (PatternSelectFunction<TransactionEvent, String>)
                match -> {
                  List<TransactionEvent> smalls = match.get("small_tx");
                  TransactionEvent cross = match.get("cross_border").get(0);
                  return cross.accountId() + ":" + smalls.size() + "->" + cross.country();
                })
        .executeAndCollect()
        .forEachRemaining(alerts::add);

    assertEquals(List.of("acct-1:3->GB"), alerts);
  }

  @Test
  void compilesYamlDetectPatternThroughBridgeAndExecutesOnFlink22() throws Exception {
    String yaml =
        """
        pipeline:
          transforms:
            - type: Create
              name: Tx
              config:
                elements:
                  - {account_id: "a1", amount: 9000, country: "US"}
            - type: DetectPattern
              name: StructuringRule
              input: Tx
              config:
                rule_id: "yaml-structuring-v1"
                rule_version: "1.0.0"
                within: "15m"
                max_states_per_key: 500
                min_amount: 8000
                max_amount: 10000
                steps:
                  - name: small_tx
                    quantifier: {min: 2, max: 5}
        """;

    PipelineSpec apiSpec =
        new PipelineSpec(
            FdpPlanner.API_VERSION,
            "cep-yaml-e2e",
            "tenant-a",
            ExecutionMode.CONTINUOUS,
            DeliverySemantics.AT_LEAST_ONCE,
            new ErrorPolicy("dlq", 0.0, false),
            1,
            yaml,
            Backend.AUTO);
    FdpExecutionPlan plan = new FdpPlanner().plan(apiSpec);
    assertTrue(plan.containsCep());
    assertTrue(FdpCepYamlBridge.compileSqlFromPlan(plan).contains("WITHIN INTERVAL '900' SECOND"));

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    long base = 1_700_000_000_000L;
    DataStream<TransactionEvent> stream =
        env.fromData(
                List.of(
                    new TransactionEvent("a1", 8500, "US", base + 1_000),
                    new TransactionEvent("a1", 9100, "US", base + 2_000),
                    new TransactionEvent("a1", 9400, "DE", base + 3_000)))
            .assignTimestampsAndWatermarks(
                WatermarkStrategy.<TransactionEvent>forMonotonousTimestamps()
                    .withTimestampAssigner((e, ts) -> e.eventTimeMs()))
            .keyBy(TransactionEvent::accountId);

    List<String> alerts = new ArrayList<>();
    CEP.pattern(stream, FdpCepYamlBridge.compileNfaFromPlan(plan))
        .select(
            (PatternSelectFunction<TransactionEvent, String>)
                match ->
                    match.get("cross_border").get(0).accountId()
                        + ":"
                        + match.get("cross_border").get(0).country())
        .executeAndCollect()
        .forEachRemaining(alerts::add);
    assertEquals(List.of("a1:DE"), alerts);
  }

  @Test
  void executesGeneralizedMultiStepSequenceAndEmitsDeterministicCloudEvent() throws Exception {
    String yaml =
        """
        pipeline:
          transforms:
            - type: Create
              name: Events
              config:
                elements:
                  - {account_id: "u1", kind: "login_fail", amount: 0}
            - type: DetectPattern
              name: AccountTakeover
              input: Events
              config:
                rule_id: "ato-v1"
                rule_version: "2.0.0"
                partition_key: "account_id"
                within: "5m"
                max_states_per_key: 200
                steps:
                  - name: fail_login
                    quantifier: {min: 2, max: 3}
                    where: {field: "kind", op: "eq", value: "login_fail"}
                  - name: large_transfer
                    quantifier: {min: 1, max: 1}
                    where: {field: "amount", op: "gte", value: "5000"}
        """;
    PipelineSpec apiSpec =
        new PipelineSpec(
            FdpPlanner.API_VERSION,
            "cep-generic-seq",
            "tenant-a",
            ExecutionMode.CONTINUOUS,
            DeliverySemantics.AT_LEAST_ONCE,
            new ErrorPolicy("dlq", 0.0, false),
            1,
            yaml,
            Backend.AUTO);
    FdpExecutionPlan plan = new FdpPlanner().plan(apiSpec);
    GenericSequenceRuleSpec rule = FdpCepYamlBridge.genericFromPlan(plan);

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    long base = 1_700_000_000_000L;
    List<Map<String, Object>> events =
        List.of(
            Map.of("account_id", "u1", "kind", "login_fail", "amount", 0, "ts", base + 1_000),
            Map.of("account_id", "u1", "kind", "login_fail", "amount", 0, "ts", base + 2_000),
            Map.of("account_id", "u1", "kind", "wire", "amount", 7500, "ts", base + 3_000),
            Map.of("account_id", "u2", "kind", "login_fail", "amount", 0, "ts", base + 1_000),
            Map.of("account_id", "u2", "kind", "wire", "amount", 9000, "ts", base + 2_000));

    DataStream<Map<String, Object>> stream =
        env.fromData(events)
            .assignTimestampsAndWatermarks(
                WatermarkStrategy.<Map<String, Object>>forMonotonousTimestamps()
                    .withTimestampAssigner((e, ts) -> ((Number) e.get("ts")).longValue()))
            .keyBy(e -> String.valueOf(e.get("account_id")));

    List<String> cloudEvents = new ArrayList<>();
    CEP.pattern(stream, rule.compilePattern())
        .select(
            (PatternSelectFunction<Map<String, Object>, String>)
                match -> {
                  String key = String.valueOf(match.get("large_transfer").get(0).get("account_id"));
                  Instant start =
                      Instant.ofEpochMilli(
                          ((Number) match.get("fail_login").get(0).get("ts")).longValue());
                  Instant end =
                      Instant.ofEpochMilli(
                          ((Number) match.get("large_transfer").get(0).get("ts")).longValue());
                  return rule.toCloudEventJson(key, start, end, match);
                })
        .executeAndCollect()
        .forEachRemaining(cloudEvents::add);

    assertEquals(1, cloudEvents.size());
    var ce = new com.fasterxml.jackson.databind.ObjectMapper().readTree(cloudEvents.get(0));
    assertEquals("1.0", ce.path("specversion").asText());
    assertEquals("com.forwardmeasure.cep.match", ce.path("type").asText());
    assertEquals("u1", ce.path("subject").asText());
    assertEquals(64, ce.path("id").asText().length());
  }
}
