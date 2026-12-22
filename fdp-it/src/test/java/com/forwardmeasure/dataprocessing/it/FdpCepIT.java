package com.forwardmeasure.dataprocessing.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.dataprocessing.cep.CepRuleSpec;
import com.forwardmeasure.dataprocessing.cep.FlinkCepNfaCompiler;
import com.forwardmeasure.dataprocessing.cep.FlinkCepNfaCompiler.TransactionEvent;
import com.forwardmeasure.dataprocessing.cep.MatchRecognizeSqlCompiler;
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

/** Phase 2 CEP verification on real Apache Flink 2.2.1 (MATCH_RECOGNIZE SQL compiler + flink-cep NFA). */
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
}
