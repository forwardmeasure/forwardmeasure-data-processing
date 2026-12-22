package com.forwardmeasure.dataprocessing.cep;

import java.util.Objects;

/**
 * Default Phase 2 CEP backend: compiles a validated {@link CepRuleSpec} into injection-proof Flink
 * SQL {@code MATCH_RECOGNIZE}. Identifiers are strictly allowlist-checked by {@link CepRuleSpec};
 * numeric bounds are formatted directly as validated numeric literals (no raw user SQL strings).
 */
public final class MatchRecognizeSqlCompiler {

  private MatchRecognizeSqlCompiler() {}

  public static String compileStructuringQuery(CepRuleSpec spec) {
    Objects.requireNonNull(spec, "spec");
    long withinSeconds = spec.within().toSeconds();
    if (withinSeconds < 1) {
      throw new IllegalArgumentException("MATCH_RECOGNIZE within must be >= 1 second");
    }
    String table = spec.sourceTable();
    String key = spec.partitionKeyField();
    String order = spec.orderByField();
    String country = spec.crossBorderField();

    return """
        SELECT
          %s AS account_id,
          match_start,
          match_end,
          tx_count,
          total_amount,
          cross_border_country
        FROM %s
        MATCH_RECOGNIZE (
          PARTITION BY %s
          ORDER BY %s
          MEASURES
            FIRST(SMALL_TX.%s) AS match_start,
            CROSS_BORDER.%s AS match_end,
            COUNT(SMALL_TX.amount) AS tx_count,
            SUM(SMALL_TX.amount) + CROSS_BORDER.amount AS total_amount,
            CROSS_BORDER.%s AS cross_border_country
          ONE ROW PER MATCH
          AFTER MATCH SKIP PAST LAST ROW
          PATTERN (SMALL_TX{%d,%d} CROSS_BORDER) WITHIN INTERVAL '%d' SECOND
          DEFINE
            SMALL_TX AS SMALL_TX.amount >= %s AND SMALL_TX.amount < %s,
            CROSS_BORDER AS CROSS_BORDER.%s <> FIRST(SMALL_TX.%s)
        )
        """
        .formatted(
            key,
            table,
            key,
            order,
            order,
            order,
            country,
            spec.minSmallEvents(),
            spec.maxSmallEvents(),
            withinSeconds,
            Double.toString(spec.minAmount()),
            Double.toString(spec.maxAmount()),
            country,
            country);
  }
}
