package com.forwardmeasure.dataprocessing.connectors.sinks;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.dataprocessing.api.StepSettings;
import com.forwardmeasure.dataprocessing.api.steps.SinkTarget;
import com.forwardmeasure.dataprocessing.api.steps.WriteWithConstraintsConfig;
import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * The constraints of one {@code WriteWithConstraints} step, parsed and checked from its YAML {@code
 * config}. Every block rejects keys it does not know, so a misspelt constraint fails the plan
 * instead of being ignored.
 *
 * <pre>
 * sink:        {kind: opensearch, id: uid, ...kind's own keys}
 * payload:     {max_record_bytes: 1048576, field_limits: {"names[].value": {max_length: 4096}}}
 * batching:    {max_records: 1000, max_bytes: 8388608, max_linger: PT1S}
 * concurrency: {writers: 8, in_flight_per_writer: 2}
 * rate:        {records_per_second: 20000, bytes_per_second: 50000000}
 * adaptive:    {on: [429, 503, es_rejected_execution], decrease: 0.5, recover_per_second: 0.05,
 *               honour_retry_after: true, min_fraction: 0.01}
 * retry:       {initial: PT1S, multiplier: 2, max_attempts: 10}
 * ordering:    none | per_key
 * delivery:    at_least_once_idempotent
 * error_handling: {output: rejected_by_sink}
 * </pre>
 */
public record SinkConstraints(
    String kind,
    String idPath,
    Batching batching,
    Concurrency concurrency,
    Rate rate,
    Adaptive adaptive,
    Retry retry,
    Payload payload,
    Ordering ordering,
    Delivery delivery,
    String errorOutput)
    implements Serializable {

  private static final long serialVersionUID = 1L;

  /** Batching on {@code GroupIntoBatches}: whichever limit is reached first closes a batch. */
  public record Batching(long maxRecords, long maxBytes, Duration maxLinger)
      implements Serializable {}

  /**
   * A fixed number of writers (shards), each with at most {@code inFlightPerWriter} batches being
   * written at once.
   */
  public record Concurrency(int writers, int inFlightPerWriter) implements Serializable {}

  /**
   * The sink's whole budget; each writer gets {@code 1 / writers} of it. {@code bytesPerSecond} is
   * null when no byte budget is set.
   */
  public record Rate(double recordsPerSecond, Double bytesPerSecond) implements Serializable {

    public double recordsPerWriter(int writers) {
      return recordsPerSecond / writers;
    }

    public Double bytesPerWriter(int writers) {
      return bytesPerSecond == null ? null : bytesPerSecond / writers;
    }
  }

  /**
   * Additive-increase / multiplicative-decrease of each writer's budget. On a signal in {@code on}
   * the budget fraction is multiplied by {@code decrease} (never below {@code minFraction}); it
   * then grows back by {@code recoverPerSecond} of the full budget per second.
   */
  public record Adaptive(
      List<String> on,
      double decrease,
      double recoverPerSecond,
      double minFraction,
      boolean honourRetryAfter)
      implements Serializable {

    /**
     * True when the sink's signal is one of {@code on}. A configured name also matches the sink's
     * {@code <name>_exception} (so {@code es_rejected_execution} matches OpenSearch's {@code
     * es_rejected_execution_exception}).
     */
    public boolean triggeredBy(Set<String> signals) {
      for (String signal : signals) {
        for (String token : on) {
          if (signal.equals(token) || signal.equals(token + "_exception")) {
            return true;
          }
        }
      }
      return false;
    }
  }

  /** Retry of transient failures only. {@code maxAttempts} counts every attempt, the first too. */
  public record Retry(Duration initial, double multiplier, int maxAttempts)
      implements Serializable {

    /** Back-off before the next attempt, after {@code failures} failed attempts (1-based). */
    public Duration backoffAfter(int failures) {
      double factor = Math.pow(multiplier, Math.max(0, failures - 1));
      double nanos = initial.toNanos() * factor;
      if (nanos >= Long.MAX_VALUE) {
        return Duration.ofNanos(Long.MAX_VALUE);
      }
      return Duration.ofNanos((long) nanos);
    }
  }

  /** One field limit: the path, and the largest length in characters or bytes it may have. */
  public record FieldLimit(String path, Integer maxLength, Integer maxBytes)
      implements Serializable {}

  /** Payload limits. Records over a limit are refused, never truncated. */
  public record Payload(long maxRecordBytes, List<FieldLimit> fieldLimits)
      implements Serializable {}

  /** Write ordering. */
  public enum Ordering {
    /** No ordering between writes. Records are spread over the writers round-robin. */
    NONE,
    /**
     * Writes for one id are serialised: records are sharded by id, and each writer has one batch in
     * flight at a time.
     */
    PER_KEY
  }

  /** Delivery guarantee. */
  public enum Delivery {
    /** Every record is written at least once; writes are keyed by id, so a rewrite is harmless. */
    AT_LEAST_ONCE_IDEMPOTENT
  }

  /**
   * The number of batches a writer may have in flight: {@code in_flight_per_writer}, or one with
   * {@code ordering: per_key}, since two batches of one writer in flight together could reorder
   * writes for one id.
   */
  public int effectiveInFlightPerWriter() {
    return ordering == Ordering.PER_KEY ? 1 : concurrency.inFlightPerWriter();
  }

  /** Parses and checks {@code config}, a WriteWithConstraintsConfig (fdp-steps.yaml). */
  public static SinkConstraints parse(String sinkName, JsonNode config) {
    try {
      if (config == null) throw new IllegalArgumentException("a config is required");
      WriteWithConstraintsConfig settings =
          StepSettings.read(config, WriteWithConstraintsConfig.class);
      if (!settings.sink().isObject())
        throw new IllegalArgumentException(
            ContractJson.name(WriteWithConstraintsConfig::sink) + " must be a mapping");
      SinkTarget target = ContractJson.readKnown(settings.sink(), SinkTarget.class);
      com.forwardmeasure.dataprocessing.api.steps.Batching b = settings.batching();
      Batching batching = new Batching(b.maxRecords(), b.maxBytes(), Duration.parse(b.maxLinger()));
      var c = settings.concurrency();
      Concurrency concurrency =
          new Concurrency(c.writers(), c.inFlightPerWriter() == null ? 1 : c.inFlightPerWriter());
      var r = settings.rate();
      Rate rate = new Rate(r.recordsPerSecond(), r.bytesPerSecond());
      return new SinkConstraints(
          target.kind().trim(),
          target.id().trim(),
          batching,
          concurrency,
          rate,
          adaptive(settings.adaptive()),
          retry(settings.retry()),
          payload(settings.payload(), batching),
          settings.ordering() == WriteWithConstraintsConfig.Ordering.PER_KEY
              ? Ordering.PER_KEY
              : Ordering.NONE,
          Delivery.AT_LEAST_ONCE_IDEMPOTENT,
          settings.errorHandling() == null ? null : settings.errorHandling().output());
    } catch (IllegalArgumentException invalid) {
      throw new IllegalArgumentException(
          "WriteWithConstraints '" + sinkName + "': " + invalid.getMessage(), invalid);
    }
  }

  /** The {@code sink:} block without the engine's members, for the {@link SinkKind}. */
  public static ObjectNode kindConfig(JsonNode config) {
    JsonNode sink = StepSettings.read(config, WriteWithConstraintsConfig.class).sink();
    ObjectNode copy = ((ObjectNode) sink).deepCopy();
    ContractJson.names(SinkTarget.class).forEach(copy::remove);
    return copy;
  }

  /**
   * A sink kind's own settings, {@code type} as fdp-steps.yaml describes it, from the {@code sink:}
   * block without the engine's members ({@link #kindConfig}).
   */
  public static <T> T kindSettings(String sinkName, JsonNode kindConfig, Class<T> type) {
    try {
      return StepSettings.read(kindConfig, type);
    } catch (IllegalArgumentException invalid) {
      throw new IllegalArgumentException(
          "WriteWithConstraints '"
              + sinkName
              + "': "
              + ContractJson.name(WriteWithConstraintsConfig::sink)
              + ": "
              + invalid.getMessage(),
          invalid);
    }
  }

  /** Left out: on 429, 503 and es_rejected_execution; decrease 0.5, recover 0.05, min 0.01. */
  private static Adaptive adaptive(com.forwardmeasure.dataprocessing.api.steps.Adaptive a) {
    List<String> on = List.of("429", "503", "es_rejected_execution");
    if (a == null) return new Adaptive(on, 0.5, 0.05, 0.01, true);
    // An absent list is read as an empty one: either keeps the default statuses.
    if (a.on() != null && !a.on().isEmpty()) {
      Set<String> given = new LinkedHashSet<>();
      for (JsonNode token : a.on()) given.add(token.asText().trim().toLowerCase(Locale.ROOT));
      on = List.copyOf(given);
    }
    return new Adaptive(
        on,
        a.decrease() == null ? 0.5 : a.decrease(),
        a.recoverPerSecond() == null ? 0.05 : a.recoverPerSecond(),
        a.minFraction() == null ? 0.01 : a.minFraction(),
        a.honourRetryAfter() == null || a.honourRetryAfter());
  }

  /** Left out: initial PT1S, multiplier 2, ten attempts. */
  private static Retry retry(com.forwardmeasure.dataprocessing.api.steps.Retry r) {
    if (r == null) return new Retry(Duration.ofSeconds(1), 2, 10);
    return new Retry(
        r.initial() == null ? Duration.ofSeconds(1) : Duration.parse(r.initial()),
        r.multiplier() == null ? 2 : r.multiplier(),
        r.maxAttempts() == null ? 10 : r.maxAttempts());
  }

  /** Left out, a record may be as large as a batch. */
  private static Payload payload(
      com.forwardmeasure.dataprocessing.api.steps.Payload p, Batching batching) {
    if (p == null) return new Payload(batching.maxBytes(), List.of());
    String maxRecordBytes =
        ContractJson.name(com.forwardmeasure.dataprocessing.api.steps.Payload::maxRecordBytes);
    long max = p.maxRecordBytes() == null ? batching.maxBytes() : p.maxRecordBytes();
    if (max < 1) throw new IllegalArgumentException(maxRecordBytes + " must be greater than 0");
    if (max > batching.maxBytes())
      throw new IllegalArgumentException(
          maxRecordBytes
              + " ("
              + max
              + ") must not exceed "
              + ContractJson.name(com.forwardmeasure.dataprocessing.api.steps.Batching::maxBytes)
              + " ("
              + batching.maxBytes()
              + "): a record must fit in a batch");
    List<FieldLimit> limits = new ArrayList<>();
    if (p.fieldLimits() != null)
      p.fieldLimits()
          .forEach(
              (path, limit) ->
                  limits.add(new FieldLimit(path, limit.maxLength(), limit.maxBytes())));
    return new Payload(max, List.copyOf(limits));
  }
}
