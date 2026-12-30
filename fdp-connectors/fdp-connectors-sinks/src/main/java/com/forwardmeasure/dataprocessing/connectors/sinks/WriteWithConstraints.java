package com.forwardmeasure.dataprocessing.connectors.sinks;

import com.forwardmeasure.dataprocessing.api.SecretResolver;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.GroupIntoBatches;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.joda.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The sink step: writes schema rows to a sink under the step's {@link SinkConstraints} and returns
 * the refused records as {@link SinkErrors} rows.
 *
 * <ol>
 *   <li><b>Prepare.</b> Each row is counted as received, its id is read, and it is converted to
 *       JSON losslessly ({@link RowJson}). A row with no id, a value with no JSON form, a document
 *       over {@code payload.max_record_bytes}, or a field over its {@code field_limits} is refused
 *       to the error output, never truncated. The row is then keyed to one of {@code writers}
 *       shards: by id with {@code ordering: per_key}, round-robin otherwise.
 *   <li><b>Batch.</b> {@code GroupIntoBatches} per shard on {@code max_records}, {@code max_bytes}
 *       (document bytes) and {@code max_linger}.
 *   <li><b>Write.</b> Each batch waits for a free in-flight slot of its writer (at most {@code
 *       in_flight_per_writer}, one with {@code per_key}), so at most {@code writers x
 *       in_flight_per_writer} batches are in flight. It is then written by {@link
 *       ConstrainedBatchWriter} under its writer's {@link WriterBudget}. A writer with no slot or
 *       no budget blocks the step, which is how backpressure reaches the source.
 * </ol>
 */
public final class WriteWithConstraints extends PTransform<PCollection<Row>, PCollection<Row>> {

  private static final long serialVersionUID = 1L;

  /** The shape of a prepared record between the steps: its id and its JSON document. */
  public static final Schema PREPARED_SCHEMA = SinkRecord.SCHEMA;

  private final String sinkName;
  private final String sinkKind;
  private final SinkConstraints constraints;
  private final SinkWriterFactory writerFactory;
  private final SecretResolver secrets;
  private final SinkClock clock;
  private final String token;

  private WriteWithConstraints(
      String sinkName,
      String sinkKind,
      SinkConstraints constraints,
      SinkWriterFactory writerFactory,
      SecretResolver secrets,
      SinkClock clock) {
    this.sinkName = Objects.requireNonNull(sinkName, "sinkName");
    this.sinkKind = Objects.requireNonNull(sinkKind, "sinkKind");
    this.constraints = Objects.requireNonNull(constraints, "constraints");
    this.writerFactory = Objects.requireNonNull(writerFactory, "writerFactory");
    this.secrets = secrets;
    this.clock = Objects.requireNonNull(clock, "clock");
    this.token = sinkName + "/" + UUID.randomUUID();
  }

  /**
   * The step.
   *
   * @param sinkName the step's name: used in metrics, error rows and failures
   * @param constraints the parsed constraints; {@code constraints.kind()} names the sink kind
   * @param writerFactory the sink kind's writer recipe
   * @param secrets resolves the writer's {@code secret://} references inside {@code @Setup}
   */
  public static WriteWithConstraints of(
      String sinkName,
      SinkConstraints constraints,
      SinkWriterFactory writerFactory,
      SecretResolver secrets) {
    return new WriteWithConstraints(
        sinkName, constraints.kind(), constraints, writerFactory, secrets, SinkClock.SYSTEM);
  }

  /** The same step on another clock (tests). */
  public WriteWithConstraints withClock(SinkClock otherClock) {
    return new WriteWithConstraints(
        sinkName, sinkKind, constraints, writerFactory, secrets, otherClock);
  }

  @Override
  public PCollection<Row> expand(PCollection<Row> input) {
    if (!input.hasSchema()) {
      throw new IllegalArgumentException(
          "WriteWithConstraints '" + sinkName + "' needs schema rows as input");
    }
    Schema schema = input.getSchema();
    RecordFields.IdField id = RecordFields.IdField.compile(sinkName, constraints.idPath(), schema);
    RecordFields.FieldLimits limits =
        RecordFields.FieldLimits.compile(sinkName, constraints.payload().fieldLimits(), schema);

    TupleTag<KV<Integer, Row>> prepared = new TupleTag<>("prepared") {};
    TupleTag<Row> refused = new TupleTag<>("refused") {};
    PCollectionTuple split =
        input.apply(
            "Prepare",
            ParDo.of(new PrepareFn(sinkName, sinkKind, constraints, id, limits, prepared, refused))
                .withOutputTags(prepared, TupleTagList.of(refused)));
    PCollection<KV<Integer, Row>> keyed =
        split.get(prepared).setCoder(KvCoder.of(VarIntCoder.of(), RowCoder.of(PREPARED_SCHEMA)));
    PCollection<Row> refusedRows = split.get(refused).setRowSchema(SinkErrors.SCHEMA);

    SinkConstraints.Batching b = constraints.batching();
    PCollection<KV<Integer, Iterable<Row>>> batches =
        keyed.apply(
            "Batch",
            GroupIntoBatches.<Integer, Row>ofSize(b.maxRecords())
                .withByteSize(b.maxBytes(), new DocumentBytes())
                .withMaxBufferingDuration(
                    org.joda.time.Duration.millis(Math.max(1, b.maxLinger().toMillis()))));

    PCollection<Row> sinkRejected =
        batches
            .apply(
                "Write",
                ParDo.of(
                    new WriteFn(
                        sinkName, sinkKind, token, constraints, writerFactory, secrets, clock)))
            .setRowSchema(SinkErrors.SCHEMA);

    return PCollectionList.of(refusedRows)
        .and(sinkRejected)
        .apply("Rejected", Flatten.pCollections())
        .setRowSchema(SinkErrors.SCHEMA);
  }

  /** Weighs a prepared record by its document bytes, for {@code batching.max_bytes}. */
  static final class DocumentBytes implements SerializableFunction<Row, Long> {
    private static final long serialVersionUID = 1L;

    @Override
    public Long apply(Row row) {
      return (long) SinkRecord.sizeBytes(row);
    }
  }

  /** Shard of an id with {@code per_key}: stable on every JVM (String.hashCode is specified). */
  static int shardOf(String id, int writers) {
    int h = id.hashCode() * 0x9E3779B9;
    return Math.floorMod(h ^ (h >>> 16), writers);
  }

  /** Counters of one step, created in the processing thread. */
  private static final class Counters {
    final String namespace;
    final Counter received;
    final Counter written;
    final Counter rejected;
    final Counter batches;
    final Counter transientRetries;
    final Counter throttledRetries;
    final Counter cuts;
    final Map<String, Counter> byReason = new HashMap<>();

    Counters(String sinkName) {
      namespace = SinkMetrics.namespace(sinkName);
      received = Metrics.counter(namespace, SinkMetrics.RECEIVED);
      written = Metrics.counter(namespace, SinkMetrics.WRITTEN);
      rejected = Metrics.counter(namespace, SinkMetrics.REJECTED);
      batches = Metrics.counter(namespace, SinkMetrics.BATCHES);
      transientRetries = Metrics.counter(namespace, SinkMetrics.RETRIES_TRANSIENT);
      throttledRetries = Metrics.counter(namespace, SinkMetrics.RETRIES_THROTTLED);
      cuts = Metrics.counter(namespace, SinkMetrics.ADAPTIVE_CUTS);
    }

    void rejected(String reason) {
      rejected.inc();
      byReason
          .computeIfAbsent(reason, r -> Metrics.counter(namespace, SinkMetrics.rejectedBy(r)))
          .inc();
    }
  }

  /** Counts, checks, converts and shards each record. */
  static final class PrepareFn extends DoFn<Row, KV<Integer, Row>> {
    private static final long serialVersionUID = 1L;

    private final String sinkName;
    private final String sinkKind;
    private final RecordFields.IdField id;
    private final RecordFields.FieldLimits limits;
    private final long maxRecordBytes;
    private final int writers;
    private final boolean perKey;
    private final boolean hasErrorOutput;
    private final TupleTag<KV<Integer, Row>> prepared;
    private final TupleTag<Row> refused;

    private transient Counters counters;
    private transient int nextShard;

    PrepareFn(
        String sinkName,
        String sinkKind,
        SinkConstraints c,
        RecordFields.IdField id,
        RecordFields.FieldLimits limits,
        TupleTag<KV<Integer, Row>> prepared,
        TupleTag<Row> refused) {
      this.sinkName = sinkName;
      this.sinkKind = sinkKind;
      this.id = id;
      this.limits = limits;
      this.maxRecordBytes = c.payload().maxRecordBytes();
      this.writers = c.concurrency().writers();
      this.perKey = c.ordering() == SinkConstraints.Ordering.PER_KEY;
      this.hasErrorOutput = c.errorOutput() != null;
      this.prepared = prepared;
      this.refused = refused;
    }

    @Setup
    public void setup() {
      counters = new Counters(sinkName);
      nextShard = ThreadLocalRandom.current().nextInt(writers);
    }

    @ProcessElement
    public void process(@Element Row row, MultiOutputReceiver out) {
      counters.received.inc();
      String recordId = id.read(row).orElse(null);
      if (recordId == null) {
        refuse(
            out,
            SinkErrors.MISSING_ID,
            null,
            id.path(),
            "the record has no id at '" + id.path() + "'",
            RowJson.toJsonForError(row));
        return;
      }
      byte[] document;
      try {
        document = RowJson.toJson(row);
      } catch (RowJson.NotRepresentableException ex) {
        refuse(
            out,
            RowJson.NOT_REPRESENTABLE,
            recordId,
            ex.fieldPath(),
            ex.getMessage(),
            RowJson.toJsonForError(row));
        return;
      }
      if (document.length > maxRecordBytes) {
        refuse(
            out,
            SinkErrors.RECORD_TOO_LARGE,
            recordId,
            null,
            "the document is "
                + document.length
                + " bytes; payload.max_record_bytes is "
                + maxRecordBytes,
            new String(document, java.nio.charset.StandardCharsets.UTF_8));
        return;
      }
      if (!limits.isEmpty()) {
        RecordFields.Violation v = limits.check(row).orElse(null);
        if (v != null) {
          refuse(
              out,
              SinkErrors.FIELD_TOO_LONG,
              recordId,
              v.fieldPath(),
              v.detail(),
              new String(document, java.nio.charset.StandardCharsets.UTF_8));
          return;
        }
      }
      int shard;
      if (perKey) {
        shard = shardOf(recordId, writers);
      } else {
        shard = nextShard;
        nextShard = (nextShard + 1) % writers;
      }
      out.get(prepared).output(KV.of(shard, new SinkRecord(recordId, document).row()));
    }

    private void refuse(
        MultiOutputReceiver out,
        String reason,
        String recordId,
        String field,
        String detail,
        String document) {
      counters.rejected(reason);
      if (!hasErrorOutput) {
        throw new SinkWriteFailedException(
            sinkName,
            sinkKind,
            SinkWriteFailedException.Failure.REJECTED_WITHOUT_ERROR_OUTPUT,
            reason,
            0,
            1,
            "Record "
                + recordId
                + " refused at field "
                + field
                + ": "
                + detail
                + ". Declare error_handling.output to carry refused records.",
            null);
      }
      out.get(refused)
          .output(SinkErrors.row(sinkName, sinkKind, reason, recordId, field, detail, document, 0));
    }
  }

  /** Writes batches, at most the writer's in-flight limit at once, and emits sink refusals. */
  static final class WriteFn extends DoFn<KV<Integer, Iterable<Row>>, Row> {
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(WriteFn.class);

    private final String sinkName;
    private final String sinkKind;
    private final String token;
    private final SinkConstraints constraints;
    private final SinkWriterFactory writerFactory;
    private final SecretResolver secrets;
    private final SinkClock clock;
    private final boolean hasErrorOutput;

    private transient SinkWriter writer;
    private transient ShardRegistry.Shard[] shards;
    private transient ExecutorService executor;
    private transient ConstrainedBatchWriter engine;
    private transient Counters counters;
    private transient List<InFlight> inFlight;

    private record InFlight(
        Future<ConstrainedBatchWriter.BatchReport> future,
        Instant timestamp,
        BoundedWindow window) {}

    WriteFn(
        String sinkName,
        String sinkKind,
        String token,
        SinkConstraints constraints,
        SinkWriterFactory writerFactory,
        SecretResolver secrets,
        SinkClock clock) {
      this.sinkName = sinkName;
      this.sinkKind = sinkKind;
      this.token = token;
      this.constraints = constraints;
      this.writerFactory = writerFactory;
      this.secrets = secrets;
      this.clock = clock;
      this.hasErrorOutput = constraints.errorOutput() != null;
    }

    @Setup
    public void setup() {
      writer = writerFactory.open(secrets);
      shards = ShardRegistry.acquire(token, constraints, clock);
      executor =
          Executors.newThreadPerTaskExecutor(
              Thread.ofVirtual().name("fdp-sink-" + sinkName + "-", 0).factory());
      engine = new ConstrainedBatchWriter(sinkName, sinkKind, constraints, writer, clock);
      counters = new Counters(sinkName);
    }

    @StartBundle
    public void startBundle() {
      inFlight = new ArrayList<>();
    }

    @ProcessElement
    public void process(
        @Element KV<Integer, Iterable<Row>> batch,
        @Timestamp Instant timestamp,
        BoundedWindow window,
        OutputReceiver<Row> out)
        throws InterruptedException {
      List<SinkRecord> records = new ArrayList<>();
      for (Row r : batch.getValue()) {
        records.add(SinkRecord.of(r));
      }
      if (records.isEmpty()) {
        return;
      }
      ShardRegistry.Shard shard = shards[batch.getKey()];
      shard.inFlight().acquire();
      Future<ConstrainedBatchWriter.BatchReport> future;
      try {
        future =
            executor.submit(
                () -> {
                  try {
                    return engine.write(shard.budget(), records);
                  } finally {
                    shard.inFlight().release();
                  }
                });
      } catch (RejectedExecutionException ex) {
        shard.inFlight().release();
        throw ex;
      }
      inFlight.add(new InFlight(future, timestamp, window));
      // Emit what has finished in this window now, so refusals do not pile up until the bundle
      // ends. They take this element's timestamp, which is in the same window.
      Iterator<InFlight> it = inFlight.iterator();
      while (it.hasNext()) {
        InFlight f = it.next();
        if (f.future().isDone() && f.window().equals(window)) {
          it.remove();
          account(report(f), r -> out.output(r));
        }
      }
    }

    @FinishBundle
    public void finishBundle(FinishBundleContext ctx) throws InterruptedException {
      RuntimeException failure = null;
      for (InFlight f : inFlight) {
        try {
          ConstrainedBatchWriter.BatchReport report = report(f);
          account(report, r -> ctx.output(r, f.timestamp(), f.window()));
        } catch (RuntimeException ex) {
          if (failure == null) {
            failure = ex;
          } else {
            failure.addSuppressed(ex);
          }
        }
      }
      inFlight.clear();
      if (failure != null) {
        throw failure;
      }
    }

    @Teardown
    public void teardown() {
      if (executor != null) {
        executor.shutdownNow();
        try {
          if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
            LOG.warn("Sink '{}': writes still running 30 s after shutdown", sinkName);
          }
        } catch (InterruptedException ex) {
          Thread.currentThread().interrupt();
          LOG.warn("Sink '{}': interrupted while stopping writes", sinkName, ex);
        }
      }
      if (writer != null) {
        writer.close();
      }
      if (shards != null) {
        ShardRegistry.release(token);
        shards = null;
      }
    }

    private ConstrainedBatchWriter.BatchReport report(InFlight f) throws InterruptedException {
      try {
        return f.future().get();
      } catch (ExecutionException ex) {
        Throwable cause = ex.getCause();
        if (cause instanceof RuntimeException re) {
          throw re;
        }
        if (cause instanceof InterruptedException ie) {
          throw new IllegalStateException(
              "Sink '" + sinkName + "' (" + sinkKind + "): a batch write was interrupted", ie);
        }
        throw new IllegalStateException(
            "Sink '" + sinkName + "' (" + sinkKind + "): a batch write failed", cause);
      }
    }

    private void account(
        ConstrainedBatchWriter.BatchReport report, java.util.function.Consumer<Row> emit) {
      counters.batches.inc();
      counters.written.inc(report.written());
      counters.transientRetries.inc(report.transientRetries());
      counters.throttledRetries.inc(report.throttledRetries());
      counters.cuts.inc(report.adaptiveCuts());
      SinkWriteFailedException unrouted = null;
      for (ConstrainedBatchWriter.Rejection r : report.rejections()) {
        counters.rejected(r.reason());
        if (hasErrorOutput) {
          emit.accept(
              SinkErrors.row(
                  sinkName,
                  sinkKind,
                  r.reason(),
                  r.recordId(),
                  null,
                  r.detail(),
                  r.document(),
                  r.attempts()));
        } else if (unrouted == null) {
          unrouted =
              new SinkWriteFailedException(
                  sinkName,
                  sinkKind,
                  SinkWriteFailedException.Failure.REJECTED_WITHOUT_ERROR_OUTPUT,
                  r.reason(),
                  r.attempts(),
                  report.rejections().size(),
                  "The sink refused record "
                      + r.recordId()
                      + ": "
                      + r.detail()
                      + ". Declare error_handling.output to carry refused records.",
                  null);
        }
      }
      if (unrouted != null) {
        throw unrouted;
      }
    }
  }
}
