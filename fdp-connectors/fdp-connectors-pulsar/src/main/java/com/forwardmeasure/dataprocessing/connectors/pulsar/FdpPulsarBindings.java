package com.forwardmeasure.dataprocessing.connectors.pulsar;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.dataprocessing.api.RunnerEnvironment;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.function.Supplier;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.SchemaConverter;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingDescriptor;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.io.pulsar.PulsarIO;
import org.apache.beam.sdk.io.pulsar.PulsarMessage;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminBuilder;
import org.apache.pulsar.client.api.AuthenticationFactory;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Reader;

/**
 * Default Apache Pulsar bindings for FDS-NG:
 *
 * <ul>
 *   <li>{@code ReadFromPulsar}: backed by Apache Beam {@link PulsarIO#read()} (supports {@code
 *       service_url}, {@code admin_url}, {@code topic}, {@code start_timestamp_ms}, {@code
 *       end_timestamp_ms}, {@code bounded_to_latest}).
 *   <li>{@code WriteToPulsar}: writes UTF-8 message payloads (keyed when a {@code key} field is
 *       present) using {@link PulsarClient} inside a clean {@link DoFn} lifecycle so both batch and
 *       streaming Flink 2.2 jobs work uniformly without relying on {@code flink-connector-pulsar}
 *       (which has no Flink 2.x release yet).
 * </ul>
 */
public final class FdpPulsarBindings {

  private FdpPulsarBindings() {}

  public static Map<String, NodeBinding> all() {
    Map<String, NodeBinding> map = new LinkedHashMap<>();
    NodeBinding read = readFromPulsar();
    NodeBinding write = writeToPulsar();
    map.put(read.descriptor().yamlType(), read);
    map.put(write.descriptor().yamlType(), write);
    return map;
  }

  public static NodeBinding readFromPulsar() {
    BindingDescriptor desc =
        new BindingDescriptor(
            "ReadFromPulsar", "fdp.pulsar.read", "1.0.0", true, false, true, "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        JsonNode cfg = node.config();
        String serviceUrl = cfg.path("service_url").asText("");
        String topic = cfg.path("topic").asText("");
        if (serviceUrl.isBlank() || topic.isBlank()) {
          throw new IllegalArgumentException(
              "ReadFromPulsar requires non-blank 'service_url' and 'topic' at " + node.nodeId());
        }

        Schema outSchema = SchemaConverter.toBeamSchema(node.outputs().get("main").schema());
        boolean boundedByCount =
            cfg.has("max_num_records") && cfg.get("max_num_records").canConvertToLong();
        boolean boundedToLatest = cfg.path("bounded_to_latest").asBoolean(false);
        if (boundedByCount || boundedToLatest) {
          long maxRecords =
              boundedByCount ? cfg.get("max_num_records").longValue() : Long.MAX_VALUE;
          int pollMs =
              cfg.has("polling_timeout_ms") && cfg.get("polling_timeout_ms").canConvertToInt()
                  ? cfg.get("polling_timeout_ms").intValue()
                  : 5_000;
          PCollection<Row> rows =
              pipeline
                  .apply(
                      node.beamLabel() + "/Seed", org.apache.beam.sdk.transforms.Create.of(topic))
                  .apply(
                      node.beamLabel() + "/BoundedRead",
                      ParDo.of(
                          new PulsarBoundedReadDoFn(serviceUrl, maxRecords, pollMs, outSchema)))
                  .setRowSchema(outSchema);
          return Map.of("main", rows);
        }

        PulsarIO.Read<PulsarMessage> read =
            PulsarIO.read()
                .withClientUrl(serviceUrl)
                .withPulsarClient(FdpPulsarBindings::buildPulsarClientUnchecked)
                .withTopic(topic)
                .withPublishTime();
        String adminUrl = cfg.path("admin_url").asText("");
        if (!adminUrl.isBlank()) {
          read =
              read.withAdminUrl(adminUrl)
                  .withPulsarAdmin(FdpPulsarBindings::buildPulsarAdminUnchecked);
        }
        if (cfg.has("start_timestamp_ms") && cfg.get("start_timestamp_ms").canConvertToLong()) {
          read = read.withStartTimestamp(cfg.get("start_timestamp_ms").longValue());
        }
        if (cfg.has("end_timestamp_ms") && cfg.get("end_timestamp_ms").canConvertToLong()) {
          read = read.withEndTimestamp(cfg.get("end_timestamp_ms").longValue());
        }
        if (cfg.has("polling_timeout_ms") && cfg.get("polling_timeout_ms").canConvertToLong()) {
          read = read.withConsumerPollingTimeout(cfg.get("polling_timeout_ms").longValue());
        }

        PCollection<Row> rows =
            pipeline
                .apply(node.beamLabel() + "/PulsarRead", read)
                .apply(node.beamLabel() + "/ToRow", ParDo.of(new PulsarMessageToRowDoFn(outSchema)))
                .setRowSchema(outSchema);
        return Map.of("main", rows);
      }
    };
  }

  public static NodeBinding writeToPulsar() {
    BindingDescriptor desc =
        new BindingDescriptor(
            "WriteToPulsar", "fdp.pulsar.write", "1.0.0", false, true, true, "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        JsonNode cfg = node.config();
        String serviceUrl = cfg.path("service_url").asText("");
        String topic = cfg.path("topic").asText("");
        if (serviceUrl.isBlank() || topic.isBlank()) {
          throw new IllegalArgumentException(
              "WriteToPulsar requires non-blank 'service_url' and 'topic' at " + node.nodeId());
        }
        PCollection<Row> in = inputs.values().iterator().next();
        in.apply(
            node.beamLabel() + "/PulsarWrite", ParDo.of(new PulsarWriteDoFn(serviceUrl, topic)));
        return Map.of();
      }
    };
  }

  private static final class PulsarBoundedReadDoFn extends DoFn<String, Row> {
    private final String serviceUrl;
    private final long maxRecords;
    private final int pollTimeoutMs;
    private final Schema outSchema;

    PulsarBoundedReadDoFn(String serviceUrl, long maxRecords, int pollTimeoutMs, Schema outSchema) {
      this.serviceUrl = serviceUrl;
      this.maxRecords = maxRecords;
      this.pollTimeoutMs = pollTimeoutMs;
      this.outSchema = outSchema;
    }

    @ProcessElement
    public void process(@Element String topic, OutputReceiver<Row> out) throws java.io.IOException {
      try (PulsarClient client = buildPulsarClient(serviceUrl);
          Reader<byte[]> reader =
              client.newReader().topic(topic).startMessageId(MessageId.earliest).create()) {
        long readCount = 0;
        while (readCount < maxRecords && reader.hasMessageAvailable()) {
          Message<byte[]> message =
              reader.readNext(pollTimeoutMs, java.util.concurrent.TimeUnit.MILLISECONDS);
          if (message == null) {
            break;
          }
          out.output(toRow(outSchema, message.getKey(), message.getValue()));
          readCount++;
        }
      }
    }
  }

  private static Row toRow(Schema outSchema, String msgKey, byte[] payload) {
    String text = payload == null ? "" : new String(payload, StandardCharsets.UTF_8);
    if (outSchema.hasField("key") && outSchema.hasField("value")) {
      return Row.withSchema(outSchema).addValues(msgKey == null ? "" : msgKey, text).build();
    }
    return Row.withSchema(outSchema).addValues(text).build();
  }

  private static final class PulsarMessageToRowDoFn extends DoFn<PulsarMessage, Row> {
    private final Schema outSchema;

    PulsarMessageToRowDoFn(Schema outSchema) {
      this.outSchema = outSchema;
    }

    @ProcessElement
    public void process(@Element PulsarMessage message, OutputReceiver<Row> out) {
      out.output(toRow(outSchema, message.getKey(), message.getValue()));
    }
  }

  private static final class PulsarWriteDoFn extends DoFn<Row, Void> {
    private final String serviceUrl;
    private final String topic;
    private transient PulsarClient client;
    private transient Producer<byte[]> producer;

    PulsarWriteDoFn(String serviceUrl, String topic) {
      this.serviceUrl = serviceUrl;
      this.topic = topic;
    }

    @Setup
    public void setup() throws PulsarClientException {
      this.client = buildPulsarClient(serviceUrl);
      this.producer = client.newProducer().topic(topic).create();
    }

    @ProcessElement
    public void process(@Element Row row) throws PulsarClientException {
      String payload;
      String key = null;
      if (row.getSchema().hasField("key") && row.getSchema().hasField("value")) {
        Object k = row.getValue("key");
        Object v = row.getValue("value");
        key = k == null ? null : k.toString();
        payload = v == null ? "" : v.toString();
      } else if (row.getSchema().hasField("value")) {
        Object v = row.getValue("value");
        payload = v == null ? "" : v.toString();
      } else {
        payload = row.toString();
      }
      var msg = producer.newMessage().value(payload.getBytes(StandardCharsets.UTF_8));
      if (key != null && !key.isEmpty()) {
        msg.key(key);
      }
      msg.send();
    }

    @Teardown
    public void teardown() throws PulsarClientException {
      if (producer != null) {
        producer.close();
      }
      if (client != null) {
        client.close();
      }
    }
  }

  /**
   * Builds a {@link PulsarClient} with reloadable file-mounted JWT authentication when {@code
   * FDP_PULSAR_AUTH_TOKEN_FILE} (or inline {@code FDP_PULSAR_AUTH_TOKEN}) is set in the runner
   * environment and {@code serviceUrl} targets the configured platform Pulsar host (preventing
   * platform token exfiltration to untrusted hosts specified in a pipeline), plus optional TLS CA
   * trust bundle via {@code FDP_PULSAR_TLS_TRUST_CERTS_FILE_PATH}.
   */
  public static PulsarClient buildPulsarClient(String serviceUrl) throws PulsarClientException {
    return buildPulsarClient(
        serviceUrl,
        System.getenv(RunnerEnvironment.PULSAR_AUTH_TOKEN_FILE),
        System.getenv(RunnerEnvironment.PULSAR_AUTH_TOKEN),
        System.getenv(RunnerEnvironment.PULSAR_TLS_TRUST_CERTS_FILE_PATH),
        System.getenv(RunnerEnvironment.PULSAR_SERVICE_URL));
  }

  static PulsarClient buildPulsarClient(
      String serviceUrl, String authTokenFile, String authToken, String tlsTrustCertsFilePath)
      throws PulsarClientException {
    return buildPulsarClient(serviceUrl, authTokenFile, authToken, tlsTrustCertsFilePath, null);
  }

  static PulsarClient buildPulsarClient(
      String serviceUrl,
      String authTokenFile,
      String authToken,
      String tlsTrustCertsFilePath,
      String platformServiceUrl)
      throws PulsarClientException {
    ClientBuilder builder = PulsarClient.builder().serviceUrl(serviceUrl);
    if (shouldAttachPlatformToken(serviceUrl, platformServiceUrl)) {
      if (authTokenFile != null && !authTokenFile.isBlank()) {
        Supplier<String> supplier = reloadableTokenSupplier(Path.of(authTokenFile.trim()));
        try {
          supplier.get();
        } catch (RuntimeException unreadable) {
          throw new PulsarClientException(
              "Failed reading FDP Pulsar JWT token file " + authTokenFile, unreadable);
        }
        builder.authentication(AuthenticationFactory.token(supplier));
      } else if (authToken != null && !authToken.isBlank()) {
        builder.authentication(AuthenticationFactory.token(authToken.trim()));
      }
    }
    if (tlsTrustCertsFilePath != null && !tlsTrustCertsFilePath.isBlank()) {
      builder.tlsTrustCertsFilePath(tlsTrustCertsFilePath.trim());
    }
    return builder.build();
  }

  /**
   * Builds a {@link PulsarAdmin} for Beam {@link PulsarIO.Read} backlog estimation using the same
   * reloadable file-mounted JWT token supplier and platform host scope (Codex N10).
   */
  public static PulsarAdmin buildPulsarAdmin(String adminUrl) throws PulsarClientException {
    return buildPulsarAdmin(
        adminUrl,
        System.getenv(RunnerEnvironment.PULSAR_AUTH_TOKEN_FILE),
        System.getenv(RunnerEnvironment.PULSAR_AUTH_TOKEN),
        System.getenv(RunnerEnvironment.PULSAR_TLS_TRUST_CERTS_FILE_PATH),
        System.getenv(RunnerEnvironment.PULSAR_SERVICE_URL));
  }

  static PulsarAdmin buildPulsarAdmin(
      String adminUrl,
      String authTokenFile,
      String authToken,
      String tlsTrustCertsFilePath,
      String platformServiceUrl)
      throws PulsarClientException {
    PulsarAdminBuilder builder = PulsarAdmin.builder().serviceHttpUrl(adminUrl);
    if (shouldAttachPlatformToken(adminUrl, platformServiceUrl)) {
      if (authTokenFile != null && !authTokenFile.isBlank()) {
        Supplier<String> supplier = reloadableTokenSupplier(Path.of(authTokenFile.trim()));
        try {
          supplier.get();
        } catch (RuntimeException unreadable) {
          throw new PulsarClientException(
              "Failed reading FDP Pulsar JWT token file " + authTokenFile, unreadable);
        }
        builder.authentication(AuthenticationFactory.token(supplier));
      } else if (authToken != null && !authToken.isBlank()) {
        builder.authentication(AuthenticationFactory.token(authToken.trim()));
      }
    }
    if (tlsTrustCertsFilePath != null && !tlsTrustCertsFilePath.isBlank()) {
      builder.tlsTrustCertsFilePath(tlsTrustCertsFilePath.trim());
    }
    return builder.build();
  }

  /**
   * Attaches the platform {@code fdp-runtime} JWT strictly when {@code platformServiceUrl} is
   * configured AND the target URL host matches the configured platform Pulsar broker host. Fails
   * closed ({@code false}) when {@code platformServiceUrl} is absent or blank so a misconfigured
   * runner pod can never leak the platform token to an untrusted host specified in a pipeline.
   */
  static boolean shouldAttachPlatformToken(String targetUrl, String platformServiceUrl) {
    if (platformServiceUrl == null || platformServiceUrl.isBlank()) {
      return false;
    }
    String targetHost = extractHost(targetUrl);
    String platformHost = extractHost(platformServiceUrl);
    return targetHost != null && platformHost != null && targetHost.equalsIgnoreCase(platformHost);
  }

  private static String extractHost(String url) {
    if (url == null || url.isBlank()) {
      return null;
    }
    try {
      String host = URI.create(url.trim()).getHost();
      return host == null || host.isBlank() ? null : host.toLowerCase(Locale.ROOT);
    } catch (IllegalArgumentException invalid) {
      return null;
    }
  }

  private static PulsarClient buildPulsarClientUnchecked(String serviceUrl) {
    try {
      return buildPulsarClient(serviceUrl);
    } catch (PulsarClientException failure) {
      throw new UncheckedIOException("Failed creating FDP PulsarClient for " + serviceUrl, failure);
    }
  }

  private static PulsarAdmin buildPulsarAdminUnchecked(String adminUrl) {
    try {
      return buildPulsarAdmin(adminUrl);
    } catch (PulsarClientException failure) {
      throw new UncheckedIOException("Failed creating FDP PulsarAdmin for " + adminUrl, failure);
    }
  }

  static Supplier<String> reloadableTokenSupplier(Path tokenFile) {
    return () -> {
      try {
        String token = Files.readString(tokenFile, StandardCharsets.UTF_8).trim();
        if (token.isEmpty()) {
          throw new IllegalStateException("FDP Pulsar JWT token file is empty: " + tokenFile);
        }
        return token;
      } catch (IOException ioError) {
        throw new UncheckedIOException(
            "Unable to read FDP Pulsar JWT token file: " + tokenFile, ioError);
      }
    };
  }
}
