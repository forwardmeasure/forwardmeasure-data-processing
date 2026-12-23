package com.forwardmeasure.dataprocessing.connectors.opensearch;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.forwardmeasure.dataprocessing.api.ResolvedSchema;
import com.forwardmeasure.dataprocessing.api.SchemaResolver;
import com.forwardmeasure.dataprocessing.api.SecretRef;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.compiler.JsonSchemaValidatorSupport;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.Serializable;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.SchemaConverter;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingDescriptor;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.joda.time.Instant;

/**
 * Specialized OpenSearch connector mirroring FDS's zero-bloat JDK {@link HttpClient} design,
 * upgraded with batched NDJSON {@code _bulk} writes and optional per-item DLQ routing:
 *
 * <ul>
 *   <li>Pre-flight {@link #ensureIndex} creates absent indexes with custom analyzers / strict
 *       mappings ({@code index_settings_json} or {@code index_settings_file}).
 *   <li>Optional PEM {@code ca_certificate} resolved via {@link SecretResolver} trusts the exact
 *       private CA with hostname verification left enabled.
 *   <li>Deterministic document {@code _id} from {@code id_field} guarantees idempotent replays.
 *   <li>Optional {@code error_handling.output} routes per-item {@code _bulk} failures to DLQ.
 * </ul>
 */
public final class FdpOpenSearchBindings {

  private FdpOpenSearchBindings() {}

  public static Map<String, NodeBinding> all(SecretResolver secrets) {
    return all(secrets, null);
  }

  public static Map<String, NodeBinding> all(SecretResolver secrets, SchemaResolver schemaResolver) {
    NodeBinding write = writeToOpenSearch(secrets, schemaResolver);
    return Map.of(write.descriptor().yamlType(), write);
  }

  public static NodeBinding writeToOpenSearch(SecretResolver secrets) {
    return writeToOpenSearch(secrets, null);
  }

  public static NodeBinding writeToOpenSearch(
      SecretResolver secrets, SchemaResolver schemaResolver) {
    BindingDescriptor desc =
        new BindingDescriptor(
            "WriteToOpenSearch", "fdp.opensearch.write", "1.0.0", false, true, true, "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        JsonNode cfg = node.config();
        String baseUrl = requireNonBlank(cfg, "url", node.nodeId());
        if (baseUrl.endsWith("/")) {
          baseUrl = baseUrl.substring(0, baseUrl.length() - 1);
        }
        String index = requireNonBlank(cfg, "index", node.nodeId());
        if (!index.matches("[a-z0-9][a-z0-9._-]{0,254}")) {
          throw new IllegalArgumentException(
              "Invalid OpenSearch index name at " + node.nodeId() + ": " + index);
        }
        String idField = requireNonBlank(cfg, "id_field", node.nodeId());
        int batchSize = Math.max(1, cfg.path("batch_size").asInt(100));

        String username = resolveOptionalSecret(cfg.path("username").asText(""), secrets);
        String password = resolveOptionalSecret(cfg.path("password").asText(""), secrets);
        String caPem = resolveOptionalSecret(cfg.path("ca_certificate").asText(""), secrets);
        String authHeader = basicAuthHeader(username, password);

        String outputSchemaJson = resolveOutputSchemaJson(cfg, schemaResolver, node.nodeId());
        String settingsJson = loadSettingsJson(cfg, node.nodeId());
        if (settingsJson == null && outputSchemaJson != null && outputSchemaJson.contains("\"mappings\"")) {
          settingsJson = outputSchemaJson;
        }
        if (settingsJson != null) {
          ensureIndex(baseUrl, index, settingsJson, authHeader, caPem);
        }
        String validationSchemaJson =
            outputSchemaJson != null
                ? outputSchemaJson
                : (settingsJson != null && settingsJson.contains("\"mappings\"")
                    ? settingsJson
                    : null);

        PCollection<Row> input = inputs.values().iterator().next();
        String payloadField = detectPayloadField(input.getSchema(), cfg.path("payload_field").asText(""));
        String errPort = node.declaredErrorOutput();
        if (errPort == null) {
          input
              .apply(
                  node.beamLabel(),
                  ParDo.of(
                      new BulkWriteDoFn(
                          baseUrl,
                          index,
                          idField,
                          payloadField,
                          validationSchemaJson,
                          batchSize,
                          authHeader,
                          caPem,
                          null,
                          null,
                          null)))
              .setRowSchema(input.getSchema());
          return Map.of();
        }

        Schema errSchema = SchemaConverter.toBeamSchema(node.outputs().get(errPort).schema());
        TupleTag<Row> mainTag = new TupleTag<>("main");
        TupleTag<Row> errTag = new TupleTag<>(errPort);
        PCollectionTuple tuple =
            input.apply(
                node.beamLabel(),
                ParDo.of(
                        new BulkWriteDoFn(
                            baseUrl,
                            index,
                            idField,
                            payloadField,
                            validationSchemaJson,
                            batchSize,
                            authHeader,
                            caPem,
                            mainTag,
                            errTag,
                            errSchema))
                    .withOutputTags(mainTag, TupleTagList.of(errTag)));
        Map<String, PCollection<Row>> outputs = new LinkedHashMap<>();
        outputs.put(errPort, tuple.get(errTag).setRowSchema(errSchema));
        return outputs;
      }
    };
  }

  public static void ensureIndex(
      String baseUrl, String index, String settingsJson, String authHeader, String caPem) {
    HttpClient client = createHttpClient(caPem);
    try {
      String indexUri = baseUrl + "/" + index;
      HttpRequest.Builder head =
          HttpRequest.newBuilder(URI.create(indexUri))
              .timeout(Duration.ofSeconds(15))
              .method("HEAD", HttpRequest.BodyPublishers.noBody());
      if (authHeader != null) {
        head.header("Authorization", authHeader);
      }
      HttpResponse<Void> exists = client.send(head.build(), HttpResponse.BodyHandlers.discarding());
      if (exists.statusCode() == 200) {
        return;
      }
      if (exists.statusCode() != 404) {
        throw new IllegalStateException(
            "OpenSearch index check failed for " + index + ": HTTP " + exists.statusCode());
      }
      HttpRequest.Builder put =
          HttpRequest.newBuilder(URI.create(indexUri))
              .timeout(Duration.ofSeconds(30))
              .header("Content-Type", "application/json")
              .PUT(HttpRequest.BodyPublishers.ofString(settingsJson, StandardCharsets.UTF_8));
      if (authHeader != null) {
        put.header("Authorization", authHeader);
      }
      HttpResponse<String> created =
          client.send(put.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
      if (created.statusCode() >= 300) {
        throw new IllegalStateException(
            "OpenSearch index creation failed for "
                + index
                + ": HTTP "
                + created.statusCode()
                + " body="
                + created.body());
      }
    } catch (IOException | InterruptedException ex) {
      if (ex instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      throw new IllegalStateException("Failed to ensure OpenSearch index " + index, ex);
    } finally {
      closeQuietly(client);
    }
  }

  private static void closeQuietly(HttpClient client) {
    if (client instanceof AutoCloseable ac) {
      try {
        ac.close();
      } catch (Exception ignored) {
      }
    }
  }

  static HttpClient createHttpClient(String caPem) {
    HttpClient.Builder builder = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10));
    if (caPem != null && !caPem.isBlank()) {
      builder.sslContext(trustingPem(caPem));
    }
    return builder.build();
  }

  private static SSLContext trustingPem(String pem) {
    try {
      Collection<? extends Certificate> certs =
          CertificateFactory.getInstance("X.509")
              .generateCertificates(new ByteArrayInputStream(pem.getBytes(StandardCharsets.US_ASCII)));
      if (certs.isEmpty()) {
        throw new IllegalArgumentException("ca_certificate PEM contains no certificates");
      }
      KeyStore store = KeyStore.getInstance(KeyStore.getDefaultType());
      store.load(null, null);
      int idx = 0;
      for (Certificate cert : certs) {
        store.setCertificateEntry("opensearch-ca-" + idx++, cert);
      }
      TrustManagerFactory tmf =
          TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
      tmf.init(store);
      SSLContext ctx = SSLContext.getInstance("TLS");
      ctx.init(null, tmf.getTrustManagers(), null);
      return ctx;
    } catch (GeneralSecurityException | IOException ex) {
      throw new IllegalArgumentException("Invalid OpenSearch CA PEM certificate", ex);
    }
  }

  private static String basicAuthHeader(String username, String password) {
    if (username == null || username.isBlank() || password == null || password.isBlank()) {
      return null;
    }
    String raw = username + ":" + password;
    return "Basic " + Base64.getEncoder().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
  }

  private static String resolveOptionalSecret(String value, SecretResolver secrets) {
    if (value == null || value.isBlank()) {
      return null;
    }
    return SecretRef.isSecretRef(value) ? secrets.resolve(new SecretRef(value)) : value;
  }

  private static String resolveOutputSchemaJson(
      JsonNode cfg, SchemaResolver schemaResolver, String nodeId) {
    String url = cfg.path("output_schema_url").asText("");
    if (url.isBlank()) {
      return null;
    }
    if (schemaResolver == null) {
      throw new IllegalStateException(
          "WriteToOpenSearch at "
              + nodeId
              + " declares output_schema_url='"
              + url
              + "' but no SchemaResolver was configured");
    }
    String authSecret = cfg.path("schema_auth_secret").asText(null);
    ResolvedSchema resolved = schemaResolver.resolve(url, authSecret);
    return resolved.content();
  }

  private static String detectPayloadField(Schema schema, String configured) {
    if (configured != null && !configured.isBlank()) {
      if (!schema.hasField(configured)) {
        throw new IllegalArgumentException(
            "WriteToOpenSearch payload_field '" + configured + "' not found in input schema");
      }
      return configured;
    }
    if (schema.getFieldCount() == 1) {
      Schema.Field only = schema.getField(0);
      String name = only.getName();
      if (("payload".equals(name) || "json".equals(name))
          && only.getType().getTypeName() == Schema.TypeName.STRING) {
        return name;
      }
    }
    return null;
  }

  private static String loadSettingsJson(JsonNode cfg, String nodeId) {
    String inline = cfg.path("index_settings_json").asText("");
    String file = cfg.path("index_settings_file").asText("");
    if (!inline.isBlank() && !file.isBlank()) {
      throw new IllegalArgumentException(
          "WriteToOpenSearch at " + nodeId + ": specify only one of index_settings_json or index_settings_file");
    }
    if (!inline.isBlank()) {
      return inline;
    }
    if (!file.isBlank()) {
      try {
        return Files.readString(Path.of(file), StandardCharsets.UTF_8);
      } catch (IOException ex) {
        throw new IllegalArgumentException("Cannot read index_settings_file: " + file, ex);
      }
    }
    return null;
  }

  private static String requireNonBlank(JsonNode cfg, String key, String nodeId) {
    String val = cfg.path(key).asText("");
    if (val.isBlank()) {
      throw new IllegalArgumentException(
          "WriteToOpenSearch requires non-blank '" + key + "' at " + nodeId);
    }
    return val;
  }

  private static final class BulkWriteDoFn extends DoFn<Row, Row> implements Serializable {
    private final String baseUrl;
    private final String index;
    private final String idField;
    private final String payloadField;
    private final String validationSchemaJson;
    private final int batchSize;
    private final String authHeader;
    private final String caPem;
    private final TupleTag<Row> mainTag;
    private final TupleTag<Row> errTag;
    private final Schema errSchema;

    private transient HttpClient client;
    private transient ObjectMapper mapper;
    private transient List<PendingRow> pending;

    BulkWriteDoFn(
        String baseUrl,
        String index,
        String idField,
        String payloadField,
        String validationSchemaJson,
        int batchSize,
        String authHeader,
        String caPem,
        TupleTag<Row> mainTag,
        TupleTag<Row> errTag,
        Schema errSchema) {
      this.baseUrl = baseUrl;
      this.index = index;
      this.idField = idField;
      this.payloadField = payloadField;
      this.validationSchemaJson = validationSchemaJson;
      this.batchSize = batchSize;
      this.authHeader = authHeader;
      this.caPem = caPem;
      this.mainTag = mainTag;
      this.errTag = errTag;
      this.errSchema = errSchema;
    }

    @Setup
    public void setup() {
      this.client = createHttpClient(caPem);
      this.mapper = new ObjectMapper();
      this.pending = new ArrayList<>();
    }

    @ProcessElement
    public void process(
        @Element Row row, BoundedWindow window, @Timestamp Instant timestamp, MultiOutputReceiver out)
        throws IOException, InterruptedException {
      String id;
      String docJson;
      if (payloadField != null) {
        Object raw = row.getValue(payloadField);
        if (raw == null || String.valueOf(raw).isBlank()) {
          emitOrThrow(row, "Blank payload_field '" + payloadField + "'", out);
          return;
        }
        docJson = String.valueOf(raw);
        JsonNode docNode;
        try {
          docNode = mapper.readTree(docJson);
        } catch (Exception ex) {
          emitOrThrow(row, "Invalid JSON payload: " + ex.getMessage(), out);
          return;
        }
        if (!docNode.isObject()) {
          emitOrThrow(row, "OpenSearch document payload must be a JSON object", out);
          return;
        }
        JsonNode idNode = docNode.path(idField);
        if (idNode.isMissingNode() || idNode.isNull() || idNode.asText("").isBlank()) {
          emitOrThrow(row, "Missing id_field '" + idField + "' in JSON payload", out);
          return;
        }
        id = idNode.asText();
        docJson = mapper.writeValueAsString(docNode);
      } else {
        if (!row.getSchema().hasField(idField) || row.getValue(idField) == null) {
          emitOrThrow(row, "Missing id_field '" + idField + "'", out);
          return;
        }
        id = java.util.Objects.toString(row.getValue(idField));
        if (id.isBlank()) {
          emitOrThrow(row, "Blank id_field '" + idField + "'", out);
          return;
        }
        Map<String, Object> doc = new LinkedHashMap<>();
        for (Schema.Field field : row.getSchema().getFields()) {
          doc.put(field.getName(), row.getValue(field.getName()));
        }
        docJson = mapper.writeValueAsString(doc);
      }

      if (validationSchemaJson != null) {
        List<String> violations = JsonSchemaValidatorSupport.validate(validationSchemaJson, docJson);
        if (!violations.isEmpty()) {
          emitOrThrow(row, "Pre-flight schema violation: " + String.join("; ", violations), out);
          return;
        }
      }

      pending.add(new PendingRow(row, id, docJson, window, timestamp));
      if (pending.size() >= batchSize) {
        flush(out);
      }
    }

    @FinishBundle
    public void finishBundle(FinishBundleContext ctx) throws IOException, InterruptedException {
      if (pending != null && !pending.isEmpty()) {
        List<PendingRow> batch = new ArrayList<>(pending);
        pending.clear();
        List<FailedItem> failures = sendBulk(batch);
        if (!failures.isEmpty()) {
          if (errTag == null) {
            throw new IllegalStateException(
                "OpenSearch _bulk failed for " + failures.size() + " item(s): " + failures.get(0).reason());
          }
          for (FailedItem f : failures) {
            ctx.output(errTag, toErrorRow(f.item().row(), f.reason()), f.item().timestamp(), f.item().window());
          }
        }
      }
    }

    @Teardown
    public void teardown() {
      closeQuietly(client);
    }

    private void flush(MultiOutputReceiver out) throws IOException, InterruptedException {
      List<PendingRow> batch = new ArrayList<>(pending);
      pending.clear();
      for (FailedItem f : sendBulk(batch)) {
        emitOrThrow(f.item().row(), f.reason(), out);
      }
    }

    private List<FailedItem> sendBulk(List<PendingRow> batch)
        throws IOException, InterruptedException {
      StringBuilder ndjson = new StringBuilder();
      for (PendingRow pr : batch) {
        Map<String, Object> action = Map.of("index", Map.of("_index", index, "_id", pr.id()));
        ndjson.append(mapper.writeValueAsString(action)).append('\n');
        ndjson.append(pr.docJson()).append('\n');
      }
      HttpRequest.Builder req =
          HttpRequest.newBuilder(URI.create(baseUrl + "/_bulk"))
              .timeout(Duration.ofSeconds(30))
              .header("Content-Type", "application/x-ndjson")
              .POST(HttpRequest.BodyPublishers.ofString(ndjson.toString(), StandardCharsets.UTF_8));
      if (authHeader != null) {
        req.header("Authorization", authHeader);
      }
      HttpResponse<String> resp =
          client.send(req.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
      if (resp.statusCode() >= 300) {
        throw new IllegalStateException(
            "OpenSearch _bulk failed: HTTP " + resp.statusCode() + " body=" + resp.body());
      }
      JsonNode root = mapper.readTree(resp.body());
      if (!root.path("errors").asBoolean(false)) {
        return List.of();
      }
      List<FailedItem> failures = new ArrayList<>();
      JsonNode items = root.path("items");
      for (int i = 0; i < items.size() && i < batch.size(); i++) {
        JsonNode item = items.get(i).path("index");
        if (item.has("error")) {
          failures.add(new FailedItem(batch.get(i), item.path("error").toString()));
        }
      }
      return failures;
    }

    private void emitOrThrow(Row row, String reason, MultiOutputReceiver out) {
      if (errTag == null) {
        throw new IllegalStateException("OpenSearch write failed: " + reason);
      }
      out.get(errTag).output(toErrorRow(row, reason));
    }

    private Row toErrorRow(Row row, String reason) {
      Row.Builder err = Row.withSchema(errSchema);
      for (Schema.Field field : errSchema.getFields()) {
        if ("error_message".equals(field.getName())
            || "error".equals(field.getName())
            || "reason".equals(field.getName())) {
          err.addValue(reason);
        } else if ("failed_record".equals(field.getName())) {
          err.addValue(row.toString());
        } else if (row.getSchema().hasField(field.getName())) {
          err.addValue(row.getValue(field.getName()));
        } else {
          err.addValue(null);
        }
      }
      return err.build();
    }

    private record PendingRow(
        Row row, String id, String docJson, BoundedWindow window, Instant timestamp) {}

    private record FailedItem(PendingRow item, String reason) {}
  }
}
