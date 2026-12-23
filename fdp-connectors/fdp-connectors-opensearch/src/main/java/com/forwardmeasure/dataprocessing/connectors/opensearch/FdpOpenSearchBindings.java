package com.forwardmeasure.dataprocessing.connectors.opensearch;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.forwardmeasure.dataprocessing.api.ResolvedSchema;
import com.forwardmeasure.dataprocessing.api.SchemaResolver;
import com.forwardmeasure.dataprocessing.api.SecretRef;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.compiler.FdpCoreBindings;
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
import java.util.Objects;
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
 * Specialized OpenSearch connector on zero-bloat JDK {@link HttpClient}:
 *
 * <ul>
 *   <li>Pre-flight {@link #ensureIndex} creates absent indexes with custom analyzers / strict
 *       mappings (from {@code output_schema_url}, {@code index_settings_json}, or root-confined
 *       {@code index_settings_file}).
 *   <li>Secrets ({@code password}, {@code ca_certificate}) MUST be {@code secret://} references and
 *       are resolved solely inside worker {@code @Setup} — never serialized into the job graph.
 *   <li>Pre-flight schema validator compiled once at build time (broken schema fails fast).
 *   <li>Batched NDJSON {@code _bulk} honoring both {@code batch_size} and {@code max_batch_bytes},
 *       validating exact response item count, retrying transient HTTP {@code 429}/{@code 503} and
 *       per-item {@code 429} with exponential backoff, preserving original event-time
 *       timestamp/window on mid-bundle and final flushes, and routing permanent errors to DLQ.
 * </ul>
 */
public final class FdpOpenSearchBindings {

  public static final int DEFAULT_MAX_BATCH_BYTES = 4 * 1024 * 1024;
  public static final int DEFAULT_MAX_RETRIES = 3;

  private FdpOpenSearchBindings() {}

  public static Map<String, NodeBinding> all(SecretResolver secrets) {
    return all(secrets, null, null);
  }

  public static Map<String, NodeBinding> all(
      SecretResolver secrets, SchemaResolver schemaResolver) {
    return all(secrets, schemaResolver, null);
  }

  public static Map<String, NodeBinding> all(
      SecretResolver secrets, SchemaResolver schemaResolver, Path allowedSettingsRoot) {
    NodeBinding write = writeToOpenSearch(secrets, schemaResolver, allowedSettingsRoot);
    return Map.of(write.descriptor().yamlType(), write);
  }

  public static NodeBinding writeToOpenSearch(SecretResolver secrets) {
    return writeToOpenSearch(secrets, null, null);
  }

  public static NodeBinding writeToOpenSearch(
      SecretResolver secrets, SchemaResolver schemaResolver) {
    return writeToOpenSearch(secrets, schemaResolver, null);
  }

  public static NodeBinding writeToOpenSearch(
      SecretResolver secrets, SchemaResolver schemaResolver, Path allowedSettingsRoot) {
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
        int maxBatchBytes =
            Math.max(1024, cfg.path("max_batch_bytes").asInt(DEFAULT_MAX_BATCH_BYTES));
        int maxRetries = Math.max(0, cfg.path("max_retries").asInt(DEFAULT_MAX_RETRIES));

        String usernameRef = cfg.path("username").asText("");
        String passwordRef = cfg.path("password").asText("");
        String caPemRef = cfg.path("ca_certificate").asText("");
        requireSecretRefIfPresent(passwordRef, "password", node.nodeId());
        requireSecretRefIfPresent(caPemRef, "ca_certificate", node.nodeId());

        String outputSchemaJson = resolveOutputSchemaJson(cfg, schemaResolver, node.nodeId());
        String settingsJson = loadSettingsJson(cfg, node.nodeId(), allowedSettingsRoot);
        if (settingsJson == null
            && outputSchemaJson != null
            && outputSchemaJson.contains("\"mappings\"")) {
          settingsJson = outputSchemaJson;
        }
        if (settingsJson != null && cfg.path("ensure_index_on_compile").asBoolean(false)) {
          // Side-effecting index provisioning is opt-in during compile; prefer explicit
          // provisionAll()
          String authHeader =
              basicAuthHeader(
                  resolveRefOrLiteralUser(usernameRef, secrets),
                  resolveRefOnly(passwordRef, secrets));
          String caPem = resolveRefOnly(caPemRef, secrets);
          ensureIndex(baseUrl, index, settingsJson, authHeader, caPem);
        }

        String validationSchemaJson =
            outputSchemaJson != null
                ? outputSchemaJson
                : (settingsJson != null && settingsJson.contains("\"mappings\"")
                    ? settingsJson
                    : null);
        // Fail fast if schema contract is malformed (never DLQ an entire import for a bad schema)
        if (validationSchemaJson != null) {
          JsonSchemaValidatorSupport.compileOrThrow(validationSchemaJson);
        }

        PCollection<Row> input = inputs.values().iterator().next();
        String payloadField =
            detectPayloadField(input.getSchema(), cfg.path("payload_field").asText(""));
        String errPort = node.declaredErrorOutput();
        boolean includeOffending = cfg.path("include_offending_value").asBoolean(true);
        if (errPort == null) {
          input
              .apply(
                  node.beamLabel(),
                  ParDo.of(
                      new BulkWriteDoFn(
                          node.nodeId(),
                          baseUrl,
                          index,
                          idField,
                          payloadField,
                          validationSchemaJson,
                          batchSize,
                          maxBatchBytes,
                          maxRetries,
                          includeOffending,
                          usernameRef,
                          passwordRef,
                          caPemRef,
                          secrets,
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
                            node.nodeId(),
                            baseUrl,
                            index,
                            idField,
                            payloadField,
                            validationSchemaJson,
                            batchSize,
                            maxBatchBytes,
                            maxRetries,
                            includeOffending,
                            usernameRef,
                            passwordRef,
                            caPemRef,
                            secrets,
                            mainTag,
                            errTag,
                            errSchema))
                    .withOutputTags(mainTag, TupleTagList.of(errTag)));
        tuple.get(mainTag).setRowSchema(input.getSchema());
        Map<String, PCollection<Row>> outputs = new LinkedHashMap<>();
        outputs.put(errPort, tuple.get(errTag).setRowSchema(errSchema));
        return outputs;
      }
    };
  }

  /**
   * Explicit post-validation provisioning step: creates absent indexes or verifies mapping
   * compatibility for every {@code WriteToOpenSearch} node in {@code nodes} before graph
   * compilation (Codex §F — keeps {@code apply()} free of network side effects by default).
   */
  public static void provisionAll(
      Collection<PlannedNode> nodes,
      SecretResolver secrets,
      SchemaResolver schemaResolver,
      Path allowedSettingsRoot) {
    for (PlannedNode node : nodes) {
      if (!"WriteToOpenSearch".equals(node.type())) {
        continue;
      }
      JsonNode cfg = node.config();
      String baseUrl = requireNonBlank(cfg, "url", node.nodeId());
      if (baseUrl.endsWith("/")) {
        baseUrl = baseUrl.substring(0, baseUrl.length() - 1);
      }
      String index = requireNonBlank(cfg, "index", node.nodeId());
      String usernameRef = cfg.path("username").asText("");
      String passwordRef = cfg.path("password").asText("");
      String caPemRef = cfg.path("ca_certificate").asText("");
      requireSecretRefIfPresent(passwordRef, "password", node.nodeId());
      requireSecretRefIfPresent(caPemRef, "ca_certificate", node.nodeId());
      String outputSchemaJson = resolveOutputSchemaJson(cfg, schemaResolver, node.nodeId());
      String settingsJson = loadSettingsJson(cfg, node.nodeId(), allowedSettingsRoot);
      if (settingsJson == null
          && outputSchemaJson != null
          && outputSchemaJson.contains("\"mappings\"")) {
        settingsJson = outputSchemaJson;
      }
      if (settingsJson != null) {
        String authHeader =
            basicAuthHeader(
                resolveRefOrLiteralUser(usernameRef, secrets),
                resolveRefOnly(passwordRef, secrets));
        String caPem = resolveRefOnly(caPemRef, secrets);
        ensureIndex(baseUrl, index, settingsJson, authHeader, caPem);
      }
    }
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
        verifyMappingCompatible(client, indexUri, index, settingsJson, authHeader);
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

  private static void verifyMappingCompatible(
      HttpClient client, String indexUri, String index, String settingsJson, String authHeader)
      throws IOException, InterruptedException {
    ObjectMapper mapper = com.forwardmeasure.platform.api.JsonTrees.mapper();
    JsonNode desiredProps = mapper.readTree(settingsJson).path("mappings").path("properties");
    if (!desiredProps.isObject() || desiredProps.isEmpty()) {
      return;
    }
    HttpRequest.Builder get =
        HttpRequest.newBuilder(URI.create(indexUri + "/_mapping"))
            .timeout(Duration.ofSeconds(15))
            .GET();
    if (authHeader != null) {
      get.header("Authorization", authHeader);
    }
    HttpResponse<String> resp =
        client.send(get.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    if (resp.statusCode() != 200) {
      return;
    }
    JsonNode existingProps =
        mapper.readTree(resp.body()).path(index).path("mappings").path("properties");
    for (Map.Entry<String, JsonNode> e : desiredProps.properties()) {
      String field = e.getKey();
      String desiredType = e.getValue().path("type").asText("object");
      JsonNode existing = existingProps.path(field);
      if (existing.isMissingNode()) {
        continue;
      }
      String existingType = existing.path("type").asText("object");
      if (!desiredType.equalsIgnoreCase(existingType)) {
        throw new IllegalStateException(
            "Incompatible OpenSearch mapping drift on index '"
                + index
                + "' field '"
                + field
                + "': existing type="
                + existingType
                + " desired type="
                + desiredType);
      }
    }
  }

  private static void closeQuietly(HttpClient client) {
    if (client instanceof AutoCloseable ac) {
      try {
        ac.close();
      } catch (Exception ignored) {
        System.getLogger(FdpOpenSearchBindings.class.getName())
            .log(System.Logger.Level.DEBUG, "Ignored close error", ignored);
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
              .generateCertificates(
                  new ByteArrayInputStream(pem.getBytes(StandardCharsets.US_ASCII)));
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

  private static void requireSecretRefIfPresent(String val, String key, String nodeId) {
    if (val != null && !val.isBlank() && !SecretRef.isSecretRef(val)) {
      throw new IllegalArgumentException(
          "WriteToOpenSearch at " + nodeId + ": '" + key + "' must be a secret:// reference");
    }
  }

  private static String basicAuthHeader(String username, String password) {
    if (username == null || username.isBlank() || password == null || password.isBlank()) {
      return null;
    }
    String raw = username + ":" + password;
    return "Basic " + Base64.getEncoder().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
  }

  private static String resolveRefOnly(String value, SecretResolver secrets) {
    if (value == null || value.isBlank()) {
      return null;
    }
    if (!SecretRef.isSecretRef(value)) {
      throw new IllegalArgumentException("Expected secret:// reference for sensitive field");
    }
    return secrets.resolve(new SecretRef(value));
  }

  private static String resolveRefOrLiteralUser(String value, SecretResolver secrets) {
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

  private static String loadSettingsJson(JsonNode cfg, String nodeId, Path allowedRoot) {
    String inline = cfg.path("index_settings_json").asText("");
    String file = cfg.path("index_settings_file").asText("");
    if (!inline.isBlank() && !file.isBlank()) {
      throw new IllegalArgumentException(
          "WriteToOpenSearch at "
              + nodeId
              + ": specify only one of index_settings_json or index_settings_file");
    }
    if (!inline.isBlank()) {
      return inline;
    }
    if (!file.isBlank()) {
      Path target = Path.of(file).toAbsolutePath().normalize();
      if (allowedRoot != null) {
        Path root = allowedRoot.toAbsolutePath().normalize();
        if (!target.startsWith(root)) {
          throw new SecurityException(
              "index_settings_file escapes allowedRoot (" + root + "): " + file);
        }
      }
      try {
        return Files.readString(target, StandardCharsets.UTF_8);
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
    private final String stage;
    private final String baseUrl;
    private final String index;
    private final String idField;
    private final String payloadField;
    private final String validationSchemaJson;
    private final int batchSize;
    private final int maxBatchBytes;
    private final int maxRetries;
    private final boolean includeOffending;
    private final String usernameRef;
    private final String passwordRef;
    private final String caPemRef;
    private final SecretResolver secrets;
    private final TupleTag<Row> mainTag;
    private final TupleTag<Row> errTag;
    private final Schema errSchema;

    private transient HttpClient client;
    private transient String authHeader;
    private transient ObjectMapper mapper;
    private transient JsonSchemaValidatorSupport.CompiledValidator validator;
    private transient List<PendingRow> pending;
    private transient int pendingBytes;

    BulkWriteDoFn(
        String stage,
        String baseUrl,
        String index,
        String idField,
        String payloadField,
        String validationSchemaJson,
        int batchSize,
        int maxBatchBytes,
        int maxRetries,
        boolean includeOffending,
        String usernameRef,
        String passwordRef,
        String caPemRef,
        SecretResolver secrets,
        TupleTag<Row> mainTag,
        TupleTag<Row> errTag,
        Schema errSchema) {
      this.stage = stage;
      this.baseUrl = baseUrl;
      this.index = index;
      this.idField = idField;
      this.payloadField = payloadField;
      this.validationSchemaJson = validationSchemaJson;
      this.batchSize = batchSize;
      this.maxBatchBytes = maxBatchBytes;
      this.maxRetries = maxRetries;
      this.includeOffending = includeOffending;
      this.usernameRef = usernameRef;
      this.passwordRef = passwordRef;
      this.caPemRef = caPemRef;
      this.secrets = secrets;
      this.mainTag = mainTag;
      this.errTag = errTag;
      this.errSchema = errSchema;
    }

    @Setup
    public void setup() {
      String caPem = resolveRefOnly(caPemRef, secrets);
      this.authHeader =
          basicAuthHeader(
              resolveRefOrLiteralUser(usernameRef, secrets), resolveRefOnly(passwordRef, secrets));
      this.client = createHttpClient(caPem);
      this.mapper = FdpCoreBindings.errorObjectMapper();
      this.validator =
          validationSchemaJson == null
              ? null
              : JsonSchemaValidatorSupport.compileOrThrow(validationSchemaJson);
      this.pending = new ArrayList<>();
      this.pendingBytes = 0;
    }

    @ProcessElement
    public void process(
        @Element Row row,
        BoundedWindow window,
        @Timestamp Instant timestamp,
        MultiOutputReceiver out)
        throws IOException, InterruptedException {
      String id;
      String docJson;
      if (payloadField != null) {
        Object raw = row.getValue(payloadField);
        if (raw == null || String.valueOf(raw).isBlank()) {
          emitOrThrow(row, "Blank payload_field '" + payloadField + "'", window, timestamp, out);
          return;
        }
        docJson = String.valueOf(raw);
        JsonNode docNode;
        try {
          docNode = mapper.readTree(docJson);
        } catch (Exception ex) {
          emitOrThrow(row, "Invalid JSON payload: " + ex.getMessage(), window, timestamp, out);
          return;
        }
        if (!docNode.isObject()) {
          emitOrThrow(
              row, "OpenSearch document payload must be a JSON object", window, timestamp, out);
          return;
        }
        JsonNode idNode = docNode.path(idField);
        if (idNode.isMissingNode() || idNode.isNull() || idNode.asText("").isBlank()) {
          emitOrThrow(
              row, "Missing id_field '" + idField + "' in JSON payload", window, timestamp, out);
          return;
        }
        id = idNode.asText();
        docJson = mapper.writeValueAsString(docNode);
      } else {
        if (!row.getSchema().hasField(idField) || row.getValue(idField) == null) {
          emitOrThrow(row, "Missing id_field '" + idField + "'", window, timestamp, out);
          return;
        }
        id = Objects.toString(row.getValue(idField));
        if (id.isBlank()) {
          emitOrThrow(row, "Blank id_field '" + idField + "'", window, timestamp, out);
          return;
        }
        Map<String, Object> doc = new LinkedHashMap<>();
        for (Schema.Field field : row.getSchema().getFields()) {
          doc.put(field.getName(), row.getValue(field.getName()));
        }
        docJson = mapper.writeValueAsString(doc);
      }

      if (validator != null) {
        List<String> violations = validator.validate(docJson);
        if (!violations.isEmpty()) {
          emitOrThrow(
              row,
              "Pre-flight schema violation: " + String.join("; ", violations),
              window,
              timestamp,
              out);
          return;
        }
      }

      int estimatedBytes = docJson.length() + id.length() + index.length() + 64;
      pending.add(new PendingRow(row, id, docJson, window, timestamp));
      pendingBytes += estimatedBytes;
      if (pending.size() >= batchSize || pendingBytes >= maxBatchBytes) {
        flush(out);
      }
    }

    @FinishBundle
    public void finishBundle(FinishBundleContext ctx) throws IOException, InterruptedException {
      if (pending != null && !pending.isEmpty()) {
        List<PendingRow> batch = new ArrayList<>(pending);
        pending.clear();
        pendingBytes = 0;
        List<FailedItem> failures = sendBulkWithRetries(batch);
        if (!failures.isEmpty()) {
          if (errTag == null) {
            throw new IllegalStateException(
                "OpenSearch _bulk failed for "
                    + failures.size()
                    + " item(s): "
                    + failures.get(0).reason());
          }
          for (FailedItem f : failures) {
            ctx.output(
                errTag,
                toErrorRow(f.item().row(), f.reason()),
                f.item().timestamp(),
                f.item().window());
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
      pendingBytes = 0;
      for (FailedItem f : sendBulkWithRetries(batch)) {
        emitOrThrow(f.item().row(), f.reason(), f.item().window(), f.item().timestamp(), out);
      }
    }

    private List<FailedItem> sendBulkWithRetries(List<PendingRow> batch)
        throws IOException, InterruptedException {
      List<PendingRow> remaining = batch;
      List<FailedItem> permanentFailures = new ArrayList<>();
      for (int attempt = 0; attempt <= maxRetries && !remaining.isEmpty(); attempt++) {
        BulkResult result = sendBulkOnce(remaining);
        permanentFailures.addAll(result.permanentFailures());
        if (result.retryableItems().isEmpty()) {
          return permanentFailures;
        }
        if (attempt == maxRetries) {
          for (FailedItem r : result.retryableItems()) {
            permanentFailures.add(r);
          }
          return permanentFailures;
        }
        long backoffMs = Math.min(5_000L, 100L * (1L << attempt));
        Thread.sleep(backoffMs);
        remaining = result.retryableItems().stream().map(FailedItem::item).toList();
      }
      return permanentFailures;
    }

    private BulkResult sendBulkOnce(List<PendingRow> batch)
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
      int status = resp.statusCode();
      if (status == 429 || status == 503 || status == 502 || status == 504) {
        List<FailedItem> retryable =
            batch.stream()
                .map(pr -> new FailedItem(pr, "Transient OpenSearch HTTP " + status))
                .toList();
        return new BulkResult(List.of(), retryable);
      }
      if (status >= 300) {
        throw new IllegalStateException(
            "OpenSearch _bulk failed: HTTP " + status + " body=" + resp.body());
      }
      JsonNode root = mapper.readTree(resp.body());
      if (root == null || !root.has("errors") || !root.get("errors").isBoolean()) {
        throw new IllegalStateException("Malformed OpenSearch _bulk response (missing 'errors')");
      }
      JsonNode items = root.path("items");
      if (!items.isArray() || items.size() != batch.size()) {
        throw new IllegalStateException(
            "Malformed OpenSearch _bulk response: expected "
                + batch.size()
                + " item(s), got "
                + items.size());
      }
      if (!root.get("errors").asBoolean()) {
        return new BulkResult(List.of(), List.of());
      }
      List<FailedItem> permanent = new ArrayList<>();
      List<FailedItem> retryable = new ArrayList<>();
      for (int i = 0; i < batch.size(); i++) {
        JsonNode item = items.get(i).path("index");
        if (item.has("error")) {
          int itemStatus = item.path("status").asInt(400);
          String reason = item.path("error").toString();
          if (itemStatus == 429 || itemStatus == 503) {
            retryable.add(new FailedItem(batch.get(i), reason));
          } else {
            permanent.add(new FailedItem(batch.get(i), reason));
          }
        }
      }
      return new BulkResult(permanent, retryable);
    }

    private void emitOrThrow(
        Row row, String reason, BoundedWindow window, Instant timestamp, MultiOutputReceiver out) {
      if (errTag == null) {
        throw new IllegalStateException("OpenSearch write failed: " + reason);
      }
      out.get(errTag).outputWithTimestamp(toErrorRow(row, reason), timestamp);
    }

    private Row toErrorRow(Row row, String reason) {
      String json =
          FdpCoreBindings.serializeErrorRecord(
              mapper,
              stage,
              "OPENSEARCH_BULK_REJECTED",
              null,
              reason,
              row.toString(),
              includeOffending);
      Row.Builder err = Row.withSchema(errSchema);
      for (Schema.Field field : errSchema.getFields()) {
        if ("error_message".equals(field.getName())
            || "error".equals(field.getName())
            || "reason".equals(field.getName())) {
          err.addValue(json);
        } else if ("failed_record".equals(field.getName())
            || "raw_record".equals(field.getName())) {
          err.addValue(includeOffending ? row.toString() : null);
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

    private record BulkResult(
        List<FailedItem> permanentFailures, List<FailedItem> retryableItems) {}
  }
}
