package com.forwardmeasure.dataprocessing.connectors.camel;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.forwardmeasure.dataprocessing.api.SecretRef;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.compiler.FdpCoreBindings;
import com.forwardmeasure.dataprocessing.compiler.PayloadTransformStep;
import java.io.BufferedReader;
import java.io.File;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Serializable;
import java.io.StringReader;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.SchemaConverter;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingDescriptor;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.apache.camel.ConsumerTemplate;
import org.apache.camel.Exchange;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.impl.DefaultCamelContext;

/**
 * Apache Camel Kamelet connector modeling every source and sink as a schema-validated
 * <b>micro-route</b>:
 *
 * <ul>
 *   <li><b>Preferred ({@code kamelet} + {@code properties}):</b> validated against the real {@code
 *       camel-kamelets:4.23.0} YAML JSON Schema via {@link FdpKameletCatalog}. Enforces an explicit
 *       Kamelet allowlist, role check ({@code source}/{@code sink}), {@code secret://} hygiene, and
 *       resolves secrets only inside worker {@code @Setup}.
 *   <li><b>Legacy URI mode ({@code uri}):</b> supports allowlisted endpoint schemes ({@code
 *       direct}, {@code seda}, {@code file}, {@code http}, {@code https}, etc.) with optional
 *       {@code allowedRoot} file-path confinement so workers cannot read arbitrary host paths.
 *   <li><b>Source ({@code ReadFromCamel}):</b> worker-side streaming {@link CamelReadDoFn} (zero
 *       driver buffering, seeded by a constant trigger token). Streams {@code delimited_to_json}
 *       and {@code jsonl_split} line-by-line from {@link File} / {@link InputStream}. Unbounded by
 *       default — set explicit {@code max_records} only when sampling.
 *       <p><b>Boundary:</b> single-reader bounded source suited for batch/edge/file/HTTP/SFTP
 *       ingestion. Use {@code ReadFromPulsar} ({@code PulsarIO}) or {@code ReadFromKafka} ({@code
 *       KafkaIO}) for partitioned, checkpointed unbounded streaming.
 *   <li><b>Sink ({@code WriteToCamel}):</b> {@code Row/JSON -> pre_steps (jq/xslt) -> Kamelet or
 *       Camel endpoint -> post_steps (jq/xslt)} with optional DLQ routing.
 * </ul>
 */
public final class FdpCamelBindings {

  public static final Set<String> DEFAULT_ALLOWED_SCHEMES =
      Set.of(
          "direct",
          "seda",
          "file",
          "http",
          "https",
          "sftp",
          "ftp",
          "jms",
          "rabbitmq",
          "kafka",
          "pulsar");

  private static final Pattern SECRET_TOKEN = Pattern.compile("secret://[A-Za-z0-9._:/-]+");

  private FdpCamelBindings() {}

  public static Map<String, NodeBinding> all(SecretResolver secrets) {
    return all(secrets, DEFAULT_ALLOWED_SCHEMES, FdpKameletCatalog.DEFAULT_ALLOWED_KAMELETS, null);
  }

  public static Map<String, NodeBinding> all(SecretResolver secrets, Path allowedFileRoot) {
    return all(
        secrets,
        DEFAULT_ALLOWED_SCHEMES,
        FdpKameletCatalog.DEFAULT_ALLOWED_KAMELETS,
        allowedFileRoot);
  }

  public static Map<String, NodeBinding> all(SecretResolver secrets, Set<String> allowedSchemes) {
    return all(secrets, allowedSchemes, FdpKameletCatalog.DEFAULT_ALLOWED_KAMELETS, null);
  }

  public static Map<String, NodeBinding> all(
      SecretResolver secrets,
      Set<String> allowedSchemes,
      Set<String> allowedKamelets,
      Path allowedFileRoot) {
    Map<String, NodeBinding> map = new LinkedHashMap<>();
    NodeBinding read = readFromCamel(secrets, allowedSchemes, allowedKamelets, allowedFileRoot);
    NodeBinding write = writeToCamel(secrets, allowedSchemes, allowedKamelets, allowedFileRoot);
    map.put(read.descriptor().yamlType(), read);
    map.put(write.descriptor().yamlType(), write);
    return map;
  }

  public static NodeBinding readFromCamel(SecretResolver secrets, Set<String> allowedSchemes) {
    return readFromCamel(secrets, allowedSchemes, FdpKameletCatalog.DEFAULT_ALLOWED_KAMELETS, null);
  }

  public static NodeBinding readFromCamel(
      SecretResolver secrets,
      Set<String> allowedSchemes,
      Set<String> allowedKamelets,
      Path allowedFileRoot) {
    BindingDescriptor desc =
        new BindingDescriptor("ReadFromCamel", "fdp.camel.read", "1.0.0", true, false, true, "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        JsonNode cfg = node.config();
        EndpointSpec endpoint =
            parseAndValidateEndpoint(
                cfg, node.nodeId(), "source", allowedSchemes, allowedKamelets, allowedFileRoot);

        // Unbounded by default so ordinary imports never silently truncate at 1,000 rows
        int rawMax = cfg.path("max_records").asInt(0);
        int maxRecords = rawMax > 0 ? rawMax : Integer.MAX_VALUE;
        long pollTimeoutMs = Math.max(50L, cfg.path("poll_timeout_ms").asLong(500L));
        boolean expandArrays = cfg.path("expand_arrays").asBoolean(true);
        String charsetName = resolveCharset(cfg.path("charset").asText(""), endpoint.rawUri());
        List<PayloadTransformStep> preSteps =
            PayloadTransformStep.parseAndValidate(cfg.get("pre_steps"));
        List<PayloadTransformStep> postSteps =
            PayloadTransformStep.parseAndValidate(cfg.get("post_steps"));
        Schema schema = SchemaConverter.toBeamSchema(node.outputs().get("main").schema());

        PCollection<Row> pc =
            pipeline
                .apply(node.beamLabel() + ".Trigger", Create.of("poll"))
                .apply(
                    node.beamLabel(),
                    ParDo.of(
                        new CamelReadDoFn(
                            endpoint,
                            secrets,
                            maxRecords,
                            pollTimeoutMs,
                            charsetName,
                            expandArrays,
                            preSteps,
                            postSteps,
                            schema)))
                .setRowSchema(schema);
        return Map.of("main", pc);
      }
    };
  }

  public static NodeBinding writeToCamel(SecretResolver secrets, Set<String> allowedSchemes) {
    return writeToCamel(secrets, allowedSchemes, FdpKameletCatalog.DEFAULT_ALLOWED_KAMELETS, null);
  }

  public static NodeBinding writeToCamel(
      SecretResolver secrets,
      Set<String> allowedSchemes,
      Set<String> allowedKamelets,
      Path allowedFileRoot) {
    BindingDescriptor desc =
        new BindingDescriptor("WriteToCamel", "fdp.camel.write", "1.0.0", false, true, true, "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        JsonNode cfg = node.config();
        EndpointSpec endpoint =
            parseAndValidateEndpoint(
                cfg, node.nodeId(), "sink", allowedSchemes, allowedKamelets, allowedFileRoot);
        String payloadField = cfg.path("payload_field").asText("");
        List<PayloadTransformStep> preSteps =
            PayloadTransformStep.parseAndValidate(cfg.get("pre_steps"));
        List<PayloadTransformStep> postSteps =
            PayloadTransformStep.parseAndValidate(cfg.get("post_steps"));

        PCollection<Row> input = inputs.values().iterator().next();
        String errPort = node.declaredErrorOutput();
        if (errPort == null) {
          input
              .apply(
                  node.beamLabel(),
                  ParDo.of(
                      new CamelRouteWriteDoFn(
                          endpoint, secrets, payloadField, preSteps, postSteps, null, null, null)))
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
                        new CamelRouteWriteDoFn(
                            endpoint,
                            secrets,
                            payloadField,
                            preSteps,
                            postSteps,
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
   * Validates either {@code kamelet} + {@code properties} (preferred, schema-validated via {@link
   * FdpKameletCatalog}) OR raw {@code uri} (checked against {@code allowedSchemes} and optional
   * {@code allowedFileRoot}) without resolving {@code secret://} tokens yet.
   */
  private static EndpointSpec parseAndValidateEndpoint(
      JsonNode cfg,
      String nodeId,
      String expectedRole,
      Set<String> allowedSchemes,
      Set<String> allowedKamelets,
      Path allowedFileRoot) {
    String kamelet = cfg.path("kamelet").asText("").trim();
    String uri = cfg.path("uri").asText("").trim();
    if (!kamelet.isEmpty() && !uri.isEmpty()) {
      throw new IllegalArgumentException(
          "Camel binding at " + nodeId + " must specify either 'kamelet' or 'uri', not both");
    }
    if (!kamelet.isEmpty()) {
      JsonNode propsNode = cfg.get("properties");
      FdpKameletCatalog.validate(kamelet, expectedRole, propsNode, allowedKamelets);
      Map<String, String> props = new LinkedHashMap<>();
      if (propsNode != null && propsNode.isObject()) {
        propsNode
            .properties()
            .forEach(
                e -> {
                  JsonNode v = e.getValue();
                  props.put(e.getKey(), v.isTextual() ? v.asText() : v.toString());
                });
      }
      if (allowedFileRoot != null && "file-watch-source".equals(kamelet)) {
        String fp = props.getOrDefault("filePath", "");
        if (!fp.isBlank()) {
          enforceFileRoot(Path.of(fp), allowedFileRoot, kamelet);
        }
      }
      return new EndpointSpec(
          kamelet,
          props,
          null,
          new LinkedHashSet<>(allowedSchemes),
          allowedFileRoot == null ? null : allowedFileRoot.toAbsolutePath().normalize().toString());
    }
    if (uri.isEmpty()) {
      throw new IllegalArgumentException(
          "Camel binding at " + nodeId + " requires either 'kamelet' (preferred) or 'uri'");
    }
    validateRawUriSchemeAndPath(uri, allowedSchemes, allowedFileRoot);
    return new EndpointSpec(
        null,
        Map.of(),
        uri,
        new LinkedHashSet<>(allowedSchemes),
        allowedFileRoot == null ? null : allowedFileRoot.toAbsolutePath().normalize().toString());
  }

  public static String resolveUri(
      String rawUri, SecretResolver secrets, Set<String> allowedSchemes) {
    return resolveUri(rawUri, secrets, allowedSchemes, null);
  }

  public static String resolveUri(
      String rawUri, SecretResolver secrets, Set<String> allowedSchemes, Path allowedFileRoot) {
    validateRawUriSchemeAndPath(rawUri, allowedSchemes, allowedFileRoot);
    Matcher matcher = SECRET_TOKEN.matcher(rawUri);
    StringBuffer resolved = new StringBuffer();
    while (matcher.find()) {
      String ref = matcher.group();
      if (SecretRef.isSecretRef(ref)) {
        matcher.appendReplacement(
            resolved, Matcher.quoteReplacement(secrets.resolve(new SecretRef(ref))));
      }
    }
    matcher.appendTail(resolved);
    return resolved.toString();
  }

  private static void validateRawUriSchemeAndPath(
      String rawUri, Set<String> allowedSchemes, Path allowedFileRoot) {
    int colon = rawUri.indexOf(':');
    if (colon <= 0) {
      throw new IllegalArgumentException("Invalid Camel endpoint URI (missing scheme): " + rawUri);
    }
    String scheme = rawUri.substring(0, colon).trim().toLowerCase(Locale.ROOT);
    Set<String> normalized = new LinkedHashSet<>();
    for (String s : allowedSchemes) {
      normalized.add(s.toLowerCase(Locale.ROOT));
    }
    if (!normalized.contains(scheme)) {
      throw new SecurityException(
          "Camel scheme '" + scheme + "' is forbidden; allowed schemes: " + normalized);
    }
    if ("file".equals(scheme)) {
      // No root means no local files at all, never every file.
      if (allowedFileRoot == null)
        throw new SecurityException(
            "Camel file endpoints are refused: this run has no allowed data root"
                + " (FDP_ALLOWED_DATA_ROOT): "
                + rawUri);
      int q = rawUri.indexOf('?');
      String pathPart = q >= 0 ? rawUri.substring(colon + 1, q) : rawUri.substring(colon + 1);
      while (pathPart.startsWith("//")) {
        pathPart = pathPart.substring(1);
      }
      Path target = Path.of(pathPart).toAbsolutePath().normalize();
      enforceFileRoot(target, allowedFileRoot, rawUri);
    }
  }

  private static void enforceFileRoot(Path target, Path allowedRoot, String context) {
    Path root = allowedRoot.toAbsolutePath().normalize();
    Path normalized = target.toAbsolutePath().normalize();
    if (!normalized.startsWith(root)) {
      throw new SecurityException("Camel file path escapes allowedRoot (" + root + "): " + context);
    }
  }

  private static String resolveCharset(String configured, String uri) {
    if (configured != null && !configured.isBlank()) {
      return configured.trim();
    }
    if (uri == null || uri.isBlank()) {
      return "";
    }
    int q = uri.indexOf('?');
    if (q < 0) {
      return "";
    }
    for (String pair : uri.substring(q + 1).split("&")) {
      int eq = pair.indexOf('=');
      if (eq > 0 && "charset".equalsIgnoreCase(pair.substring(0, eq).trim())) {
        return pair.substring(eq + 1).trim();
      }
    }
    return "";
  }

  /**
   * Serializable endpoint reference holding only {@code secret://} tokens — never resolved
   * credential values.
   */
  public record EndpointSpec(
      String kameletName,
      Map<String, String> rawProperties,
      String rawUri,
      Set<String> allowedSchemes,
      String allowedFileRoot)
      implements Serializable {

    public boolean isKamelet() {
      return kameletName != null && !kameletName.isBlank();
    }

    String resolveForWorker(SecretResolver secrets) {
      if (isKamelet()) {
        return FdpKameletCatalog.buildRuntimeUri(kameletName, rawProperties, secrets);
      }
      Path root = allowedFileRoot == null ? null : Path.of(allowedFileRoot);
      return resolveUri(rawUri, secrets, allowedSchemes, root);
    }

    public String redact() {
      if (isKamelet()) {
        return FdpKameletCatalog.redact(kameletName, rawProperties);
      }
      return rawUri == null ? "<empty>" : SECRET_TOKEN.matcher(rawUri).replaceAll("secret://***");
    }
  }

  private static final class CamelReadDoFn extends DoFn<String, Row> implements Serializable {
    private final EndpointSpec endpoint;
    private final SecretResolver secrets;
    private final int maxRecords;
    private final long pollTimeoutMs;
    private final String charsetName;
    private final boolean expandArrays;
    private final List<PayloadTransformStep> preSteps;
    private final List<PayloadTransformStep> postSteps;
    private final Schema schema;

    private transient DefaultCamelContext context;
    private transient ConsumerTemplate consumer;
    private transient String runtimeUri;
    private transient ObjectMapper mapper;
    private transient Charset charset;

    CamelReadDoFn(
        EndpointSpec endpoint,
        SecretResolver secrets,
        int maxRecords,
        long pollTimeoutMs,
        String charsetName,
        boolean expandArrays,
        List<PayloadTransformStep> preSteps,
        List<PayloadTransformStep> postSteps,
        Schema schema) {
      this.endpoint = endpoint;
      this.secrets = secrets;
      this.maxRecords = maxRecords;
      this.pollTimeoutMs = pollTimeoutMs;
      this.charsetName = charsetName;
      this.expandArrays = expandArrays;
      this.preSteps = new ArrayList<>(preSteps);
      this.postSteps = new ArrayList<>(postSteps);
      this.schema = schema;
    }

    @Setup
    public void setup() throws Exception {
      this.mapper = com.forwardmeasure.core.api.JsonTrees.mapper();
      this.charset =
          (charsetName == null || charsetName.isBlank())
              ? StandardCharsets.UTF_8
              : Charset.forName(charsetName);
      this.runtimeUri = endpoint.resolveForWorker(secrets);
      this.context = new DefaultCamelContext();
      this.context.start();
      this.consumer = context.createConsumerTemplate();
    }

    @ProcessElement
    public void process(@Element String ignored, OutputReceiver<Row> out) throws Exception {
      int emitted = 0;
      while (emitted < maxRecords) {
        Exchange ex = consumer.receive(runtimeUri, pollTimeoutMs);
        if (ex == null) {
          break;
        }
        try {
          emitted = processExchange(ex, emitted, out);
        } finally {
          consumer.doneUoW(ex);
        }
      }
    }

    private int processExchange(Exchange ex, int emitted, OutputReceiver<Row> out)
        throws Exception {
      // Streaming fast-path: avoid buffering multi-GB delimited or JSONL files as one String
      if (preSteps.isEmpty() && expandArrays && !postSteps.isEmpty()) {
        PayloadTransformStep first = postSteps.get(0);
        if ("delimited_to_json".equals(first.type()) || "jsonl_split".equals(first.type())) {
          List<PayloadTransformStep> tail = postSteps.subList(1, postSteps.size());
          return streamLineByLine(ex, first, tail, emitted, out);
        }
      }
      String raw = readBodyAsString(ex);
      if (raw == null) {
        return emitted;
      }
      List<String> afterPre = PayloadTransformStep.applyAllExpanding(raw, preSteps, expandArrays);
      for (String item : afterPre) {
        List<String> afterPost =
            PayloadTransformStep.applyAllExpanding(item, postSteps, expandArrays);
        for (String finalPayload : afterPost) {
          if (emitted >= maxRecords) {
            return emitted;
          }
          out.output(FdpCoreBindings.payloadToRow(finalPayload, schema, mapper));
          emitted++;
        }
      }
      return emitted;
    }

    private int streamLineByLine(
        Exchange ex,
        PayloadTransformStep first,
        List<PayloadTransformStep> tail,
        int emitted,
        OutputReceiver<Row> out)
        throws Exception {
      try (BufferedReader reader = openLineReader(ex)) {
        if (reader == null) {
          return emitted;
        }
        PayloadTransformStep.DelimitedHeader header = null;
        if ("delimited_to_json".equals(first.type())) {
          String headerLine = PayloadTransformStep.readLogicalRecord(reader);
          if (headerLine == null || headerLine.isBlank()) {
            return emitted;
          }
          header = PayloadTransformStep.parseDelimitedHeader(headerLine, first.delimiter());
        }
        String line;
        while (emitted < maxRecords
            && (line =
                    header != null
                        ? PayloadTransformStep.readLogicalRecord(reader)
                        : reader.readLine())
                != null) {
          if (line.isBlank()) {
            continue;
          }
          String item =
              header != null
                  ? PayloadTransformStep.delimitedLineToJson(line, header, mapper)
                  : line.trim();
          List<String> afterTail = PayloadTransformStep.applyAllExpanding(item, tail, true);
          for (String finalPayload : afterTail) {
            if (emitted >= maxRecords) {
              return emitted;
            }
            out.output(FdpCoreBindings.payloadToRow(finalPayload, schema, mapper));
            emitted++;
          }
        }
      }
      return emitted;
    }

    private BufferedReader openLineReader(Exchange ex) throws Exception {
      Object rawBody = ex.getIn().getBody();
      if (rawBody instanceof String s) {
        return new BufferedReader(new StringReader(s));
      }
      if (rawBody instanceof InputStream is) {
        return new BufferedReader(new InputStreamReader(is, charset));
      }
      File file = ex.getIn().getBody(File.class);
      if (file != null && file.isFile()) {
        return Files.newBufferedReader(file.toPath(), charset);
      }
      String fallback = ex.getIn().getBody(String.class);
      return fallback == null ? null : new BufferedReader(new StringReader(fallback));
    }

    private String readBodyAsString(Exchange ex) {
      if (charsetName != null && !charsetName.isBlank()) {
        byte[] bytes = ex.getIn().getBody(byte[].class);
        return bytes == null ? ex.getIn().getBody(String.class) : new String(bytes, charset);
      }
      return ex.getIn().getBody(String.class);
    }

    @Teardown
    public void teardown() {
      try {
        if (consumer != null) {
          consumer.close();
        }
      } catch (Exception ignored) {
        System.getLogger(FdpCamelBindings.class.getName())
            .log(System.Logger.Level.DEBUG, "Ignored close error", ignored);
      }
      try {
        if (context != null) {
          context.close();
        }
      } catch (Exception ignored) {
        System.getLogger(FdpCamelBindings.class.getName())
            .log(System.Logger.Level.DEBUG, "Ignored close error", ignored);
      }
    }
  }

  private static final class CamelRouteWriteDoFn extends DoFn<Row, Row> implements Serializable {
    private final EndpointSpec endpoint;
    private final SecretResolver secrets;
    private final String payloadField;
    private final List<PayloadTransformStep> preSteps;
    private final List<PayloadTransformStep> postSteps;
    private final TupleTag<Row> mainTag;
    private final TupleTag<Row> errTag;
    private final Schema errSchema;

    private transient DefaultCamelContext context;
    private transient ProducerTemplate producer;
    private transient String runtimeUri;
    private transient ObjectMapper mapper;

    CamelRouteWriteDoFn(
        EndpointSpec endpoint,
        SecretResolver secrets,
        String payloadField,
        List<PayloadTransformStep> preSteps,
        List<PayloadTransformStep> postSteps,
        TupleTag<Row> mainTag,
        TupleTag<Row> errTag,
        Schema errSchema) {
      this.endpoint = endpoint;
      this.secrets = secrets;
      this.payloadField = payloadField;
      this.preSteps = new ArrayList<>(preSteps);
      this.postSteps = new ArrayList<>(postSteps);
      this.mainTag = mainTag;
      this.errTag = errTag;
      this.errSchema = errSchema;
    }

    @Setup
    public void setup() throws Exception {
      this.mapper = com.forwardmeasure.core.api.JsonTrees.mapper();
      this.runtimeUri = endpoint.resolveForWorker(secrets);
      this.context = new DefaultCamelContext();
      this.context.start();
      this.producer = context.createProducerTemplate();
    }

    @ProcessElement
    public void process(@Element Row row, MultiOutputReceiver out) {
      try {
        String initial = FdpCoreBindings.rowToPayload(row, payloadField, mapper);
        String outbound = PayloadTransformStep.applyAll(initial, preSteps);
        String reply = producer.requestBody(runtimeUri, outbound, String.class);
        if (reply != null && !postSteps.isEmpty()) {
          PayloadTransformStep.applyAll(reply, postSteps);
        }
      } catch (Exception ex) {
        if (errTag == null) {
          throw new IllegalStateException(
              "WriteToCamel route failed (" + endpoint.redact() + "): " + ex.getMessage(), ex);
        }
        Row.Builder err = Row.withSchema(errSchema);
        for (Schema.Field field : errSchema.getFields()) {
          if ("error_message".equals(field.getName())
              || "error".equals(field.getName())
              || "reason".equals(field.getName())) {
            err.addValue(ex.getMessage());
          } else if ("failed_record".equals(field.getName())) {
            err.addValue(row.toString());
          } else if (row.getSchema().hasField(field.getName())) {
            err.addValue(row.getValue(field.getName()));
          } else {
            err.addValue(null);
          }
        }
        out.get(errTag).output(err.build());
      }
    }

    @Teardown
    public void teardown() {
      try {
        if (producer != null) {
          producer.close();
        }
      } catch (Exception ignored) {
        System.getLogger(FdpCamelBindings.class.getName())
            .log(System.Logger.Level.DEBUG, "Ignored close error", ignored);
      }
      try {
        if (context != null) {
          context.close();
        }
      } catch (Exception ignored) {
        System.getLogger(FdpCamelBindings.class.getName())
            .log(System.Logger.Level.DEBUG, "Ignored close error", ignored);
      }
    }
  }
}
