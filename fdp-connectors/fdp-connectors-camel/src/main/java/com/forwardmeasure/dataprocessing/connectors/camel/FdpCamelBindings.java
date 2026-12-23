package com.forwardmeasure.dataprocessing.connectors.camel;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.forwardmeasure.dataprocessing.api.SecretRef;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.compiler.FdpCoreBindings;
import com.forwardmeasure.dataprocessing.compiler.PayloadTransformStep;
import java.io.Serializable;
import java.nio.charset.Charset;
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
 * Opt-in generic Apache Camel connector modeling every source and sink as a <b>micro-route</b>:
 *
 * <ul>
 *   <li><b>Sink ({@code WriteToCamel}):</b> {@code Row/JSON -> pre_steps (jq/xslt) -> Camel
 *       endpoint -> post_steps (jq/xslt)}, with scheme allowlist, {@code secret://} resolution, and
 *       optional DLQ routing.
 *   <li><b>Source ({@code ReadFromCamel}):</b> bounded {@code ConsumerTemplate} poll ({@code
 *       max_records}, {@code poll_timeout_ms}) → {@code pre_steps} → {@code post_steps} → typed
 *       Beam {@link Row} matching the declared {@code schema} (JSON object fields or raw {@code
 *       payload} string).
 * </ul>
 */
public final class FdpCamelBindings {

  public static final Set<String> DEFAULT_ALLOWED_SCHEMES =
      Set.of("direct", "seda", "file", "http", "https", "sftp", "ftp", "jms", "rabbitmq", "kafka", "pulsar");

  private static final Pattern SECRET_TOKEN = Pattern.compile("secret://[A-Za-z0-9._:/-]+");

  private FdpCamelBindings() {}

  public static Map<String, NodeBinding> all(SecretResolver secrets) {
    return all(secrets, DEFAULT_ALLOWED_SCHEMES);
  }

  public static Map<String, NodeBinding> all(SecretResolver secrets, Set<String> allowedSchemes) {
    Map<String, NodeBinding> map = new LinkedHashMap<>();
    NodeBinding read = readFromCamel(secrets, allowedSchemes);
    NodeBinding write = writeToCamel(secrets, allowedSchemes);
    map.put(read.descriptor().yamlType(), read);
    map.put(write.descriptor().yamlType(), write);
    return map;
  }

  public static NodeBinding readFromCamel(SecretResolver secrets, Set<String> allowedSchemes) {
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
        String uri = resolveUri(requireNonBlank(cfg, "uri", node.nodeId()), secrets, allowedSchemes);
        int maxRecords = Math.max(1, cfg.path("max_records").asInt(1000));
        long pollTimeoutMs = Math.max(50L, cfg.path("poll_timeout_ms").asLong(500L));
        boolean expandArrays = cfg.path("expand_arrays").asBoolean(true);
        String charsetName = resolveCharset(cfg.path("charset").asText(""), uri);
        List<PayloadTransformStep> preSteps = PayloadTransformStep.parseAndValidate(cfg.get("pre_steps"));
        List<PayloadTransformStep> postSteps = PayloadTransformStep.parseAndValidate(cfg.get("post_steps"));
        Schema schema = SchemaConverter.toBeamSchema(node.outputs().get("main").schema());

        List<Row> rows =
            pollBounded(
                uri, maxRecords, pollTimeoutMs, charsetName, expandArrays, preSteps, postSteps, schema);
        PCollection<Row> pc = pipeline.apply(node.beamLabel(), Create.of(rows).withRowSchema(schema));
        return Map.of("main", pc);
      }
    };
  }

  public static NodeBinding writeToCamel(SecretResolver secrets, Set<String> allowedSchemes) {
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
        String uri = resolveUri(requireNonBlank(cfg, "uri", node.nodeId()), secrets, allowedSchemes);
        String payloadField = cfg.path("payload_field").asText("");
        List<PayloadTransformStep> preSteps = PayloadTransformStep.parseAndValidate(cfg.get("pre_steps"));
        List<PayloadTransformStep> postSteps = PayloadTransformStep.parseAndValidate(cfg.get("post_steps"));

        PCollection<Row> input = inputs.values().iterator().next();
        String errPort = node.declaredErrorOutput();
        if (errPort == null) {
          input
              .apply(
                  node.beamLabel(),
                  ParDo.of(
                      new CamelRouteWriteDoFn(
                          uri, payloadField, preSteps, postSteps, null, null, null)))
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
                            uri, payloadField, preSteps, postSteps, mainTag, errTag, errSchema))
                    .withOutputTags(mainTag, TupleTagList.of(errTag)));
        Map<String, PCollection<Row>> outputs = new LinkedHashMap<>();
        outputs.put(errPort, tuple.get(errTag).setRowSchema(errSchema));
        return outputs;
      }
    };
  }

  private static List<Row> pollBounded(
      String uri,
      int maxRecords,
      long pollTimeoutMs,
      String charsetName,
      boolean expandArrays,
      List<PayloadTransformStep> preSteps,
      List<PayloadTransformStep> postSteps,
      Schema schema) {
    ObjectMapper mapper = new ObjectMapper();
    Charset charset =
        (charsetName == null || charsetName.isBlank()) ? null : Charset.forName(charsetName);
    List<Row> rows = new ArrayList<>();
    try (DefaultCamelContext ctx = new DefaultCamelContext()) {
      ctx.start();
      try (ConsumerTemplate consumer = ctx.createConsumerTemplate()) {
        while (rows.size() < maxRecords) {
          Exchange ex = consumer.receive(uri, pollTimeoutMs);
          if (ex == null) {
            break;
          }
          String raw;
          if (charset != null) {
            byte[] bytes = ex.getIn().getBody(byte[].class);
            raw = bytes == null ? ex.getIn().getBody(String.class) : new String(bytes, charset);
          } else {
            raw = ex.getIn().getBody(String.class);
          }
          if (raw == null) {
            continue;
          }
          List<String> afterPre =
              PayloadTransformStep.applyAllExpanding(raw, preSteps, expandArrays);
          for (String item : afterPre) {
            List<String> afterPost =
                PayloadTransformStep.applyAllExpanding(item, postSteps, expandArrays);
            for (String finalPayload : afterPost) {
              if (rows.size() >= maxRecords) {
                break;
              }
              rows.add(FdpCoreBindings.payloadToRow(finalPayload, schema, mapper));
            }
            if (rows.size() >= maxRecords) {
              break;
            }
          }
        }
      }
    } catch (RuntimeException ex) {
      throw ex;
    } catch (Exception ex) {
      throw new IllegalStateException("ReadFromCamel route failed: " + ex.getMessage(), ex);
    }
    return rows;
  }

  private static String resolveCharset(String configured, String uri) {
    if (configured != null && !configured.isBlank()) {
      return configured.trim();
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

  public static String resolveUri(
      String rawUri, SecretResolver secrets, Set<String> allowedSchemes) {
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

  private static String requireNonBlank(JsonNode cfg, String key, String nodeId) {
    String val = cfg.path(key).asText("");
    if (val.isBlank()) {
      throw new IllegalArgumentException(
          "Camel binding requires non-blank '" + key + "' at " + nodeId);
    }
    return val;
  }

  private static final class CamelRouteWriteDoFn extends DoFn<Row, Row> implements Serializable {
    private final String uri;
    private final String payloadField;
    private final List<PayloadTransformStep> preSteps;
    private final List<PayloadTransformStep> postSteps;
    private final TupleTag<Row> mainTag;
    private final TupleTag<Row> errTag;
    private final Schema errSchema;

    private transient DefaultCamelContext context;
    private transient ProducerTemplate producer;
    private transient ObjectMapper mapper;

    CamelRouteWriteDoFn(
        String uri,
        String payloadField,
        List<PayloadTransformStep> preSteps,
        List<PayloadTransformStep> postSteps,
        TupleTag<Row> mainTag,
        TupleTag<Row> errTag,
        Schema errSchema) {
      this.uri = uri;
      this.payloadField = payloadField;
      this.preSteps = new ArrayList<>(preSteps);
      this.postSteps = new ArrayList<>(postSteps);
      this.mainTag = mainTag;
      this.errTag = errTag;
      this.errSchema = errSchema;
    }

    @Setup
    public void setup() throws Exception {
      this.mapper = new ObjectMapper();
      this.context = new DefaultCamelContext();
      this.context.start();
      this.producer = context.createProducerTemplate();
    }

    @ProcessElement
    public void process(@Element Row row, MultiOutputReceiver out) {
      try {
        String initial = extractPayload(row);
        String outbound = PayloadTransformStep.applyAll(initial, preSteps);
        String reply = producer.requestBody(uri, outbound, String.class);
        if (reply != null && !postSteps.isEmpty()) {
          PayloadTransformStep.applyAll(reply, postSteps);
        }
      } catch (Exception ex) {
        if (errTag == null) {
          throw new IllegalStateException("WriteToCamel route failed: " + ex.getMessage(), ex);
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

    private String extractPayload(Row row) throws Exception {
      return FdpCoreBindings.rowToPayload(row, payloadField, mapper);
    }

    @Teardown
    public void teardown() {
      try {
        if (producer != null) {
          producer.close();
        }
      } catch (Exception ignored) {
      }
      try {
        if (context != null) {
          context.close();
        }
      } catch (Exception ignored) {
      }
    }
  }
}
