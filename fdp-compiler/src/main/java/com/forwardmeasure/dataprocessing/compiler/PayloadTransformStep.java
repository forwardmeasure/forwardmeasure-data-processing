package com.forwardmeasure.dataprocessing.compiler;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.Serializable;
import java.io.StringReader;
import java.io.StringWriter;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import javax.xml.XMLConstants;
import javax.xml.transform.Templates;
import javax.xml.transform.Transformer;
import javax.xml.transform.TransformerFactory;
import javax.xml.transform.stream.StreamResult;
import javax.xml.transform.stream.StreamSource;
import net.thisptr.jackson.jq.BuiltinFunctionLoader;
import net.thisptr.jackson.jq.JsonQuery;
import net.thisptr.jackson.jq.Scope;
import net.thisptr.jackson.jq.Versions;

/**
 * Shared pure-Java payload transformation engine reused across {@code TransformPayload} nodes and
 * Camel micro-routes ({@code pre_steps} / {@code post_steps}).
 *
 * <ul>
 *   <li>{@code jq}: JSON transformation via {@code jackson-jq} (jq 1.7 builtins); supports 1-to-N
 *       fan-out when emitting multiple values or a JSON array.
 *   <li>{@code xslt}: XML transformation via Saxon-HE (XSLT 3.0) with strict XXE / external-DTD /
 *       external-stylesheet protections.
 *   <li>{@code delimited_to_json} (alias {@code delimited}): parses CSV/TSV/PSV text honoring
 *       {@code duplicate_headers: first_wins} into a JSON array of row objects (1-to-N fan-out).
 *   <li>{@code jsonl_split} (alias {@code jsonl}): splits newline-delimited JSON into individual
 *       JSON objects.
 * </ul>
 */
public record PayloadTransformStep(String type, String program, String delimiter)
    implements Serializable {

  private static final ObjectMapper SHARED_MAPPER =
      com.forwardmeasure.platform.api.JsonTrees.mapper();
  private static final Scope JQ_ROOT_SCOPE = initJqScope();
  private static final ConcurrentMap<String, JsonQuery> JQ_CACHE = new ConcurrentHashMap<>();
  private static final ConcurrentMap<String, Templates> XSLT_CACHE = new ConcurrentHashMap<>();

  private static Scope initJqScope() {
    Scope root = Scope.newEmptyScope();
    BuiltinFunctionLoader.getInstance().loadFunctions(Versions.JQ_1_7, root);
    return root;
  }

  public PayloadTransformStep(String type, String program) {
    this(type, program, ",");
  }

  public PayloadTransformStep {
    if (type == null || type.isBlank()) {
      throw new IllegalArgumentException(
          "Payload step requires non-blank 'type' (jq, xslt, delimited, delimited_to_json, jsonl,"
              + " jsonl_split)");
    }
    type = normalizeType(type);
    delimiter = (delimiter == null || delimiter.isEmpty()) ? "," : delimiter;
    if (("jq".equals(type) || "xslt".equals(type)) && (program == null || program.isBlank())) {
      throw new IllegalArgumentException(
          "Step '" + type + "' requires non-blank 'expression' or 'stylesheet'");
    }
    if (program == null) {
      program = "";
    }
  }

  private static String normalizeType(String raw) {
    String t = raw.trim().toLowerCase(Locale.ROOT);
    return switch (t) {
      case "jq", "xslt" -> t;
      case "delimited", "delimited_to_json" -> "delimited_to_json";
      case "jsonl", "jsonl_split" -> "jsonl_split";
      default ->
          throw new IllegalArgumentException(
              "Unsupported payload step type '"
                  + raw
                  + "' (supported: jq, xslt, delimited_to_json, jsonl_split)");
    };
  }

  public static List<PayloadTransformStep> parseAndValidate(JsonNode stepsNode) {
    if (stepsNode == null || stepsNode.isMissingNode() || stepsNode.isNull()) {
      return List.of();
    }
    if (!stepsNode.isArray()) {
      throw new IllegalArgumentException("pre_steps/post_steps/steps must be a YAML list");
    }
    List<PayloadTransformStep> steps = new ArrayList<>();
    for (JsonNode n : stepsNode) {
      String type = n.path("type").asText("");
      String normalized = normalizeType(type);
      String program =
          "xslt".equals(normalized)
              ? n.path("stylesheet").asText(n.path("expression").asText(""))
              : n.path("expression").asText("");
      String delimiter = n.path("delimiter").asText(",");
      PayloadTransformStep step = new PayloadTransformStep(normalized, program, delimiter);
      step.validate();
      steps.add(step);
    }
    return List.copyOf(steps);
  }

  public void validate() {
    if ("jq".equals(type)) {
      try {
        JsonQuery.compile(program, Versions.JQ_1_7);
      } catch (Exception ex) {
        throw new IllegalArgumentException("Invalid jq expression: " + ex.getMessage(), ex);
      }
    } else if ("xslt".equals(type)) {
      try {
        secureSaxonFactory().newTemplates(new StreamSource(new StringReader(program)));
      } catch (Exception ex) {
        throw new IllegalArgumentException("Invalid XSLT stylesheet: " + ex.getMessage(), ex);
      }
    }
  }

  public static String applyAll(String payload, List<PayloadTransformStep> steps) {
    String current = payload;
    for (PayloadTransformStep step : steps) {
      current = step.apply(current);
    }
    return current;
  }

  /**
   * Executes steps and expands 1-to-N fan-out when the final output is a JSON array (from {@code
   * delimited_to_json}, {@code jsonl_split}, or {@code jq} returning an array) when {@code
   * expandArrays} is true.
   */
  public static List<String> applyAllExpanding(
      String payload, List<PayloadTransformStep> steps, boolean expandArrays) {
    if (steps.isEmpty()) {
      return List.of(payload);
    }
    List<String> items = List.of(payload);
    for (PayloadTransformStep step : steps) {
      List<String> next = new ArrayList<>();
      for (String item : items) {
        next.addAll(step.applyMany(item, expandArrays));
      }
      items = next;
    }
    return items;
  }

  public String apply(String payload) {
    List<String> out = applyMany(payload, false);
    if (out.isEmpty()) {
      throw new IllegalArgumentException(type + " step produced no output");
    }
    return out.get(0);
  }

  public List<String> applyMany(String payload, boolean expandArrays) {
    return switch (type) {
      case "jq" -> applyJq(payload, expandArrays);
      case "xslt" -> List.of(applyXslt(payload));
      case "delimited_to_json" -> applyDelimitedToJson(payload, expandArrays);
      case "jsonl_split" -> applyJsonlSplit(payload, expandArrays);
      default -> throw new IllegalStateException("Unexpected step type: " + type);
    };
  }

  private List<String> applyJq(String payload, boolean expandArrays) {
    try {
      JsonNode input = SHARED_MAPPER.readTree(payload);
      JsonQuery query =
          JQ_CACHE.computeIfAbsent(
              program,
              p -> {
                try {
                  return JsonQuery.compile(p, Versions.JQ_1_7);
                } catch (Exception ex) {
                  throw new IllegalArgumentException(
                      "Invalid jq expression: " + ex.getMessage(), ex);
                }
              });
      Scope child = Scope.newChildScope(JQ_ROOT_SCOPE);
      List<JsonNode> results = new ArrayList<>();
      query.apply(child, input, results::add);
      if (results.isEmpty()) {
        return List.of();
      }
      if (expandArrays) {
        List<String> out = new ArrayList<>();
        for (JsonNode res : results) {
          if (res.isArray()) {
            for (JsonNode el : res) {
              out.add(SHARED_MAPPER.writeValueAsString(el));
            }
          } else {
            out.add(SHARED_MAPPER.writeValueAsString(res));
          }
        }
        return out;
      }
      return results.size() == 1
          ? List.of(SHARED_MAPPER.writeValueAsString(results.get(0)))
          : List.of(SHARED_MAPPER.writeValueAsString(results));
    } catch (RuntimeException ex) {
      throw ex;
    } catch (Exception ex) {
      throw new IllegalArgumentException("jq transform failed: " + ex.getMessage(), ex);
    }
  }

  private String applyXslt(String payload) {
    try {
      Templates templates =
          XSLT_CACHE.computeIfAbsent(
              program,
              p -> {
                try {
                  return secureSaxonFactory().newTemplates(new StreamSource(new StringReader(p)));
                } catch (Exception ex) {
                  throw new IllegalArgumentException(
                      "Invalid XSLT stylesheet: " + ex.getMessage(), ex);
                }
              });
      Transformer transformer = templates.newTransformer();
      StringWriter writer = new StringWriter();
      transformer.transform(new StreamSource(new StringReader(payload)), new StreamResult(writer));
      return writer.toString();
    } catch (RuntimeException ex) {
      throw ex;
    } catch (Exception ex) {
      throw new IllegalArgumentException("XSLT transform failed: " + ex.getMessage(), ex);
    }
  }

  public record DelimitedHeader(
      List<Integer> keptIndices, List<String> keptNames, String splitRegex)
      implements Serializable {}

  public static DelimitedHeader parseDelimitedHeader(String headerLine, String delimiter) {
    String delim = (delimiter == null || delimiter.isEmpty()) ? "," : delimiter;
    List<String> rawHeaders = parseDelimitedRecord(headerLine, delim);
    List<Integer> keptIdx = new ArrayList<>();
    List<String> keptNames = new ArrayList<>();
    Set<String> seen = new HashSet<>();
    // duplicate_headers: first_wins
    for (int i = 0; i < rawHeaders.size(); i++) {
      String h = rawHeaders.get(i).trim();
      if (!h.isEmpty() && seen.add(h)) {
        keptIdx.add(i);
        keptNames.add(h);
      }
    }
    return new DelimitedHeader(List.copyOf(keptIdx), List.copyOf(keptNames), delim);
  }

  public static String delimitedLineToJson(String line, DelimitedHeader header, ObjectMapper mapper)
      throws Exception {
    List<String> cols = parseDelimitedRecord(line, header.splitRegex());
    Map<String, String> obj = new LinkedHashMap<>();
    List<Integer> keptIdx = header.keptIndices();
    List<String> keptNames = header.keptNames();
    for (int k = 0; k < keptIdx.size(); k++) {
      int idx = keptIdx.get(k);
      obj.put(keptNames.get(k), idx < cols.size() ? cols.get(idx) : "");
    }
    return mapper.writeValueAsString(obj);
  }

  /**
   * RFC-4180 compatible record parser honoring quoted fields, embedded delimiters, and doubled
   * quote escapes ({@code ""}).
   */
  public static List<String> parseDelimitedRecord(String record, String delimiter) {
    String delim = (delimiter == null || delimiter.isEmpty()) ? "," : delimiter;
    char d = delim.charAt(0);
    List<String> fields = new ArrayList<>();
    StringBuilder current = new StringBuilder();
    boolean inQuotes = false;
    int len = record.length();
    for (int i = 0; i < len; i++) {
      char c = record.charAt(i);
      if (inQuotes) {
        if (c == '"') {
          if (i + 1 < len && record.charAt(i + 1) == '"') {
            current.append('"');
            i++;
          } else {
            inQuotes = false;
          }
        } else {
          current.append(c);
        }
      } else {
        if (c == '"' && current.length() == 0) {
          inQuotes = true;
        } else if (c == d && (delim.length() == 1 || record.startsWith(delim, i))) {
          fields.add(current.toString());
          current.setLength(0);
          if (delim.length() > 1) {
            i += delim.length() - 1;
          }
        } else {
          current.append(c);
        }
      }
    }
    fields.add(current.toString());
    return fields;
  }

  /** Reads one logical RFC-4180 record (supporting quoted multiline fields) from a reader. */
  public static String readLogicalRecord(java.io.BufferedReader reader) throws java.io.IOException {
    String line = reader.readLine();
    if (line == null) {
      return null;
    }
    if (!hasOddQuotes(line)) {
      return line;
    }
    StringBuilder sb = new StringBuilder(line);
    while (true) {
      String next = reader.readLine();
      if (next == null) {
        return sb.toString();
      }
      sb.append('\n').append(next);
      if (!hasOddQuotes(sb)) {
        return sb.toString();
      }
    }
  }

  private static boolean hasOddQuotes(CharSequence s) {
    int count = 0;
    for (int i = 0; i < s.length(); i++) {
      if (s.charAt(i) == '"') {
        count++;
      }
    }
    return (count & 1) == 1;
  }

  private List<String> applyDelimitedToJson(String payload, boolean expandArrays) {
    try (java.io.BufferedReader reader = new java.io.BufferedReader(new StringReader(payload))) {
      String headerLine = readLogicalRecord(reader);
      if (headerLine == null || headerLine.isBlank()) {
        return List.of();
      }
      DelimitedHeader header = parseDelimitedHeader(headerLine, delimiter);
      List<String> objects = new ArrayList<>();
      String line;
      while ((line = readLogicalRecord(reader)) != null) {
        if (line.isBlank()) {
          continue;
        }
        objects.add(delimitedLineToJson(line, header, SHARED_MAPPER));
      }
      if (expandArrays) {
        return objects;
      }
      return List.of("[" + String.join(",", objects) + "]");
    } catch (Exception ex) {
      throw new IllegalArgumentException(
          "delimited_to_json transform failed: " + ex.getMessage(), ex);
    }
  }

  private List<String> applyJsonlSplit(String payload, boolean expandArrays) {
    String[] lines = payload.split("\\r?\\n");
    List<String> out = new ArrayList<>();
    for (String line : lines) {
      if (!line.isBlank()) {
        String trimmed = line.trim();
        try {
          SHARED_MAPPER.readTree(trimmed);
        } catch (Exception ex) {
          throw new IllegalArgumentException("Invalid JSONL line: " + ex.getMessage(), ex);
        }
        out.add(trimmed);
      }
    }
    if (expandArrays) {
      return out;
    }
    return List.of("[" + String.join(",", out) + "]");
  }

  private static TransformerFactory secureSaxonFactory() throws Exception {
    TransformerFactory factory = new net.sf.saxon.TransformerFactoryImpl();
    factory.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
    factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
    factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_STYLESHEET, "");
    return factory;
  }
}
