package com.forwardmeasure.dataprocessing.connectors.files;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.io.files.FileBindings;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingDescriptor;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;

/**
 * Pure-Java file bindings backed by {@link FileBindings} plus worker-side streaming {@code
 * ReadDelimitedFile} supporting arbitrary delimiter (e.g. {@code |}, {@code \t}), RFC-4180 quoted
 * fields, path-allowlist confinement, zero full-file driver buffering, and legacy FDS's {@code
 * duplicate_headers: first_wins} rule.
 */
public final class FdpFileBindings {

  private FdpFileBindings() {}

  public static Map<String, NodeBinding> all(Path allowedRoot) {
    Map<String, NodeBinding> map = new LinkedHashMap<>(FileBindings.all(allowedRoot));
    NodeBinding delimited = readDelimitedFile(allowedRoot);
    map.put(delimited.descriptor().yamlType(), delimited);
    return map;
  }

  public static NodeBinding readDelimitedFile(Path allowedRoot) {
    Path normalizedRoot = allowedRoot.toAbsolutePath().normalize();
    BindingDescriptor desc =
        new BindingDescriptor(
            "ReadDelimitedFile", "fdp.files.csv.read", "1.0.0", true, false, false, "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        JsonNode cfg = node.config();
        String rawPath = cfg.path("path").asText("");
        if (rawPath.isBlank()) {
          throw new IllegalArgumentException(
              "ReadDelimitedFile requires non-blank 'path' at " + node.nodeId());
        }
        Path resolved = normalizedRoot.resolve(rawPath).normalize();
        if (!resolved.startsWith(normalizedRoot)) {
          throw new SecurityException("Path escapes allowed root: " + rawPath);
        }
        String delimiter = cfg.path("delimiter").asText(",");
        String charsetName = cfg.path("charset").asText("");
        Charset charset =
            charsetName.isBlank() ? StandardCharsets.UTF_8 : Charset.forName(charsetName);

        // Read ONLY the header line at graph-build time to establish the typed Beam Row schema
        String headerLine;
        try (BufferedReader reader = Files.newBufferedReader(resolved, charset)) {
          headerLine = readLogicalRecord(reader);
        } catch (IOException ex) {
          throw new IllegalArgumentException("Cannot read delimited file: " + resolved, ex);
        }
        if (headerLine == null || headerLine.isBlank()) {
          throw new IllegalArgumentException("Delimited file is empty: " + resolved);
        }

        // Duplicate-header rule: first column wins, unnamed columns skipped (matches legacy FDS A7)
        List<String> rawHeaders = parseDelimitedRecord(headerLine, delimiter);
        List<Integer> keptIndices = new ArrayList<>();
        Schema.Builder schemaBuilder = Schema.builder();
        Set<String> seen = new HashSet<>();
        for (int i = 0; i < rawHeaders.size(); i++) {
          String h = rawHeaders.get(i).trim();
          if (!h.isEmpty() && seen.add(h)) {
            keptIndices.add(i);
            schemaBuilder.addStringField(h);
          }
        }
        Schema schema = schemaBuilder.build();

        // Stream all data records on workers (zero full-file driver buffering)
        PCollection<Row> pc =
            pipeline
                .apply(node.beamLabel() + ".Path", Create.of(resolved.toString()))
                .apply(
                    node.beamLabel(),
                    ParDo.of(
                        new DelimitedFileReadDoFn(
                            delimiter, charset.name(), keptIndices, schema)))
                .setRowSchema(schema);
        return Map.of("main", pc);
      }
    };
  }

  private static final class DelimitedFileReadDoFn extends DoFn<String, Row>
      implements Serializable {
    private static final long serialVersionUID = 1L;
    private final String delimiter;
    private final String charsetName;
    private final List<Integer> keptIndices;
    private final Schema schema;

    DelimitedFileReadDoFn(
        String delimiter, String charsetName, List<Integer> keptIndices, Schema schema) {
      this.delimiter = delimiter;
      this.charsetName = charsetName;
      this.keptIndices = List.copyOf(keptIndices);
      this.schema = schema;
    }

    @ProcessElement
    public void process(@Element String filePath, OutputReceiver<Row> out) throws IOException {
      try (BufferedReader reader =
          Files.newBufferedReader(Path.of(filePath), Charset.forName(charsetName))) {
        // Skip header line
        if (readLogicalRecord(reader) == null) {
          return;
        }
        String line;
        while ((line = readLogicalRecord(reader)) != null) {
          if (line.isBlank()) {
            continue;
          }
          List<String> cols = parseDelimitedRecord(line, delimiter);
          Row.Builder rb = Row.withSchema(schema);
          for (int idx : keptIndices) {
            rb.addValue(idx < cols.size() ? cols.get(idx) : "");
          }
          out.output(rb.build());
        }
      }
    }
  }

  private static List<String> parseDelimitedRecord(String record, String delimiter) {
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

  private static String readLogicalRecord(BufferedReader reader) throws IOException {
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
}
