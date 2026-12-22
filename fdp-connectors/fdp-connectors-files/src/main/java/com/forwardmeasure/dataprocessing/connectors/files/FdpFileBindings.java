package com.forwardmeasure.dataprocessing.connectors.files;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.io.files.FileBindings;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingDescriptor;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;

/**
 * Pure-Java file bindings backed by {@link FileBindings} plus {@code ReadDelimitedFile} supporting
 * arbitrary delimiter (e.g. {@code |}), path-allowlist enforcement, and legacy FDS's {@code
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
            "ReadDelimitedFile", "fdp.files.csv.read", "1.0.0", true, false, true, "sdk");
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
        String splitRegex = java.util.regex.Pattern.quote(delimiter);
        List<String> lines;
        try {
          lines = Files.readAllLines(resolved, charset);
        } catch (IOException ex) {
          throw new IllegalArgumentException("Cannot read delimited file: " + resolved, ex);
        }
        if (lines.isEmpty()) {
          throw new IllegalArgumentException("Delimited file is empty: " + resolved);
        }

        // Duplicate-header rule: first column wins, unnamed columns skipped (matches legacy FDS A7)
        String[] rawHeaders = lines.get(0).split(splitRegex, -1);
        List<Integer> keptIndices = new ArrayList<>();
        Schema.Builder schemaBuilder = Schema.builder();
        java.util.Set<String> seen = new java.util.HashSet<>();
        for (int i = 0; i < rawHeaders.length; i++) {
          String h = rawHeaders[i].trim();
          if (!h.isEmpty() && seen.add(h)) {
            keptIndices.add(i);
            schemaBuilder.addStringField(h);
          }
        }
        Schema schema = schemaBuilder.build();
        List<Row> rows = new ArrayList<>();
        for (int r = 1; r < lines.size(); r++) {
          String line = lines.get(r);
          if (line.isBlank()) {
            continue;
          }
          String[] cols = line.split(splitRegex, -1);
          Row.Builder rb = Row.withSchema(schema);
          for (int idx : keptIndices) {
            rb.addValue(idx < cols.length ? cols[idx] : "");
          }
          rows.add(rb.build());
        }
        PCollection<Row> pc =
            pipeline.apply(node.beamLabel(), Create.of(rows).withRowSchema(schema));
        return Map.of("main", pc);
      }
    };
  }
}
