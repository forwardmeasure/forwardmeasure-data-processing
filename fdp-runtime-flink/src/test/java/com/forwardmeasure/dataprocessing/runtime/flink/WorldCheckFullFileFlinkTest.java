package com.forwardmeasure.dataprocessing.runtime.flink;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.forwardmeasure.dataprocessing.api.steps.ReaderRefusal;
import com.forwardmeasure.dataprocessing.connectors.files.layout.ReadWithLayout;
import com.forwardmeasure.dataprocessing.connectors.files.layout.SourceLayout;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.stream.Stream;
import org.apache.beam.runners.flink.FlinkPipelineOptions;
import org.apache.beam.runners.flink.FlinkRunner;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.RecordRows;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Count;
import org.apache.beam.sdk.transforms.Distinct;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/**
 * Reads the whole World-Check Premium file by its layout and accounts for every line. Runs only
 * when {@code -Dfdp.worldcheck.dir=<directory holding premium-world-check.csv>} is given: the
 * provider's data is licensed and never part of the repository. {@code -Dfdp.worldcheck.lines}
 * gives the file's line count (header included), measured independently (for example with {@code wc
 * -l}).
 */
@EnabledIfSystemProperty(named = "fdp.worldcheck.dir", matches = ".+")
class WorldCheckFullFileFlinkTest {

  @Test
  void everyRecordOfTheFullFileIsReadOrRefused() throws Exception {
    Path file = Path.of(System.getProperty("fdp.worldcheck.dir"), "premium-world-check.csv");
    long lines = Long.parseLong(System.getProperty("fdp.worldcheck.lines"));
    String layoutText =
        Files.readString(
            Path.of("../fdp-locations/platform/layouts/worldcheck-premium-v1.yaml"),
            StandardCharsets.UTF_8);
    SourceLayout layout = SourceLayout.parse(layoutText);
    Path out = Path.of("target", "layout-tests", "worldcheck-full").toAbsolutePath();
    Files.createDirectories(out);

    long started = System.nanoTime();
    String sha256 = sha256(file);
    long hashed = System.nanoTime();

    FlinkPipelineOptions options = PipelineOptionsFactory.as(FlinkPipelineOptions.class);
    options.setRunner(FlinkRunner.class);
    options.setFlinkMaster("[local]");
    options.setParallelism(Integer.getInteger("fdp.worldcheck.parallelism", 8));
    Pipeline p = Pipeline.create(options);
    PCollectionTuple read = p.apply(ReadWithLayout.of(layout, file.toString(), sha256));
    read.get(ReadWithLayout.RECORDS)
        .apply("Count", Count.globally())
        .apply("FormatCount", MapElements.into(TypeDescriptors.strings()).via(n -> "records " + n))
        .apply(
            "WriteCount", TextIO.write().to(out.resolve("records").toString()).withoutSharding());
    read.get(ReadWithLayout.RECORDS)
        .apply("Uids", MapElements.into(TypeDescriptors.strings()).via(r -> r.getString("UID")))
        .apply("DistinctUids", Distinct.create())
        .apply("CountUids", Count.globally())
        .apply(
            "FormatUids",
            MapElements.into(TypeDescriptors.strings()).via(n -> "distinct_uids " + n))
        .apply("WriteUids", TextIO.write().to(out.resolve("uids").toString()).withoutSharding());
    read.get(ReadWithLayout.REFUSED)
        .apply(
            "Reasons",
            MapElements.into(TypeDescriptors.strings())
                .via(
                    r -> {
                      ReaderRefusal refused = RecordRows.read(r, ReaderRefusal.class);
                      return refused.reason() + "|" + refused.field();
                    }))
        .apply("CountReasons", Count.perElement())
        .apply(
            "FormatReasons",
            MapElements.into(TypeDescriptors.strings())
                .via(kv -> "refused " + kv.getKey() + " " + kv.getValue()))
        .apply(
            "WriteReasons", TextIO.write().to(out.resolve("refused").toString()).withoutSharding());
    org.apache.beam.sdk.PipelineResult.State state = p.run().waitUntilFinish();
    long ran = System.nanoTime();

    List<String> report = new ArrayList<>();
    try (Stream<Path> files = Files.list(out)) {
      for (Path f :
          files.filter(f -> !f.getFileName().toString().equals("REPORT.txt")).sorted().toList()) {
        report.addAll(Files.readAllLines(f));
      }
    }
    report.add("state " + state);
    report.add(
        String.format(
            "timing hash_s=%.1f read_s=%.1f", (hashed - started) / 1e9, (ran - hashed) / 1e9));
    Files.write(out.resolve("REPORT.txt"), report);
    System.out.println(String.join("\n", report));

    long records = valueOf(report, "records ");
    long refused =
        report.stream()
            .filter(l -> l.startsWith("refused "))
            .mapToLong(l -> Long.parseLong(l.substring(l.lastIndexOf(' ') + 1)))
            .sum();
    assertEquals(org.apache.beam.sdk.PipelineResult.State.DONE, state, "pipeline state");
    assertEquals(lines - 1, records + refused, "every data line is a record or a refusal");
  }

  private static long valueOf(List<String> report, String prefix) {
    return report.stream()
        .filter(l -> l.startsWith(prefix))
        .mapToLong(l -> Long.parseLong(l.substring(prefix.length())))
        .findFirst()
        .orElse(0);
  }

  private static String sha256(Path file) throws Exception {
    MessageDigest digest = MessageDigest.getInstance("SHA-256");
    try (var in = Files.newInputStream(file)) {
      byte[] buffer = new byte[1 << 20];
      int n;
      while ((n = in.read(buffer)) > 0) digest.update(buffer, 0, n);
    }
    return HexFormat.of().formatHex(digest.digest());
  }
}
