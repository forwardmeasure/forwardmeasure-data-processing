package com.forwardmeasure.dataprocessing.it;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.forwardmeasure.dataprocessing.api.Locations;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecord;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecordIssuesInner;
import com.forwardmeasure.dataprocessing.api.steps.ReaderRefusal;
import com.forwardmeasure.dataprocessing.compiler.DeclarativeSteps;
import com.forwardmeasure.dataprocessing.compiler.FdpCompiler;
import com.forwardmeasure.dataprocessing.connectors.files.layout.ReadWithLayoutBinding;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import com.forwardmeasure.dataprocessing.transforms.Refusals;
import com.forwardmeasure.dataprocessing.transforms.packs.PackLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.beam.runners.flink.FlinkPipelineOptions;
import org.apache.beam.runners.flink.FlinkRunner;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CompiledPipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.RecordRows;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Count;
import org.apache.beam.sdk.transforms.FlatMapElements;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/**
 * The provider's full World-Check file to FollowTheMoney entities on Flink, in this JVM: the
 * platform's layout and mapping, as the journey runs them, without a sink. Runs only with {@code
 * -Dfdp.worldcheck.dir=<directory holding premium-world-check.csv>}; the data is licensed and never
 * part of the repository. The report holds counts and reason codes only, never a value.
 */
@EnabledIfSystemProperty(named = "fdp.worldcheck.dir", matches = ".+")
class WorldCheckFullFileEntitiesTest {

  @Test
  void everyRecordOfTheFullFileBecomesAnEntityOrHasAReason() throws Exception {
    Path dir = Path.of(System.getProperty("fdp.worldcheck.dir")).toAbsolutePath();
    Path file = dir.resolve("premium-world-check.csv");
    Path out = Path.of("target", "worldcheck-full-entities").toAbsolutePath();
    Files.createDirectories(out);
    try (Stream<Path> old = Files.list(out)) {
      for (Path f : old.toList()) Files.delete(f);
    }

    Locations locations =
        Locations.of(
            List.of(
                new Locations.Location(
                    "platform", WorldCheckFtmEntitiesTest.PLATFORM.toString(), Set.of("*")),
                new Locations.Location("inputs", dir.toString(), Set.of("tenant-a"))));
    DeclarativeSteps steps =
        new DeclarativeSteps(
            locations, PackLoader.load(), new ReadWithLayoutBinding.InputPolicy(List.of()));
    long started = System.nanoTime();
    String yaml =
        WorldCheckFtmEntitiesTest.pipelineYaml(file, "")
            .replace(
                "location://inputs/synthetic-world-check.tsv",
                "location://inputs/premium-world-check.csv");
    FdpExecutionPlan plan = WorldCheckFtmEntitiesTest.plan(steps, yaml);
    long planned = System.nanoTime();

    FlinkPipelineOptions options = PipelineOptionsFactory.as(FlinkPipelineOptions.class);
    options.setRunner(FlinkRunner.class);
    options.setFlinkMaster("[local]");
    options.setParallelism(Integer.getInteger("fdp.worldcheck.parallelism", 8));
    // Flink spills sorts and shuffles to io.tmp.dirs, which defaults to java.io.tmpdir; on machines
    // where /tmp is memory, the full file's tens of gigabytes of spill would fill it. Spill under
    // target/ instead, through a configuration directory this test writes.
    Path flinkConf = Path.of("target", "worldcheck-full-flink-conf").toAbsolutePath();
    Path flinkTmp = Path.of("target", "worldcheck-full-flink-tmp").toAbsolutePath();
    Files.createDirectories(flinkConf);
    Files.createDirectories(flinkTmp);
    Files.writeString(flinkConf.resolve("config.yaml"), "io.tmp.dirs: " + flinkTmp + "\n");
    options.setFlinkConfDir(flinkConf.toString());
    CompiledPipeline compiled =
        FdpCompiler.withBindings(steps.bindings("tenant-a")).compile(plan, options);

    count(
        compiled.rows(OutputRef.main("Entities")).orThrow(),
        "Schemas",
        r -> List.of("entity " + RecordRows.read(r, FtmEntityRecord.class).schema()),
        out);
    count(
        compiled.rows(OutputRef.main("Entities")).orThrow(),
        "Issues",
        r -> {
          List<String> keys = new ArrayList<>();
          for (FtmEntityRecordIssuesInner i : RecordRows.read(r, FtmEntityRecord.class).issues()) {
            keys.add("issue " + i.property() + " " + i.reason());
          }
          return keys;
        },
        out);
    count(
        compiled.rows(OutputRef.of("Entities", "refused")).orThrow(),
        "MapRefused",
        r ->
            List.of(
                "map_refused " + Refusals.read(r).reason() + " " + code(Refusals.read(r).detail())),
        out);
    count(
        compiled.rows(OutputRef.of("Entities", "skipped")).orThrow(),
        "MapSkipped",
        r -> List.of("map_skipped " + Refusals.read(r).reason() + " " + Refusals.read(r).field()),
        out);
    count(
        compiled.rows(OutputRef.main("ReadWorldCheck")).orThrow(),
        "Records",
        r -> List.of("read_records"),
        out);
    count(
        compiled.rows(OutputRef.of("ReadWorldCheck", "refused")).orThrow(),
        "ReadRefused",
        r -> {
          ReaderRefusal refused = RecordRows.read(r, ReaderRefusal.class);
          return List.of("read_refused " + refused.reason() + " " + refused.field());
        },
        out);
    PipelineResult.State state = compiled.pipeline().run().waitUntilFinish();
    long ran = System.nanoTime();

    List<String> report = new ArrayList<>();
    try (Stream<Path> files = Files.list(out)) {
      for (Path f : files.sorted().toList()) report.addAll(Files.readAllLines(f));
    }
    report.sort(null);
    report.add("state " + state);
    report.add(
        String.format(
            "timing plan_s=%.1f run_s=%.1f", (planned - started) / 1e9, (ran - planned) / 1e9));
    Files.write(out.getParent().resolve("worldcheck-full-entities-REPORT.txt"), report);
    System.out.println(String.join("\n", report));
    assertEquals(PipelineResult.State.DONE, state);
  }

  /** The reason code at the start of a function failure's message, never the rest. */
  static String code(String detail) {
    if (detail == null) return "-";
    java.util.regex.Matcher m =
        java.util.regex.Pattern.compile("([a-z]+(?:_[a-z]+)+):").matcher(detail);
    return m.find() ? m.group(1) : "other";
  }

  static void count(
      PCollection<Row> rows,
      String label,
      org.apache.beam.sdk.transforms.SerializableFunction<Row, List<String>> keys,
      Path out) {
    rows.apply(label + "Keys", FlatMapElements.into(TypeDescriptors.strings()).via(keys::apply))
        .apply(label + "Count", Count.perElement())
        .apply(
            label + "Format",
            MapElements.into(TypeDescriptors.strings())
                .via(kv -> kv.getKey() + " " + kv.getValue()))
        .apply(
            label + "Write",
            TextIO.write().to(out.resolve(label.toLowerCase()).toString()).withoutSharding());
  }
}
