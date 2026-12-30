package com.forwardmeasure.dataprocessing.it;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecord;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecordIssuesInner;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/**
 * OFAC's published SDN files, both formats, through the platform's OFAC layouts and mappings.
 * Opt-in: {@code -Dfdp.ofac.dir=<directory with SDN.CSV, ADD.CSV, ALT.CSV, SDN_COMMENTS.CSV and
 * SDN.XML>}. Writes {@code target/ofac-full-entities-REPORT.txt}: counts by schema, refusals and
 * issues by reason, and the entries one format has and the other lacks.
 */
@EnabledIfSystemProperty(named = "fdp.ofac.dir", matches = ".+")
class OfacFullFileEntitiesTest {

  @Test
  void bothPublishedFormatsMapAndAgree() throws Exception {
    Path source = Path.of(System.getProperty("fdp.ofac.dir"));
    Path classicDir =
        OfacFtmEntitiesTest.clean(Path.of("target", "ofac-full-classic").toAbsolutePath());
    Path xmlDir = OfacFtmEntitiesTest.clean(Path.of("target", "ofac-full-xml").toAbsolutePath());
    for (String f : List.of("SDN.CSV", "ADD.CSV", "ALT.CSV", "SDN_COMMENTS.CSV")) {
      Files.copy(source.resolve(f), classicDir.resolve(f));
    }
    Files.copy(source.resolve("SDN.XML"), xmlDir.resolve("SDN.XML"));

    OfacFtmEntitiesTest.Run classic =
        OfacFtmEntitiesTest.run(
            classicDir,
            OfacFtmEntitiesTest.classicPipeline(classicDir),
            List.of("ReadSdn", "ReadComments", "ReadAlt", "ReadAdd", "JoinRemarks", "Entities"));
    OfacFtmEntitiesTest.Run xml =
        OfacFtmEntitiesTest.run(
            xmlDir, OfacFtmEntitiesTest.xmlPipeline(xmlDir), List.of("ReadSdnXml", "Entities"));

    StringBuilder report = new StringBuilder("OFAC SDN, both formats\n");
    section(report, "classic", classic);
    section(report, "xml", xml);
    Set<String> classicIds = ids(classic);
    Set<String> xmlIds = ids(xml);
    Set<String> onlyClassic = new TreeSet<>(classicIds);
    onlyClassic.removeAll(xmlIds);
    Set<String> onlyXml = new TreeSet<>(xmlIds);
    onlyXml.removeAll(classicIds);
    report.append("entities only in classic: ").append(onlyClassic.size()).append('\n');
    report.append("entities only in xml: ").append(onlyXml.size()).append('\n');
    // OFAC's lists are public: the entities that differ are printed whole.
    for (FtmEntityRecord e : classic.entities()) {
      if (onlyClassic.contains(e.id() + " " + e.schema()))
        report.append("only in classic (public data): ").append(e.properties()).append('\n');
    }
    for (FtmEntityRecord e : xml.entities()) {
      if (onlyXml.contains(e.id() + " " + e.schema()))
        report.append("only in xml (public data): ").append(e.properties()).append('\n');
    }
    Files.writeString(
        Path.of("target", "ofac-full-entities-REPORT.txt"), report, StandardCharsets.UTF_8);
    System.out.println(report);
    assertEquals(Set.of(), onlyClassic, "entries the XML file lacks");
    assertEquals(Set.of(), onlyXml, "entries the classic files lack");
  }

  static Set<String> ids(OfacFtmEntitiesTest.Run run) {
    return run.entities().stream()
        .map(e -> e.id() + " " + e.schema())
        .collect(Collectors.toCollection(TreeSet::new));
  }

  static void section(StringBuilder report, String name, OfacFtmEntitiesTest.Run run) {
    Map<String, Integer> schemas = new TreeMap<>();
    Map<String, Integer> issues = new TreeMap<>();
    for (FtmEntityRecord e : run.entities()) {
      schemas.merge(e.schema(), 1, Integer::sum);
      for (FtmEntityRecordIssuesInner i :
          e.issues() == null ? List.<FtmEntityRecordIssuesInner>of() : e.issues()) {
        issues.merge(i.property() + ":" + i.reason(), 1, Integer::sum);
      }
    }
    Map<String, Integer> refused = new TreeMap<>();
    for (String r : run.refused()) {
      String[] parts = r.split(":", 3);
      refused.merge(parts[0] + ":" + parts[1], 1, Integer::sum);
    }
    report.append("== ").append(name).append('\n');
    report.append("entities by schema: ").append(schemas).append('\n');
    report.append("refused by step and reason: ").append(refused).append('\n');
    report.append("issues by property and reason: ").append(issues).append('\n');
    List<String> examples = new ArrayList<>();
    for (String r : run.refused()) if (examples.size() < 10) examples.add(r);
    report.append("first refusals (public data): ").append(examples).append('\n');
  }
}
