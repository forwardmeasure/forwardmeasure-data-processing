package com.forwardmeasure.dataprocessing.it;

import static com.forwardmeasure.dataprocessing.it.WorldCheckFtmEntitiesTest.PLATFORM;
import static com.forwardmeasure.dataprocessing.it.WorldCheckFtmEntitiesTest.plan;
import static com.forwardmeasure.dataprocessing.it.WorldCheckFtmEntitiesTest.sha;
import static com.forwardmeasure.dataprocessing.it.WorldCheckFtmEntitiesTest.steps;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.core.followthemoney.FtmNames;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecord;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecordProfile;
import com.forwardmeasure.dataprocessing.api.steps.ReaderRefusal;
import com.forwardmeasure.dataprocessing.api.steps.StepRefusal;
import com.forwardmeasure.dataprocessing.compiler.DeclarativeSteps;
import com.forwardmeasure.dataprocessing.compiler.FdpCompiler;
import com.forwardmeasure.dataprocessing.transforms.Refusals;
import com.forwardmeasure.dataprocessing.transforms.entity.EntityMapping;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CompiledPipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.RecordRows;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ErrorRow;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.junit.jupiter.api.Test;

/**
 * OFAC's SDN list in both of OFAC's formats, to FollowTheMoney entities through FDP's planner and
 * compiler: the platform's OFAC layouts and mappings and fdp.ofac@1, on three synthetic entries
 * written once as the classic delimited files and once as the XML file. The two formats must give
 * the same entities: the same ids, schemas, profiles and facts.
 */
class OfacFtmEntitiesTest {
  // Extensions the mapping (fdp-locations platform/mappings) declares beside FtM's properties.
  private static final String OTHER_IDS = "other_ids";
  private static final String VESSEL_OWNER = "vessel_owner";
  private static final String CRYPTO_WALLETS = "crypto_wallets";

  static final String REMARK =
      "DOB 01 Jan 1960; POB Havana, Cuba; nationality Cuba; Gender Male;"
          + " Passport A1234567 (Cuba); a.k.a. 'EXAMPLE ONE';"
          + " Secondary sanctions risk: section 1(b) of Executive Order 13224, as amended.";

  /** OFAC's classic files: CRLF records, quoted text, "-0- " for null, and a final 0x1A. */
  static void writeClassic(Path dir) throws Exception {
    Files.createDirectories(dir);
    int cut = 60; // the person's remark continues in SDN_COMMENTS, as remarks over 1,000 do
    classic(
        dir.resolve("SDN.CSV"),
        List.of(
            "101,\"EXAMPLE, Alex\",\"individual\",\"SDGT] [IRGC\",-0- ,-0- ,-0- ,-0- ,-0- ,-0- ,"
                + "-0- ,\""
                + REMARK.substring(0, cut)
                + "\"",
            "102,\"EXAMPLE STAR\",\"vessel\",\"IRGC\",-0- ,\"ABCD1\",\"Crude Oil Tanker\","
                + "\"1,000\",\"900\",\"Panama\",\"EXAMPLE SHIPPING\",\"Vessel Registration"
                + " Identification IMO 1234567; MMSI 123456789.\"",
            "103,\"EXAMPLE TRADING LLC\",-0- ,\"CUBA\",-0- ,-0- ,-0- ,-0- ,-0- ,-0- ,-0- ,"
                + "\"Organization Established Date 18 Dec 1976; Registration Number 12345 (Cuba);"
                + " Digital Currency Address - XBT 1ExampleAddr.\""));
    classic(dir.resolve("SDN_COMMENTS.CSV"), List.of("101,\"" + REMARK.substring(cut) + "\""));
    classic(
        dir.resolve("ALT.CSV"),
        List.of("101,1,\"aka\",\"EXAMPLE, Al\",-0- ", "101,2,\"fka\",\"OLD, Alex\",-0- "));
    classic(
        dir.resolve("ADD.CSV"),
        List.of(
            "101,11,\"1 Example Street\",\"Havana\",\"Cuba\",-0- ",
            "103,12,-0- ,\"Havana\",\"Cuba\",-0- "));
  }

  static void classic(Path file, List<String> records) throws Exception {
    StringBuilder s = new StringBuilder();
    for (String r : records) s.append(r).append("\r\n");
    s.append('\u001A');
    Files.writeString(file, s.toString(), StandardCharsets.US_ASCII);
  }

  static void writeXml(Path dir) throws Exception {
    Files.createDirectories(dir);
    Files.writeString(
        dir.resolve("SDN.XML"),
        """
        <?xml version="1.0" standalone="yes"?>
        <sdnList xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" \
        xmlns="https://sanctionslistservice.ofac.treas.gov/api/PublicationPreview/exports/XML">
          <publshInformation><Publish_Date>12/30/2026</Publish_Date><Record_Count>3</Record_Count></publshInformation>
          <sdnEntry>
            <uid>101</uid><firstName>Alex</firstName><lastName>EXAMPLE</lastName>
            <sdnType>Individual</sdnType>
            <programList><program>SDGT</program><program>IRGC</program></programList>
            <idList>
              <id><uid>1</uid><idType>Passport</idType><idNumber>A1234567</idNumber><idCountry>Cuba</idCountry></id>
              <id><uid>2</uid><idType>Gender</idType><idNumber>Male</idNumber></id>
              <id><uid>3</uid><idType>Secondary sanctions risk:</idType><idNumber>section 1(b) of Executive Order 13224, as amended</idNumber></id>
            </idList>
            <akaList>
              <aka><uid>4</uid><type>a.k.a.</type><category>strong</category><lastName>EXAMPLE</lastName><firstName>Al</firstName></aka>
              <aka><uid>5</uid><type>f.k.a.</type><category>strong</category><lastName>OLD</lastName><firstName>Alex</firstName></aka>
              <aka><uid>6</uid><type>a.k.a.</type><category>weak</category><lastName>EXAMPLE ONE</lastName></aka>
            </akaList>
            <addressList><address><uid>11</uid><address1>1 Example Street</address1><city>Havana</city><country>Cuba</country></address></addressList>
            <nationalityList><nationality><uid>7</uid><country>Cuba</country><mainEntry>true</mainEntry></nationality></nationalityList>
            <dateOfBirthList><dateOfBirthItem><uid>8</uid><dateOfBirth>01 Jan 1960</dateOfBirth><mainEntry>true</mainEntry></dateOfBirthItem></dateOfBirthList>
            <placeOfBirthList><placeOfBirthItem><uid>9</uid><placeOfBirth>Havana, Cuba</placeOfBirth><mainEntry>true</mainEntry></placeOfBirthItem></placeOfBirthList>
          </sdnEntry>
          <sdnEntry>
            <uid>102</uid><lastName>EXAMPLE STAR</lastName><sdnType>Vessel</sdnType>
            <programList><program>IRGC</program></programList>
            <idList>
              <id><uid>21</uid><idType>Vessel Registration Identification</idType><idNumber>IMO 1234567</idNumber></id>
              <id><uid>22</uid><idType>MMSI</idType><idNumber>123456789</idNumber></id>
            </idList>
            <vesselInfo><callSign>ABCD1</callSign><vesselType>Crude Oil Tanker</vesselType><vesselFlag>Panama</vesselFlag>\
        <vesselOwner>EXAMPLE SHIPPING</vesselOwner><tonnage>1,000</tonnage><grossRegisteredTonnage>900</grossRegisteredTonnage></vesselInfo>
          </sdnEntry>
          <sdnEntry>
            <uid>103</uid><lastName>EXAMPLE TRADING LLC</lastName><sdnType>Entity</sdnType>
            <programList><program>CUBA</program></programList>
            <idList>
              <id><uid>31</uid><idType>Organization Established Date</idType><idNumber>18 Dec 1976</idNumber></id>
              <id><uid>32</uid><idType>Registration Number</idType><idNumber>12345</idNumber><idCountry>Cuba</idCountry></id>
              <id><uid>33</uid><idType>Digital Currency Address - XBT</idType><idNumber>1ExampleAddr</idNumber></id>
            </idList>
            <addressList><address><uid>12</uid><city>Havana</city><country>Cuba</country></address></addressList>
          </sdnEntry>
        </sdnList>
        """,
        StandardCharsets.UTF_8);
  }

  static String ref(String path) throws Exception {
    return "{uri: \"location://platform/"
        + path
        + "\", sha256: \""
        + sha(PLATFORM.resolve(path))
        + "\"}";
  }

  static String input(Path dir, String file) throws Exception {
    return "{uri: \"location://inputs/" + file + "\", sha256: \"" + sha(dir.resolve(file)) + "\"}";
  }

  static String read(String name, String layout, String input) {
    return """
        - type: ReadWithLayout
          name: %s
          config:
            layout: %s
            input: %s
            error_handling: {output: refused}
    """
        .formatted(name, layout, input);
  }

  static String classicPipeline(Path dir) throws Exception {
    return "pipeline:\n  transforms:\n"
        + read("ReadSdn", ref("layouts/ofac-sdn-classic-v1.yaml"), input(dir, "SDN.CSV"))
        + read(
            "ReadComments",
            ref("layouts/ofac-sdn-comments-classic-v1.yaml"),
            input(dir, "SDN_COMMENTS.CSV"))
        + read("ReadAlt", ref("layouts/ofac-alt-classic-v1.yaml"), input(dir, "ALT.CSV"))
        + read("ReadAdd", ref("layouts/ofac-add-classic-v1.yaml"), input(dir, "ADD.CSV"))
        + """
            - type: Sql
              name: JoinRemarks
              input: {sdn: ReadSdn, comments: ReadComments}
              config:
                functions: [fdp.ofac@1]
                query: >-
                  SELECT s.*,
                  NULLIF(COALESCE(s.Remarks, '') || COALESCE(c.Remarks_Extended, ''), '') AS remarks,
                  ofac_remarks(COALESCE(s.Remarks, '') || COALESCE(c.Remarks_Extended, '')) AS items
                  FROM sdn AS s LEFT JOIN comments AS c ON s.ent_num = c.ent_num
                error_handling: {output: refused}
            - type: EntityMapping
              name: Entities
              input: {sdn: JoinRemarks, alt: ReadAlt, add: ReadAdd}
              config:
                mapping: %s
                layout: %s
                error_handling: {output: refused}
        """
            .formatted(
                ref("mappings/ofac-sdn-classic-ftm-v1.yaml"), ref("layouts/ftm-entity-v1.json"));
  }

  static String xmlPipeline(Path dir) throws Exception {
    return "pipeline:\n  transforms:\n"
        + read("ReadSdnXml", ref("layouts/ofac-sdn-xml-v1.yaml"), input(dir, "SDN.XML"))
        + """
            - type: EntityMapping
              name: Entities
              input: {sdn: ReadSdnXml}
              config:
                mapping: %s
                layout: %s
                error_handling: {output: refused}
        """
            .formatted(ref("mappings/ofac-sdn-xml-ftm-v1.yaml"), ref("layouts/ftm-entity-v1.json"));
  }

  record Run(List<FtmEntityRecord> entities, List<String> refused) {}

  /** A refused row's reason and detail: a reader's, a step's, or a SQL calculation's error. */
  static String refusal(Row r) {
    String[] reasonAndDetail = reasonAndDetail(r);
    return reasonAndDetail[0] + ":" + reasonAndDetail[1];
  }

  /** A refused row's reason. */
  static String reason(Row r) {
    return reasonAndDetail(r)[0];
  }

  private static String[] reasonAndDetail(Row r) {
    List<String> fields = r.getSchema().getFieldNames();
    if (fields.equals(RecordRows.schema(ErrorRow.class).getFieldNames())) {
      return new String[] {
        EntityMapping.FUNCTION_FAILED, RecordRows.read(r, ErrorRow.class).errorMessage()
      };
    }
    if (fields.equals(RecordRows.schema(ReaderRefusal.class).getFieldNames())) {
      ReaderRefusal refused = RecordRows.read(r, ReaderRefusal.class);
      return new String[] {refused.reason(), refused.detail()};
    }
    StepRefusal refused = Refusals.read(r);
    return new String[] {refused.reason(), refused.detail()};
  }

  /** Plans, compiles and runs {@code yaml}; returns the entities and every refusal anywhere. */
  static Run run(Path dir, String yaml, List<String> steps) throws Exception {
    DeclarativeSteps declarative = steps(dir);
    CompiledPipeline compiled =
        FdpCompiler.withBindings(declarative.bindings("tenant-a"))
            .compile(plan(declarative, yaml), PipelineOptionsFactory.create());
    Path out = dir.resolve("out");
    PCollection<Row> entities = compiled.rows(OutputRef.main("Entities")).orThrow();
    WorldCheckFtmEntitiesTest.json(entities, "EntityJson")
        .apply("WriteEntities", TextIO.write().to(out.resolve("entities").toString()));
    int i = 0;
    for (String step : steps) {
      compiled
          .rows(OutputRef.of(step, "refused"))
          .orThrow()
          .apply(
              "Refused" + i,
              org.apache.beam.sdk.transforms.MapElements.into(
                      org.apache.beam.sdk.values.TypeDescriptors.strings())
                  .via(r -> step + ":" + refusal(r)))
          .apply(
              "WriteRefused" + i++, TextIO.write().to(out.resolve("refused-" + step).toString()));
    }
    compiled.pipeline().run().waitUntilFinish();
    List<FtmEntityRecord> all = new ArrayList<>();
    List<String> refused = new ArrayList<>();
    try (Stream<Path> files = Files.list(out)) {
      for (Path f : files.sorted().toList()) {
        String name = f.getFileName().toString();
        for (String line : Files.readAllLines(f, StandardCharsets.UTF_8)) {
          if (name.startsWith("entities")) all.add(WorldCheckFtmEntitiesTest.entity(line));
          else refused.add(line);
        }
      }
    }
    all.sort(Comparator.comparing(FtmEntityRecord::id));
    return new Run(all, refused);
  }

  static Path clean(Path dir) throws Exception {
    if (Files.exists(dir)) {
      try (Stream<Path> walk = Files.walk(dir)) {
        for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) Files.delete(p);
      }
    }
    return Files.createDirectories(dir);
  }

  /** The entity's values of the named properties; a property it lacks is left out. */
  static Map<String, List<String>> props(FtmEntityRecord e, String... names) {
    Map<String, List<String>> out = new TreeMap<>();
    for (String n : names) if (e.properties().containsKey(n)) out.put(n, e.properties().get(n));
    return out;
  }

  /** The entity's values of one extension; null when it has none. */
  static List<String> extension(FtmEntityRecord e, String name) {
    return e.extensions() == null ? null : e.extensions().get(name);
  }

  @Test
  void bothFormatsGiveTheSameFollowTheMoneyEntities() throws Exception {
    Path classicDir = clean(Path.of("target", "ofac-classic").toAbsolutePath());
    Path xmlDir = clean(Path.of("target", "ofac-xml").toAbsolutePath());
    writeClassic(classicDir);
    writeXml(xmlDir);
    Run classic =
        run(
            classicDir,
            classicPipeline(classicDir),
            List.of("ReadSdn", "ReadComments", "ReadAlt", "ReadAdd", "JoinRemarks", "Entities"));
    Run xml = run(xmlDir, xmlPipeline(xmlDir), List.of("ReadSdnXml", "Entities"));
    assertEquals(List.of(), classic.refused());
    assertEquals(List.of(), xml.refused());
    // Three entries, their three Sanctions, the person's Passport and the organization's
    // registration document.
    assertEquals(8, classic.entities().size(), () -> classic.entities().toString());
    assertEquals(
        classic.entities().stream().map(e -> e.id() + " " + e.schema()).toList(),
        xml.entities().stream().map(e -> e.id() + " " + e.schema()).toList());

    String[] shared = {
      FtmNames.Property.ALIAS,
      FtmNames.Property.PREVIOUS_NAME,
      FtmNames.Property.WEAK_ALIAS,
      FtmNames.Property.BIRTH_DATE,
      FtmNames.Property.BIRTH_PLACE,
      FtmNames.Property.NATIONALITY,
      FtmNames.Property.GENDER,
      FtmNames.Property.PASSPORT_NUMBER,
      FtmNames.Property.PROGRAM,
      FtmNames.Property.TOPICS,
      FtmNames.Property.COUNTRY,
      FtmNames.Property.IMO_NUMBER,
      FtmNames.Property.MMSI,
      FtmNames.Property.CALL_SIGN,
      FtmNames.Property.TYPE,
      FtmNames.Property.TONNAGE,
      FtmNames.Property.GROSS_REGISTERED_TONNAGE,
      FtmNames.Property.FLAG,
      FtmNames.Property.INCORPORATION_DATE,
      FtmNames.Property.REGISTRATION_NUMBER,
      FtmNames.Property.ENTITY,
      FtmNames.Property.AUTHORITY,
      FtmNames.Property.AUTHORITY_ID,
      FtmNames.Property.HOLDER,
      FtmNames.Property.NUMBER,
      FtmNames.Property.START_DATE,
      FtmNames.Property.END_DATE
    };
    for (int i = 0; i < classic.entities().size(); i++) {
      FtmEntityRecord c = classic.entities().get(i);
      FtmEntityRecord x = xml.entities().get(i);
      if (c.schema().equals(FtmNames.Schema.PERSON)) continue; // aliases are written per format
      assertEquals(props(c, shared), props(x, shared), c.schema());
      assertEquals(c.profile(), x.profile());
      assertEquals(extension(c, "other_ids"), extension(x, "other_ids"));
      assertEquals(extension(c, "crypto_wallets"), extension(x, "crypto_wallets"));
    }

    Map<String, FtmEntityRecord> bySchema = new TreeMap<>();
    for (FtmEntityRecord e : xml.entities()) bySchema.put(e.schema(), e);
    FtmEntityRecord person = bySchema.get(FtmNames.Schema.PERSON);
    assertEquals(
        Map.of(
            FtmNames.Property.BIRTH_DATE, List.of("1960-01-01"),
            FtmNames.Property.GENDER, List.of("male"),
            FtmNames.Property.NATIONALITY, List.of("cu"),
            FtmNames.Property.PASSPORT_NUMBER, List.of("A1234567"),
            FtmNames.Property.PROGRAM, List.of("SDGT", "IRGC"),
            FtmNames.Property.TOPICS, List.of("sanction")),
        props(
            person,
            FtmNames.Property.BIRTH_DATE,
            FtmNames.Property.GENDER,
            FtmNames.Property.NATIONALITY,
            FtmNames.Property.PASSPORT_NUMBER,
            FtmNames.Property.PROGRAM,
            FtmNames.Property.TOPICS));
    assertEquals(List.of("Al EXAMPLE"), person.properties().get(FtmNames.Property.ALIAS));
    assertEquals(List.of("EXAMPLE ONE"), person.properties().get(FtmNames.Property.WEAK_ALIAS));
    assertEquals(List.of("Alex OLD"), person.properties().get(FtmNames.Property.PREVIOUS_NAME));
    assertEquals(
        List.of("Secondary sanctions risk: section 1(b) of Executive Order 13224, as amended"),
        person.extensions().get(OTHER_IDS));
    FtmEntityRecord classicPerson =
        classic.entities().stream()
            .filter(e -> e.schema().equals(FtmNames.Schema.PERSON))
            .findFirst()
            .orElseThrow();
    assertEquals(person.id(), classicPerson.id());
    assertEquals(List.of("EXAMPLE, Al"), classicPerson.properties().get(FtmNames.Property.ALIAS));
    assertEquals(
        List.of("EXAMPLE ONE"), classicPerson.properties().get(FtmNames.Property.WEAK_ALIAS));
    assertEquals(List.of(REMARK), classicPerson.properties().get(FtmNames.Property.NOTES));
    assertEquals(
        List.of("1 Example Street, Havana, Cuba"),
        classicPerson.properties().get(FtmNames.Property.ADDRESS));
    assertTrue(
        props(
                person,
                FtmNames.Property.BIRTH_DATE,
                FtmNames.Property.NATIONALITY,
                FtmNames.Property.PASSPORT_NUMBER,
                FtmNames.Property.GENDER)
            .equals(
                props(
                    classicPerson,
                    FtmNames.Property.BIRTH_DATE,
                    FtmNames.Property.NATIONALITY,
                    FtmNames.Property.PASSPORT_NUMBER,
                    FtmNames.Property.GENDER)));

    // Issued identifiers are documents held by the entry, issued by the country OFAC states.
    FtmEntityRecord passport = bySchema.get(FtmNames.Schema.PASSPORT);
    assertEquals(
        Map.of(
            FtmNames.Property.COUNTRY, List.of("cu"),
            FtmNames.Property.HOLDER, List.of(person.id()),
            FtmNames.Property.NUMBER, List.of("A1234567"),
            FtmNames.Property.TYPE, List.of("Passport")),
        props(
            passport,
            FtmNames.Property.COUNTRY,
            FtmNames.Property.HOLDER,
            FtmNames.Property.NUMBER,
            FtmNames.Property.TYPE));
    assertEquals(new FtmEntityRecordProfile("identifier", "passport"), passport.profile());
    FtmEntityRecord registration = bySchema.get(FtmNames.Schema.IDENTIFICATION);
    assertEquals(
        Map.of(
            FtmNames.Property.COUNTRY, List.of("cu"),
            FtmNames.Property.HOLDER, List.of(bySchema.get(FtmNames.Schema.ORGANIZATION).id()),
            FtmNames.Property.NUMBER, List.of("12345")),
        props(
            registration,
            FtmNames.Property.COUNTRY,
            FtmNames.Property.HOLDER,
            FtmNames.Property.NUMBER));
    assertEquals("company_registration", registration.profile().subtype());

    FtmEntityRecord vessel = bySchema.get(FtmNames.Schema.VESSEL);
    assertEquals(
        Map.of(
            FtmNames.Property.FLAG, List.of("pa"),
            FtmNames.Property.IMO_NUMBER, List.of("IMO1234567"),
            FtmNames.Property.MMSI, List.of("123456789")),
        props(
            vessel, FtmNames.Property.FLAG, FtmNames.Property.IMO_NUMBER, FtmNames.Property.MMSI));
    assertEquals(List.of("EXAMPLE SHIPPING"), vessel.extensions().get(VESSEL_OWNER));
    FtmEntityRecord org = bySchema.get(FtmNames.Schema.ORGANIZATION);
    assertEquals(List.of("XBT 1ExampleAddr"), org.extensions().get(CRYPTO_WALLETS));
    assertEquals(List.of("1976-12-18"), org.properties().get(FtmNames.Property.INCORPORATION_DATE));
    FtmEntityRecord sanction = bySchema.get(FtmNames.Schema.SANCTION);
    assertEquals(List.of("us"), sanction.properties().get(FtmNames.Property.COUNTRY));
  }
}
