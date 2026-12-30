package com.forwardmeasure.dataprocessing.connectors.sinks;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.logicaltypes.EnumerationType;
import org.apache.beam.sdk.schemas.logicaltypes.SqlTypes;
import org.apache.beam.sdk.values.Row;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;

/** A synthetic nested record and its exact JSON, shared by the JSON and OpenSearch tests. */
public final class RowJsonTestData {

  private RowJsonTestData() {}

  public static final Schema NAME =
      Schema.builder()
          .addStringField("type")
          .addStringField("value")
          .addNullableField("script", FieldType.STRING)
          .build();

  public static final Schema PERSON =
      Schema.builder()
          .addStringField("uid")
          .addArrayField("names", FieldType.row(NAME))
          .addNullableField("age", FieldType.INT32)
          .addDecimalField("score")
          .addArrayField("amounts", FieldType.DECIMAL)
          .addDateTimeField("updated")
          .addMapField("attributes", FieldType.STRING, FieldType.array(FieldType.STRING))
          .addField("address", FieldType.row(NAME).withNullable(true))
          .addInt64Field("big")
          .addDoubleField("ratio")
          .addBooleanField("deceased")
          .addByteArrayField("raw")
          .addLogicalTypeField("born", SqlTypes.DATE)
          .addLogicalTypeField("gender", EnumerationType.create("MALE", "FEMALE", "UNKNOWN"))
          .addNullableField("notes", FieldType.array(FieldType.STRING))
          .build();

  public static Row person() {
    Map<String, List<String>> attributes = new LinkedHashMap<>();
    attributes.put("aliases", List.of("J. Doe", "John \"Jack\" Doe"));
    attributes.put("empty", List.of());
    EnumerationType gender = EnumerationType.create("MALE", "FEMALE", "UNKNOWN");
    return Row.withSchema(PERSON)
        .withFieldValue("uid", "P-001")
        .withFieldValue(
            "names",
            List.of(
                Row.withSchema(NAME).addValues("primary", "Ölüm Ünal", null).build(),
                Row.withSchema(NAME).addValues("alias", "Ölüm Ünal", "Latn").build()))
        .withFieldValue("age", null)
        .withFieldValue("score", new BigDecimal("12.3400"))
        .withFieldValue(
            "amounts",
            List.of(
                new BigDecimal("0.10"),
                new BigDecimal("1E+3"),
                new BigDecimal("12345678901234567890.123456789")))
        .withFieldValue("updated", new DateTime(2024, 3, 1, 10, 15, 30, 123, DateTimeZone.UTC))
        .withFieldValue("attributes", attributes)
        .withFieldValue("address", null)
        .withFieldValue("big", 9007199254740993L)
        .withFieldValue("ratio", 0.1)
        .withFieldValue("deceased", false)
        .withFieldValue("raw", new byte[] {0, 1, 2, (byte) 255})
        .withFieldValue("born", LocalDate.of(1970, 1, 31))
        .withFieldValue("gender", gender.valueOf("FEMALE"))
        .withFieldValue("notes", null)
        .build();
  }

  public static final String PERSON_JSON =
      "{\"uid\":\"P-001\","
          + "\"names\":[{\"type\":\"primary\",\"value\":\"Ölüm Ünal\",\"script\":null},"
          + "{\"type\":\"alias\",\"value\":\"Ölüm Ünal\",\"script\":\"Latn\"}],"
          + "\"age\":null,"
          + "\"score\":12.3400,"
          + "\"amounts\":[0.10,1E+3,12345678901234567890.123456789],"
          + "\"updated\":\"2024-03-01T10:15:30.123Z\","
          + "\"attributes\":{\"aliases\":[\"J. Doe\",\"John \\\"Jack\\\" Doe\"],\"empty\":[]},"
          + "\"address\":null,"
          + "\"big\":9007199254740993,"
          + "\"ratio\":0.1,"
          + "\"deceased\":false,"
          + "\"raw\":\"AAEC/w==\","
          + "\"born\":\"1970-01-31\","
          + "\"gender\":\"FEMALE\","
          + "\"notes\":null}";
}
