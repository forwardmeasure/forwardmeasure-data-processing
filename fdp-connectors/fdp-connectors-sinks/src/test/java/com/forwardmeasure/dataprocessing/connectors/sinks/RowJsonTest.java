package com.forwardmeasure.dataprocessing.connectors.sinks;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.values.Row;
import org.junit.jupiter.api.Test;

class RowJsonTest {

  @Test
  void nestedRowsArraysMapsDecimalsAndNullsAreExact() throws Exception {
    String json = new String(RowJson.toJson(RowJsonTestData.person()), StandardCharsets.UTF_8);
    assertEquals(RowJsonTestData.PERSON_JSON, json);
  }

  @Test
  void decimalsKeepTheirExactText() throws Exception {
    Schema s = Schema.builder().addDecimalField("d").build();
    for (String text :
        List.of("1.10", "0.000", "-0.5", "1E+3", "3.141592653589793238462643383279")) {
      Row r = Row.withSchema(s).addValue(new BigDecimal(text)).build();
      assertEquals(
          "{\"d\":" + text + "}", new String(RowJson.toJson(r), StandardCharsets.UTF_8), text);
    }
  }

  @Test
  void nonFiniteNumbersAreRefusedWithTheirPath() {
    Schema s =
        Schema.builder().addStringField("uid").addArrayField("scores", FieldType.DOUBLE).build();
    Row r = Row.withSchema(s).addValues("x", Arrays.asList(1.0, 2.5, Double.NaN)).build();
    RowJson.NotRepresentableException ex =
        assertThrows(RowJson.NotRepresentableException.class, () -> RowJson.toJson(r));
    assertEquals("scores[2]", ex.fieldPath());
    assertTrue(ex.getMessage().contains("NaN"), ex.getMessage());
    assertEquals("{\"uid\":\"x\",\"scores\":[1.0,2.5,\"NaN\"]}", RowJson.toJsonForError(r));
  }

  @Test
  void nonTextMapKeysKeepTheirExactText() throws Exception {
    Schema s =
        Schema.builder()
            .addMapField("byYear", FieldType.INT32, FieldType.STRING)
            .addMapField("byAmount", FieldType.DECIMAL, FieldType.BOOLEAN)
            .build();
    Row r =
        Row.withSchema(s)
            .addValues(Map.of(2024, "a"), Map.of(new BigDecimal("1.50"), true))
            .build();
    assertEquals(
        "{\"byYear\":{\"2024\":\"a\"},\"byAmount\":{\"1.50\":true}}",
        new String(RowJson.toJson(r), StandardCharsets.UTF_8));
  }
}
