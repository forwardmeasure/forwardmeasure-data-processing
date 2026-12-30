package com.forwardmeasure.dataprocessing.api;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;
import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.dataprocessing.api.steps.MappingValue;
import java.io.Serializable;

/**
 * A mapping member an author gives as text, or as a value made from the row: an entity block's
 * {@code schema}, a profile's {@code kind} and {@code subtype} ({@code schema: Person}, or {@code
 * schema: {sql: ...}}). Exactly one of the two is set; it is written as it was given.
 */
public record MappingTerm(String text, MappingValue value) implements Serializable {

  public MappingTerm {
    if ((text == null) == (value == null))
      throw new IllegalArgumentException("A mapping term is text or a value, exactly one of them");
    if (text != null && text.isEmpty())
      throw new IllegalArgumentException("A mapping term's text must not be empty");
  }

  public static MappingTerm of(String text) {
    return new MappingTerm(text, null);
  }

  public static MappingTerm of(MappingValue value) {
    return new MappingTerm(null, value);
  }

  @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
  static MappingTerm read(JsonNode given) {
    if (given == null || given.isNull())
      throw new IllegalArgumentException("A mapping term is text or a value");
    return given.isTextual()
        ? of(given.textValue())
        : of(ContractJson.read(given, MappingValue.class));
  }

  @JsonValue
  Object written() {
    return text != null ? text : ContractJson.write(value);
  }
}
