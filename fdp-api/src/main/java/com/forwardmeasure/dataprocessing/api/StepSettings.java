package com.forwardmeasure.dataprocessing.api;

import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.core.api.ContractJson;
import java.util.stream.Collectors;

/**
 * Reads a step's settings as fdp-steps.yaml describes them, saying where in them a mistake is: an
 * author reads {@code batching.max_linger: ...}, not only what was wrong.
 */
public final class StepSettings {

  private StepSettings() {}

  /**
   * The {@code type} {@code settings} hold.
   *
   * @throws IllegalArgumentException when a member is unknown, missing or not as described, naming
   *     the member's path
   */
  public static <T> T read(JsonNode settings, Class<T> type) {
    try {
      return ContractJson.read(settings, type);
    } catch (IllegalArgumentException invalid) {
      String at = path(invalid);
      throw new IllegalArgumentException(
          (at.isEmpty() ? "" : at + ": ") + invalid.getMessage(), invalid);
    }
  }

  private static String path(Throwable failure) {
    for (Throwable t = failure; t != null; t = t.getCause())
      if (t instanceof JsonMappingException mapping)
        return mapping.getPath().stream()
            .map(
                step ->
                    step.getFieldName() != null ? step.getFieldName() : "[" + step.getIndex() + "]")
            .collect(Collectors.joining("."))
            .replace(".[", "[");
    return "";
  }
}
