package com.forwardmeasure.dataprocessing.transforms.screening;

import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.dataprocessing.api.steps.FtmEntityRecord;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.RowsAsJson;
import org.apache.beam.sdk.values.Row;

/**
 * A FollowTheMoney entity as FDP writes it (layouts/ftm-entity-v1.json, {@link FtmEntityRecord}):
 * its id, schema, properties, profile, extensions and source rows, read from a row of that layout.
 */
record FtmEntity(
    String id,
    String schema,
    Map<String, List<String>> properties,
    String kind,
    String subtype,
    Map<String, List<String>> extensions,
    List<String> sourceData,
    Set<String> extensionsOnly) {

  /** The fields a row must have to be read as an entity. */
  static final Set<String> FIELDS = ContractJson.names(FtmEntityRecord.class);

  /** A row that is not an entity of the layout. */
  static final class NotAnEntity extends IllegalArgumentException {
    private static final long serialVersionUID = 1L;

    NotAnEntity(String message, Throwable cause) {
      super(message, cause);
    }
  }

  /**
   * The entity the row holds.
   *
   * @throws NotAnEntity when the row is not one of layouts/ftm-entity-v1.json
   */
  static FtmEntity of(Row row) {
    FtmEntityRecord r;
    try {
      r = ContractJson.readKnown(RowsAsJson.toJson(row), FtmEntityRecord.class);
    } catch (IllegalArgumentException notAnEntity) {
      throw new NotAnEntity(notAnEntity.getMessage(), notAnEntity);
    }
    String kind = r.profile().kind();
    String subtype = r.profile().subtype();
    if (blank(kind)) {
      throw new NotAnEntity(ContractJson.name(FtmEntityRecord::profile) + " has no kind", null);
    }
    return new FtmEntity(
        r.id(),
        r.schema(),
        lists(r.properties()),
        kind,
        blank(subtype) ? null : subtype,
        lists(r.extensions()),
        r.sourceData(),
        Set.of());
  }

  /**
   * The entity, with {@code fields} taken from its extensions only: an extension the entity does
   * not have is then empty, not a reason to read the FtM property.
   */
  FtmEntity extensionsOnly(Set<String> fields) {
    return new FtmEntity(id, schema, properties, kind, subtype, extensions, sourceData, fields);
  }

  /** The values of a property, never null. */
  List<String> property(String name) {
    return properties.getOrDefault(name, List.of());
  }

  /** The values of an extension, never null. */
  List<String> extension(String name) {
    return extensions.getOrDefault(name, List.of());
  }

  /**
   * Whether the screening field is the extension's: the entity has the extension, with at least one
   * value, or the step takes the field from extensions only.
   */
  boolean hasExtension(String name) {
    return !extension(name).isEmpty() || extensionsOnly.contains(name);
  }

  private static boolean blank(String s) {
    return s == null || s.isBlank();
  }

  /** The values of each name, less blank ones; a name with none is left out. */
  private static Map<String, List<String>> lists(Map<String, List<String>> given) {
    Map<String, List<String>> out = new LinkedHashMap<>();
    for (Map.Entry<String, List<String>> e : given.entrySet()) {
      List<String> values = new ArrayList<>();
      if (e.getValue() != null) {
        for (String v : e.getValue()) if (v != null && !v.isBlank()) values.add(v);
      }
      if (!values.isEmpty()) out.put(e.getKey(), List.copyOf(values));
    }
    return out;
  }
}
