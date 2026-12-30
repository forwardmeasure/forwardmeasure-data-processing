package com.forwardmeasure.dataprocessing.transforms.packs.core;

import com.forwardmeasure.dataprocessing.transforms.packs.FdpFunctionPack;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.YearMonth;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.beam.sdk.extensions.sql.BeamSqlUdf;

/**
 * {@code fdp.core@1}: the functions every mapping uses.
 *
 * <table>
 *   <caption>Functions</caption>
 *   <tr><th>Function</th><th>Returns</th></tr>
 *   <tr><td>{@code entity_key(dataset, literal, keys)}</td><td>the entity id, or null when every
 *       key is empty</td></tr>
 *   <tr><td>{@code split_values(value, separator)}</td><td>the non-blank parts, stripped,
 *       duplicates kept</td></tr>
 *   <tr><td>{@code values_of(values)}</td><td>the non-blank values of a list, stripped</td></tr>
 *   <tr><td>{@code join_values(separator, values)}</td><td>the non-blank values joined, or
 *       null</td></tr>
 *   <tr><td>{@code dates_of(value, separator, format)}</td><td>{@code {values, unresolved}}: ISO
 *       dates at the precision given, as FollowTheMoney writes them (1970, 1970-01,
 *       1970-01-31)</td></tr>
 *   <tr><td>{@code countries_of(value, separator)}</td><td>{@code {values, unresolved}}: lower-case
 *       ISO 3166-1 alpha-2 codes, as FollowTheMoney writes them</td></tr>
 *   <tr><td>{@code labelled_values(value, separator, labels)}</td><td>the values of the {@code
 *       {LABEL}value} parts whose label is one of {@code labels}</td></tr>
 * </table>
 */
public final class CorePack implements FdpFunctionPack {

  public static final String VALUES = "values";
  public static final String UNRESOLVED = "unresolved";

  /** The reasons a date or a country this pack could not read is kept with. */
  public static final String UNPARSED_DATE = "unparsed_date";

  public static final String UNRESOLVED_COUNTRY = "unresolved_country";

  /** The pack's functions, by the names SQL calls them. */
  public static final String ENTITY_KEY = "entity_key";

  public static final String SPLIT_VALUES = "split_values";
  public static final String VALUES_OF = "values_of";
  public static final String JOIN_VALUES = "join_values";
  public static final String DATES_OF = "dates_of";
  public static final String COUNTRIES_OF = "countries_of";
  public static final String LABELLED_VALUES = "labelled_values";
  public static final String ITEM_VALUES = "item_values";
  public static final String ITEM_VALUES_WHERE = "item_values_where";
  public static final String ITEM_JOINS = "item_joins";
  public static final String ITEM_JOINS_WHERE = "item_joins_where";
  public static final String ITEM_PARTS = "item_parts";

  @Override
  public String name() {
    return "fdp.core";
  }

  @Override
  public int version() {
    return 1;
  }

  @Override
  public Map<String, Class<? extends BeamSqlUdf>> getBeamSqlUdfs() {
    Map<String, Class<? extends BeamSqlUdf>> out = new LinkedHashMap<>();
    out.put(ENTITY_KEY, EntityKey.class);
    out.put(SPLIT_VALUES, SplitValues.class);
    out.put(VALUES_OF, ValuesOf.class);
    out.put(JOIN_VALUES, JoinValues.class);
    out.put(DATES_OF, DatesOf.class);
    out.put(COUNTRIES_OF, CountriesOf.class);
    out.put(LABELLED_VALUES, LabelledValues.class);
    out.put(ITEM_VALUES, ItemValues.class);
    out.put(ITEM_VALUES_WHERE, ItemValuesWhere.class);
    out.put(ITEM_JOINS, ItemJoins.class);
    out.put(ITEM_JOINS_WHERE, ItemJoinsWhere.class);
    out.put(ITEM_PARTS, ItemParts.class);
    return out;
  }

  /**
   * The entity id: the hex SHA-256 of the dataset, the key literal and every key value, each
   * length-prefixed so that different splits of the same text cannot collide. A null key is written
   * as length -1, so it differs from an empty one. Null when every key is null or blank: such a row
   * has no key and makes no entity.
   */
  public static final class EntityKey implements BeamSqlUdf {
    public static String eval(String dataset, String literal, List<String> keys) {
      if (keys == null || keys.stream().allMatch(k -> k == null || k.isBlank())) return null;
      MessageDigest sha;
      try {
        sha = MessageDigest.getInstance("SHA-256");
      } catch (NoSuchAlgorithmException ex) {
        throw new IllegalStateException("SHA-256 is not available", ex);
      }
      part(sha, dataset);
      part(sha, literal);
      for (String k : keys) part(sha, k);
      return HexFormat.of().formatHex(sha.digest());
    }

    private static void part(MessageDigest sha, String value) {
      if (value == null) {
        sha.update("-1:".getBytes(StandardCharsets.UTF_8));
        return;
      }
      byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
      sha.update((bytes.length + ":").getBytes(StandardCharsets.UTF_8));
      sha.update(bytes);
    }
  }

  /** The non-blank parts of {@code value}, stripped, in order, duplicates kept. */
  public static final class SplitValues implements BeamSqlUdf {
    public static List<String> eval(String value, String separator) {
      List<String> out = new ArrayList<>();
      if (value == null) return out;
      if (separator == null || separator.isEmpty()) {
        if (!value.isBlank()) out.add(value.strip());
        return out;
      }
      for (String part : value.split(Pattern.quote(separator), -1)) {
        if (!part.isBlank()) out.add(part.strip());
      }
      return out;
    }
  }

  /** The non-blank values of a list, stripped, in order, duplicates kept. */
  public static final class ValuesOf implements BeamSqlUdf {
    public static List<String> eval(List<String> values) {
      List<String> out = new ArrayList<>();
      if (values == null) return out;
      for (String v : values) if (v != null && !v.isBlank()) out.add(v.strip());
      return out;
    }
  }

  /** The non-blank values joined by {@code separator}; null when there are none. */
  public static final class JoinValues implements BeamSqlUdf {
    public static String eval(String separator, List<String> values) {
      List<String> kept = ValuesOf.eval(values);
      return kept.isEmpty() ? null : String.join(separator == null ? "" : separator, kept);
    }
  }

  /**
   * Dates written in {@code format}, such as {@code yyyy/MM/dd} or {@code dd.MM.yyyy}. The format
   * has the fields {@code yyyy}, {@code MM} and {@code dd} with separators between them. A month or
   * day of zero, or a missing one, means it is not known, so the date keeps only the precision
   * given: {@code 1970/00/00} is {@code 1970}. A value that is not a date in the format is returned
   * under {@code unresolved}, as it was written.
   */
  public static final class DatesOf implements BeamSqlUdf {
    public static Map<String, List<String>> eval(String value, String separator, String format) {
      Pattern pattern = DateFormat.of(format).pattern;
      List<String> values = new ArrayList<>();
      List<String> unresolved = new ArrayList<>();
      for (String raw : SplitValues.eval(value, separator)) {
        String date = DateFormat.of(format).parse(raw, pattern);
        if (date == null) unresolved.add(raw);
        else values.add(date);
      }
      return parts(values, unresolved);
    }
  }

  /**
   * Countries, by name, ISO alpha-2 or alpha-3 code: lower-case ISO 3166-1 alpha-2 codes, and the
   * names not recognised under {@code unresolved}, as written. Names are ICU4J's English names for
   * every ISO region, and the core pack's alias table.
   */
  public static final class CountriesOf implements BeamSqlUdf {
    public static Map<String, List<String>> eval(String value, String separator) {
      List<String> values = new ArrayList<>();
      List<String> unresolved = new ArrayList<>();
      for (String raw : SplitValues.eval(value, separator)) {
        String code = Countries.code(raw);
        if (code == null) unresolved.add(raw);
        else values.add(code);
      }
      return parts(values, unresolved);
    }
  }

  /**
   * The values of the {@code {LABEL}value} parts of {@code value} whose label is one of {@code
   * labels}, stripped, in order. Labels compare exactly; parts with other labels, and parts with no
   * label, are not this call's (another call, or the entity's extensions, takes them).
   */
  public static final class LabelledValues implements BeamSqlUdf {
    private static final Pattern PAIR = Pattern.compile("^\\{([^{}]*)}(.*)$", Pattern.DOTALL);

    public static List<String> eval(String value, String separator, List<String> labels) {
      List<String> out = new ArrayList<>();
      if (labels == null || labels.isEmpty()) return out;
      for (String part : SplitValues.eval(value, separator)) {
        Matcher m = PAIR.matcher(part);
        if (m.matches() && labels.contains(m.group(1).strip()) && !m.group(2).isBlank()) {
          out.add(m.group(2).strip());
        }
      }
      return out;
    }
  }

  private static final com.fasterxml.jackson.databind.ObjectMapper JSON =
      new com.fasterxml.jackson.databind.ObjectMapper();

  /**
   * Items as Beam SQL can pass them to functions: each a JSON object of string values (Calcite
   * cannot match a list of maps or rows to a function's parameter). A source layout declares such
   * items {@code {type: string, contentMediaType: application/json}}.
   *
   * @throws IllegalArgumentException for an item that is not a JSON object of strings
   */
  public static List<Map<String, String>> items(List<String> json) {
    List<Map<String, String>> out = new ArrayList<>();
    if (json == null) return out;
    for (String text : json) {
      if (text == null) continue;
      com.fasterxml.jackson.databind.JsonNode node;
      try {
        node = JSON.readTree(text);
      } catch (java.io.IOException ex) {
        throw new IllegalArgumentException("item is not JSON text", ex);
      }
      if (node == null || !node.isObject()) {
        throw new IllegalArgumentException("item is not a JSON object");
      }
      Map<String, String> item = new LinkedHashMap<>();
      for (Map.Entry<String, com.fasterxml.jackson.databind.JsonNode> e : node.properties()) {
        com.fasterxml.jackson.databind.JsonNode v = e.getValue();
        if (v.isNull()) continue;
        if (!v.isTextual()) {
          throw new IllegalArgumentException("item field '" + e.getKey() + "' is not a string");
        }
        item.put(e.getKey(), v.textValue());
      }
      out.add(item);
    }
    return out;
  }

  /** The catalogue's identifier scheme a passport is: its items are FollowTheMoney Passports. */
  public static final String PASSPORT_SCHEME = "passport";

  /** The FollowTheMoney schema an identifier of {@code scheme} is. */
  public static com.forwardmeasure.dataprocessing.transforms.packs.model.IdentificationItem
          .IdentificationSchema
      identificationSchema(String scheme) {
    return PASSPORT_SCHEME.equals(scheme)
        ? com.forwardmeasure.dataprocessing.transforms.packs.model.IdentificationItem
            .IdentificationSchema.PASSPORT
        : com.forwardmeasure.dataprocessing.transforms.packs.model.IdentificationItem
            .IdentificationSchema.IDENTIFICATION;
  }

  /** Items, each a pack's record, as the JSON object texts {@link #items} reads. */
  public static List<String> recordTexts(List<? extends Record> items) {
    List<String> out = new ArrayList<>(items.size());
    for (Record item : items)
      out.add(
          new String(
              com.forwardmeasure.core.api.ContractJson.bytes(item),
              java.nio.charset.StandardCharsets.UTF_8));
    return out;
  }

  /** Items' JSON object texts read as a pack's record, members it does not know ignored. */
  public static <T> List<T> records(List<String> texts, Class<T> type) {
    List<T> out = new ArrayList<>(texts.size());
    for (String text : texts)
      out.add(
          com.forwardmeasure.core.api.ContractJson.readKnown(
              com.forwardmeasure.core.api.JsonTrees.read(
                  text.getBytes(java.nio.charset.StandardCharsets.UTF_8)),
              type));
    return out;
  }

  /** Items as JSON object texts, the form {@link #items} reads. */
  public static List<String> itemTexts(List<Map<String, String>> items) {
    List<String> out = new ArrayList<>(items.size());
    for (Map<String, String> item : items) {
      try {
        out.add(JSON.writeValueAsString(item));
      } catch (com.fasterxml.jackson.core.JsonProcessingException ex) {
        throw new IllegalStateException(ex);
      }
    }
    return out;
  }

  /**
   * The values of {@code field} in each item of a list of objects (a nested list of an XML or JSON
   * record, read as JSON object texts; see {@link #items}), in order, skipping items without it.
   * Duplicates are kept.
   */
  /**
   * The {@code field} of each item as values and its {@code unresolvedField} as unresolved values,
   * each once: an item a function resolved where it could, keeping the text it could not resolve,
   * so a mapping reports that text under its reason instead of losing it.
   */
  public static final class ItemParts implements BeamSqlUdf {
    public static Map<String, List<String>> eval(
        List<String> items, String field, String unresolvedField) {
      List<String> values = new ArrayList<>();
      List<String> unresolved = new ArrayList<>();
      if (items != null) {
        for (Map<String, String> item : items(items)) {
          String v = item.get(field);
          if (v != null && !v.isBlank() && !values.contains(v)) values.add(v);
          String u = unresolvedField == null ? null : item.get(unresolvedField);
          if (u != null && !u.isBlank() && !unresolved.contains(u)) unresolved.add(u);
        }
      }
      return parts(values, unresolved);
    }
  }

  public static final class ItemValues implements BeamSqlUdf {
    public static List<String> eval(List<String> items, String field) {
      return ItemJoinsWhere.eval(items, List.of(field), "", null, null);
    }
  }

  /** {@link ItemValues} over the items whose {@code key} is exactly {@code equals}. */
  public static final class ItemValuesWhere implements BeamSqlUdf {
    public static List<String> eval(List<String> items, String field, String key, String equals) {
      return ItemJoinsWhere.eval(items, List.of(field), "", key, equals);
    }
  }

  /**
   * One value per item: the item's {@code fields} that are present and not blank, in the order
   * given, joined by {@code separator}; an item with none of them gives nothing. For a name in
   * parts (first, last) or an address in lines.
   */
  public static final class ItemJoins implements BeamSqlUdf {
    public static List<String> eval(List<String> items, List<String> fields, String separator) {
      return ItemJoinsWhere.eval(items, fields, separator, null, null);
    }
  }

  /** {@link ItemJoins} over the items whose {@code key} is exactly {@code equals}. */
  public static final class ItemJoinsWhere implements BeamSqlUdf {
    public static List<String> eval(
        List<String> items, List<String> fields, String separator, String key, String equals) {
      List<String> out = new ArrayList<>();
      if (items == null || fields == null) return out;
      for (Map<String, String> item : items(items)) {
        if (item == null) continue;
        if (key != null && !java.util.Objects.equals(item.get(key), equals)) continue;
        StringBuilder joined = new StringBuilder();
        for (String field : fields) {
          String value = item.get(field);
          if (value == null || value.isBlank()) continue;
          if (joined.length() > 0) joined.append(separator == null ? "" : separator);
          joined.append(value.strip());
        }
        if (joined.length() > 0) out.add(joined.toString());
      }
      return out;
    }
  }

  static Map<String, List<String>> parts(List<String> values, List<String> unresolved) {
    Map<String, List<String>> out = new LinkedHashMap<>();
    out.put(VALUES, values);
    out.put(UNRESOLVED, unresolved);
    return out;
  }

  /** A date format of {@code yyyy}, {@code MM} and {@code dd} fields with separators. */
  static final class DateFormat {
    private static final Map<String, DateFormat> CACHE =
        new java.util.concurrent.ConcurrentHashMap<>();
    private static final Pattern FIELD = Pattern.compile("yyyy|MM|dd");

    final Pattern pattern;
    final List<String> order;

    private DateFormat(Pattern pattern, List<String> order) {
      this.pattern = pattern;
      this.order = order;
    }

    static DateFormat of(String format) {
      if (format == null || format.isBlank()) {
        throw new IllegalArgumentException("dates_of needs a format such as yyyy/MM/dd");
      }
      return CACHE.computeIfAbsent(format, DateFormat::compile);
    }

    private static DateFormat compile(String format) {
      Matcher m = FIELD.matcher(format);
      StringBuilder regex = new StringBuilder("^");
      List<String> order = new ArrayList<>();
      int at = 0;
      while (m.find()) {
        regex.append(Pattern.quote(format.substring(at, m.start())));
        String field = m.group();
        if (order.contains(field)) {
          throw new IllegalArgumentException("Date format " + format + " repeats " + field);
        }
        order.add(field);
        regex.append(field.equals("yyyy") ? "([0-9]{4})" : "([0-9]{1,2})");
        at = m.end();
      }
      regex.append(Pattern.quote(format.substring(at))).append("$");
      if (!order.contains("yyyy")) {
        throw new IllegalArgumentException("Date format " + format + " has no yyyy");
      }
      if (order.contains("dd") && !order.contains("MM")) {
        throw new IllegalArgumentException("Date format " + format + " has a day but no month");
      }
      return new DateFormat(Pattern.compile(regex.toString()), List.copyOf(order));
    }

    String parse(String raw, Pattern p) {
      Matcher m = p.matcher(raw);
      if (!m.matches()) return null;
      int year = 0;
      int month = 0;
      int day = 0;
      for (int i = 0; i < order.size(); i++) {
        int v = Integer.parseInt(m.group(i + 1));
        switch (order.get(i)) {
          case "yyyy" -> year = v;
          case "MM" -> month = v;
          default -> day = v;
        }
      }
      if (year < 1 || (month == 0 && day != 0)) return null;
      try {
        if (month == 0) return String.format(Locale.ROOT, "%04d", year);
        if (day == 0) return YearMonth.of(year, month).toString();
        return LocalDate.of(year, month, day).toString();
      } catch (DateTimeException notACalendarDate) {
        return null;
      }
    }
  }
}
