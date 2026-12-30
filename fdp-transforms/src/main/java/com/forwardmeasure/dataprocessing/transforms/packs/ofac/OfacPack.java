package com.forwardmeasure.dataprocessing.transforms.packs.ofac;

import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.core.followthemoney.FtmModel;
import com.forwardmeasure.dataprocessing.transforms.packs.FdpFunctionPack;
import com.forwardmeasure.dataprocessing.transforms.packs.core.CorePack;
import com.forwardmeasure.dataprocessing.transforms.packs.model.IdentificationItem;
import com.forwardmeasure.dataprocessing.transforms.packs.model.OfacAkaItem;
import com.forwardmeasure.dataprocessing.transforms.packs.model.OfacIdItem;
import com.forwardmeasure.dataprocessing.transforms.packs.model.OfacIdType;
import com.forwardmeasure.dataprocessing.transforms.packs.model.OfacTable;
import java.io.IOException;
import java.io.InputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDate;
import java.time.YearMonth;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.beam.sdk.extensions.sql.BeamSqlUdf;

/**
 * {@code fdp.ofac@1}: the conventions of OFAC's Specially Designated Nationals list, in both of
 * OFAC's formats: the classic delimited files (SDN, ADD, ALT, SDN_COMMENTS), whose facts are
 * written in the remarks, and the XML file, whose facts are elements.
 *
 * <p>Both formats become the same list of identifier items: maps with {@code idType}, {@code
 * idNumber}, and where given {@code idCountry}, {@code issueDate} and {@code expirationDate} (the
 * XML file's own names). The XML file gives them as its {@code idList}; {@code ofac_remarks} parses
 * them from a classic remark, with the remark's other facts (dates and places of birth,
 * nationality, citizenship, aliases, links) under their labels.
 *
 * <table>
 *   <caption>Functions</caption>
 *   <tr><th>Function</th><th>Returns</th></tr>
 *   <tr><td>{@code ofac_schema(type)}, {@code ofac_kind(type)}, {@code ofac_subtype(type)}</td>
 *       <td>the FollowTheMoney schema and catalogue profile of an entry type (classic or XML; no
 *       type is an entity); an unknown type fails the row</td></tr>
 *   <tr><td>{@code ofac_programs(text)}</td><td>the programs of a classic program cell
 *       ({@code SDGT] [IRGC})</td></tr>
 *   <tr><td>{@code ofac_name_part(name, part)}</td><td>{@code last} or {@code first} part of a
 *       classic individual's {@code LAST, First} name</td></tr>
 *   <tr><td>{@code ofac_remarks(remarks)}</td><td>the identifier and fact items of a classic
 *       remark</td></tr>
 *   <tr><td>{@code ofac_ids(items, schema, property)}</td><td>{@code {values, unresolved}}: the
 *       values of the items whose type fills {@code property}, when {@code schema} has it</td></tr>
 *   <tr><td>{@code ofac_other_ids(items, schema)}</td><td>{@code Type: value} for every
 *       identifier item no property of {@code schema} takes: nothing is dropped</td></tr>
 *   <tr><td>{@code ofac_wallets(items)}</td><td>{@code CURRENCY address} of digital currency
 *       addresses</td></tr>
 *   <tr><td>{@code ofac_facts(items, label)}</td><td>the values of a classic remark's facts of one
 *       kind: {@code birth_date}, {@code birth_place}, {@code nationality}, {@code citizenship},
 *       {@code alias}, {@code previous_name}, {@code linked_to}</td></tr>
 *   <tr><td>{@code ofac_dates(values)}</td><td>{@code {values, unresolved}}: OFAC dates
 *       ({@code 01 Jan 1960}, {@code Jan 1960}, {@code 1960}) as ISO dates of that precision;
 *       anything else ({@code circa 1960}, {@code 1960 to 1962}) unresolved, as written</td></tr>
 *   <tr><td>{@code ofac_aliases(akas, kind)}</td><td>the XML file's aliases of one kind, first
 *       and last names joined: {@code alias} (strong a.k.a. and n.k.a.), {@code weakAlias} (weak
 *       a.k.a. and n.k.a.), {@code previousName} (f.k.a.)</td></tr>
 * </table>
 */
public final class OfacPack implements FdpFunctionPack {

  static final String TABLE = "ofac-v1.json";
  static final String TABLE_SHA256 =
      "77ec167a87398805bcbe3afe2ff303a4b122b6a87453a7094cf219f988e738b8";

  /** An identifier item's members, as the OFAC layouts name them (OfacIdItem). */
  public static final String ID_TYPE = ContractJson.name(OfacIdItem::idType);

  public static final String ID_NUMBER = ContractJson.name(OfacIdItem::idNumber);
  public static final String ID_COUNTRY = ContractJson.name(OfacIdItem::idCountry);
  public static final String ISSUE_DATE = ContractJson.name(OfacIdItem::issueDate);
  public static final String EXPIRATION_DATE = ContractJson.name(OfacIdItem::expirationDate);

  /** The pack's functions, by the names SQL calls them. */
  public static final String OFAC_SCHEMA = "ofac_schema";

  public static final String OFAC_KIND = "ofac_kind";
  public static final String OFAC_SUBTYPE = "ofac_subtype";
  public static final String OFAC_PROGRAMS = "ofac_programs";
  public static final String OFAC_NAME_PART = "ofac_name_part";
  public static final String OFAC_REMARKS = "ofac_remarks";
  public static final String OFAC_IDS = "ofac_ids";
  public static final String OFAC_OTHER_IDS = "ofac_other_ids";
  public static final String OFAC_WALLETS = "ofac_wallets";
  public static final String OFAC_FACTS = "ofac_facts";
  public static final String OFAC_DATES = "ofac_dates";
  public static final String OFAC_ALIASES = "ofac_aliases";
  public static final String OFAC_COUNTRIES = "ofac_countries";
  public static final String OFAC_IDENTIFIERS = "ofac_identifiers";

  /** The FollowTheMoney schema an entry must be to hold identifiers (Identification.holder). */
  private static final String LEGAL_ENTITY = "LegalEntity";

  /** The alias category OFAC gives a weak alias. */
  private static final String WEAK_ALIAS = "weak";

  @Override
  public String name() {
    return "fdp.ofac";
  }

  @Override
  public int version() {
    return 1;
  }

  @Override
  public Map<String, Class<? extends BeamSqlUdf>> getBeamSqlUdfs() {
    Map<String, Class<? extends BeamSqlUdf>> out = new LinkedHashMap<>();
    out.put(OFAC_SCHEMA, OfacSchema.class);
    out.put(OFAC_KIND, OfacKind.class);
    out.put(OFAC_SUBTYPE, OfacSubtype.class);
    out.put(OFAC_PROGRAMS, OfacPrograms.class);
    out.put(OFAC_NAME_PART, OfacNamePart.class);
    out.put(OFAC_REMARKS, OfacRemarks.class);
    out.put(OFAC_IDS, OfacIds.class);
    out.put(OFAC_OTHER_IDS, OfacOtherIds.class);
    out.put(OFAC_WALLETS, OfacWallets.class);
    out.put(OFAC_FACTS, OfacFacts.class);
    out.put(OFAC_DATES, OfacDates.class);
    out.put(OFAC_ALIASES, OfacAliases.class);
    out.put(OFAC_COUNTRIES, OfacCountries.class);
    out.put(OFAC_IDENTIFIERS, OfacIdentifiers.class);
    return out;
  }

  record EntryType(String schema, String kind, String subtype) {}

  /**
   * An OFAC identifier type: the FtM property it fills and, for an identifier, the catalogue scheme
   * it is, with the issuing country ({@code issuer}) or register ({@code authority}) the type
   * itself fixes.
   */
  record IdType(
      String property,
      OfacIdType.OfacTransform transform,
      String scheme,
      String issuer,
      String authority,
      OfacIdType.OfacParenthesis parenthesis) {

    /**
     * The number and, for a type whose parenthesised qualifier is not a country ({@code
     * parenthesis: authority}: a Colombian Matricula Mercantil's chamber city), that qualifier: the
     * classic remark gives it as the stated country, the XML file inside the number.
     */
    String[] numberAndQualifier(OfacIdItem item) {
      String number = item.idNumber() == null ? null : item.idNumber().strip();
      if (parenthesis != OfacIdType.OfacParenthesis.AUTHORITY || number == null)
        return new String[] {number, null};
      String stated = item.idCountry();
      if (stated != null && !stated.isBlank()) return new String[] {number, stated.strip()};
      Matcher m = TRAILING_PARENTHESIS.matcher(number);
      return m.matches()
          ? new String[] {m.group(1).strip(), m.group(2).strip()}
          : new String[] {number, null};
    }
  }

  private static final Pattern TRAILING_PARENTHESIS = Pattern.compile("^(.+?)\\s*\\(([^()]+)\\)$");

  /** The pack's table, read once and checked against its pinned SHA-256. */
  static final class Table {
    static final Table INSTANCE = load();

    final Map<String, EntryType> entryTypes = new LinkedHashMap<>();
    final String nullEntryType;
    final Map<String, String> remarkLabels = new LinkedHashMap<>();
    final Map<String, IdType> idTypes = new LinkedHashMap<>();
    final Map<String, String> unmappedPrefixes = new LinkedHashMap<>();
    final java.util.Set<String> otherIdTypes = new java.util.LinkedHashSet<>();

    /** Every label a remark part may start with, longest first. */
    final List<String> labels = new ArrayList<>();

    private Table(OfacTable t) {
      t.entryTypes()
          .forEach(
              (name, e) -> entryTypes.put(name, new EntryType(e.schema(), e.kind(), e.subtype())));
      nullEntryType = t.nullEntryType();
      remarkLabels.putAll(t.remarkLabels());
      t.idTypes()
          .forEach(
              (name, e) ->
                  idTypes.put(
                      name,
                      new IdType(
                          e.property(),
                          e.transform(),
                          e.scheme(),
                          e.issuer(),
                          e.authority(),
                          e.parenthesis())));
      unmappedPrefixes.putAll(t.unmappedPrefixes());
      labels.addAll(remarkLabels.keySet());
      labels.addAll(idTypes.keySet());
      otherIdTypes.addAll(t.otherIdTypes());
      labels.addAll(otherIdTypes);
      labels.addAll(unmappedPrefixes.keySet());
      labels.sort((a, b) -> Integer.compare(b.length(), a.length()));
      FtmModel ftm = FtmModel.pinned();
      for (EntryType e : entryTypes.values()) {
        if (ftm.schema(e.schema()).isEmpty())
          throw new IllegalStateException(TABLE + ": " + e.schema() + " is not a FtM schema");
      }
      if (!entryTypes.containsKey(nullEntryType))
        throw new IllegalStateException(TABLE + ": null_entry_type is not an entry type");
    }

    private static Table load() {
      try (InputStream in = OfacPack.class.getResourceAsStream(TABLE)) {
        if (in == null) throw new IllegalStateException(TABLE + " is missing from the pack");
        byte[] bytes = in.readAllBytes();
        String sha = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        if (!sha.equals(TABLE_SHA256)) {
          throw new IllegalStateException(
              TABLE + " has SHA-256 " + sha + "; the pack pins " + TABLE_SHA256);
        }
        return new Table(ContractJson.read(JsonTrees.read(bytes), OfacTable.class));
      } catch (IOException | NoSuchAlgorithmException ex) {
        throw new IllegalStateException("Cannot read " + TABLE, ex);
      }
    }

    EntryType entry(String type) {
      String t = type == null || type.isBlank() ? nullEntryType : type.strip();
      EntryType e = entryTypes.get(t);
      if (e == null) {
        throw new IllegalArgumentException(
            "unknown_entry_type: '" + type + "' is not an OFAC entry type");
      }
      return e;
    }

    /** The table's label a remark part starts with, or null. */
    String labelOf(String part) {
      for (String label : labels) {
        if (part.startsWith(label)
            && (part.length() == label.length()
                || label.endsWith(" ")
                || Character.isWhitespace(part.charAt(label.length())))) {
          return label;
        }
      }
      return null;
    }

    String walletPrefix(String type) {
      for (String prefix : unmappedPrefixes.keySet()) if (type.startsWith(prefix)) return prefix;
      return null;
    }
  }

  public static final class OfacSchema implements BeamSqlUdf {
    public static String eval(String type) {
      return Table.INSTANCE.entry(type).schema();
    }
  }

  public static final class OfacKind implements BeamSqlUdf {
    public static String eval(String type) {
      return Table.INSTANCE.entry(type).kind();
    }
  }

  public static final class OfacSubtype implements BeamSqlUdf {
    public static String eval(String type) {
      return Table.INSTANCE.entry(type).subtype();
    }
  }

  /** The programs of a classic cell: {@code SDGT] [IRGC} is SDGT and IRGC. */
  public static final class OfacPrograms implements BeamSqlUdf {
    public static List<String> eval(String text) {
      List<String> out = new ArrayList<>();
      if (text == null) return out;
      for (String p : text.split("\\]\\s*\\[")) {
        String program = p.replace("[", "").replace("]", "").strip();
        if (!program.isEmpty()) out.add(program);
      }
      return out;
    }
  }

  /** A part of a classic individual's name, written {@code LAST, First Middle}. */
  public static final class OfacNamePart implements BeamSqlUdf {
    public static String eval(String name, String part) {
      if (name == null) return null;
      int comma = name.indexOf(", ");
      return switch (part) {
        case "last" -> (comma < 0 ? name : name.substring(0, comma)).strip();
        case "first" -> comma < 0 ? null : name.substring(comma + 2).strip();
        default -> throw new IllegalArgumentException("part must be 'last' or 'first'");
      };
    }
  }

  /**
   * The items of a classic remark: each {@code ;}-separated part that starts with a known label. An
   * identifier part {@code Passport A123 (Cuba) issued 01 Jan 2000 expires 01 Jan 2010} gives the
   * number, country and dates; a fact part (DOB, POB, nationality, a.k.a., …) gives its value,
   * aliases without their quotes. Parts with no known label are not items; the remark itself is
   * kept whole by the mapping.
   */
  public static final class OfacRemarks implements BeamSqlUdf {
    private static final Pattern ID =
        Pattern.compile(
            "^(.*?)(?:\\s+\\(([^()]*)\\))?(?:\\s+issued\\s+(.+?))?(?:\\s+expires\\s+(.+?))?$");

    public static List<String> eval(String remarks) {
      return CorePack.recordTexts(parse(remarks));
    }

    /** The remark's items; {@link #eval} gives them as JSON texts for Beam SQL. */
    public static List<OfacIdItem> parse(String remarks) {
      List<OfacIdItem> out = new ArrayList<>();
      if (remarks == null || remarks.isBlank()) return out;
      Table table = Table.INSTANCE;
      for (String raw : remarks.split(";")) {
        String part = raw.strip();
        if (part.endsWith(".") && !part.endsWith("a.k.a."))
          part = part.substring(0, part.length() - 1).strip();
        if (part.isEmpty()) continue;
        String label = table.labelOf(part);
        if (label == null && part.startsWith("alt. ")) {
          // "alt. Passport …": another identifier of a listed type
          part = part.substring("alt. ".length()).strip();
          label = table.labelOf(part);
        }
        if (label == null) continue;
        String value = part.substring(label.length()).strip();
        if (value.isEmpty()) continue;
        String type = label;
        String number;
        String country = null;
        String issued = null;
        String expires = null;
        if (table.remarkLabels.containsKey(label)) {
          number = unquote(value);
        } else if (table.walletPrefix(label) != null) {
          type = label + value.split("\\s+", 2)[0];
          number = value.contains(" ") ? value.split("\\s+", 2)[1].strip() : value;
        } else {
          Matcher m = ID.matcher(value);
          if (m.matches() && !m.group(1).isBlank()) {
            // The classic remark also holds OFAC's prose ("Passport 4117921 issued under the name
            // …"); only a segment in the identifier grammar is an identifier. Prose stays in notes.
            // (Types without an FtM property, such as sanctions information, are kept verbatim.)
            boolean identifier =
                table.idTypes.containsKey(label) && table.idTypes.get(label).scheme() != null;
            if (identifier
                && (!numberLike(m.group(1).strip())
                    || (m.group(3) != null && !dateLike(m.group(3)))
                    || (m.group(4) != null && !dateLike(m.group(4))))) continue;
            number = m.group(1).strip();
            if (m.group(2) != null) country = m.group(2).strip();
            if (m.group(3) != null) issued = m.group(3).strip();
            if (m.group(4) != null) expires = m.group(4).strip();
          } else {
            if (table.idTypes.containsKey(label)
                && table.idTypes.get(label).scheme() != null
                && !numberLike(value)) continue;
            number = value;
          }
        }
        out.add(new OfacIdItem(type, number, country, issued, expires));
      }
      return out;
    }

    private static final Pattern PROSE_WORD = Pattern.compile("(^|[\\s,])[a-z]{2,}(?=[\\s,.]|$)");
    private static final Pattern LABELLED = Pattern.compile("^[A-Z][A-Za-z]{1,9}:\\s+[^:]+$");
    private static final Pattern PARENTHESISED = Pattern.compile("\\([^()]*\\)");

    /**
     * Whether {@code v} reads as an identifier number as OFAC writes them: no word of two or more
     * lower-case letters standing alone ("FN 161285 i" and "ch-645.1.009.280-5" are numbers, "and
     * National ID were" is not), a colon only after a label ("CNIC: 35202-5400413-9", "Cedula:
     * M-137560") or within parentheses ("14(RV. NO: 103100149)"), and balanced parentheses.
     */
    static boolean numberLike(String v) {
      if (PROSE_WORD.matcher(v).find()) return false;
      String outside = PARENTHESISED.matcher(v).replaceAll("");
      if (outside.contains(":") && !LABELLED.matcher(v).matches()) return false;
      return v.chars().filter(c -> c == '(').count() == v.chars().filter(c -> c == ')').count();
    }

    /** Whether {@code v} reads as a date as OFAC writes them ("09 Sep 2008", "circa 1963"). */
    static boolean dateLike(String v) {
      return !PROSE_WORD.matcher(v.replaceAll("\\b(circa|to)\\b", "")).find();
    }

    private static String unquote(String v) {
      String s = v.strip();
      if (s.length() >= 2 && s.startsWith("'") && s.endsWith("'")) {
        return s.substring(1, s.length() - 1).strip();
      }
      return s;
    }
  }

  /** The values of one property, from the identifier items whose type fills it. */
  public static final class OfacIds implements BeamSqlUdf {
    public static Map<String, List<String>> eval(
        List<String> items, String schema, String property) {
      List<String> values = new ArrayList<>();
      List<String> unresolved = new ArrayList<>();
      if (items == null || schema == null || FtmModel.pinned().property(schema, property).isEmpty())
        return parts(values, unresolved);
      Table table = Table.INSTANCE;
      for (OfacIdItem item : CorePack.records(items, OfacIdItem.class)) {
        IdType id = table.idTypes.get(item.idType());
        if (id == null || !id.property().equals(property)) continue;
        String number = id.numberAndQualifier(item)[0];
        if (number == null || number.isBlank()) continue;
        String value = transform(id.transform(), number.strip());
        if (value == null) unresolved.add(item.idType() + ": " + number.strip());
        else values.add(value);
      }
      return parts(values, unresolved);
    }

    static String transform(OfacIdType.OfacTransform transform, String number) {
      if (transform == null) return number;
      return switch (transform) {
        case GENDER ->
            switch (number.toLowerCase(Locale.ROOT)) {
              case "male" -> "male";
              case "female" -> "female";
              default -> null;
            };
        case IMO -> {
          String digits = number.replaceFirst("(?i)^IMO\\s*", "");
          yield digits.matches("\\d{7}") ? "IMO" + digits : null;
        }
        case DATE -> {
          List<String> d = OfacDates.eval(List.of(number)).get(CorePack.VALUES);
          yield d.isEmpty() ? null : d.get(0);
        }
        case COUNTRY -> {
          List<String> c = OfacCountries.eval(number, null).get(CorePack.VALUES);
          yield c.size() == 1 ? c.get(0) : null;
        }
        default -> throw new IllegalStateException(TABLE + ": unknown transform " + transform);
      };
    }
  }

  /**
   * {@code Type: number (country) issued … expires …} for each identifier item that no property of
   * {@code schema} takes: an unmapped type, or a property the schema lacks. Remark facts and
   * digital currency addresses are not identifiers here (other functions take them).
   */
  public static final class OfacOtherIds implements BeamSqlUdf {
    public static List<String> eval(List<String> items, String schema) {
      List<String> out = new ArrayList<>();
      if (items == null) return out;
      Table table = Table.INSTANCE;
      FtmModel ftm = FtmModel.pinned();
      for (OfacIdItem item : CorePack.records(items, OfacIdItem.class)) {
        String type = item.idType();
        if (type == null
            || table.remarkLabels.containsKey(type)
            || table.walletPrefix(type) != null) continue;
        IdType id = table.idTypes.get(type);
        if (id != null && schema != null && ftm.property(schema, id.property()).isPresent())
          continue;
        out.add(describe(item));
      }
      return out;
    }

    static String describe(OfacIdItem item) {
      StringBuilder s = new StringBuilder(String.valueOf(item.idType()).strip());
      if (!s.toString().endsWith(":") && !s.toString().endsWith("-")) s.append(':');
      s.append(' ').append(Objects.requireNonNullElse(item.idNumber(), "").strip());
      if (item.idCountry() != null) s.append(" (").append(item.idCountry()).append(')');
      if (item.issueDate() != null) s.append(" issued ").append(item.issueDate());
      if (item.expirationDate() != null) s.append(" expires ").append(item.expirationDate());
      return s.toString().strip();
    }
  }

  /** {@code CURRENCY address} for each digital currency address item. */
  public static final class OfacWallets implements BeamSqlUdf {
    public static List<String> eval(List<String> items) {
      List<String> out = new ArrayList<>();
      if (items == null) return out;
      for (OfacIdItem item : CorePack.records(items, OfacIdItem.class)) {
        String type = item.idType();
        String prefix = type == null ? null : Table.INSTANCE.walletPrefix(type);
        if (prefix == null) continue;
        out.add(
            type.substring(prefix.length()).strip()
                + " "
                + Objects.requireNonNullElse(item.idNumber(), "").strip());
      }
      return out;
    }
  }

  /** The values of a classic remark's facts of one kind. */
  public static final class OfacFacts implements BeamSqlUdf {
    public static List<String> eval(List<String> items, String kind) {
      List<String> out = new ArrayList<>();
      if (items == null) return out;
      for (OfacIdItem item : CorePack.records(items, OfacIdItem.class)) {
        String k = Table.INSTANCE.remarkLabels.get(item.idType());
        if (kind.equals(k) && item.idNumber() != null) out.add(item.idNumber());
      }
      return out;
    }
  }

  /** The XML file's aliases of one kind: alias, weakAlias or previousName. */
  public static final class OfacAliases implements BeamSqlUdf {
    public static List<String> eval(List<String> akas, String kind) {
      List<String> out = new ArrayList<>();
      if (akas == null) return out;
      if (!List.of("alias", "weakAlias", "previousName").contains(kind)) {
        throw new IllegalArgumentException("kind must be alias, weakAlias or previousName");
      }
      for (OfacAkaItem aka : CorePack.records(akas, OfacAkaItem.class)) {
        String type = aka.type();
        boolean weak = WEAK_ALIAS.equals(aka.category());
        String k = "f.k.a.".equals(type) ? "previousName" : weak ? "weakAlias" : "alias";
        if (!k.equals(kind)) continue;
        String name =
            String.join(
                    " ",
                    java.util.stream.Stream.of(aka.firstName(), aka.lastName())
                        .filter(v -> v != null && !v.isBlank())
                        .map(String::strip)
                        .toList())
                .strip();
        if (!name.isEmpty()) out.add(name);
      }
      return out;
    }
  }

  /** OFAC dates as ISO dates of the precision written; other forms unresolved, as written. */
  public static final class OfacDates implements BeamSqlUdf {
    private static final DateTimeFormatter DAY =
        DateTimeFormatter.ofPattern("dd MMM uuuu", Locale.ENGLISH);
    private static final DateTimeFormatter MONTH =
        DateTimeFormatter.ofPattern("MMM uuuu", Locale.ENGLISH);

    public static Map<String, List<String>> eval(List<String> raw) {
      List<String> values = new ArrayList<>();
      List<String> unresolved = new ArrayList<>();
      if (raw == null) return parts(values, unresolved);
      for (String r : raw) {
        if (r == null || r.isBlank()) continue;
        String s = r.strip();
        String iso;
        try {
          iso = one(s);
          if (iso == null && s.contains(" to ")) iso = wholePeriod(s);
        } catch (DateTimeParseException ex) {
          iso = null;
        }
        if (iso == null) unresolved.add(s);
        else values.add(iso);
      }
      return parts(values, unresolved);
    }

    private static String one(String s) {
      if (s.matches("\\d{4}")) return s;
      if (s.matches("\\d{2} [A-Za-z]{3} \\d{4}")) return LocalDate.parse(s, DAY).toString();
      if (s.matches("[A-Za-z]{3} \\d{4}")) return YearMonth.parse(s, MONTH).toString();
      return null;
    }

    /**
     * A range that is exactly one whole year or one whole month ("01 Jan 1973 to 31 Dec 1973", "01
     * Oct 2021 to 31 Oct 2021", "1973 to 1973") is that year or month, without loss. Any other
     * range, and any approximate date ("circa 1960"), stays unresolved: FtM dates cannot say it.
     */
    private static String wholePeriod(String s) {
      String[] ends = s.split(" to ", -1);
      if (ends.length != 2) return null;
      String from = one(ends[0].strip());
      String to = one(ends[1].strip());
      if (from == null || to == null) return null;
      if (from.equals(to)) return from;
      if (from.length() == 10 && to.length() == 10) {
        LocalDate a = LocalDate.parse(from);
        LocalDate b = LocalDate.parse(to);
        if (a.getDayOfMonth() == 1 && b.equals(a.withDayOfMonth(a.lengthOfMonth()))) {
          return YearMonth.from(a).toString();
        }
        if (a.getDayOfYear() == 1 && b.equals(a.withDayOfYear(a.lengthOfYear()))) {
          return String.valueOf(a.getYear());
        }
      }
      return null;
    }
  }

  /**
   * Countries as OFAC writes them: {@code fdp.core}'s countries, after OFAC's "Region: " prefix
   * ("Region: Gaza"). Values OFAC qualifies ("possibly Palestinian", "Mozambique (False)" for a
   * false flag) and "Unknown" stay unresolved.
   */
  /**
   * The entry's issued identifiers, for an entry FtM lets hold them (Identification.holder is a
   * LegalEntity): one item per identifier whose type is a catalogue scheme, with {@code schema}
   * (Passport or Identification), {@code scheme}, {@code number}, {@code type} (OFAC's label), the
   * issuing {@code country} (the one the entry states, else the one the type fixes) or {@code
   * country_unresolved} with the stated text, the register ({@code authority}) where the type fixes
   * one, and {@code startDate}/{@code endDate} from the issue and expiry dates, or their text under
   * {@code startDate_unresolved}/{@code endDate_unresolved}. Items hold resolved values, so the
   * classic and XML formats give the same items, and so the same ids, for the same identifier.
   */
  public static final class OfacIdentifiers implements BeamSqlUdf {
    public static List<String> eval(List<String> items, String schema) {
      List<IdentificationItem> out = new ArrayList<>();
      if (items == null || schema == null || !FtmModel.pinned().isA(schema, LEGAL_ENTITY))
        return CorePack.recordTexts(out);
      for (OfacIdItem item : CorePack.records(items, OfacIdItem.class)) {
        IdType id = Table.INSTANCE.idTypes.get(item.idType());
        if (id == null || id.scheme() == null) continue;
        String[] nq = id.numberAndQualifier(item);
        String number = nq[0];
        if (number == null || number.isBlank()) continue;
        String country = null;
        String countryUnresolved = null;
        String stated = nq[1] != null ? null : item.idCountry();
        if (stated != null && !stated.isBlank()) {
          List<String> c = OfacCountries.eval(stated, null).get(CorePack.VALUES);
          if (c.size() == 1) country = c.get(0);
          else countryUnresolved = stated.strip();
        } else if (id.issuer() != null) {
          country = id.issuer().toLowerCase(Locale.ROOT);
        }
        String[] start = date(item.issueDate());
        String[] end = date(item.expirationDate());
        IdentificationItem o =
            new IdentificationItem(
                CorePack.identificationSchema(id.scheme()),
                id.scheme(),
                number.strip(),
                item.idType(),
                country,
                countryUnresolved,
                nq[1] != null ? nq[1] : id.authority(),
                start[0],
                start[1],
                end[0],
                end[1]);
        if (!out.contains(o)) out.add(o);
      }
      return CorePack.recordTexts(out);
    }

    /** A date as an ISO date, or (second) as written when it is not one; both null when absent. */
    private static String[] date(String raw) {
      if (raw == null || raw.isBlank()) return new String[] {null, null};
      List<String> d = OfacDates.eval(List.of(raw.strip())).get(CorePack.VALUES);
      return d.size() == 1 ? new String[] {d.get(0), null} : new String[] {null, raw.strip()};
    }
  }

  public static final class OfacCountries implements BeamSqlUdf {
    public static Map<String, List<String>> eval(String value, String separator) {
      List<String> values = new ArrayList<>();
      List<String> unresolved = new ArrayList<>();
      for (String raw : CorePack.SplitValues.eval(value, separator)) {
        String s = raw.strip().replaceFirst("^Region:\\s*", "");
        List<String> code = CorePack.CountriesOf.eval(s, null).get(CorePack.VALUES);
        if (code.size() == 1) values.add(code.get(0));
        else unresolved.add(raw.strip());
      }
      return parts(values, unresolved);
    }
  }

  static Map<String, List<String>> parts(List<String> values, List<String> unresolved) {
    Map<String, List<String>> out = new LinkedHashMap<>();
    out.put(CorePack.VALUES, values);
    out.put(CorePack.UNRESOLVED, unresolved);
    return out;
  }
}
