package com.forwardmeasure.dataprocessing.transforms.packs.worldcheck;

import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.dataprocessing.transforms.packs.FdpFunctionPack;
import com.forwardmeasure.dataprocessing.transforms.packs.core.CorePack;
import com.forwardmeasure.dataprocessing.transforms.packs.model.IdentificationItem;
import com.forwardmeasure.dataprocessing.transforms.packs.model.IdentifierRule;
import com.forwardmeasure.dataprocessing.transforms.packs.model.LocationItem;
import com.forwardmeasure.dataprocessing.transforms.packs.model.WorldCheckIdentifierTable;
import com.forwardmeasure.dataprocessing.transforms.packs.model.WorldCheckTable;
import com.forwardmeasure.dataprocessing.transforms.screening.Urls;
import java.io.IOException;
import java.io.InputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.beam.sdk.extensions.sql.BeamSqlUdf;

/**
 * {@code fdp.worldcheck@1}: World-Check Premium's own conventions.
 *
 * <table>
 *   <caption>Functions</caption>
 *   <tr><th>Function</th><th>Returns</th></tr>
 *   <tr><td>{@code wc_class(indicator, category)}</td><td>{@code person} when the record is a
 *       person's, otherwise {@code other} (including a record that cannot be classified, which
 *       {@code wc_schema} then refuses)</td></tr>
 *   <tr><td>{@code wc_schema(indicator, category)}</td><td>the FollowTheMoney schema</td></tr>
 *   <tr><td>{@code wc_kind(indicator, category)}</td><td>the catalogue profile's kind</td></tr>
 *   <tr><td>{@code wc_subtype(indicator, category)}</td><td>the profile's subtype, or null</td></tr>
 *   <tr><td>{@code wc_listing_categories(category)}</td><td>the listing categories</td></tr>
 *   <tr><td>{@code wc_topics(category, special_interest)}</td><td>{@code {values, unresolved}}:
 *       FollowTheMoney topics; labels without one are unresolved</td></tr>
 *   <tr><td>{@code wc_gender(indicator)}</td><td>{@code male} for M, {@code female} for F,
 *       otherwise null</td></tr>
 *   <tr><td>{@code wc_id_scheme(pair)}</td><td>the scheme of a {@code {SCHEME}value} pair, or
 *       null for a bare value</td></tr>
 *   <tr><td>{@code wc_id_number(pair)}</td><td>the value of a pair, or the bare value; null when
 *       the value is masked (a masked value would match other masked values)</td></tr>
 *   <tr><td>{@code wc_urls(value)}</td><td>{@code {values, unresolved}}: the http(s) URLs of a
 *       space-separated cell, and the other tokens</td></tr>
 *   <tr><td>{@code wc_location_countries(value)}</td><td>{@code {values, unresolved}}: the
 *       countries of {@code ~ City, Region ~ COUNTRY} entries</td></tr>
 *   <tr><td>{@code wc_countries(countries, locations)}</td><td>{@code {values, unresolved}}: the
 *       countries of a semicolon-separated COUNTRIES cell and of a LOCATIONS cell, once
 *       each</td></tr>
 *   <tr><td>{@code wc_id_numbers(value)}</td><td>{@code {values, unresolved}}: the numbers of a
 *       semicolon-separated cell of bare values and {@code {SCHEME}value} pairs; masked values
 *       are unresolved</td></tr>
 *   <tr><td>{@code wc_identifiers(passports, identification_numbers, ssn, citizenship,
 *       indicator)}</td><td>one JSON object per issued identifier of the record, for an
 *       Identification-family entity: {@code schema} (Passport or Identification), {@code scheme}
 *       (the catalogue's), {@code number}, {@code country} (an issuing country, FtM's lower-case
 *       code) or {@code authority} (any other issuer), and {@code type} (the World-Check label
 *       the value came under, or its column)</td></tr>
 *   <tr><td>{@code wc_identifier_values(passports, identification_numbers, ssn, citizenship,
 *       indicator, property)}</td><td>{@code {values, ...}}: the numbers of those identifiers
 *       whose scheme the catalogue crosswalks to the FtM {@code property} (passportNumber,
 *       idNumber, ...), masked ones under {@code masked_identifier}, and the entries no label
 *       maps under {@code unmapped_identifier_label}</td></tr>
 *   <tr><td>{@code wc_locations(locations)}</td><td>one JSON object per {@code ~ City, Region ~
 *       COUNTRY} entry: {@code city}, {@code state_or_province}, {@code country_name}, {@code
 *       country_code} (upper case)</td></tr>
 *   <tr><td>{@code wc_screening_categories(category)}</td><td>the screening categories the
 *       record's categories name (sanctions, pep, adverse_media, enforcement), once each</td></tr>
 *   <tr><td>{@code wc_source_urls(value)}</td><td>the http(s) URLs of a cell, without trailing
 *       punctuation, once each</td></tr>
 *   <tr><td>{@code wc_source_domains(value)}</td><td>the host names of those URLs (or of the
 *       cell's tokens when it has none), lower case, without {@code www.}, once each</td></tr>
 * </table>
 *
 * <p>Issued identifiers follow World-Check's identifier table ({@value #IDENTIFIERS}, a copy of
 * {@code identifier_label_table} of Entity Intelligence's World-Check mapping, which a test keeps
 * equal to it): a {@code {LABEL}value} pair takes its label's scheme and issuer (a label whose
 * meaning differs for persons and entities takes the record's); a bare passport takes the record's
 * one citizenship as issuer, or none; a bare SSN is a US national id, or, masked, a masked
 * identifier. The screening fields these functions give ({@code wc_locations}, ...) match Entity
 * Intelligence's World-Check mapping.
 *
 * <p>A record is classified as World-Check states it: M, F, U and I are persons, E is not. An E
 * record's categories name its profile; categories naming two different profiles, an unknown
 * category, or an unknown indicator refuse the record with the reason in the message. A record with
 * no indicator is a person only when a category says so (INDIVIDUAL, POLITICAL INDIVIDUAL),
 * otherwise it is refused as {@code unspecified_indicator}.
 */
public final class WorldCheckPack implements FdpFunctionPack {

  static final String TABLE = "worldcheck-v1.json";
  static final String TABLE_SHA256 =
      "b9dcd870779889b305c836c2c86130b51fcff73f164624ef7942ca2336af3ed0";

  /** World-Check's identifier table: Entity Intelligence's identifier_label_table, as JSON. */
  static final String IDENTIFIERS = "worldcheck-identifiers-v1.json";

  static final String IDENTIFIERS_SHA256 =
      "ea4d0d6c5b1ab7fa6da90e5e896cc3009d75c98031cac7aebca4b66a8a8458c6";

  /** The pack's functions, by the names SQL calls them. */
  public static final String WC_CLASS = "wc_class";

  public static final String WC_SCHEMA = "wc_schema";
  public static final String WC_KIND = "wc_kind";
  public static final String WC_SUBTYPE = "wc_subtype";
  public static final String WC_LISTING_CATEGORIES = "wc_listing_categories";
  public static final String WC_TOPICS = "wc_topics";
  public static final String WC_GENDER = "wc_gender";
  public static final String WC_ID_SCHEME = "wc_id_scheme";
  public static final String WC_ID_NUMBER = "wc_id_number";
  public static final String WC_URLS = "wc_urls";
  public static final String WC_LOCATION_COUNTRIES = "wc_location_countries";
  public static final String WC_COUNTRIES = "wc_countries";
  public static final String WC_ID_NUMBERS = "wc_id_numbers";
  public static final String WC_IDENTIFIERS = "wc_identifiers";
  public static final String WC_IDENTIFIER_VALUES = "wc_identifier_values";
  public static final String WC_IDENTIFICATION_HOLDER = "wc_identification_holder";
  public static final String WC_ASSET_IDENTIFIER_VALUES = "wc_asset_identifier_values";
  public static final String WC_LOCATIONS = "wc_locations";
  public static final String WC_SCREENING_CATEGORIES = "wc_screening_categories";
  public static final String WC_SOURCE_URLS = "wc_source_urls";
  public static final String WC_SOURCE_DOMAINS = "wc_source_domains";

  @Override
  public String name() {
    return "fdp.worldcheck";
  }

  @Override
  public int version() {
    return 1;
  }

  @Override
  public Map<String, Class<? extends BeamSqlUdf>> getBeamSqlUdfs() {
    Map<String, Class<? extends BeamSqlUdf>> out = new LinkedHashMap<>();
    out.put(WC_CLASS, WcClass.class);
    out.put(WC_SCHEMA, WcSchema.class);
    out.put(WC_KIND, WcKind.class);
    out.put(WC_SUBTYPE, WcSubtype.class);
    out.put(WC_LISTING_CATEGORIES, WcListingCategories.class);
    out.put(WC_TOPICS, WcTopics.class);
    out.put(WC_GENDER, WcGender.class);
    out.put(WC_ID_SCHEME, WcIdScheme.class);
    out.put(WC_ID_NUMBER, WcIdNumber.class);
    out.put(WC_URLS, WcUrls.class);
    out.put(WC_LOCATION_COUNTRIES, WcLocationCountries.class);
    out.put(WC_COUNTRIES, WcCountries.class);
    out.put(WC_ID_NUMBERS, WcIdNumbers.class);
    out.put(WC_IDENTIFIERS, WcIdentifiers.class);
    out.put(WC_IDENTIFIER_VALUES, WcIdentifierValues.class);
    out.put(WC_IDENTIFICATION_HOLDER, WcIdentificationHolder.class);
    out.put(WC_ASSET_IDENTIFIER_VALUES, WcAssetIdentifierValues.class);
    out.put(WC_LOCATIONS, WcLocations.class);
    out.put(WC_SCREENING_CATEGORIES, WcScreeningCategories.class);
    out.put(WC_SOURCE_URLS, WcSourceUrls.class);
    out.put(WC_SOURCE_DOMAINS, WcSourceDomains.class);
    return out;
  }

  /** A table of the pack, read and checked against its pinned SHA-256. */
  static <T> T pinned(String name, String sha256, Class<T> type) {
    try (InputStream in = WorldCheckPack.class.getResourceAsStream(name)) {
      if (in == null) throw new IllegalStateException(name + " is missing from the pack");
      byte[] bytes = in.readAllBytes();
      String sha = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
      if (!sha.equals(sha256)) {
        throw new IllegalStateException(name + " has SHA-256 " + sha + "; the pack pins " + sha256);
      }
      return ContractJson.read(JsonTrees.read(bytes), type);
    } catch (IOException | NoSuchAlgorithmException ex) {
      throw new IllegalStateException("Cannot read " + name, ex);
    }
  }

  /** A classification the record cannot have; the message starts with the reason code. */
  public static final class Unclassified extends IllegalArgumentException {
    private static final long serialVersionUID = 1L;

    Unclassified(String reason, String detail) {
      super(reason + ": " + detail);
    }
  }

  record Profile(String kind, String subtype) {
    static Profile parse(String id) {
      int slash = id.indexOf('/');
      return slash < 0
          ? new Profile(id, null)
          : new Profile(id.substring(0, slash), id.substring(slash + 1));
    }

    String id() {
      return subtype == null ? kind : kind + "/" + subtype;
    }
  }

  record Category(String listing, Profile profile, boolean person, List<String> topics) {}

  /** The pack's table, read once and checked against its pinned SHA-256. */
  static final class Table {
    static final Table INSTANCE = load();

    final Set<String> personIndicators = new LinkedHashSet<>();
    final String entityIndicator;
    final Profile entityProfile;
    final Map<String, Category> categories = new LinkedHashMap<>();
    final Map<String, String> schemas = new LinkedHashMap<>();
    final Map<String, List<String>> specialInterest = new LinkedHashMap<>();

    private Table(WorldCheckTable t) {
      t.personIndicators().forEach(n -> personIndicators.add(upper(n)));
      entityIndicator = upper(t.entityIndicator());
      entityProfile = Profile.parse(t.entityProfile());
      t.categories()
          .forEach(
              (name, c) ->
                  categories.put(
                      upper(name),
                      new Category(
                          c.listingCategory(),
                          c.profile() == null ? null : Profile.parse(c.profile()),
                          Boolean.TRUE.equals(c.person()),
                          List.copyOf(c.topics()))));
      schemas.putAll(t.schemas());
      t.specialInterestTopics()
          .forEach(
              (name, topics) ->
                  specialInterest.put(name.toLowerCase(Locale.ROOT), List.copyOf(topics)));
      for (Category c : categories.values()) {
        if (c.profile() != null && schema(c.profile()) == null) {
          throw new IllegalStateException(
              TABLE + ": profile " + c.profile().id() + " has no schema");
        }
      }
    }

    private static Table load() {
      return new Table(pinned(TABLE, TABLE_SHA256, WorldCheckTable.class));
    }

    String schema(Profile p) {
      String s = schemas.get(p.id());
      return s != null ? s : schemas.get(p.kind());
    }

    Profile classify(String indicator, String category) {
      String ind = upper(indicator);
      List<Category> cats = categories(category);
      if (personIndicators.contains(ind)) return new Profile("person", null);
      if (ind.isEmpty()) {
        if (cats.stream().anyMatch(Category::person)) return new Profile("person", null);
        throw new Unclassified(
            "unspecified_indicator",
            "no E/I indicator and no category says the record is a person's");
      }
      if (!ind.equals(entityIndicator)) {
        throw new Unclassified("unknown_indicator", "E/I '" + ind + "' is not a known indicator");
      }
      Set<Profile> named = new LinkedHashSet<>();
      for (Category c : cats) if (c.profile() != null) named.add(c.profile());
      if (named.size() > 1) {
        throw new Unclassified("conflicting_categories", "categories name profiles " + named);
      }
      return named.isEmpty() ? entityProfile : named.iterator().next();
    }

    List<Category> categories(String category) {
      List<Category> out = new ArrayList<>();
      for (String one : CorePack.SplitValues.eval(category, ";")) {
        Category c = categories.get(upper(one));
        if (c == null) {
          throw new Unclassified(
              "unmapped_category", "category '" + upper(one) + "' is not in " + TABLE);
        }
        out.add(c);
      }
      return out;
    }
  }

  public static final class WcClass implements BeamSqlUdf {
    public static String eval(String indicator, String category) {
      try {
        return Table.INSTANCE.classify(indicator, category).kind().equals("person")
            ? "person"
            : "other";
      } catch (Unclassified ex) {
        return "other";
      }
    }
  }

  public static final class WcSchema implements BeamSqlUdf {
    public static String eval(String indicator, String category) {
      Table t = Table.INSTANCE;
      return t.schema(t.classify(indicator, category));
    }
  }

  public static final class WcKind implements BeamSqlUdf {
    public static String eval(String indicator, String category) {
      return Table.INSTANCE.classify(indicator, category).kind();
    }
  }

  public static final class WcSubtype implements BeamSqlUdf {
    public static String eval(String indicator, String category) {
      return Table.INSTANCE.classify(indicator, category).subtype();
    }
  }

  public static final class WcListingCategories implements BeamSqlUdf {
    public static List<String> eval(String category) {
      Set<String> out = new LinkedHashSet<>();
      for (Category c : Table.INSTANCE.categories(category)) out.add(c.listing());
      return new ArrayList<>(out);
    }
  }

  public static final class WcTopics implements BeamSqlUdf {
    public static Map<String, List<String>> eval(String category, String specialInterest) {
      Set<String> values = new LinkedHashSet<>();
      List<String> unresolved = new ArrayList<>();
      for (Category c : Table.INSTANCE.categories(category)) values.addAll(c.topics());
      for (String label : CorePack.SplitValues.eval(specialInterest, ";")) {
        List<String> topics = Table.INSTANCE.specialInterest.get(label.toLowerCase(Locale.ROOT));
        if (topics == null || topics.isEmpty()) unresolved.add(label);
        else values.addAll(topics);
      }
      return parts(new ArrayList<>(values), unresolved);
    }
  }

  public static final class WcGender implements BeamSqlUdf {
    public static String eval(String indicator) {
      return switch (upper(indicator)) {
        case "M" -> "male";
        case "F" -> "female";
        default -> null;
      };
    }
  }

  private static final Pattern PAIR = Pattern.compile("^\\{([^{}]+)}(.*)$");
  private static final Pattern MASKED = Pattern.compile("^[Xx*]{2,}[^A-WYZa-wyz]*[0-9]+.*$");

  public static final class WcIdScheme implements BeamSqlUdf {
    public static String eval(String pair) {
      if (pair == null) return null;
      Matcher m = PAIR.matcher(pair.strip());
      return m.matches() ? m.group(1).strip() : null;
    }
  }

  public static final class WcIdNumber implements BeamSqlUdf {
    public static String eval(String pair) {
      if (pair == null) return null;
      String s = pair.strip();
      Matcher m = PAIR.matcher(s);
      String value = (m.matches() ? m.group(2) : s).strip();
      if (value.isEmpty() || MASKED.matcher(value).matches()) return null;
      return value;
    }
  }

  public static final class WcUrls implements BeamSqlUdf {
    public static Map<String, List<String>> eval(String value) {
      List<String> values = new ArrayList<>();
      List<String> unresolved = new ArrayList<>();
      if (value != null) {
        for (String token : value.strip().split("\\s+")) {
          if (token.isEmpty()) continue;
          String lower = token.toLowerCase(Locale.ROOT);
          if (lower.startsWith("http://") || lower.startsWith("https://")) values.add(token);
          else unresolved.add(token);
        }
      }
      return parts(values, unresolved);
    }
  }

  public static final class WcLocationCountries implements BeamSqlUdf {
    public static Map<String, List<String>> eval(String value) {
      Set<String> values = new LinkedHashSet<>();
      List<String> unresolved = new ArrayList<>();
      for (String entry : CorePack.SplitValues.eval(value, ";")) {
        int tilde = entry.lastIndexOf('~');
        String country = tilde < 0 ? entry : entry.substring(tilde + 1);
        if (country.isBlank()) {
          unresolved.add(entry);
          continue;
        }
        Map<String, List<String>> one = CorePack.CountriesOf.eval(country, null);
        values.addAll(one.get(CorePack.VALUES));
        unresolved.addAll(one.get(CorePack.UNRESOLVED));
      }
      return parts(new ArrayList<>(values), unresolved);
    }
  }

  public static final class WcCountries implements BeamSqlUdf {
    public static Map<String, List<String>> eval(String countries, String locations) {
      Set<String> values = new LinkedHashSet<>();
      List<String> unresolved = new ArrayList<>();
      for (Map<String, List<String>> one :
          List.of(CorePack.CountriesOf.eval(countries, ";"), WcLocationCountries.eval(locations))) {
        values.addAll(one.get(CorePack.VALUES));
        unresolved.addAll(one.get(CorePack.UNRESOLVED));
      }
      return parts(new ArrayList<>(values), unresolved);
    }
  }

  public static final class WcIdNumbers implements BeamSqlUdf {
    public static Map<String, List<String>> eval(String value) {
      List<String> values = new ArrayList<>();
      List<String> unresolved = new ArrayList<>();
      for (String pair : CorePack.SplitValues.eval(value, ";")) {
        String number = WcIdNumber.eval(pair);
        if (number == null) unresolved.add(pair);
        else values.add(number);
      }
      return parts(values, unresolved);
    }
  }

  // ---- issued identifiers ---------------------------------------------------------------------

  /** One rule of the identifier table. */
  record IdRule(String scheme, String issuer, boolean issuerFromRecord, IdRule masked) {
    static IdRule of(IdentifierRule r) {
      if (r == null) return null;
      return new IdRule(r.scheme(), r.issuer(), r.issuerFrom() != null, of(r.masked()));
    }

    IdRule forValue(String raw) {
      return masked != null && MASKED.matcher(raw.strip()).matches() ? masked : this;
    }
  }

  /** A label's rule, or its rules for a person's record and for an entity's. */
  record LabelRule(IdRule any, IdRule person, IdRule entity) {
    IdRule of(boolean personRecord) {
      return any != null ? any : personRecord ? person : entity;
    }
  }

  /** The identifier table, read once. */
  static final class IdTable {
    static final IdTable INSTANCE =
        new IdTable(pinned(IDENTIFIERS, IDENTIFIERS_SHA256, WorldCheckIdentifierTable.class));

    final Map<String, IdRule> columns = new LinkedHashMap<>();
    final Map<String, LabelRule> labels = new LinkedHashMap<>();

    private IdTable(WorldCheckIdentifierTable t) {
      t.columns().forEach((column, rule) -> columns.put(column, IdRule.of(rule)));
      t.labels()
          .forEach(
              (label, r) ->
                  labels.put(
                      label,
                      r.scheme() != null
                          ? new LabelRule(
                              new IdRule(r.scheme(), r.issuer(), r.issuerFrom() != null, null),
                              null,
                              null)
                          : new LabelRule(null, IdRule.of(r.person()), IdRule.of(r.entity()))));
    }
  }

  /** FEI's parse_identifier_pairs: every {LABEL}value of an entry. */
  private static final Pattern IDENTIFIER_PAIR = Pattern.compile("\\{([A-Z0-9_-]+)}([^;{]+)");

  // World-Check's identifier columns, as its files name them: each identifier says which it came
  // from.
  static final String PASSPORTS = "PASSPORTS";
  static final String IDENTIFICATION_NUMBERS = "IDENTIFICATION NUMBERS";
  static final String SSN = "SSN";

  /** An issued identifier of a record, or (scheme null) an entry no rule maps. */
  record Issued(
      String scheme, String issuer, String number, String label, String column, boolean masked) {}

  /**
   * The issued identifiers of a record's identifier cells, in World-Check's order (PASSPORTS,
   * IDENTIFICATION NUMBERS, SSN; entries and pairs as they come), as Entity Intelligence's
   * WorldCheckKinds.identifiersOfColumns reads them. An entry no rule maps has a null scheme.
   */
  static List<Issued> issued(
      String passports, String idNumbers, String ssn, String citizenship, String indicator) {
    IdTable table = IdTable.INSTANCE;
    String ind = upper(indicator);
    boolean person = ind.isEmpty() || Table.INSTANCE.personIndicators.contains(ind);
    Map<String, String> cells = new LinkedHashMap<>();
    cells.put(PASSPORTS, passports);
    cells.put(IDENTIFICATION_NUMBERS, idNumbers);
    cells.put(SSN, ssn);
    List<Issued> out = new ArrayList<>();
    for (Map.Entry<String, String> cell : cells.entrySet()) {
      for (String entry : CorePack.SplitValues.eval(cell.getValue(), ";")) {
        Matcher m = IDENTIFIER_PAIR.matcher(entry);
        boolean paired = false;
        while (m.find()) {
          String label = m.group(1).strip();
          String value = m.group(2).strip();
          if (label.isEmpty() || value.isEmpty()) continue;
          paired = true;
          LabelRule rule = table.labels.get(label);
          IdRule r = rule == null ? null : rule.of(person);
          out.add(issue(r, label, cell.getKey(), value, citizenship));
        }
        if (paired) continue;
        if (entry.contains("{") || entry.contains("}")) {
          out.add(new Issued(null, null, entry, cell.getKey(), cell.getKey(), false));
        } else {
          out.add(
              issue(
                  table.columns.get(cell.getKey()),
                  cell.getKey(),
                  cell.getKey(),
                  entry,
                  citizenship));
        }
      }
    }
    return out;
  }

  private static Issued issue(
      IdRule tableRule, String label, String column, String value, String citizenship) {
    if (tableRule == null) return new Issued(null, null, value.strip(), label, column, false);
    IdRule rule = tableRule.forValue(value);
    String issuer = rule.issuer();
    if (issuer == null && rule.issuerFromRecord()) issuer = oneCountry(citizenship);
    return new Issued(rule.scheme(), issuer, value.strip(), label, column, rule != tableRule);
  }

  /**
   * The one country a semicolon-separated cell names (FtM's lower-case code), or null when a part
   * names none or the parts name more than one.
   */
  static String oneCountry(String cell) {
    Map<String, List<String>> c = CorePack.CountriesOf.eval(cell, ";");
    if (!c.get(CorePack.UNRESOLVED).isEmpty()) return null;
    Set<String> distinct = new LinkedHashSet<>(c.get(CorePack.VALUES));
    return distinct.size() == 1 ? distinct.iterator().next() : null;
  }

  private static final Pattern COUNTRY_ISSUER = Pattern.compile("^[A-Za-z]{2}$");

  /** The parts wc_identifier_values gives besides its values, by the names SQL reads them. */
  public static final String MASKED_IDENTIFIER = "masked_identifier";

  public static final String UNMAPPED_IDENTIFIER_LABEL = "unmapped_identifier_label";

  public static final class WcIdentifiers implements BeamSqlUdf {
    public static List<String> eval(
        String passports, String idNumbers, String ssn, String citizenship, String indicator) {
      List<IdentificationItem> items = new ArrayList<>();
      for (Issued i : issued(passports, idNumbers, ssn, citizenship, indicator)) {
        if (i.scheme() == null) continue;
        boolean countryIssuer = i.issuer() != null && COUNTRY_ISSUER.matcher(i.issuer()).matches();
        IdentificationItem item =
            new IdentificationItem(
                CorePack.identificationSchema(i.scheme()),
                i.scheme(),
                i.number(),
                i.label(),
                countryIssuer ? i.issuer().toLowerCase(Locale.ROOT) : null,
                null,
                i.issuer() != null && !countryIssuer ? i.issuer() : null,
                null,
                null,
                null,
                null);
        if (!items.contains(item)) items.add(item);
      }
      return CorePack.recordTexts(items);
    }
  }

  /** The record's FtM schema, or null when World-Check's table cannot classify it. */
  static String holderSchema(String indicator, String category) {
    try {
      return WcSchema.eval(indicator, category);
    } catch (RuntimeException unclassified) {
      return null; // the entity's own block refuses the record, with the reason
    }
  }

  /**
   * Whether the record's entity may hold FtM Identification entities: FtM's {@code
   * Identification.holder} takes a LegalEntity. A vessel's or an aircraft's identifiers are its own
   * properties instead ({@link WcAssetIdentifierValues}).
   */
  public static final class WcIdentificationHolder implements BeamSqlUdf {
    public static Boolean eval(String indicator, String category) {
      String schema = holderSchema(indicator, category);
      return schema != null
          && com.forwardmeasure.core.followthemoney.FtmModel.pinned().isA(schema, "LegalEntity");
    }
  }

  /**
   * For an entity that is not a LegalEntity (a vessel, an aircraft): the numbers whose catalogue
   * scheme crosswalks to {@code property} of the entity's own schema (IMO number, MMSI, aircraft
   * registration and serial number). Nothing for a LegalEntity, whose identifiers are
   * Identification entities, or for a property the schema lacks.
   */
  public static final class WcAssetIdentifierValues implements BeamSqlUdf {
    public static List<String> eval(
        String passports,
        String idNumbers,
        String ssn,
        String citizenship,
        String indicator,
        String category,
        String property) {
      List<String> values = new ArrayList<>();
      String schema = holderSchema(indicator, category);
      com.forwardmeasure.core.followthemoney.FtmModel ftm =
          com.forwardmeasure.core.followthemoney.FtmModel.pinned();
      if (schema == null
          || ftm.isA(schema, "LegalEntity")
          || ftm.property(schema, property).isEmpty()) return values;
      for (Issued i : issued(passports, idNumbers, ssn, citizenship, indicator)) {
        if (i.scheme() == null || i.masked() || MASKED.matcher(i.number()).matches()) continue;
        if (property.equals(Crosswalk.property(i.scheme()))
            && Crosswalk.applies(i.scheme(), schema)
            && !values.contains(i.number())) values.add(i.number());
      }
      return values;
    }
  }

  public static final class WcIdentifierValues implements BeamSqlUdf {
    public static Map<String, List<String>> eval(
        String passports,
        String idNumbers,
        String ssn,
        String citizenship,
        String indicator,
        String property) {
      List<String> values = new ArrayList<>();
      List<String> masked = new ArrayList<>();
      List<String> unmapped = new ArrayList<>();
      for (Issued i : issued(passports, idNumbers, ssn, citizenship, indicator)) {
        // A value with no FtM property of its scheme is reported by its column's property.
        boolean columnsOwn = property.equals(columnProperty(i.column()));
        if (i.scheme() == null) {
          if (columnsOwn && !unmapped.contains(i.number())) unmapped.add(i.number());
        } else if (i.masked() || MASKED.matcher(i.number()).matches()) {
          if (columnsOwn && !masked.contains(i.number())) masked.add(i.number());
        } else if (property.equals(Crosswalk.property(i.scheme()))
            && !values.contains(i.number())) {
          values.add(i.number());
        }
      }
      Map<String, List<String>> out = new LinkedHashMap<>();
      out.put(CorePack.VALUES, values);
      out.put(MASKED_IDENTIFIER, masked);
      out.put(UNMAPPED_IDENTIFIER_LABEL, unmapped);
      return out;
    }

    /** The FtM property of a column's own scheme; idNumber for a column with none. */
    private static String columnProperty(String column) {
      IdRule rule = IdTable.INSTANCE.columns.get(column);
      String p = rule == null ? null : Crosswalk.property(rule.scheme());
      return p == null ? "idNumber" : p;
    }
  }

  /** The FtM property the platform catalogue crosswalks each identifier scheme to. */
  static final class Crosswalk {
    private static final Map<String, String> PROPERTIES = new LinkedHashMap<>();
    private static final Map<String, List<String>> SCHEMATA = new LinkedHashMap<>();

    static {
      com.forwardmeasure.platform.entityprofiles.EntityProfileCatalogue.load()
          .model()
          .getIdentifierSchemes()
          .forEach(
              (scheme, def) -> {
                if (def.getFtm() != null && def.getFtm().getProperty() != null) {
                  PROPERTIES.put(scheme, def.getFtm().getProperty());
                  if (def.getFtm().getSchemata() != null && !def.getFtm().getSchemata().isEmpty())
                    SCHEMATA.put(scheme, List.copyOf(def.getFtm().getSchemata()));
                }
              });
    }

    static String property(String scheme) {
      return scheme == null ? null : PROPERTIES.get(scheme);
    }

    /**
     * Whether the scheme's crosswalk applies to {@code schema}: it names no schemata, or one of
     * them.
     */
    static boolean applies(String scheme, String schema) {
      List<String> restrict = SCHEMATA.get(scheme);
      if (restrict == null) return true;
      com.forwardmeasure.core.followthemoney.FtmModel ftm =
          com.forwardmeasure.core.followthemoney.FtmModel.pinned();
      for (String s : restrict) if (ftm.isA(schema, s)) return true;
      return false;
    }
  }

  // ---- screening fields ---------------------------------------------------------------------

  /** FEI's ProviderVocabularyTransforms.locations: {@code ~ City, Region ~ COUNTRY}. */
  private static final Pattern LOCATION =
      Pattern.compile("~\\s*([^~,]*?)(?:,\\s*([^~]*))?\\s*~\\s*([^;~]*)");

  public static final class WcLocations implements BeamSqlUdf {
    public static List<String> eval(String value) {
      List<LocationItem> items = new ArrayList<>();
      for (String entry : CorePack.SplitValues.eval(value, ";")) {
        Matcher m = LOCATION.matcher(entry);
        if (m.find()) {
          String city = blankToNull(m.group(1));
          String region = blankToNull(m.group(2));
          String country = blankToNull(m.group(3));
          if (city == null && country == null) continue;
          if (city == null && "UNKNOWN".equalsIgnoreCase(country)) continue;
          List<String> code =
              country == null
                  ? List.of()
                  : CorePack.CountriesOf.eval(country, null).get(CorePack.VALUES);
          LocationItem item =
              new LocationItem(
                  country,
                  code.isEmpty() ? null : code.get(0).toUpperCase(Locale.ROOT),
                  city,
                  region);
          if (!items.contains(item)) items.add(item);
        }
      }
      return CorePack.recordTexts(items);
    }
  }

  public static final class WcScreeningCategories implements BeamSqlUdf {
    public static List<String> eval(String category) {
      List<String> out = new ArrayList<>();
      for (String part : CorePack.SplitValues.eval(category, ";")) {
        String c =
            switch (part.strip().toLowerCase(Locale.ROOT)) {
              case "sanctions related",
                  "explicit sanctions",
                  "sanctions",
                  "terror related",
                  "terrorism" ->
                  "sanctions";
              case "pep", "politically exposed person" -> "pep";
              case "adverse media",
                  "adverse media - financial crime",
                  "adverse media - violent crime",
                  "adverse media - other" ->
                  "adverse_media";
              case "enforcement", "regulatory enforcement", "law enforcement" -> "enforcement";
              default -> null;
            };
        if (c != null && !out.contains(c)) out.add(c);
      }
      return out;
    }
  }

  /** FEI's parse_url_list. */
  private static final Pattern URL = Pattern.compile("(?i)\\bhttps?://[^\\s;]+");

  public static final class WcSourceUrls implements BeamSqlUdf {
    public static List<String> eval(String value) {
      List<String> out = new ArrayList<>();
      if (value == null || value.isBlank()) return out;
      Matcher m = URL.matcher(value);
      while (m.find()) {
        String url = Urls.trim(m.group());
        if (url != null && !out.contains(url)) out.add(url);
      }
      return out;
    }
  }

  public static final class WcSourceDomains implements BeamSqlUdf {
    public static List<String> eval(String value) {
      List<String> tokens = WcSourceUrls.eval(value);
      if (tokens.isEmpty() && value != null) {
        for (String t : value.split("[;\\s,]+")) if (!t.isBlank()) tokens.add(t);
      }
      return Urls.domains(tokens);
    }
  }

  private static String blankToNull(String s) {
    return s == null || s.isBlank() ? null : s.strip();
  }

  private static Map<String, List<String>> parts(List<String> values, List<String> unresolved) {
    Map<String, List<String>> out = new LinkedHashMap<>();
    out.put(CorePack.VALUES, values);
    out.put(CorePack.UNRESOLVED, unresolved);
    return out;
  }

  private static String upper(String s) {
    return s == null ? "" : s.strip().toUpperCase(Locale.ROOT);
  }
}
