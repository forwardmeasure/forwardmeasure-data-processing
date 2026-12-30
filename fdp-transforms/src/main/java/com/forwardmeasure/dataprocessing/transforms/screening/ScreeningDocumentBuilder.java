package com.forwardmeasure.dataprocessing.transforms.screening;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.core.api.model.FtmLinkedEntity;
import com.forwardmeasure.core.api.model.FtmValueMapping;
import com.forwardmeasure.core.api.model.IdentifierSchemeDefinition;
import com.forwardmeasure.core.api.model.IssuerForm;
import com.forwardmeasure.core.api.model.QualifiedIdentifier;
import com.forwardmeasure.core.followthemoney.FtmModel;
import com.forwardmeasure.dataprocessing.api.RecordOrigin;
import com.forwardmeasure.dataprocessing.api.steps.ScreeningDocumentRecord;
import com.forwardmeasure.dataprocessing.api.steps.ScreeningDocumentRecordDateDetailsInner;
import com.forwardmeasure.dataprocessing.api.steps.ScreeningDocumentRecordDateDetailsInner.PrecisionEnum;
import com.forwardmeasure.dataprocessing.api.steps.ScreeningDocumentRecordIdentifiersInner;
import com.forwardmeasure.dataprocessing.api.steps.ScreeningDocumentRecordLocationsInner;
import com.forwardmeasure.dataprocessing.api.steps.ScreeningDocumentRecordNamesInner;
import com.forwardmeasure.platform.entityprofiles.CatalogueRefused;
import com.forwardmeasure.platform.entityprofiles.EffectiveProfile;
import com.forwardmeasure.platform.entityprofiles.EntityProfileCatalogue;
import com.forwardmeasure.platform.entityprofiles.IdentifierNormalizer;
import com.forwardmeasure.platform.entityprofiles.QualifiedIdentifiers;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Builds one screening document (Entity Intelligence's screening-document-schema-v2) from a
 * FollowTheMoney entity and the Identification-family entities that name it as their holder. It
 * reads no provider's conventions: every value comes from a FollowTheMoney property, from the
 * entity's profile, or from an extension the mapping gave under the screening field's own name.
 *
 * <p>The rules, field by field, and the Entity Intelligence code each matches, are in {@link
 * ScreeningDocuments}' documentation. Values that cannot be used are left out of the document and
 * returned as issues with their reason code; the document is kept.
 */
final class ScreeningDocumentBuilder {

  /**
   * The scheme a value is kept under when its entity's profile does not take the value's scheme
   * (Entity Intelligence's decision E9; the catalogue's unclassified_identifier, which every
   * profile takes), issued by the label it came under.
   */
  static final String PROFILE_MISMATCH_SCHEME = "unclassified_identifier";

  /** FtM's Identification, and Passport, which extends it. */
  static final String IDENTIFICATION = "Identification";

  static final String PASSPORT = "Passport";

  /**
   * The FollowTheMoney properties the builder reads, by their names in FtM's model ({@link
   * FtmModel}); ScreeningDocumentsTest checks each is a property of the model.
   */
  static final class Ftm {
    static final String FIRST_NAME = "firstName";
    static final String LAST_NAME = "lastName";
    static final String NAME = "name";
    static final String ALIAS = "alias";
    static final String PREVIOUS_NAME = "previousName";
    static final String WEAK_ALIAS = "weakAlias";
    static final String BIRTH_DATE = "birthDate";
    static final String INCORPORATION_DATE = "incorporationDate";
    static final String NATIONALITY = "nationality";
    static final String CITIZENSHIP = "citizenship";
    static final String COUNTRY = "country";
    static final String AUTHORITY = "authority";
    static final String TYPE = "type";
    static final String NUMBER = "number";
    static final String HOLDER = "holder";
    static final String TITLE = "title";
    static final String POSITION = "position";
    static final String BIRTH_PLACE = "birthPlace";
    static final String NOTES = "notes";
    static final String KEYWORDS = "keywords";
    static final String SOURCE_URL = "sourceUrl";
    static final String CREATED_AT = "createdAt";
    static final String MODIFIED_AT = "modifiedAt";
    static final String PASSPORT_NUMBER = "passportNumber";
    static final String ID_NUMBER = "idNumber";

    /** Every name above, for the test that checks them against the model. */
    static final List<String> ALL =
        List.of(
            FIRST_NAME,
            LAST_NAME,
            NAME,
            ALIAS,
            PREVIOUS_NAME,
            WEAK_ALIAS,
            BIRTH_DATE,
            INCORPORATION_DATE,
            NATIONALITY,
            CITIZENSHIP,
            COUNTRY,
            AUTHORITY,
            TYPE,
            NUMBER,
            HOLDER,
            TITLE,
            POSITION,
            BIRTH_PLACE,
            NOTES,
            KEYWORDS,
            SOURCE_URL,
            CREATED_AT,
            MODIFIED_AT,
            PASSPORT_NUMBER,
            ID_NUMBER);

    private Ftm() {}
  }

  /** The catalogue's profile kind of an identifier entity. */
  static final String IDENTIFIER_KIND = "identifier";

  /** The name types of the document's names (screening-document-v2's name_type). */
  static final String PRIMARY_NAME = "PRIMARY";

  static final String ALIAS_NAME = "ALIAS";
  static final String LOW_QUALITY_NAME = "LOW_QUALITY";

  /**
   * The document's fields, by their names in the layout: a field the mapping gives is the extension
   * of the same name.
   */
  static final String UID = ContractJson.name(ScreeningDocumentRecord::uid);

  static final String LISTING_CATEGORIES =
      ContractJson.name(ScreeningDocumentRecord::listingCategories);
  static final String DATES = ContractJson.name(ScreeningDocumentRecord::dates);
  static final String NATIONALITIES = ContractJson.name(ScreeningDocumentRecord::nationalities);
  static final String COUNTRIES = ContractJson.name(ScreeningDocumentRecord::countries);
  static final String LOCATIONS = ContractJson.name(ScreeningDocumentRecord::locations);
  static final String LOCATION_COUNTRY_CODES =
      ContractJson.name(ScreeningDocumentRecord::locationCountryCodes);
  static final String TITLE = ContractJson.name(ScreeningDocumentRecord::title);
  static final String POSITION = ContractJson.name(ScreeningDocumentRecord::position);
  static final String PLACE_OF_BIRTH = ContractJson.name(ScreeningDocumentRecord::placeOfBirth);
  static final String FURTHER_INFORMATION =
      ContractJson.name(ScreeningDocumentRecord::furtherInformation);
  static final String UPDATE_CATEGORY = ContractJson.name(ScreeningDocumentRecord::updateCategory);
  static final String EDITOR = ContractJson.name(ScreeningDocumentRecord::editor);
  static final String PEP_STATUS = ContractJson.name(ScreeningDocumentRecord::pepStatus);
  static final String SOURCE_CATEGORIES =
      ContractJson.name(ScreeningDocumentRecord::sourceCategories);
  static final String SOURCE_SUBCATEGORIES =
      ContractJson.name(ScreeningDocumentRecord::sourceSubcategories);
  static final String COMPANY_IDS = ContractJson.name(ScreeningDocumentRecord::companyIds);
  static final String LINKED_RECORD_IDS =
      ContractJson.name(ScreeningDocumentRecord::linkedRecordIds);
  static final String KEYWORDS = ContractJson.name(ScreeningDocumentRecord::keywords);
  static final String EXTERNAL_SOURCES =
      ContractJson.name(ScreeningDocumentRecord::externalSources);
  static final String EXTERNAL_SOURCE_DOMAINS =
      ContractJson.name(ScreeningDocumentRecord::externalSourceDomains);
  static final String PEP_ROLES = ContractJson.name(ScreeningDocumentRecord::pepRoles);
  static final String SPECIAL_INTEREST_CATEGORIES =
      ContractJson.name(ScreeningDocumentRecord::specialInterestCategories);
  static final String CATEGORIES = ContractJson.name(ScreeningDocumentRecord::categories);
  static final String AGE = ContractJson.name(ScreeningDocumentRecord::age);
  static final String DECEASED = ContractJson.name(ScreeningDocumentRecord::deceased);
  static final String ENTERED_DATE = ContractJson.name(ScreeningDocumentRecord::enteredDate);
  static final String UPDATED_DATE = ContractJson.name(ScreeningDocumentRecord::updatedDate);
  static final String AGE_AS_OF_DATE = ContractJson.name(ScreeningDocumentRecord::ageAsOfDate);

  private static final Pattern YEAR = Pattern.compile("^([0-9]{4})$");
  private static final Pattern MONTH = Pattern.compile("^([0-9]{4}-[0-9]{2})$");
  private static final Pattern DAY = Pattern.compile("^([0-9]{4}-[0-9]{2}-[0-9]{2})(T.*)?$");

  /** The members of a source row that are FDP's record origin, not the provider's cells. */
  static final Set<String> ORIGIN_MEMBERS = RecordOrigin.MEMBERS;

  /** A built document, and the reason codes of the values left out of it. */
  record Built(ScreeningDocumentRecord document, List<String> issues) {}

  private final EntityProfileCatalogue catalogue;
  private final IdentifierNormalizer normalizer;
  private final FtmModel ftm;

  ScreeningDocumentBuilder(EntityProfileCatalogue catalogue, FtmModel ftm) {
    this.catalogue = Objects.requireNonNull(catalogue, "catalogue");
    this.normalizer = new IdentifierNormalizer(catalogue);
    this.ftm = Objects.requireNonNull(ftm, "ftm");
  }

  /** Whether the schema is drawn as an edge (UnknownLink, Ownership, ...), itself or by descent. */
  boolean isEdge(String schema) {
    if (schema == null) return false;
    for (String s : ftm.ancestors(schema)) {
      if (ftm.schema(s).map(x -> x.edge() != null).orElse(false)) return true;
    }
    return ftm.schema(schema).map(x -> x.edge() != null).orElse(false);
  }

  /** Whether the schema is FtM's Identification or extends it (Passport). */
  boolean isIdentification(String schema) {
    return schema != null && ftm.isA(schema, IDENTIFICATION);
  }

  /**
   * The entity's document. Its kind must be one of the layout's entity kinds (the step refuses any
   * other before building).
   */
  Built build(FtmEntity e, List<FtmEntity> identifications) {
    List<String> issues = new ArrayList<>();
    String uid = first(e.extension(UID));
    EffectiveProfile profile = profileOf(e.kind(), e.subtype());
    Dates dates = dates(e, issues);
    List<ScreeningDocumentRecordLocationsInner> locations = locations(e, issues);
    List<String> sources = distinct(list(e, EXTERNAL_SOURCES, Ftm.SOURCE_URL));
    ScreeningDocumentRecord document =
        new ScreeningDocumentRecord(
            uid != null ? uid : e.id(),
            ScreeningDocumentRecord.EntityKindEnum.fromValue(e.kind()),
            e.subtype(),
            distinct(e.extension(LISTING_CATEGORIES)),
            names(e),
            dates.days(),
            countries(e, NATIONALITIES, Ftm.NATIONALITY, Ftm.CITIZENSHIP),
            countries(e, COUNTRIES, Ftm.COUNTRY),
            locationCountries(e, locations),
            locations,
            identifiers(e, profile, identifications, issues),
            sourceData(e, issues),
            text(e, TITLE, Ftm.TITLE),
            text(e, POSITION, Ftm.POSITION),
            text(e, PLACE_OF_BIRTH, Ftm.BIRTH_PLACE),
            text(e, FURTHER_INFORMATION, Ftm.NOTES),
            text(e, UPDATE_CATEGORY, null),
            text(e, EDITOR, null),
            text(e, PEP_STATUS, null),
            e.extension(SOURCE_CATEGORIES),
            e.extension(SOURCE_SUBCATEGORIES),
            e.extension(COMPANY_IDS),
            e.extension(LINKED_RECORD_IDS),
            list(e, KEYWORDS, Ftm.KEYWORDS),
            sources,
            e.hasExtension(EXTERNAL_SOURCE_DOMAINS)
                ? distinct(e.extension(EXTERNAL_SOURCE_DOMAINS))
                : Urls.domains(sources),
            e.extension(PEP_ROLES),
            e.extension(SPECIAL_INTEREST_CATEGORIES),
            distinct(e.extension(CATEGORIES)),
            age(first(e.extension(AGE)), issues),
            deceased(first(e.extension(DECEASED)), issues),
            dayOf(e, ENTERED_DATE, Ftm.CREATED_AT),
            dayOf(e, UPDATED_DATE, Ftm.MODIFIED_AT),
            dayOf(e, AGE_AS_OF_DATE, null),
            dates.details());
    return new Built(document, issues);
  }

  private EffectiveProfile profileOf(String kind, String subtype) {
    try {
      return catalogue.profile(kind, subtype);
    } catch (CatalogueRefused noProfile) {
      return null;
    }
  }

  // ---- names --------------------------------------------------------------------------------

  /**
   * PRIMARY: "lastName, firstName" when the entity has both, else whichever it has, else its first
   * name; its other names, aliases and previous names are ALIAS, weak aliases LOW_QUALITY. Each
   * name once, compared without case; the first wins.
   */
  private List<ScreeningDocumentRecordNamesInner> names(FtmEntity e) {
    Map<String, ScreeningDocumentRecordNamesInner> names = new LinkedHashMap<>();
    String first = first(e.property(Ftm.FIRST_NAME));
    String last = first(e.property(Ftm.LAST_NAME));
    String parts =
        first != null && last != null ? last + ", " + first : last != null ? last : first;
    List<String> fullNames = e.property(Ftm.NAME);
    if (parts != null) {
      addName(names, parts, PRIMARY_NAME);
      for (String n : fullNames) {
        boolean sameAsParts =
            first != null
                && last != null
                && (n.strip().equalsIgnoreCase(first + " " + last)
                    || n.strip().equalsIgnoreCase(last + " " + first));
        if (!sameAsParts) addName(names, n, ALIAS_NAME);
      }
    } else {
      for (int i = 0; i < fullNames.size(); i++) {
        addName(names, fullNames.get(i), i == 0 ? PRIMARY_NAME : ALIAS_NAME);
      }
    }
    for (String a : e.property(Ftm.ALIAS)) addName(names, a, ALIAS_NAME);
    for (String a : e.property(Ftm.PREVIOUS_NAME)) addName(names, a, ALIAS_NAME);
    for (String a : e.property(Ftm.WEAK_ALIAS)) addName(names, a, LOW_QUALITY_NAME);
    return new ArrayList<>(names.values());
  }

  private static void addName(
      Map<String, ScreeningDocumentRecordNamesInner> names, String raw, String type) {
    String value = raw == null ? "" : raw.strip();
    if (value.isEmpty()) return;
    names.putIfAbsent(
        value.toLowerCase(Locale.ROOT), new ScreeningDocumentRecordNamesInner(value, type));
  }

  // ---- dates --------------------------------------------------------------------------------

  /**
   * date_details: every date at its precision (YEAR 1970, MONTH 1970-01, DAY 1970-01-31), each
   * once; dates: the DAY ones. From the extension {@code dates} when the mapping gives it, else
   * FtM's birthDate and incorporationDate.
   */
  private record Dates(
      List<LocalDate> days, List<ScreeningDocumentRecordDateDetailsInner> details) {}

  private static Dates dates(FtmEntity e, List<String> issues) {
    List<String> raw = new ArrayList<>();
    if (e.hasExtension(DATES)) {
      raw.addAll(e.extension(DATES));
    } else {
      raw.addAll(e.property(Ftm.BIRTH_DATE));
      raw.addAll(e.property(Ftm.INCORPORATION_DATE));
    }
    List<ScreeningDocumentRecordDateDetailsInner> details = new ArrayList<>();
    List<LocalDate> days = new ArrayList<>();
    for (String r : raw) {
      String v = r.strip();
      ScreeningDocumentRecordDateDetailsInner detail;
      Matcher m;
      if ((m = DAY.matcher(v)).matches()) {
        LocalDate day = day(m.group(1));
        if (day == null) {
          issues.add("invalid_date");
          continue;
        }
        detail = new ScreeningDocumentRecordDateDetailsInner(m.group(1), PrecisionEnum.DAY);
        if (!days.contains(day)) days.add(day);
      } else if ((m = MONTH.matcher(v)).matches()) {
        detail = new ScreeningDocumentRecordDateDetailsInner(m.group(1), PrecisionEnum.MONTH);
      } else if ((m = YEAR.matcher(v)).matches()) {
        detail = new ScreeningDocumentRecordDateDetailsInner(m.group(1), PrecisionEnum.YEAR);
      } else {
        issues.add("invalid_date");
        continue;
      }
      if (!details.contains(detail)) details.add(detail);
    }
    return new Dates(days, details);
  }

  /** The calendar day the text names, or null when there is none (2001-02-30). */
  private static LocalDate day(String text) {
    try {
      return LocalDate.parse(text);
    } catch (DateTimeParseException noSuchDay) {
      return null;
    }
  }

  /** The first DAY-precision date of the extension, else of the FtM property; else null. */
  private static LocalDate dayOf(FtmEntity e, String extension, String property) {
    List<String> values =
        e.hasExtension(extension)
            ? e.extension(extension)
            : property == null ? List.of() : e.property(property);
    for (String v : values) {
      Matcher m = DAY.matcher(v.strip());
      LocalDate day = m.matches() ? day(m.group(1)) : null;
      if (day != null) return day;
    }
    return null;
  }

  // ---- countries and locations --------------------------------------------------------------

  /**
   * Upper-case country codes, each once: the extension of the screening field's name when given,
   * else the FtM properties, else the extensions of those property names (catalogue facts a schema
   * has no property for are kept under extensions by fact name).
   */
  private static List<String> countries(FtmEntity e, String field, String... properties) {
    List<String> raw = new ArrayList<>();
    if (e.hasExtension(field)) {
      raw.addAll(e.extension(field));
    } else {
      for (String p : properties) raw.addAll(e.property(p));
      if (raw.isEmpty()) for (String p : properties) raw.addAll(e.extension(p));
    }
    List<String> out = new ArrayList<>();
    for (String r : raw) {
      String code = r.strip().toUpperCase(Locale.ROOT);
      if (!code.isEmpty() && !out.contains(code)) out.add(code);
    }
    return out;
  }

  /**
   * The extension {@code locations}: one JSON object per location, with the layout's location
   * members, each text or null; a blank member is left out, and so is a location with none.
   */
  private static List<ScreeningDocumentRecordLocationsInner> locations(
      FtmEntity e, List<String> issues) {
    List<ScreeningDocumentRecordLocationsInner> out = new ArrayList<>();
    for (String text : e.extension(LOCATIONS)) {
      ScreeningDocumentRecordLocationsInner given;
      try {
        JsonNode node = JsonTrees.read(text.getBytes(StandardCharsets.UTF_8));
        if (!textsOnly(node)) throw new IllegalArgumentException("not a location of texts");
        given = ContractJson.read(node, ScreeningDocumentRecordLocationsInner.class);
      } catch (IllegalArgumentException invalid) {
        issues.add("invalid_location");
        continue;
      }
      ScreeningDocumentRecordLocationsInner location =
          new ScreeningDocumentRecordLocationsInner(
              given(given.countryName()),
              given(given.countryCode()),
              given(given.city()),
              given(given.stateOrProvince()),
              given(given.locationType()));
      if (!location.equals(new ScreeningDocumentRecordLocationsInner(null, null, null, null, null))
          && !out.contains(location)) {
        out.add(location);
      }
    }
    return out;
  }

  /** Whether the node is an object whose members are each text or null. */
  private static boolean textsOnly(JsonNode node) {
    if (node == null || !node.isObject()) return false;
    for (Map.Entry<String, JsonNode> m : node.properties()) {
      if (!(m.getValue().isTextual() || m.getValue().isNull())) return false;
    }
    return true;
  }

  private static String given(String value) {
    return value == null || value.isBlank() ? null : value;
  }

  /** The extension when given, else each location's country code, once each. */
  private static List<String> locationCountries(
      FtmEntity e, List<ScreeningDocumentRecordLocationsInner> locations) {
    if (e.hasExtension(LOCATION_COUNTRY_CODES)) {
      return distinct(e.extension(LOCATION_COUNTRY_CODES));
    }
    List<String> out = new ArrayList<>();
    for (ScreeningDocumentRecordLocationsInner l : locations) {
      String code = l.countryCode();
      if (code != null && !out.contains(code)) out.add(code);
    }
    return out;
  }

  // ---- identifiers --------------------------------------------------------------------------

  /** A value to qualify: its scheme, the issuers it may be qualified by, and the raw value. */
  private record Candidate(String scheme, List<String> issuers, String valueRaw, String label) {}

  /** A qualified identifier, as the document carries it. */
  private record Item(
      String scheme, String issuer, String valueRaw, String valueNorm, String match) {
    ScreeningDocumentRecordIdentifiersInner wire() {
      return new ScreeningDocumentRecordIdentifiersInner(scheme, issuer, valueRaw, match);
    }

    boolean determined() {
      return issuer != null && !QualifiedIdentifiers.UNDETERMINED.equals(issuer);
    }
  }

  /**
   * The entity's identifiers: each Identification-family entity that names it as holder, and each
   * value of a holder property the catalogue crosswalks to a scheme. A holder value that one of its
   * Identification entities also gives (FtM sets both, as passportNumber with its Passport) is
   * taken from the Identification. Each value is qualified by the catalogue; one its scheme refuses
   * is left out with the catalogue's reason; one whose scheme the profile does not take is kept as
   * an unclassified identifier issued by its label: the Identification's {@code type} (the source's
   * own label for it), else its issuer and scheme (US_NATIONAL_ID), as Entity Intelligence's
   * keepProfileIdentifiers does. Each scheme and match value once; an undetermined or unqualified
   * value is dropped when the same scheme and normalized value is also given with a determined
   * issuer.
   */
  private List<ScreeningDocumentRecordIdentifiersInner> identifiers(
      FtmEntity e, EffectiveProfile profile, List<FtmEntity> identifications, List<String> issues) {
    List<Candidate> candidates = new ArrayList<>();
    Set<String> givenByIdentification = new LinkedHashSet<>();
    List<FtmEntity> sorted = new ArrayList<>(identifications);
    sorted.sort(Comparator.comparing(FtmEntity::id));
    for (FtmEntity id : sorted) {
      String scheme = schemeOfIdentification(id, e.schema(), profile);
      if (scheme == null) {
        issues.add("unknown_scheme");
        continue;
      }
      IdentifierSchemeDefinition def = catalogue.scheme(scheme).orElseThrow();
      String valueProperty =
          def.getFtm() != null && def.getFtm().getEntity() != null
              ? def.getFtm().getEntity().getProperty()
              : Ftm.NUMBER;
      List<String> countries = new ArrayList<>();
      for (String c : id.property(Ftm.COUNTRY)) {
        countries.add(c.strip().toUpperCase(Locale.ROOT));
      }
      List<String> authorities = new ArrayList<>();
      for (String a : id.property(Ftm.AUTHORITY)) authorities.add(a.strip());
      IssuerForm form = def.getIssuer() == null ? null : def.getIssuer().getForm();
      List<String> issuers = new ArrayList<>();
      if (form == IssuerForm.COUNTRY) {
        issuers.addAll(countries);
        issuers.addAll(authorities);
      } else {
        issuers.addAll(authorities);
        issuers.addAll(countries);
      }
      for (String number : id.property(valueProperty)) {
        givenByIdentification.add(key(number));
        String type = first(id.property(Ftm.TYPE));
        candidates.add(new Candidate(scheme, issuers, number, type));
      }
    }
    for (Map.Entry<String, List<String>> p : propertySchemes(e.schema(), profile).entrySet()) {
      for (String value : e.property(p.getKey())) {
        if (givenByIdentification.contains(key(value))) continue;
        candidates.add(new Candidate(p.getValue().get(0), List.of(), value, null));
      }
    }
    Map<String, Item> unique = new LinkedHashMap<>();
    for (Candidate c : candidates) {
      Item item = qualify(c, profile, issues);
      if (item != null) unique.putIfAbsent(item.scheme() + "\u0000" + item.match(), item);
    }
    Set<String> determined = new LinkedHashSet<>();
    for (Item i : unique.values()) {
      if (i.determined()) determined.add(i.scheme() + "\u0000" + i.valueNorm());
    }
    List<Item> kept = new ArrayList<>();
    for (Item i : unique.values()) {
      if (!i.determined() && determined.contains(i.scheme() + "\u0000" + i.valueNorm())) continue;
      kept.add(i);
    }
    kept.sort(Comparator.comparing(Item::scheme).thenComparing(Item::match));
    List<ScreeningDocumentRecordIdentifiersInner> out = new ArrayList<>();
    for (Item i : kept) out.add(i.wire());
    return out;
  }

  /** Letters and digits, upper case: how two writings of one number compare. */
  private static String key(String value) {
    return value.strip().toUpperCase(Locale.ROOT).replaceAll("[^\\p{L}\\p{N}]", "");
  }

  /**
   * An Identification's scheme: the profile's subtype when the entity is profiled as an identifier
   * of a catalogue scheme; else the scheme whose crosswalk is an entity of this schema with the
   * entity's values for every property the crosswalk sets (a driving licence by its type); else the
   * scheme of the holder property FtM uses for it (Passport: passportNumber; any other
   * Identification: idNumber).
   */
  String schemeOfIdentification(FtmEntity id, String holderSchema, EffectiveProfile profile) {
    if (IDENTIFIER_KIND.equals(id.kind())
        && id.subtype() != null
        && catalogue.scheme(id.subtype()).isPresent()) {
      return id.subtype();
    }
    for (Map.Entry<String, IdentifierSchemeDefinition> s :
        catalogue.model().getIdentifierSchemes().entrySet()) {
      FtmValueMapping ftmMapping = s.getValue().getFtm();
      FtmLinkedEntity linked = ftmMapping == null ? null : ftmMapping.getEntity();
      if (linked == null || !ftm.isA(id.schema(), linked.getSchema())) continue;
      if (setMatches(id, linked.getSet())) return s.getKey();
    }
    String property = ftm.isA(id.schema(), PASSPORT) ? Ftm.PASSPORT_NUMBER : Ftm.ID_NUMBER;
    List<String> schemes = propertySchemes(holderSchema, profile).get(property);
    return schemes == null || schemes.isEmpty() ? null : schemes.get(0);
  }

  private static boolean setMatches(FtmEntity id, Map<String, List<String>> set) {
    if (set == null || set.isEmpty()) return true;
    for (Map.Entry<String, List<String>> s : set.entrySet()) {
      boolean any = false;
      for (String v : id.property(s.getKey())) {
        for (String want : s.getValue()) any |= v.strip().equalsIgnoreCase(want);
      }
      if (!any) return false;
    }
    return true;
  }

  /**
   * For each FtM property of the holder's schema that the catalogue crosswalks identifier schemes
   * to, those schemes in catalogue order, the ones the profile takes first.
   */
  private Map<String, List<String>> propertySchemes(String schema, EffectiveProfile profile) {
    Map<String, List<String>> byProperty = new LinkedHashMap<>();
    if (schema == null) return byProperty;
    for (Map.Entry<String, IdentifierSchemeDefinition> s :
        catalogue.model().getIdentifierSchemes().entrySet()) {
      FtmValueMapping m = s.getValue().getFtm();
      if (m == null || m.getProperty() == null) continue;
      if (ftm.property(schema, m.getProperty()).isEmpty()) continue;
      List<String> schemata = m.getSchemata();
      if (schemata != null && !schemata.isEmpty()) {
        boolean applies = false;
        for (String sc : schemata) applies |= ftm.isA(schema, sc);
        if (!applies) continue;
      }
      byProperty.computeIfAbsent(m.getProperty(), k -> new ArrayList<>()).add(s.getKey());
    }
    if (profile != null) {
      for (List<String> schemes : byProperty.values()) {
        schemes.sort(Comparator.comparing(sc -> profile.hasScheme(sc) ? 0 : 1));
      }
    }
    return byProperty;
  }

  /**
   * Qualifies one value: by the first of its issuers the scheme admits; with none stated, by the
   * catalogue's UNDETERMINED marker when the scheme requires an issuer and allows it, otherwise by
   * none. A scheme that takes no issuer is qualified without one.
   */
  private Item qualify(Candidate c, EffectiveProfile profile, List<String> issues) {
    IdentifierSchemeDefinition def = catalogue.scheme(c.scheme()).orElseThrow();
    String raw = c.valueRaw().strip();
    QualifiedIdentifier q;
    try {
      q = qualifyBy(def, c.scheme(), c.issuers(), raw);
    } catch (CatalogueRefused refused) {
      issues.add(refused.code());
      return null;
    }
    if (profile != null && !profile.hasScheme(q.getScheme())) {
      String label =
          c.label() != null && !c.label().isEmpty()
              ? c.label()
              : (q.getIssuer() == null || q.getIssuer().isBlank() ? "" : q.getIssuer() + "_")
                  + q.getScheme();
      try {
        q = normalizer.qualify(PROFILE_MISMATCH_SCHEME, labelIssuer(label), raw);
      } catch (CatalogueRefused refused) {
        issues.add(refused.code());
        return null;
      }
    }
    return new Item(q.getScheme(), q.getIssuer(), raw, q.getValueNorm(), q.getMatchValue());
  }

  private QualifiedIdentifier qualifyBy(
      IdentifierSchemeDefinition def, String scheme, List<String> issuers, String raw) {
    boolean takesIssuer = def.getIssuer() != null && def.getIssuer().getForm() != null;
    if (!takesIssuer) return normalizer.qualify(scheme, null, raw);
    if (issuers.isEmpty()) {
      boolean undetermined =
          Boolean.TRUE.equals(def.getIssuer().getRequired())
              && Boolean.TRUE.equals(def.getIssuer().getAllowsUndetermined());
      return normalizer.qualify(
          scheme, undetermined ? QualifiedIdentifiers.UNDETERMINED : null, raw);
    }
    CatalogueRefused firstRefusal = null;
    for (String issuer : issuers) {
      try {
        return normalizer.qualify(scheme, issuer, raw);
      } catch (CatalogueRefused refused) {
        if (firstRefusal == null) firstRefusal = refused;
      }
    }
    throw firstRefusal;
  }

  /**
   * The issuer a label gives a value kept under the profile-mismatch scheme: the label upper case,
   * any other character an underscore (RU-INN is RU_INN); as Entity Intelligence's
   * SourceIdentifierRule.labelIssuer.
   */
  static String labelIssuer(String label) {
    String issuer = label.strip().toUpperCase(Locale.ROOT).replaceAll("[^A-Z0-9]", "_");
    if (issuer.isEmpty() || !Character.isLetter(issuer.charAt(0))) issuer = "SRC_" + issuer;
    if (issuer.length() < 3) issuer = issuer + "_ID";
    return issuer.length() <= 64 ? issuer : issuer.substring(0, 64);
  }

  // ---- source data --------------------------------------------------------------------------

  /**
   * The provider's cells of the entity's first source row: its members, less FDP's record origin
   * ({@code _source}, {@code _offset}); the members of a nested object (a layout's map of unknown
   * columns) are the row's own cells. Cells are text or null; any other value is kept as its JSON
   * text.
   */
  private static Map<String, JsonNode> sourceData(FtmEntity e, List<String> issues) {
    if (e.sourceData().isEmpty()) return null;
    JsonNode node;
    try {
      node = JsonTrees.read(e.sourceData().get(0).getBytes(StandardCharsets.UTF_8));
    } catch (IllegalArgumentException ex) {
      issues.add("invalid_source_data");
      return null;
    }
    if (node == null || !node.isObject()) {
      issues.add("invalid_source_data");
      return null;
    }
    Map<String, JsonNode> out = new LinkedHashMap<>();
    for (Map.Entry<String, JsonNode> m : node.properties()) {
      if (ORIGIN_MEMBERS.contains(m.getKey())) continue;
      if (m.getValue().isObject()) {
        for (Map.Entry<String, JsonNode> inner : m.getValue().properties()) {
          out.putIfAbsent(inner.getKey(), cell(inner.getValue()));
        }
      } else {
        out.put(m.getKey(), cell(m.getValue()));
      }
    }
    return out;
  }

  private static JsonNode cell(JsonNode v) {
    if (v == null || v.isNull()) return JsonNodeFactory.instance.nullNode();
    return v.isTextual() ? v : JsonNodeFactory.instance.textNode(v.toString());
  }

  // ---- scalars ------------------------------------------------------------------------------

  /** The extension's first value when given, else the FtM property's first; stripped. */
  private static String text(FtmEntity e, String extension, String property) {
    String v =
        e.hasExtension(extension)
            ? first(e.extension(extension))
            : property == null ? null : first(e.property(property));
    return v == null || v.isBlank() ? null : v.strip();
  }

  /** The extension's values when given, else the FtM property's. */
  private static List<String> list(FtmEntity e, String extension, String property) {
    return e.hasExtension(extension) ? e.extension(extension) : e.property(property);
  }

  /** A non-negative integer, as Entity Intelligence's optional_nonnegative_integer. */
  private static Integer age(String raw, List<String> issues) {
    String s = raw == null ? "" : raw.strip();
    if (s.isEmpty()) return null;
    try {
      int n = Integer.parseInt(s);
      if (n >= 0) return n;
    } catch (NumberFormatException notAnInteger) {
      // recorded below
    }
    issues.add("value_type_mismatch");
    return null;
  }

  /** Yes or no, as Entity Intelligence's optional_boolean (DECEASED is yes for this field). */
  private static Boolean deceased(String raw, List<String> issues) {
    String s = raw == null ? "" : raw.strip();
    if (s.isEmpty()) return null;
    return switch (s.toUpperCase(Locale.ROOT)) {
      case "YES", "Y", "TRUE", "1", "DECEASED" -> true;
      case "NO", "N", "FALSE", "0" -> false;
      default -> {
        issues.add("value_type_mismatch");
        yield null;
      }
    };
  }

  // ---- helpers ------------------------------------------------------------------------------

  private static String first(List<String> values) {
    for (String v : values) if (v != null && !v.isBlank()) return v.strip();
    return null;
  }

  private static List<String> distinct(List<String> values) {
    List<String> out = new ArrayList<>();
    for (String v : values) {
      String s = v.strip();
      if (!s.isEmpty() && !out.contains(s)) out.add(s);
    }
    return out;
  }
}
