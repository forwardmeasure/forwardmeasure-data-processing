package com.forwardmeasure.dataprocessing.transforms.packs.core;

import com.ibm.icu.text.Transliterator;
import com.ibm.icu.util.ULocale;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Map;
import java.util.MissingResourceException;

/**
 * Country names and codes to lower-case ISO 3166-1 alpha-2 codes, the form FollowTheMoney uses.
 *
 * <p>One implementation (design decision 2): ICU4J's English name for every ISO region ({@link
 * ULocale#getISOCountries()}), every region's alpha-2 and alpha-3 code, and the alias table {@value
 * #ALIASES}, whose SHA-256 is pinned here. Matching ignores case, accents, apostrophes and repeated
 * spaces, reads "&" as "and" and "St." as "Saint", and ignores a leading "The". A name written
 * inverted around one comma, as lists often write them ("Korea, North", "Bahamas, The", "Congo,
 * Democratic Republic of the"), is also tried in its natural order. A name that matches two
 * different codes is an error in the table, found when the class loads.
 */
final class Countries {

  static final String ALIASES = "country-aliases-v1.tsv";
  static final String ALIASES_SHA256 =
      "798ac6cea076d2c6e8ad161c17f7ecafe80bc92c2000cf31a731634914351c0e";

  private static final Transliterator FOLD = Transliterator.getInstance("Any-Latin; Latin-ASCII");
  private static final Map<String, String> BY_KEY = build();

  private Countries() {}

  /** The lower-case alpha-2 code for {@code raw}, or null when it is not recognised. */
  static String code(String raw) {
    if (raw == null) return null;
    String code = BY_KEY.get(key(raw));
    if (code != null) return code;
    int comma = raw.indexOf(',');
    if (comma > 0 && comma == raw.lastIndexOf(',')) {
      return BY_KEY.get(key(raw.substring(comma + 1).strip() + " " + raw.substring(0, comma)));
    }
    return null;
  }

  static String key(String raw) {
    String folded;
    synchronized (FOLD) {
      folded = FOLD.transliterate(raw);
    }
    String key =
        folded
            .replace('\u00a0', ' ')
            .replace("&", " AND ")
            .replace('\'', ' ')
            .replace('\u2019', ' ')
            .strip()
            .replaceAll("\\s+", " ")
            .toUpperCase(Locale.ROOT);
    key = key.replaceAll("\\bST\\.? ", "SAINT ");
    return key.startsWith("THE ") ? key.substring(4) : key;
  }

  private static Map<String, String> build() {
    Map<String, String> byKey = new HashMap<>();
    for (String code : ULocale.getISOCountries()) {
      String lower = code.toLowerCase(Locale.ROOT);
      ULocale region = new ULocale("", code);
      put(byKey, code, lower);
      try {
        String alpha3 = region.getISO3Country();
        if (!alpha3.isEmpty()) put(byKey, alpha3, lower);
      } catch (MissingResourceException noAlpha3) {
        // A region without an alpha-3 code is still known by its name and alpha-2 code.
      }
      String name = region.getDisplayCountry(ULocale.ENGLISH);
      if (!name.isEmpty() && !name.equals(code)) put(byKey, name, lower);
    }
    byte[] table = aliasTable();
    for (String line : new String(table, StandardCharsets.UTF_8).split("\n")) {
      if (line.isBlank() || line.startsWith("#")) continue;
      String[] parts = line.split("\t");
      if (parts.length != 2 || !parts[1].strip().matches("[A-Z]{2}")) {
        throw new IllegalStateException(ALIASES + " has a malformed line: " + line);
      }
      put(byKey, parts[0], parts[1].strip().toLowerCase(Locale.ROOT));
    }
    return Map.copyOf(byKey);
  }

  private static void put(Map<String, String> byKey, String name, String code) {
    String previous = byKey.put(key(name), code);
    if (previous != null && !previous.equals(code)) {
      throw new IllegalStateException(
          "Country name '" + name + "' means both " + previous + " and " + code);
    }
  }

  private static byte[] aliasTable() {
    try (InputStream in = Countries.class.getResourceAsStream(ALIASES)) {
      if (in == null) throw new IllegalStateException(ALIASES + " is missing from fdp.core");
      byte[] bytes = in.readAllBytes();
      String sha = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
      if (!sha.equals(ALIASES_SHA256)) {
        throw new IllegalStateException(
            ALIASES + " has SHA-256 " + sha + ", not the pinned " + ALIASES_SHA256);
      }
      return bytes;
    } catch (IOException ex) {
      throw new UncheckedIOException("Cannot read " + ALIASES, ex);
    } catch (NoSuchAlgorithmException ex) {
      throw new IllegalStateException("SHA-256 is not available", ex);
    }
  }
}
