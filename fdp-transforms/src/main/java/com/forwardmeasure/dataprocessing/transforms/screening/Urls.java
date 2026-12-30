package com.forwardmeasure.dataprocessing.transforms.screening;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Host names of URLs, as Entity Intelligence's screening documents carry them ({@code
 * external_source_domains}; pipeline-support NamedTransformFunctions.extract_url_domains): lower
 * case, without scheme, user, path, query, fragment, port or leading {@code www.}, and with a dot.
 */
public final class Urls {
  private Urls() {}

  /** The host of each URL or host name that has one, once each, in order. */
  public static List<String> domains(List<String> urls) {
    List<String> out = new ArrayList<>();
    if (urls == null) return out;
    for (String url : urls) {
      String domain = domain(url);
      if (domain != null && !out.contains(domain)) out.add(domain);
    }
    return out;
  }

  /** A URL token without the punctuation that ends a sentence or a bracket around it. */
  public static String trim(String raw) {
    if (raw == null || raw.isBlank()) return null;
    String value = raw.strip();
    while (!value.isBlank()
        && (value.endsWith(".")
            || value.endsWith(",")
            || value.endsWith(";")
            || value.endsWith(")")
            || value.endsWith("]")
            || value.endsWith("}"))) {
      value = value.substring(0, value.length() - 1).strip();
    }
    return value.isBlank() ? null : value;
  }

  /** The host of a URL or host name, or null when it has none with a dot. */
  public static String domain(String raw) {
    String value = trim(raw);
    if (value == null) return null;
    value = value.toLowerCase(Locale.ROOT);
    int scheme = value.indexOf("://");
    if (scheme >= 0) value = value.substring(scheme + 3);
    int at = value.lastIndexOf('@');
    if (at >= 0) value = value.substring(at + 1);
    for (char stop : new char[] {'/', '?', '#', ':'}) {
      int i = value.indexOf(stop);
      if (i >= 0) value = value.substring(0, i);
    }
    while (value.startsWith("www.")) value = value.substring(4);
    value = value.strip();
    return value.isBlank() || !value.contains(".") ? null : value;
  }
}
