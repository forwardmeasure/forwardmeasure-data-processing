package com.forwardmeasure.dataprocessing.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.dataprocessing.api.steps.Adaptive;
import com.forwardmeasure.dataprocessing.api.steps.Batching;
import com.forwardmeasure.dataprocessing.api.steps.Concurrency;
import com.forwardmeasure.dataprocessing.api.steps.ErrorHandling;
import com.forwardmeasure.dataprocessing.api.steps.FieldLimit;
import com.forwardmeasure.dataprocessing.api.steps.HttpSink;
import com.forwardmeasure.dataprocessing.api.steps.ItinerisSink;
import com.forwardmeasure.dataprocessing.api.steps.LocationPin;
import com.forwardmeasure.dataprocessing.api.steps.MappingCountry;
import com.forwardmeasure.dataprocessing.api.steps.MappingDate;
import com.forwardmeasure.dataprocessing.api.steps.MappingExplode;
import com.forwardmeasure.dataprocessing.api.steps.MappingValue;
import com.forwardmeasure.dataprocessing.api.steps.OpenSearchSink;
import com.forwardmeasure.dataprocessing.api.steps.Rate;
import com.forwardmeasure.dataprocessing.api.steps.ReadWithLayoutConfig;
import com.forwardmeasure.dataprocessing.api.steps.Retry;
import com.forwardmeasure.dataprocessing.api.steps.SinkTarget;
import com.forwardmeasure.dataprocessing.api.steps.SourceInput;
import java.net.URI;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.regex.Pattern;

/**
 * The checks of FDP's step settings (fdp-steps.yaml) that their schema states and a record cannot:
 * each generated record calls its own from its constructor, so a setting is valid wherever it is
 * made, read by a binding or written by a service. A message names the member as the document
 * writes it.
 */
public final class StepChecks {

  private static final Pattern SHA256 = Pattern.compile("[0-9a-fA-F]{64}");
  private static final Pattern CHECKSUM = Pattern.compile("(crc32c|md5):[A-Za-z0-9+/]+={0,2}");
  private static final Pattern INDEX = Pattern.compile("[a-z0-9][a-z0-9._-]{0,254}");
  private static final Pattern GRAPH = Pattern.compile("[a-z][a-z0-9_-]*");

  private StepChecks() {}

  public static void locationPin(String uri, String sha256) {
    text(uri, ContractJson.name(LocationPin::uri));
    if (!SHA256.matcher(sha256).matches())
      throw invalid(
          ContractJson.name(LocationPin::sha256), "must be 64 hexadecimal digits, for " + uri);
  }

  public static void errorHandling(String output) {
    text(output, ContractJson.name(ErrorHandling::output));
  }

  public static void sourceInput(String uri, String sha256, String checksum, Long sizeBytes) {
    text(uri, ContractJson.name(SourceInput::uri));
    String sha = ContractJson.name(SourceInput::sha256);
    String sum = ContractJson.name(SourceInput::checksum);
    if ((sha256 == null) == (checksum == null))
      throw invalid(sha, "or " + sum + " pins the input, exactly one of them, for " + uri);
    if (sha256 != null && !SHA256.matcher(sha256).matches())
      throw invalid(sha, "must be 64 hexadecimal digits, for " + uri);
    if (checksum != null && !CHECKSUM.matcher(checksum).matches())
      throw invalid(sum, "must be crc32c:<base64> or md5:<base64>, for " + uri);
    if (sizeBytes != null && sizeBytes < 0)
      throw invalid(ContractJson.name(SourceInput::sizeBytes), "must be 0 or more bytes");
  }

  public static void readWithLayout(
      LocationPin layout, SourceInput input, Long splitBytes, ErrorHandling errorHandling) {
    if (splitBytes != null && splitBytes < 1)
      throw invalid(
          ContractJson.name(ReadWithLayoutConfig::splitBytes),
          "must be a positive number of bytes");
  }

  public static void sinkTarget(String kind, String id) {
    text(kind, ContractJson.name(SinkTarget::kind));
    text(id, ContractJson.name(SinkTarget::id));
  }

  public static void batching(long maxRecords, long maxBytes, String maxLinger) {
    positive(maxRecords, ContractJson.name(Batching::maxRecords));
    positive(maxBytes, ContractJson.name(Batching::maxBytes));
    if (duration(maxLinger, ContractJson.name(Batching::maxLinger)).isZero())
      throw invalid(ContractJson.name(Batching::maxLinger), "must be greater than zero");
  }

  public static void concurrency(int writers, Integer inFlightPerWriter) {
    positive(writers, ContractJson.name(Concurrency::writers));
    if (inFlightPerWriter != null)
      positive(inFlightPerWriter, ContractJson.name(Concurrency::inFlightPerWriter));
  }

  public static void rate(double recordsPerSecond, Double bytesPerSecond) {
    positive(recordsPerSecond, ContractJson.name(Rate::recordsPerSecond));
    if (bytesPerSecond != null) positive(bytesPerSecond, ContractJson.name(Rate::bytesPerSecond));
  }

  public static void adaptive(
      List<JsonNode> on,
      Double decrease,
      Double recoverPerSecond,
      Double minFraction,
      Boolean honourRetryAfter) {
    if (on != null)
      for (JsonNode token : on)
        if (!(token.isInt() || (token.isTextual() && !token.asText().isBlank())))
          throw invalid(
              ContractJson.name(Adaptive::on),
              "has an entry that is neither a status nor a name: " + token);
    if (decrease != null && !(decrease > 0 && decrease < 1))
      throw invalid(ContractJson.name(Adaptive::decrease), "must be between 0 and 1 (exclusive)");
    if (recoverPerSecond != null)
      positive(recoverPerSecond, ContractJson.name(Adaptive::recoverPerSecond));
    if (minFraction != null && !(minFraction > 0 && minFraction <= 1))
      throw invalid(
          ContractJson.name(Adaptive::minFraction), "must be greater than 0 and at most 1");
  }

  public static void retry(String initial, Double multiplier, Integer maxAttempts) {
    if (initial != null) duration(initial, ContractJson.name(Retry::initial));
    if (multiplier != null && !(multiplier >= 1))
      throw invalid(ContractJson.name(Retry::multiplier), "must be at least 1");
    if (maxAttempts != null) positive(maxAttempts, ContractJson.name(Retry::maxAttempts));
  }

  public static void fieldLimit(Integer maxLength, Integer maxBytes) {
    String length = ContractJson.name(FieldLimit::maxLength);
    String bytes = ContractJson.name(FieldLimit::maxBytes);
    if (maxLength == null && maxBytes == null)
      throw invalid(length, "or " + bytes + " is given, or both");
    if (maxLength != null) positive(maxLength, length);
    if (maxBytes != null) positive(maxBytes, bytes);
  }

  public static void openSearchSink(
      String url,
      String index,
      OpenSearchSink.WriteMode writeMode,
      String username,
      String password,
      String caCertificate,
      String requestTimeout) {
    httpUrl(url, ContractJson.name(OpenSearchSink::url), false);
    if (!INDEX.matcher(index).matches())
      throw invalid(
          ContractJson.name(OpenSearchSink::index), "is not an OpenSearch index name: " + index);
    String user = ContractJson.name(OpenSearchSink::username);
    String pass = ContractJson.name(OpenSearchSink::password);
    if ((username == null) != (password == null))
      throw invalid(user, "and " + pass + " are given together, or not at all");
    secret(password, pass);
    secret(caCertificate, ContractJson.name(OpenSearchSink::caCertificate));
    timeout(requestTimeout, ContractJson.name(OpenSearchSink::requestTimeout));
  }

  public static void itinerisSink(
      String url,
      String graph,
      String token,
      String tokenUrl,
      String clientId,
      String clientSecret,
      String caCertificate,
      String requestTimeout) {
    httpUrl(url, ContractJson.name(ItinerisSink::url), true);
    if (!GRAPH.matcher(graph).matches())
      throw invalid(
          ContractJson.name(ItinerisSink::graph),
          "is not an Itineris graph name (lowercase letters, digits, '_' and '-', starting with a"
              + " letter): "
              + graph);
    credentials(
        token,
        tokenUrl,
        clientId,
        clientSecret,
        ContractJson.name(ItinerisSink::token),
        ContractJson.name(ItinerisSink::tokenUrl),
        ContractJson.name(ItinerisSink::clientId),
        ContractJson.name(ItinerisSink::clientSecret));
    secret(caCertificate, ContractJson.name(ItinerisSink::caCertificate));
    timeout(requestTimeout, ContractJson.name(ItinerisSink::requestTimeout));
  }

  public static void httpSink(
      String url,
      String itemsMember,
      JsonNode envelope,
      String token,
      String tokenUrl,
      String clientId,
      String clientSecret,
      String caCertificate,
      String requestTimeout) {
    httpUrl(url, ContractJson.name(HttpSink::url), false);
    text(itemsMember, ContractJson.name(HttpSink::itemsMember));
    String envelopeName = ContractJson.name(HttpSink::envelope);
    if (envelope != null) {
      if (!envelope.isObject())
        throw invalid(envelopeName, "must be an object of the body's fixed members");
      if (envelope.has(itemsMember))
        throw invalid(
            envelopeName, "must not hold '" + itemsMember + "', the member of the records");
    }
    credentials(
        token,
        tokenUrl,
        clientId,
        clientSecret,
        ContractJson.name(HttpSink::token),
        ContractJson.name(HttpSink::tokenUrl),
        ContractJson.name(HttpSink::clientId),
        ContractJson.name(HttpSink::clientSecret));
    secret(caCertificate, ContractJson.name(HttpSink::caCertificate));
    timeout(requestTimeout, ContractJson.name(HttpSink::requestTimeout));
  }

  public static void mappingExplode(String column, String split, String sql, String as) {
    String sqlName = ContractJson.name(MappingExplode::sql);
    String columnName = ContractJson.name(MappingExplode::column);
    String splitName = ContractJson.name(MappingExplode::split);
    if ((sql != null) == (column != null || split != null))
      throw invalid(sqlName, "is given, or " + columnName + " and " + splitName + ", not both");
    if (sql == null && (column == null || split == null))
      throw invalid(columnName, "and " + splitName + " are given together");
    text(as, ContractJson.name(MappingExplode::as));
  }

  public static void mappingValue(
      String column,
      List<String> columns,
      String join,
      String split,
      String literal,
      List<String> literals,
      MappingDate date,
      MappingCountry country,
      String entity,
      List<String> keys,
      String sql,
      String unresolvedReason,
      Boolean required) {
    // A list left out is read as an empty one: an empty list is not given.
    columns = given(columns);
    literals = given(literals);
    keys = given(keys);
    int sources = 0;
    for (Object source : new Object[] {column, columns, literal, literals, entity, sql})
      if (source != null) sources++;
    if (sources != 1)
      throw new IllegalArgumentException(
          "A mapping value has exactly one of "
              + String.join(
                  ", ",
                  ContractJson.name(MappingValue::column),
                  ContractJson.name(MappingValue::columns),
                  ContractJson.name(MappingValue::literal),
                  ContractJson.name(MappingValue::literals),
                  ContractJson.name(MappingValue::entity),
                  ContractJson.name(MappingValue::sql)));
    needs(join, columns, MappingValue::join, MappingValue::columns);
    needs(split, column, MappingValue::split, MappingValue::column);
    needs(date, column, MappingValue::date, MappingValue::column);
    needs(country, column, MappingValue::country, MappingValue::column);
    needs(keys, entity, MappingValue::keys, MappingValue::entity);
    needs(unresolvedReason, sql, MappingValue::unresolvedReason, MappingValue::sql);
    if ((date != null || country != null) && split != null)
      throw invalid(
          ContractJson.name(MappingValue::split),
          "is given inside "
              + ContractJson.name(MappingValue::date)
              + " or "
              + ContractJson.name(MappingValue::country)
              + ", not beside them");
    if (date != null && country != null)
      throw invalid(
          ContractJson.name(MappingValue::date),
          "and " + ContractJson.name(MappingValue::country) + " are not given together");
  }

  private static List<String> given(List<String> list) {
    return list == null || list.isEmpty() ? null : list;
  }

  private static void needs(
      Object given,
      Object needed,
      ContractJson.Member<MappingValue> givenName,
      ContractJson.Member<MappingValue> neededName) {
    if (given != null && needed == null)
      throw invalid(ContractJson.name(givenName), "needs " + ContractJson.name(neededName));
  }

  /** A static token, or a client that gets its own: the three given together, or none. */
  private static void credentials(
      String token,
      String tokenUrl,
      String clientId,
      String clientSecret,
      String tokenName,
      String tokenUrlName,
      String clientIdName,
      String clientSecretName) {
    secret(token, tokenName);
    boolean any = tokenUrl != null || clientId != null || clientSecret != null;
    if (!any) return;
    if (tokenUrl == null || clientId == null || clientSecret == null)
      throw invalid(
          tokenUrlName,
          clientIdName + " and " + clientSecretName + " are given together, or not at all");
    if (token != null)
      throw invalid(tokenName, "is not given with client credentials: the sink gets its own");
    secret(clientSecret, clientSecretName);
    if (!SecretRef.isSecretRef(tokenUrl) && !tokenUrl.matches("https?://[^\\s@?#]+"))
      throw invalid(tokenUrlName, "must be a secret:// reference or an http or https URL");
  }

  private static void httpUrl(String url, String name, boolean noQuery) {
    text(url, name);
    URI uri;
    try {
      uri = URI.create(url);
    } catch (IllegalArgumentException notUrl) {
      throw new IllegalArgumentException(name + " is not a URL: " + url, notUrl);
    }
    if (!("http".equals(uri.getScheme()) || "https".equals(uri.getScheme()))
        || uri.getHost() == null
        || uri.getUserInfo() != null
        || uri.getFragment() != null
        || (noQuery && uri.getQuery() != null))
      throw invalid(
          name,
          "must be an http or https URL with a host and no user"
              + (noQuery ? ", query" : "")
              + " or fragment, got "
              + url);
  }

  private static void secret(String value, String name) {
    if (value != null && !SecretRef.isSecretRef(value))
      throw invalid(name, "must be a secret:// reference");
  }

  private static void timeout(String value, String name) {
    if (duration(value, name).toMillis() < 1)
      throw invalid(name, "must be at least one millisecond");
  }

  private static Duration duration(String value, String name) {
    text(value, name);
    try {
      Duration parsed = Duration.parse(value);
      if (parsed.isNegative()) throw invalid(name, "must not be negative");
      return parsed;
    } catch (DateTimeParseException notDuration) {
      throw new IllegalArgumentException(
          name + " is not an ISO-8601 duration such as PT1S: " + value, notDuration);
    }
  }

  private static void positive(double value, String name) {
    if (!(value > 0) || !Double.isFinite(value))
      throw invalid(name, "must be greater than 0, got " + value);
  }

  private static void text(String value, String name) {
    if (value == null || value.isBlank()) throw invalid(name, "must be non-blank text");
  }

  private static IllegalArgumentException invalid(String name, String problem) {
    return new IllegalArgumentException(name + " " + problem);
  }
}
