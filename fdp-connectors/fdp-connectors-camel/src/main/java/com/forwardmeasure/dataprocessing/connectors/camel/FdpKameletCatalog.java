package com.forwardmeasure.dataprocessing.connectors.camel;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.forwardmeasure.dataprocessing.api.SecretRef;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.compiler.JsonSchemaValidatorSupport;
import java.io.IOException;
import java.io.InputStream;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Schema-backed catalog of allowlisted Apache Camel Kamelets loaded directly from {@code
 * org.apache.camel.kamelets:camel-kamelets} YAML descriptors.
 *
 * <p>Provides:
 *
 * <ul>
 *   <li>A curated, explicit allowlist of cloud storage, messaging, HTTP, file/SFTP, and format
 *       Kamelets (verified against {@code camel-kamelets:4.23.0}).
 *   <li>Automatic JSON Schema validation of caller-supplied {@code properties} against the
 *       Kamelet's own {@code spec.definition}.
 *   <li>Automatic secret-property detection (via {@code x-descriptors} password hint and sensitive
 *       property names), rejecting inline credentials unless expressed as {@code secret://...}.
 *   <li>Worker-side {@code kamelet:<name>?...} URI assembly so resolved credentials are never
 *       serialized inside job graphs.
 * </ul>
 */
public final class FdpKameletCatalog {

  private static final ObjectMapper YAML = new ObjectMapper(new YAMLFactory());
  private static final ObjectMapper JSON = com.forwardmeasure.platform.api.JsonTrees.mapper();

  /**
   * Representative, verified allowlist from {@code camel-kamelets:4.23.0}. Default classpath ships
   * {@code file-watch-source}, {@code http-source}, {@code http-sink}, {@code http-secured-source},
   * and {@code http-secured-sink}; cloud/SFTP/Parquet JARs are activated via Maven profiles ({@code
   * -Paws}, {@code -Pazure}, {@code -Pgcp}, {@code -Psftp}, {@code -Pparquet}, {@code
   * -Pall-kamelets}). Native FDP connectors remain preferred for Pulsar, Kafka, JDBC, and
   * OpenSearch.
   */
  public static final Set<String> DEFAULT_ALLOWED_KAMELETS =
      Set.of(
          // File & managed file transfer
          "file-watch-source",
          "sftp-source",
          "sftp-sink",
          "ftp-source",
          "ftp-sink",
          // HTTP / REST
          "http-source",
          "http-sink",
          "http-secured-source",
          "http-secured-sink",
          // AWS S3
          "aws-s3-source",
          "aws-s3-sink",
          "aws-s3-streaming-upload-sink",
          // Azure Storage, Lake, Event Hubs, Service Bus
          "azure-storage-blob-source",
          "azure-storage-blob-sink",
          "azure-storage-blob-append-sink",
          "azure-storage-datalake-source",
          "azure-storage-datalake-sink",
          "azure-eventhubs-source",
          "azure-eventhubs-sink",
          "azure-servicebus-source",
          "azure-servicebus-sink",
          // Google Cloud Storage & Pub/Sub
          "google-storage-source",
          "google-storage-sink",
          "google-pubsub-source",
          "google-pubsub-sink",
          // Enterprise messaging
          "jms-amqp-10-source",
          "jms-amqp-10-sink",
          "jms-apache-artemis-source",
          "jms-apache-artemis-sink",
          // Format actions
          "avro-serialize-action",
          "avro-deserialize-action");

  private static final List<String> SECRET_NAME_MARKERS =
      List.of(
          "password",
          "secret",
          "token",
          "accesskey",
          "sharedkey",
          "connectionstring",
          "serviceaccountkey",
          "privatekey",
          "passphrase",
          "apikey",
          "credential");

  private FdpKameletCatalog() {}

  public record KameletMetadata(
      String name,
      String type,
      String title,
      String definitionJson,
      Set<String> secretProperties,
      List<String> dependencies) {}

  /** Loads and parses a real Kamelet YAML descriptor from {@code camel-kamelets} on classpath. */
  public static KameletMetadata load(String kameletName, Set<String> allowedKamelets) {
    if (kameletName == null || kameletName.isBlank()) {
      throw new IllegalArgumentException("kamelet name must be non-blank");
    }
    if (!allowedKamelets.contains(kameletName)) {
      throw new SecurityException(
          "Kamelet '" + kameletName + "' is not allowlisted; allowed: " + allowedKamelets);
    }
    String resource = "kamelets/" + kameletName + ".kamelet.yaml";
    try (InputStream in = FdpKameletCatalog.class.getClassLoader().getResourceAsStream(resource)) {
      if (in == null) {
        throw new IllegalArgumentException(
            "Kamelet descriptor not found on classpath: " + resource);
      }
      JsonNode doc = YAML.readTree(in);
      String type =
          doc.path("metadata")
              .path("labels")
              .path("camel.apache.org/kamelet.type")
              .asText("")
              .toLowerCase(Locale.ROOT);
      JsonNode defNode = doc.path("spec").path("definition");
      String title = defNode.path("title").asText(kameletName);
      String defJson = JSON.writeValueAsString(defNode);
      Set<String> secretProps = detectSecretProperties(defNode);
      List<String> deps = new java.util.ArrayList<>();
      doc.path("spec").path("dependencies").forEach(d -> deps.add(d.asText()));
      return new KameletMetadata(kameletName, type, title, defJson, secretProps, List.copyOf(deps));
    } catch (IOException ex) {
      throw new IllegalStateException("Failed to read Kamelet descriptor: " + resource, ex);
    }
  }

  /**
   * Validates Kamelet allowlist membership, role ({@code source}/{@code sink}), secret-reference
   * hygiene (no literal secrets), and caller {@code properties} (preserving JSON types such as
   * integer/boolean) against the Kamelet's own JSON Schema definition.
   */
  public static KameletMetadata validate(
      String kameletName,
      String expectedRole,
      JsonNode propertiesNode,
      Set<String> allowedKamelets) {
    KameletMetadata meta = load(kameletName, allowedKamelets);
    if (expectedRole != null
        && !expectedRole.isBlank()
        && !expectedRole.equalsIgnoreCase(meta.type())) {
      throw new IllegalArgumentException(
          "Kamelet '"
              + kameletName
              + "' has type '"
              + meta.type()
              + "', expected '"
              + expectedRole
              + "'");
    }
    ObjectNode validationDoc = JSON.createObjectNode();
    if (propertiesNode != null && propertiesNode.isObject()) {
      propertiesNode
          .properties()
          .forEach(
              entry -> {
                String key = entry.getKey();
                JsonNode val = entry.getValue();
                if (meta.secretProperties().contains(key) && val.isTextual()) {
                  String text = val.asText();
                  if (!text.isBlank() && !SecretRef.isSecretRef(text)) {
                    throw new IllegalArgumentException(
                        "Inline secret forbidden for Kamelet '"
                            + kameletName
                            + "' property '"
                            + key
                            + "'; use a secret:// reference");
                  }
                }
                if (val.isTextual() && SecretRef.isSecretRef(val.asText())) {
                  validationDoc.put(key, "secret-ref-placeholder");
                } else {
                  validationDoc.set(key, val);
                }
              });
    }
    List<String> violations =
        JsonSchemaValidatorSupport.validate(meta.definitionJson(), validationDoc.toString());
    if (!violations.isEmpty()) {
      throw new IllegalArgumentException(
          "Invalid properties for Kamelet '" + kameletName + "': " + String.join("; ", violations));
    }
    return meta;
  }

  public static KameletMetadata validate(
      String kameletName,
      String expectedRole,
      Map<String, String> properties,
      Set<String> allowedKamelets) {
    ObjectNode obj = JSON.createObjectNode();
    if (properties != null) {
      properties.forEach(obj::put);
    }
    return validate(kameletName, expectedRole, obj, allowedKamelets);
  }

  /**
   * Builds the runtime {@code kamelet:<name>?...} URI inside worker {@code @Setup}, resolving
   * {@code secret://} tokens right before creating the Camel endpoint so secrets are never
   * serialized inside the Beam/Flink job graph.
   */
  public static String buildRuntimeUri(
      String kameletName, Map<String, String> rawProperties, SecretResolver secrets) {
    StringBuilder sb = new StringBuilder("kamelet:").append(kameletName);
    if (rawProperties != null && !rawProperties.isEmpty()) {
      sb.append('?');
      boolean first = true;
      for (Map.Entry<String, String> entry : rawProperties.entrySet()) {
        if (!first) {
          sb.append('&');
        }
        first = false;
        String val = entry.getValue();
        if (val != null && SecretRef.isSecretRef(val)) {
          val = secrets.resolve(new SecretRef(val));
        }
        String safeKey = URLEncoder.encode(entry.getKey(), StandardCharsets.UTF_8);
        String safeVal = val == null ? "" : val;
        // Wrap in Camel's RAW(...) so URLs/secrets containing :, /, &, ?, = pass verbatim to
        // {{prop}}
        sb.append(safeKey).append("=RAW(").append(safeVal).append(')');
      }
    }
    return sb.toString();
  }

  /** Produces a secret-redacted diagnostic representation for logs and exceptions. */
  public static String redact(String kameletName, Map<String, String> rawProperties) {
    Map<String, String> safe = new LinkedHashMap<>();
    if (rawProperties != null) {
      rawProperties.forEach(
          (k, v) ->
              safe.put(
                  k,
                  (v != null && SecretRef.isSecretRef(v))
                      ? v
                      : (isSecretName(k) ? "<redacted>" : v)));
    }
    return "kamelet:" + kameletName + safe;
  }

  private static Set<String> detectSecretProperties(JsonNode defNode) {
    Set<String> secrets = new LinkedHashSet<>();
    JsonNode props = defNode.path("properties");
    if (!props.isObject()) {
      return Set.of();
    }
    props
        .properties()
        .forEach(
            e -> {
              String name = e.getKey();
              JsonNode spec = e.getValue();
              boolean descriptorPassword = false;
              for (JsonNode desc : spec.path("x-descriptors")) {
                if (desc.asText("").toLowerCase(Locale.ROOT).contains("password")) {
                  descriptorPassword = true;
                  break;
                }
              }
              if (descriptorPassword || isSecretName(name)) {
                secrets.add(name);
              }
            });
    return Set.copyOf(secrets);
  }

  private static boolean isSecretName(String name) {
    String lower = name.toLowerCase(Locale.ROOT).replace("_", "").replace("-", "");
    for (String marker : SECRET_NAME_MARKERS) {
      if (lower.contains(marker)) {
        return true;
      }
    }
    return false;
  }
}
