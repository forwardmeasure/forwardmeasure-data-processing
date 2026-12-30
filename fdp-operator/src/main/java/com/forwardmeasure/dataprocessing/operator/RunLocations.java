package com.forwardmeasure.dataprocessing.operator;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.dataprocessing.api.Locations;
import io.fabric8.kubernetes.api.model.EnvVar;
import io.fabric8.kubernetes.api.model.EnvVarBuilder;
import io.fabric8.kubernetes.api.model.Volume;
import io.fabric8.kubernetes.api.model.VolumeBuilder;
import io.fabric8.kubernetes.api.model.VolumeMount;
import io.fabric8.kubernetes.api.model.VolumeMountBuilder;
import io.fabric8.kubernetes.client.utils.KubernetesSerialization;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * The deployment's named locations and object-store input prefixes, as every pod a run starts gets
 * them (design 3.5): each location's volume mounted read-only at its path, {@value
 * Locations#ENVIRONMENT_VARIABLE} naming them for the runner, and {@code FDP_INPUT_PREFIXES}.
 *
 * <p>The operator reads them from {@value #LOCATIONS_VARIABLE} (Helm value {@code locations}:
 * {@code [{name, path, tenants, volume}]}, where {@code volume} is a Kubernetes volume source such
 * as {@code {persistentVolumeClaim: {claimName: ...}}}) and {@value #INPUT_PREFIXES_VARIABLE}.
 */
public final class RunLocations {

  /** The operator's variable carrying the deployment's locations with their volumes, as JSON. */
  public static final String LOCATIONS_VARIABLE = "FDP_RUN_LOCATIONS";

  /** Comma-separated object-store input prefixes, passed to the runner unchanged. */
  public static final String INPUT_PREFIXES_VARIABLE = "FDP_INPUT_PREFIXES";

  private static final KubernetesSerialization SERIALIZATION = new KubernetesSerialization();

  /**
   * One location as the deployment declares it ({@value #LOCATIONS_VARIABLE}): the runner's {@link
   * Locations.Location} and the Kubernetes volume source it is mounted from.
   */
  record Declared(
      @JsonProperty(value = "name", required = true) String name,
      @JsonProperty(value = "path", required = true) String path,
      @JsonProperty(value = "tenants", required = true) Set<String> tenants,
      @JsonProperty(value = "volume", required = true) JsonNode volume) {}

  /** One location: its runner-side declaration and the volume it is mounted from. */
  public record Entry(Locations.Location location, Volume volume) {
    public Entry {
      Objects.requireNonNull(location, "location");
      Objects.requireNonNull(volume, "volume");
    }
  }

  private final List<Entry> entries;
  private final List<String> inputPrefixes;

  private RunLocations(List<Entry> entries, List<String> inputPrefixes) {
    this.entries = List.copyOf(entries);
    this.inputPrefixes = List.copyOf(inputPrefixes);
  }

  /** No locations and no input prefixes. */
  public static RunLocations none() {
    return new RunLocations(List.of(), List.of());
  }

  /** From the operator's environment; none when the variables are unset. */
  public static RunLocations fromEnvironment() {
    return parse(System.getenv(LOCATIONS_VARIABLE), System.getenv(INPUT_PREFIXES_VARIABLE));
  }

  /**
   * Reads {@code [{name, path, tenants, volume}]} and comma-separated prefixes. Every field is
   * required; a volume names exactly one volume source.
   */
  public static RunLocations parse(String locationsJson, String inputPrefixes) {
    List<String> prefixes =
        inputPrefixes == null || inputPrefixes.isBlank()
            ? List.of()
            : Arrays.stream(inputPrefixes.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
    if (locationsJson == null || locationsJson.isBlank()) {
      return new RunLocations(List.of(), prefixes);
    }
    JsonNode root;
    try {
      root = JsonTrees.read(locationsJson.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    } catch (IllegalArgumentException ex) {
      throw new IllegalArgumentException(LOCATIONS_VARIABLE + " is not valid JSON", ex);
    }
    if (root == null || !root.isArray()) {
      throw new IllegalArgumentException(LOCATIONS_VARIABLE + " must be a JSON list");
    }
    List<Declared> declared = new ArrayList<>();
    for (JsonNode node : root) {
      try {
        declared.add(ContractJson.read(node, Declared.class));
      } catch (IllegalArgumentException ex) {
        throw new IllegalArgumentException(
            LOCATIONS_VARIABLE
                + " is not a list of {name, path, tenants, volume}: "
                + ex.getMessage(),
            ex);
      }
    }
    List<Entry> entries = new ArrayList<>();
    Set<String> names = new LinkedHashSet<>();
    for (Declared d : declared) {
      String what = LOCATIONS_VARIABLE + " location '" + d.name() + "'";
      Locations.Location location = new Locations.Location(d.name(), d.path(), d.tenants());
      if (!names.add(d.name())) {
        throw new IllegalArgumentException(what + " is declared twice");
      }
      JsonNode source = d.volume();
      if (!source.isObject() || source.size() != 1) {
        throw new IllegalArgumentException(
            what + " must give one volume source, such as {persistentVolumeClaim: {claimName: x}}");
      }
      Volume volume =
          new VolumeBuilder(SERIALIZATION.unmarshal(source.toString(), Volume.class))
              .withName(volumeName(d.name()))
              .build();
      entries.add(new Entry(location, volume));
    }
    return new RunLocations(entries, prefixes);
  }

  /** The pod volume a location is mounted from: {@code location-<name>}, at most 63 characters. */
  static String volumeName(String location) {
    String volume = "location-" + location;
    if (volume.length() > 63) {
      throw new IllegalArgumentException(
          "Location name '" + location + "' is too long for a pod volume (at most 54 characters)");
    }
    return volume;
  }

  public List<Entry> entries() {
    return entries;
  }

  public List<String> inputPrefixes() {
    return inputPrefixes;
  }

  /** The volumes, one per location. */
  public List<Volume> volumes() {
    return entries.stream().map(Entry::volume).toList();
  }

  /** The mounts: each location read-only at its path. */
  public List<VolumeMount> mounts() {
    return entries.stream()
        .map(
            e ->
                new VolumeMountBuilder()
                    .withName(e.volume().getName())
                    .withMountPath(e.location().path())
                    .withReadOnly(true)
                    .build())
        .toList();
  }

  /**
   * The runner's environment: {@value Locations#ENVIRONMENT_VARIABLE} ({@code [{name, path,
   * tenants}]}, the form {@link Locations#parse} reads) and {@value #INPUT_PREFIXES_VARIABLE}, each
   * only when there is something to say.
   */
  public List<EnvVar> env() {
    List<EnvVar> env = new ArrayList<>();
    if (!entries.isEmpty()) {
      env.add(
          new EnvVarBuilder()
              .withName(Locations.ENVIRONMENT_VARIABLE)
              .withValue(Locations.text(entries.stream().map(Entry::location).toList()))
              .build());
    }
    if (!inputPrefixes.isEmpty()) {
      env.add(
          new EnvVarBuilder()
              .withName(INPUT_PREFIXES_VARIABLE)
              .withValue(String.join(",", inputPrefixes))
              .build());
    }
    return List.copyOf(env);
  }
}
