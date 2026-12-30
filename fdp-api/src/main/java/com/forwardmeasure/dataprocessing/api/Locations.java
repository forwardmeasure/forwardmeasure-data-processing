package com.forwardmeasure.dataprocessing.api;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.JsonTrees;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

/**
 * The named locations a deployment declares for documents and function packs: read-only volumes
 * mounted in every FDP pod (design 3.5).
 *
 * <p>A specification names a location, never a mount path: {@code location://acme/layouts/x.json}.
 * Every reference carries its SHA-256, and a document is used only after its bytes are checked.
 * {@code file://} addresses are accepted only inside a declared location. An address outside every
 * location, a {@code ..} segment, or a symbolic link leading out of its location is refused, and so
 * is a location the tenant is not allowed.
 */
public final class Locations implements Serializable {
  private static final long serialVersionUID = 1L;

  /** The environment variable that carries the deployment's locations, as JSON. */
  public static final String ENVIRONMENT_VARIABLE = "FDP_LOCATIONS";

  /** Every tenant. */
  public static final String ALL_TENANTS = "*";

  /** One declared location, as {@value #ENVIRONMENT_VARIABLE} lists it. Tenants are kept sorted. */
  public record Location(
      @JsonProperty(value = "name", required = true) String name,
      @JsonProperty(value = "path", required = true) String path,
      @JsonProperty(value = "tenants", required = true) Set<String> tenants)
      implements Serializable {
    public Location {
      Objects.requireNonNull(name, "name");
      Objects.requireNonNull(path, "path");
      Objects.requireNonNull(tenants, "tenants");
      if (!name.matches("[a-z][a-z0-9-]*")) {
        throw new IllegalArgumentException(
            "Location name '" + name + "' must be lower-case letters, digits and hyphens");
      }
      if (!Path.of(path).isAbsolute()) {
        throw new IllegalArgumentException("Location '" + name + "' path must be absolute");
      }
      tenants = Collections.unmodifiableSortedSet(new TreeSet<>(tenants));
      if (tenants.isEmpty()) {
        throw new IllegalArgumentException("Location '" + name + "' must list its tenants");
      }
    }

    boolean allows(String tenant) {
      return tenants.contains(ALL_TENANTS) || tenants.contains(tenant);
    }
  }

  /** An address and the SHA-256 its bytes must have. */
  public record Reference(String uri, String sha256) implements Serializable {
    public Reference {
      Objects.requireNonNull(uri, "uri");
      Objects.requireNonNull(sha256, "sha256");
      if (!sha256.matches("[0-9a-fA-F]{64}")) {
        throw new IllegalArgumentException(
            "Reference to " + uri + " must carry a SHA-256 of 64 hexadecimal digits");
      }
      sha256 = sha256.toLowerCase(Locale.ROOT);
    }

    /** The document a step's settings pin; the pin has checked its SHA-256 already. */
    public static Reference of(com.forwardmeasure.dataprocessing.api.steps.LocationPin pin) {
      return new Reference(pin.uri(), pin.sha256());
    }
  }

  private final Map<String, Location> byName;

  private Locations(Map<String, Location> byName) {
    this.byName = Map.copyOf(byName);
  }

  public static Locations none() {
    return new Locations(Map.of());
  }

  public static Locations of(List<Location> locations) {
    Map<String, Location> map = new LinkedHashMap<>();
    for (Location l : locations) {
      if (map.put(l.name(), l) != null) {
        throw new IllegalArgumentException("Location '" + l.name() + "' is declared twice");
      }
    }
    return new Locations(map);
  }

  /** Reads {@code [{name, path, tenants: [...]}, ...]}. */
  public static Locations parse(String json) {
    JsonNode root;
    try {
      root = JsonTrees.read(json.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    } catch (IllegalArgumentException ex) {
      throw new IllegalArgumentException("FDP locations are not valid JSON", ex);
    }
    if (root == null || !root.isArray()) {
      throw new IllegalArgumentException("FDP locations must be a JSON list");
    }
    List<Location> out = new ArrayList<>();
    for (JsonNode l : root) out.add(ContractJson.read(l, Location.class));
    return of(out);
  }

  /**
   * {@code locations} as {@value #ENVIRONMENT_VARIABLE} lists them: the form {@link #parse} reads.
   */
  public static String text(List<Location> locations) {
    ArrayNode list = JsonNodeFactory.instance.arrayNode();
    locations.forEach(l -> list.add(ContractJson.write(l)));
    return list.toString();
  }

  /** The locations in {@value #ENVIRONMENT_VARIABLE}, or none when it is unset. */
  public static Locations fromEnvironment() {
    String json = System.getenv(ENVIRONMENT_VARIABLE);
    return json == null || json.isBlank() ? none() : parse(json);
  }

  public Map<String, Location> all() {
    return byName;
  }

  /** The locations {@code tenant} may read. */
  public ForTenant forTenant(String tenant) {
    Objects.requireNonNull(tenant, "tenant");
    Map<String, Location> allowed = new LinkedHashMap<>();
    byName.forEach(
        (name, l) -> {
          if (l.allows(tenant)) allowed.put(name, l);
        });
    return new ForTenant(tenant, allowed, byName.keySet());
  }

  /** What one tenant may read. */
  public static final class ForTenant implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String tenant;
    private final Map<String, Location> allowed;
    private final Set<String> declared;

    private ForTenant(String tenant, Map<String, Location> allowed, Set<String> declared) {
      this.tenant = tenant;
      this.allowed = Map.copyOf(allowed);
      this.declared = Set.copyOf(declared);
    }

    public String tenant() {
      return tenant;
    }

    /** The file an address names, after every check. */
    public Path resolve(String address) {
      URI uri;
      try {
        uri = new URI(address);
      } catch (URISyntaxException ex) {
        throw new IllegalArgumentException("Not an address: " + address, ex);
      }
      String scheme = uri.getScheme() == null ? "" : uri.getScheme();
      return switch (scheme) {
        case "location" -> {
          String name = uri.getAuthority();
          if (name == null || !declared.contains(name)) {
            throw new IllegalArgumentException(
                "Address " + address + " names an undeclared location");
          }
          Location location = allowed.get(name);
          if (location == null) {
            throw new SecurityException(
                "Tenant " + tenant + " may not use location '" + name + "' (" + address + ")");
          }
          String relative = uri.getPath() == null ? "" : uri.getPath();
          yield inside(location, relative.startsWith("/") ? relative.substring(1) : relative);
        }
        case "file" -> {
          Path path = Path.of(uri).normalize();
          for (Location location : allowed.values()) {
            Path root = Path.of(location.path()).normalize();
            if (path.startsWith(root)) {
              yield inside(location, root.relativize(path).toString());
            }
          }
          throw new SecurityException(
              "Address " + address + " is not inside a location tenant " + tenant + " may use");
        }
        default ->
            throw new IllegalArgumentException(
                "Address " + address + " must be location:// or file:// inside a location");
      };
    }

    private static Path inside(Location location, String relative) {
      if (relative.isEmpty()) {
        throw new IllegalArgumentException(
            "An address must name a file in location " + location.name());
      }
      for (String segment : relative.split("/")) {
        if (segment.equals("..") || segment.equals(".")) {
          throw new SecurityException(
              "Address in location '" + location.name() + "' may not contain '" + segment + "'");
        }
      }
      Path root = Path.of(location.path()).normalize();
      Path target = root.resolve(relative).normalize();
      try {
        Path realRoot = root.toRealPath();
        Path realTarget = target.toRealPath();
        if (!realTarget.startsWith(realRoot)) {
          throw new SecurityException(
              "Address " + relative + " leads out of location '" + location.name() + "'");
        }
        return realTarget;
      } catch (IOException ex) {
        throw new IllegalArgumentException(
            "Location '" + location.name() + "' has no file " + relative, ex);
      }
    }

    /** The bytes a reference names, after checking their SHA-256. */
    public byte[] read(Reference ref) {
      Path path = resolve(ref.uri());
      byte[] bytes;
      try {
        bytes = Files.readAllBytes(path);
      } catch (IOException ex) {
        throw new UncheckedIOException("Cannot read " + ref.uri(), ex);
      }
      String actual = sha256(bytes);
      if (!actual.equals(ref.sha256())) {
        throw new SecurityException(
            ref.uri() + " has SHA-256 " + actual + ", not the " + ref.sha256() + " referenced");
      }
      return bytes;
    }

    /**
     * Copies the file a reference names into {@code directory}, checks the copy's SHA-256, and
     * returns the copy: a file changed on the volume afterwards cannot change what is loaded.
     */
    public Path privateCopy(Reference ref, Path directory) {
      Path source = resolve(ref.uri());
      try {
        Files.createDirectories(directory);
        Path copy = Files.createTempFile(directory, "fdp-", "-" + source.getFileName());
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        try (InputStream in = new DigestInputStream(Files.newInputStream(source), digest);
            OutputStream out = Files.newOutputStream(copy)) {
          in.transferTo(out);
        }
        String actual = HexFormat.of().formatHex(digest.digest());
        if (!actual.equals(ref.sha256())) {
          Files.delete(copy);
          throw new SecurityException(
              ref.uri() + " has SHA-256 " + actual + ", not the " + ref.sha256() + " referenced");
        }
        Path verified = directory.resolve(ref.sha256() + "-" + source.getFileName());
        Files.move(
            copy, verified, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        return verified;
      } catch (IOException ex) {
        throw new UncheckedIOException("Cannot copy " + ref.uri(), ex);
      } catch (NoSuchAlgorithmException ex) {
        throw new IllegalStateException("SHA-256 is not available", ex);
      }
    }
  }

  /** The hexadecimal SHA-256 of {@code bytes}. */
  public static String sha256(byte[] bytes) {
    try {
      return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    } catch (NoSuchAlgorithmException ex) {
      throw new IllegalStateException("SHA-256 is not available", ex);
    }
  }
}
