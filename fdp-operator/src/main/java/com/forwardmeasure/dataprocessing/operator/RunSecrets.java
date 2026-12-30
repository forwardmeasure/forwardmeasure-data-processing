package com.forwardmeasure.dataprocessing.operator;

import io.fabric8.kubernetes.api.model.Volume;
import io.fabric8.kubernetes.api.model.VolumeBuilder;
import io.fabric8.kubernetes.api.model.VolumeMount;
import io.fabric8.kubernetes.api.model.VolumeMountBuilder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * The credentials a run's sinks reach their services with ({@code secret://<folder>/<key>}), as
 * every pod of the run gets them: for each configured folder, the Kubernetes Secret {@code
 * <prefix><tenant>-<folder>} mounted read-only at {@code <directory>/<folder>}, its keys the
 * folder's files. Only the run's own tenant's Secrets are mounted, so a run never holds another
 * tenant's credentials. A Secret that does not exist is mounted empty (optional), and a sink that
 * needs one of its files fails naming the reference it could not resolve.
 *
 * <p>The operator reads the folders from {@value #FOLDERS_VARIABLE} (comma-separated, Helm value
 * {@code runSecrets.folders}), the prefix from {@value #PREFIX_VARIABLE} (Helm value {@code
 * runSecrets.namePrefix}) and the directory from {@value #DIRECTORY_VARIABLE} (Helm value {@code
 * runSecrets.mountPath}); every pod of a run is given the directory as {@code FDP_SECRETS_DIR}, so
 * the runner resolves {@code secret://} references where they are mounted.
 */
public final class RunSecrets {

  /** Comma-separated folders, each one Secret per tenant: {@code opensearch,itineris}. */
  public static final String FOLDERS_VARIABLE = "FDP_RUN_SECRET_FOLDERS";

  /** What every run Secret's name starts with. */
  public static final String PREFIX_VARIABLE = "FDP_RUN_SECRET_PREFIX";

  /** The absolute directory the folders are mounted under, and the runner's FDP_SECRETS_DIR. */
  public static final String DIRECTORY_VARIABLE = "FDP_RUN_SECRETS_DIR";

  private static final Pattern FOLDER = Pattern.compile("[a-z0-9]([a-z0-9-]{0,40}[a-z0-9])?");
  private static final Pattern DNS_LABEL = Pattern.compile("[a-z0-9]([-a-z0-9]*[a-z0-9])?");

  private final String prefix;
  private final List<String> folders;
  private final String directory;

  private RunSecrets(String prefix, List<String> folders, String directory) {
    this.prefix = prefix;
    this.folders = List.copyOf(folders);
    this.directory = directory;
  }

  /** No run Secrets. */
  public static RunSecrets none() {
    return new RunSecrets("", List.of(), null);
  }

  /** From the operator's environment; none when no folders are set. */
  public static RunSecrets fromEnvironment() {
    return parse(
        System.getenv(PREFIX_VARIABLE),
        System.getenv(FOLDERS_VARIABLE),
        System.getenv(DIRECTORY_VARIABLE));
  }

  /**
   * @param prefix what each Secret's name starts with; required with folders
   * @param folders comma-separated folder names, lowercase letters, digits and {@code -}
   * @param directory the absolute directory the folders are mounted under; required with folders
   */
  public static RunSecrets parse(String prefix, String folders, String directory) {
    if (folders == null || folders.isBlank()) return none();
    if (prefix == null || prefix.isBlank())
      throw new IllegalArgumentException(
          PREFIX_VARIABLE + " is required when " + FOLDERS_VARIABLE + " names folders");
    String namePrefix = prefix.strip();
    if (!DNS_LABEL.matcher(namePrefix.replaceAll("-+$", "")).matches())
      throw new IllegalArgumentException(
          PREFIX_VARIABLE + " must be lowercase letters, digits and '-': " + namePrefix);
    if (directory == null
        || !directory.strip().startsWith("/")
        || directory.strip().length() < 2
        || directory.contains(".."))
      throw new IllegalArgumentException(
          DIRECTORY_VARIABLE
              + " must be the absolute directory the run Secrets are mounted under: "
              + directory);
    String dir = directory.strip().replaceAll("/+$", "");
    Set<String> names = new LinkedHashSet<>();
    for (String folder : Arrays.stream(folders.split(",")).map(String::strip).toList()) {
      if (folder.isEmpty()) continue;
      if (!FOLDER.matcher(folder).matches())
        throw new IllegalArgumentException(
            FOLDERS_VARIABLE
                + " folder '"
                + folder
                + "' must be lowercase letters, digits and '-'");
      if (!names.add(folder))
        throw new IllegalArgumentException(FOLDERS_VARIABLE + " names '" + folder + "' twice");
    }
    return new RunSecrets(namePrefix, List.copyOf(names), dir);
  }

  public List<String> folders() {
    return folders;
  }

  /** The directory the folders are mounted under; null when there are none. */
  public String directory() {
    return directory;
  }

  /**
   * The Secret holding {@code tenant}'s files of {@code folder}.
   *
   * @throws IllegalArgumentException when the tenant cannot name a Secret: such a run gets no
   *     credentials, and is refused rather than started without them
   */
  public String secretName(String tenant, String folder) {
    String t = Objects.requireNonNull(tenant, "tenant").strip();
    String name = prefix + t + "-" + folder;
    if (t.isEmpty() || !DNS_LABEL.matcher(t).matches() || name.length() > 253)
      throw new IllegalArgumentException(
          "Tenant '"
              + tenant
              + "' cannot name its run Secrets (lowercase letters, digits and '-'), so its run"
              + " cannot be given its credentials");
    return name;
  }

  /** The run's volumes: one per folder, the tenant's Secret, optional. */
  public List<Volume> volumes(String tenant) {
    List<Volume> volumes = new ArrayList<>();
    for (String folder : folders)
      volumes.add(
          new VolumeBuilder()
              .withName(volumeName(folder))
              .withNewSecret()
              .withSecretName(secretName(tenant, folder))
              .withOptional(true)
              .endSecret()
              .build());
    return volumes;
  }

  /** The run's mounts: each folder read-only under {@link #directory}. */
  public List<VolumeMount> mounts() {
    List<VolumeMount> mounts = new ArrayList<>();
    for (String folder : folders)
      mounts.add(
          new VolumeMountBuilder()
              .withName(volumeName(folder))
              .withMountPath(directory + "/" + folder)
              .withReadOnly(true)
              .build());
    return mounts;
  }

  /** The pod volume a folder is mounted from: {@code run-secret-<folder>}. */
  static String volumeName(String folder) {
    return "run-secret-" + folder;
  }
}
