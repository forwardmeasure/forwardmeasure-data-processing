package com.forwardmeasure.dataprocessing.operator;

import com.forwardmeasure.core.api.ContractJson;
import com.forwardmeasure.core.api.JsonTrees;
import com.forwardmeasure.dataprocessing.api.RunOutcome;
import io.fabric8.kubernetes.api.model.ContainerStateTerminated;
import io.fabric8.kubernetes.api.model.ContainerStatus;
import io.fabric8.kubernetes.api.model.Pod;
import java.time.OffsetDateTime;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * The termination message of a bounded run's runner: what the runner container of the run's Job pod
 * (for Spark, the driver, which is that pod) wrote to {@code /dev/termination-log} when it ended.
 * The runner writes its outcome there (fdp-compiler {@code RunOutcome}).
 *
 * <p>With a Job retried after a failed attempt there are several pods; the message is the one of
 * the runner that ended last, the attempt that decided the Job's state.
 */
public final class RunnerTermination {

  /** The runner container's name in a bounded run's Job pod. */
  public static final String RUNNER_CONTAINER = "fdp-runner";

  /** The label Kubernetes puts on every pod of a Job, naming the Job. */
  public static final String JOB_NAME_LABEL = "batch.kubernetes.io/job-name";

  private RunnerTermination() {}

  /** The runner's termination message, or why there is none. */
  public record Read(String message, String absence) {
    public Read {
      if ((message == null) == (absence == null)) {
        throw new IllegalArgumentException("exactly one of message and absence is given");
      }
    }

    static Read message(String message) {
      return new Read(message, null);
    }

    static Read absent(String why) {
      return new Read(null, why);
    }
  }

  /** The termination message of Job {@code jobName}'s runner, from the Job's {@code pods}. */
  public static Read of(String jobName, List<Pod> pods) {
    Objects.requireNonNull(jobName, "jobName");
    if (pods == null || pods.isEmpty()) {
      return Read.absent("no pod of Job " + jobName + " remains to read its runner's outcome from");
    }
    Optional<Ended> last =
        pods.stream()
            .map(RunnerTermination::ended)
            .flatMap(Optional::stream)
            .max(Comparator.comparing(Ended::finishedAt));
    if (last.isEmpty()) {
      return Read.absent(
          "no "
              + RUNNER_CONTAINER
              + " container of Job "
              + jobName
              + " has terminated (pods: "
              + pods.stream().map(p -> p.getMetadata().getName()).toList()
              + ")");
    }
    Ended ended = last.get();
    String message = ended.terminated().getMessage();
    if (message == null || message.isBlank()) {
      return Read.absent(
          "the "
              + RUNNER_CONTAINER
              + " container of pod "
              + ended.pod()
              + " exited with code "
              + ended.terminated().getExitCode()
              + (ended.terminated().getReason() == null
                  ? ""
                  : " (" + ended.terminated().getReason() + ")")
              + " without writing an outcome");
    }
    return Read.message(message);
  }

  /** The pod whose runner ended last, the one {@link #of} reads the message of. */
  public static Optional<String> lastRunnerPod(List<Pod> pods) {
    if (pods == null) return Optional.empty();
    return pods.stream()
        .map(RunnerTermination::ended)
        .flatMap(Optional::stream)
        .max(Comparator.comparing(Ended::finishedAt))
        .map(Ended::pod);
  }

  /**
   * The complete outcome for a termination message that says it is in the runner's log ({@code
   * outcome_in_log}): the last marked line of {@code log}, kept only when it is the outcome the
   * message describes, of the size and state it gives. Otherwise the message as it is, and why.
   *
   * @param searchedLines how many of the runner's last lines {@code log} is, for the warning
   */
  public static Read completed(Read read, String pod, String log, int searchedLines) {
    if (read.message() == null) return read;
    RunOutcome small = outcome(read.message());
    if (small == null) return read; // the launcher reports a message that is not an outcome
    if (!small.outcomeInLog()) return read;
    Optional<String> line = com.forwardmeasure.dataprocessing.api.RunOutcomeLog.last(log);
    if (line.isEmpty()) {
      LOG.warn(
          "The outcome of runner pod {} is larger than its termination message, and no line of"
              + " its last {} log lines carries it",
          pod,
          searchedLines);
      return read;
    }
    String json = line.get();
    long bytes = json.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
    RunOutcome full = outcome(json);
    if (full == null) {
      LOG.warn("The outcome line in the log of runner pod {} is not a run outcome", pod);
      return read;
    }
    if (!Objects.equals(bytes, small.outcomeBytes())
        || !full.runnerState().equals(small.runnerState())) {
      LOG.warn(
          "The outcome line in the log of runner pod {} ({} bytes, state {}) is not the outcome its"
              + " termination message describes ({} bytes, state {})",
          pod,
          bytes,
          full.runnerState(),
          small.outcomeBytes(),
          small.runnerState());
      return read;
    }
    return Read.message(json);
  }

  /** {@code text} as a run outcome, or null when it is not one (the launcher says why). */
  private static RunOutcome outcome(String text) {
    try {
      return ContractJson.read(
          JsonTrees.read(text.getBytes(java.nio.charset.StandardCharsets.UTF_8)), RunOutcome.class);
    } catch (IllegalArgumentException notAnOutcome) {
      LOG.debug("Not a run outcome: {}", notAnOutcome.getMessage());
      return null;
    }
  }

  private static final org.slf4j.Logger LOG =
      org.slf4j.LoggerFactory.getLogger(RunnerTermination.class);

  private record Ended(
      String pod, ContainerStateTerminated terminated, OffsetDateTime finishedAt) {}

  private static Optional<Ended> ended(Pod pod) {
    if (pod.getStatus() == null || pod.getStatus().getContainerStatuses() == null) {
      return Optional.empty();
    }
    for (ContainerStatus status : pod.getStatus().getContainerStatuses()) {
      if (!RUNNER_CONTAINER.equals(status.getName())
          || status.getState() == null
          || status.getState().getTerminated() == null) {
        continue;
      }
      ContainerStateTerminated terminated = status.getState().getTerminated();
      OffsetDateTime finished =
          terminated.getFinishedAt() == null
              ? OffsetDateTime.MIN
              : OffsetDateTime.parse(terminated.getFinishedAt());
      return Optional.of(new Ended(pod.getMetadata().getName(), terminated, finished));
    }
    return Optional.empty();
  }
}
