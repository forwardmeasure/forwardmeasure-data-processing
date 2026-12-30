package com.forwardmeasure.dataprocessing.launcher.micronaut;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.forwardmeasure.dataprocessing.api.Backend;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ErrorPolicy;
import com.forwardmeasure.dataprocessing.api.ErrorRecord;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.FdpProblems;
import com.forwardmeasure.dataprocessing.api.LaunchRequest;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.api.RunAccepted;
import com.forwardmeasure.dataprocessing.api.RunOutcome;
import com.forwardmeasure.dataprocessing.api.RunState;
import com.forwardmeasure.dataprocessing.api.RunStatus;
import com.forwardmeasure.dataprocessing.api.ValidationResult;
import com.forwardmeasure.openworkflow.common.model.Problem;
import io.micronaut.context.ApplicationContext;
import io.micronaut.core.beans.BeanIntrospection;
import io.micronaut.serde.ObjectMapper;
import java.io.IOException;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Proves compile-time Micronaut BeanIntrospection and Serde round-trip for every FDP API type. */
class MicronautSerdeMetadataTest {

  @Test
  void introspectsAllFdpApiTypesAndRoundTripsLaunchRequestAndProblem() throws IOException {
    for (Class<?> type :
        List.of(
            LaunchRequest.class,
            PipelineSpec.class,
            ErrorPolicy.class,
            ExecutionMode.class,
            DeliverySemantics.class,
            RunState.class,
            RunAccepted.class,
            RunStatus.class,
            ValidationResult.class,
            ErrorRecord.class,
            Backend.class,
            RunOutcome.class)) {
      assertNotNull(BeanIntrospection.getIntrospection(type), "Missing introspection for " + type);
    }

    try (ApplicationContext ctx = ApplicationContext.run()) {
      ObjectMapper mapper = ctx.getBean(ObjectMapper.class);

      PipelineSpec spec =
          new PipelineSpec(
              "fdp.forwardmeasure.com/v1alpha1",
              "orders",
              "tenant-a",
              ExecutionMode.BOUNDED,
              DeliverySemantics.EXACTLY_ONCE,
              new ErrorPolicy("dlq", 0.01, true),
              2,
              "pipeline:\n  transforms: []\n",
              Backend.SPARK);
      LaunchRequest req = new LaunchRequest("corr-1", spec);
      String json = mapper.writeValueAsString(req);
      LaunchRequest decoded = mapper.readValue(json, LaunchRequest.class);
      assertEquals(req, decoded);

      RunAccepted accepted =
          new RunAccepted(
              UUID.randomUUID().toString(),
              "corr-1",
              "tenant-a",
              "abc",
              RunState.ACCEPTED,
              OffsetDateTime.now(ZoneOffset.UTC).withNano(0),
              false);
      assertEquals(
          accepted, mapper.readValue(mapper.writeValueAsString(accepted), RunAccepted.class));

      RunOutcome outcome =
          new RunOutcome(
              "DONE",
              "beam-spark-4.2",
              Map.of("fdp", Map.of("records_read", 12L, "records_written", 11L)),
              false,
              null);
      assertEquals(outcome, mapper.readValue(mapper.writeValueAsString(outcome), RunOutcome.class));

      Problem problem = FdpProblems.notFound("run-123", UUID.randomUUID());
      String problemJson = mapper.writeValueAsString(problem);
      Problem decodedProblem = mapper.readValue(problemJson, Problem.class);
      assertEquals(problem.getStatus(), decodedProblem.getStatus());
      assertEquals(problem.getTitle(), decodedProblem.getTitle());
    }
  }
}
