package com.forwardmeasure.dataprocessing.launcher;

import com.forwardmeasure.authzen.ActiveOrganization;
import com.forwardmeasure.authzen.ActiveOrganizationProvider;
import com.forwardmeasure.authzen.AuthenticationRequiredException;
import com.forwardmeasure.authzen.AuthorizationDeniedException;
import com.forwardmeasure.authzen.AuthorizationUnavailableException;
import com.forwardmeasure.dataprocessing.api.FdpProblems;
import com.forwardmeasure.dataprocessing.api.LaunchRequest;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.api.RunAccepted;
import com.forwardmeasure.dataprocessing.api.RunStatus;
import com.forwardmeasure.dataprocessing.api.jaxrs.PipelineRunsApi;
import com.forwardmeasure.dataprocessing.api.jaxrs.PipelinesApi;
import com.forwardmeasure.openworkflow.common.model.Problem;
import jakarta.inject.Inject;
import jakarta.persistence.PersistenceException;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Shared framework-neutral JAX-RS resource for Quarkus, Spring, and Micronaut bindings. Tenant and
 * actor identity come exclusively from {@link ActiveOrganizationProvider} (never from user-supplied
 * headers), and every operation enforces AuthZEN returning shared RFC 9457 {@link Problem} bodies
 * on 400/401/403/404/409/503.
 */
@Path("/")
@Consumes(MediaType.APPLICATION_JSON)
@Produces(MediaType.APPLICATION_JSON)
public class PipelineRunResource implements PipelineRunsApi, PipelinesApi {

  private static final String PROBLEM_JSON = "application/problem+json";
  private final PipelineLaunchService service;
  private final ActiveOrganizationProvider organizations;

  @Inject
  public PipelineRunResource(
      PipelineLaunchService service, ActiveOrganizationProvider organizations) {
    this.service = Objects.requireNonNull(service, "service");
    this.organizations = Objects.requireNonNull(organizations, "organizations");
  }

  @POST
  @Path("/pipeline-runs")
  public Response createPipelineRun(LaunchRequest request) {
    UUID traceId = UUID.randomUUID();
    try {
      ActiveOrganization org = organizations.current();
      try {
        RunAccepted accepted = service.admit(org, request);
        return Response.status(Response.Status.ACCEPTED).entity(accepted).build();
      } catch (RuntimeException raceEx) {
        if (!isUniqueViolation(raceEx)) {
          throw raceEx;
        }
        Optional<RunAccepted> winner = service.findExistingReplay(org, request);
        if (winner.isPresent()) {
          return Response.status(Response.Status.ACCEPTED).entity(winner.get()).build();
        }
        throw raceEx;
      }
    } catch (PipelineLaunchService.CorrelationIdReusedException ex) {
      return problem(409, FdpProblems.correlationIdReused(ex.correlationId(), traceId));
    } catch (IllegalArgumentException ex) {
      return problem(400, FdpProblems.invalidSpec(ex.getMessage(), traceId));
    } catch (AuthenticationRequiredException ex) {
      return problem(401, authProblem(401, "Authentication required", ex.getMessage(), traceId));
    } catch (AuthorizationDeniedException ex) {
      return problem(403, authProblem(403, "Forbidden", ex.getMessage(), traceId));
    } catch (AuthorizationUnavailableException ex) {
      return problem(
          503, authProblem(503, "Authorization service unavailable", ex.getMessage(), traceId));
    }
  }

  @GET
  @Path("/pipeline-runs/{run_id}")
  public Response getPipelineRun(@PathParam("run_id") String runId) {
    UUID traceId = UUID.randomUUID();
    try {
      ActiveOrganization org = organizations.current();
      Optional<RunStatus> found = service.status(org, runId);
      if (found.isEmpty()) {
        return problem(404, FdpProblems.notFound(runId, traceId));
      }
      return Response.ok(found.get()).build();
    } catch (AuthenticationRequiredException ex) {
      return problem(401, authProblem(401, "Authentication required", ex.getMessage(), traceId));
    } catch (AuthorizationDeniedException ex) {
      return problem(403, authProblem(403, "Forbidden", ex.getMessage(), traceId));
    } catch (AuthorizationUnavailableException ex) {
      return problem(
          503, authProblem(503, "Authorization service unavailable", ex.getMessage(), traceId));
    }
  }

  @POST
  @Path("/pipeline-runs/{run_id}/cancel")
  public Response cancelPipelineRun(@PathParam("run_id") String runId) {
    UUID traceId = UUID.randomUUID();
    try {
      ActiveOrganization org = organizations.current();
      if (!service.cancel(org, runId)) {
        return problem(404, FdpProblems.notFound(runId, traceId));
      }
      return Response.noContent().build();
    } catch (AuthenticationRequiredException ex) {
      return problem(401, authProblem(401, "Authentication required", ex.getMessage(), traceId));
    } catch (AuthorizationDeniedException ex) {
      return problem(403, authProblem(403, "Forbidden", ex.getMessage(), traceId));
    } catch (AuthorizationUnavailableException ex) {
      return problem(
          503, authProblem(503, "Authorization service unavailable", ex.getMessage(), traceId));
    }
  }

  @POST
  @Path("/pipelines/validate")
  public Response validatePipeline(PipelineSpec spec) {
    UUID traceId = UUID.randomUUID();
    try {
      ActiveOrganization org = organizations.current();
      return Response.ok(service.validate(org, spec)).build();
    } catch (IllegalArgumentException ex) {
      return problem(400, FdpProblems.invalidSpec(ex.getMessage(), traceId));
    } catch (AuthenticationRequiredException ex) {
      return problem(401, authProblem(401, "Authentication required", ex.getMessage(), traceId));
    } catch (AuthorizationDeniedException ex) {
      return problem(403, authProblem(403, "Forbidden", ex.getMessage(), traceId));
    } catch (AuthorizationUnavailableException ex) {
      return problem(
          503, authProblem(503, "Authorization service unavailable", ex.getMessage(), traceId));
    }
  }

  private static boolean isUniqueViolation(Throwable t) {
    for (Throwable cur = t; cur != null; cur = cur.getCause()) {
      if (cur instanceof java.sql.SQLException sql && "23505".equals(sql.getSQLState())) {
        return true;
      }
      if (cur instanceof PersistenceException
          && cur.getMessage() != null
          && cur.getMessage().contains("uk_pipeline_run_tenant_correlation")) {
        return true;
      }
    }
    return false;
  }

  private static Response problem(int status, Problem body) {
    return Response.status(status).type(PROBLEM_JSON).entity(body).build();
  }

  private static Problem authProblem(int status, String title, String detail, UUID traceId) {
    return new Problem()
        .type("urn:forwardmeasure:data-processing:auth-" + status)
        .title(title)
        .status(status)
        .detail(detail == null ? title : detail)
        .correlationId(traceId);
  }
}
