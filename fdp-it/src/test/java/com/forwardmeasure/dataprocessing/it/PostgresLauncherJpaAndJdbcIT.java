package com.forwardmeasure.dataprocessing.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.authzen.ActiveOrganization;
import com.forwardmeasure.authzen.AuthorizationDecision;
import com.forwardmeasure.authzen.AuthorizationDeniedException;
import com.forwardmeasure.authzen.AuthorizationRequest;
import com.forwardmeasure.authzen.AuthorizationService;
import com.forwardmeasure.core.identifiers.TenantId;
import com.forwardmeasure.dataprocessing.api.Backend;
import com.forwardmeasure.dataprocessing.api.DeliverySemantics;
import com.forwardmeasure.dataprocessing.api.ErrorPolicy;
import com.forwardmeasure.dataprocessing.api.ExecutionMode;
import com.forwardmeasure.dataprocessing.api.LaunchRequest;
import com.forwardmeasure.dataprocessing.api.PipelineSpec;
import com.forwardmeasure.dataprocessing.api.RunAccepted;
import com.forwardmeasure.dataprocessing.api.RunState;
import com.forwardmeasure.dataprocessing.api.RunStatus;
import com.forwardmeasure.dataprocessing.api.SecretResolver;
import com.forwardmeasure.dataprocessing.connectors.jdbc.FdpJdbcBindings;
import com.forwardmeasure.dataprocessing.launcher.PipelineLaunchService;
import com.forwardmeasure.dataprocessing.launcher.PipelineRunDispatcher;
import com.forwardmeasure.dataprocessing.launcher.jpa.entity.PipelineRunEntity;
import com.forwardmeasure.dataprocessing.launcher.jpa.repository.PipelineRunRepository;
import com.forwardmeasure.dataprocessing.migrations.FdpMigrationsMain;
import com.forwardmeasure.dataprocessing.planner.FdpExecutionPlan;
import com.forwardmeasure.dataprocessing.planner.FdpPlanner;
import com.forwardmeasure.dataprocessing.runtime.flink.FdpFlinkRuntime;
import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.beam.sdk.PipelineResult;
import org.hibernate.jpa.HibernatePersistenceConfiguration;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Deep Testcontainers PostgreSQL integration test (zero Mockito, zero H2):
 *
 * <ol>
 *   <li>Runs greenfield Liquibase {@code db/changelog/fdp-changelog.yaml} against real PostgreSQL
 *   <li>Exercises {@link PipelineRunRepository} ({@code AbstractAuditedEntityRepository} + Criteria
 *       API over static metamodel {@code PipelineRunEntity_}) and {@link PipelineLaunchService}:
 *       202 admit, idempotent replay, 409 conflict on changed digest, tenant isolation, and cancel
 *   <li>Exercises Beam {@code JdbcIO} on Flink 2.2.1 with {@link SecretResolver} (no inline
 *       passwords)
 * </ol>
 */
@Testcontainers(disabledWithoutDocker = true)
class PostgresLauncherJpaAndJdbcIT {

  @Container
  static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17-alpine");

  private static final String SIMPLE_YAML =
      """
      pipeline:
        transforms:
          - type: Create
            name: Seed
            config:
              elements:
                - {id: "001", country: "GB"}
      """;

  @Test
  void runsLiquibaseAndVerifiesJpaRepositoryIdempotencyConflictAndTenantIsolation()
      throws Exception {
    // Run production administrator runner twice on dedicated 'fdp' schema (idempotent + role
    // rotation)
    FdpMigrationsMain.migrateAsAdministrator(
        POSTGRES.getJdbcUrl(),
        POSTGRES.getUsername(),
        POSTGRES.getPassword(),
        "fdp",
        "fdp-test-pw-1",
        "fdp");
    FdpMigrationsMain.migrateAsAdministrator(
        POSTGRES.getJdbcUrl(),
        POSTGRES.getUsername(),
        POSTGRES.getPassword(),
        "fdp",
        "fdp-test-pw-2",
        "fdp");

    // Verify DB-level CHECK constraints reject invalid mode, invalid state, and non-SHA256 digest
    try (Connection conn =
            DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        Statement st = conn.createStatement()) {
      String validDigest = "a".repeat(64);
      assertThrows(
          SQLException.class,
          () ->
              st.execute(
                  "INSERT INTO fdp.pipeline_run (id, version, uuid, tenant_id, correlation_id,"
                      + " pipeline_name, execution_mode, spec_digest, state, created_at,"
                      + " updated_at) VALUES (901, 0, gen_random_uuid(), 't', 'c1', 'p',"
                      + " 'BATCH_INVALID', '"
                      + validDigest
                      + "', 'ACCEPTED', now(), now())"));
      assertThrows(
          SQLException.class,
          () ->
              st.execute(
                  "INSERT INTO fdp.pipeline_run (id, version, uuid, tenant_id, correlation_id,"
                      + " pipeline_name, execution_mode, spec_digest, state, created_at,"
                      + " updated_at) VALUES (902, 0, gen_random_uuid(), 't', 'c2', 'p', 'BOUNDED',"
                      + " 'not-a-sha256', 'ACCEPTED', now(), now())"));
      assertThrows(
          SQLException.class,
          () ->
              st.execute(
                  "INSERT INTO fdp.pipeline_run (id, version, uuid, tenant_id, correlation_id,"
                      + " pipeline_name, execution_mode, spec_digest, state, created_at,"
                      + " updated_at) VALUES (903, 0, gen_random_uuid(), 't', 'c3', 'p', 'BOUNDED',"
                      + " '"
                      + validDigest
                      + "', 'BOGUS_STATE', now(), now())"));
    }

    EntityManagerFactory emf =
        new HibernatePersistenceConfiguration("fdp-test")
            .managedClass(PipelineRunEntity.class)
            .jdbcUrl(POSTGRES.getJdbcUrl())
            .jdbcCredentials(POSTGRES.getUsername(), POSTGRES.getPassword())
            .jdbcDriver("org.postgresql.Driver")
            .property("hibernate.default_schema", "fdp")
            .property("hibernate.hbm2ddl.auto", "validate")
            .createEntityManagerFactory();

    try (emf) {
      EntityManager em = emf.createEntityManager();
      try {
        PipelineRunRepository repo = new PipelineRunRepository();
        repo.bindPersistenceContext(em);
        TenantId idA = new TenantId(java.util.UUID.randomUUID());
        TenantId idB = new TenantId(java.util.UUID.randomUUID());
        ActiveOrganization tenantA =
            new ActiveOrganization(idA, "org-a", "actor-a", java.util.Set.of("operator"));
        ActiveOrganization tenantB =
            new ActiveOrganization(idB, "org-b", "actor-b", java.util.Set.of("operator"));
        ActiveOrganization unprivileged =
            new ActiveOrganization(idA, "org-a", "guest-a", java.util.Set.of("viewer"));
        // Real in-memory AuthorizationService implementation (zero Mockito)
        AuthorizationService authz =
            new AuthorizationService() {
              @Override
              public AuthorizationDecision evaluate(AuthorizationRequest req) {
                boolean allowed = req.organization().organizationRoles().contains("operator");
                return new AuthorizationDecision(
                    allowed,
                    req.correlationId(),
                    Map.of("reason", allowed ? "role=operator" : "missing operator role"));
              }

              @Override
              public List<AuthorizationDecision> evaluateBatch(List<AuthorizationRequest> reqs) {
                return reqs.stream().map(this::evaluate).toList();
              }
            };
        PipelineLaunchService service = new PipelineLaunchService(new FdpPlanner(), repo, authz);

        // Mismatched tenant_id in body rejected before admission
        PipelineSpec wrongBodyTenant =
            new PipelineSpec(
                FdpPlanner.API_VERSION,
                "customers",
                "other-tenant",
                ExecutionMode.BOUNDED,
                DeliverySemantics.AT_LEAST_ONCE,
                new ErrorPolicy("dlq", 0.01, true),
                2,
                SIMPLE_YAML,
                Backend.AUTO);
        assertThrows(
            IllegalArgumentException.class,
            () -> service.admit(tenantA, new LaunchRequest("corr-wrong-tenant", wrongBodyTenant)));

        PipelineSpec specV1 =
            new PipelineSpec(
                FdpPlanner.API_VERSION,
                "customers",
                idA.value().toString(),
                ExecutionMode.BOUNDED,
                DeliverySemantics.AT_LEAST_ONCE,
                new ErrorPolicy("dlq", 0.01, true),
                2,
                SIMPLE_YAML,
                Backend.AUTO);

        // AuthZEN denial enforced before touching database
        assertThrows(
            AuthorizationDeniedException.class,
            () -> service.admit(unprivileged, new LaunchRequest("corr-denied", specV1)));

        // Admit
        em.getTransaction().begin();
        RunAccepted first = service.admit(tenantA, new LaunchRequest("corr-1", specV1));
        em.getTransaction().commit();
        assertFalse(first.replayed());
        assertEquals(RunState.ACCEPTED, first.state());

        // Durable executable snapshot persisted
        var persisted =
            repo.findByTenantAndUuid(
                    idA.value().toString(), java.util.UUID.fromString(first.runId()))
                .orElseThrow();
        assertTrue(persisted.getPipelineYaml().contains("Seed"));
        assertEquals(64, persisted.getRequestFingerprint().length());

        // Idempotent replay with same request fingerprint
        em.getTransaction().begin();
        RunAccepted replay = service.admit(tenantA, new LaunchRequest("corr-1", specV1));
        em.getTransaction().commit();
        assertTrue(replay.replayed());
        assertEquals(first.runId(), replay.runId());

        // Different request fingerprint under same correlation ID -> 409 Conflict exception
        PipelineSpec specV2 =
            new PipelineSpec(
                FdpPlanner.API_VERSION,
                "customers",
                idA.value().toString(),
                ExecutionMode.BOUNDED,
                DeliverySemantics.AT_LEAST_ONCE,
                new ErrorPolicy("dlq", 0.01, true),
                4,
                SIMPLE_YAML,
                Backend.AUTO);
        em.getTransaction().begin();
        assertThrows(
            PipelineLaunchService.CorrelationIdReusedException.class,
            () -> service.admit(tenantA, new LaunchRequest("corr-1", specV2)));
        em.getTransaction().rollback();

        // Tenant isolation: tenant-b cannot read tenant-a's run
        em.getTransaction().begin();
        Optional<RunStatus> wrongTenant = service.status(tenantB, first.runId());
        assertTrue(wrongTenant.isEmpty());
        Optional<RunStatus> rightTenant = service.status(tenantA, first.runId());
        assertTrue(rightTenant.isPresent());
        assertEquals("customers", rightTenant.get().pipelineName());

        // Cancel before dispatch transitions directly to CANCELLED
        assertTrue(service.cancel(tenantA, first.runId()));
        em.getTransaction().commit();

        em.clear();
        Optional<RunStatus> afterCancel = service.status(tenantA, first.runId());
        assertEquals(RunState.CANCELLED, afterCancel.orElseThrow().state());

        // Cancel after dispatch transitions to CANCEL_REQUESTED (never lies about stopped worker)
        em.getTransaction().begin();
        RunAccepted second = service.admit(tenantA, new LaunchRequest("corr-2", specV1));
        var secondEntity =
            repo.findByTenantAndUuid(
                    idA.value().toString(), java.util.UUID.fromString(second.runId()))
                .orElseThrow();
        secondEntity.recordDispatched("Job", "fdp-job-2", "uid-2", "job-2");
        assertTrue(service.cancel(tenantA, second.runId()));
        em.getTransaction().commit();
        em.clear();
        assertEquals(
            RunState.CANCEL_REQUESTED,
            service.status(tenantA, second.runId()).orElseThrow().state());

        // Dispatcher loop: dispatches PENDING (keeps state=ACCEPTED until observed RUNNING)
        // and confirms CANCEL_REQUESTED only once cluster controller confirms stop.
        em.getTransaction().begin();
        RunAccepted third = service.admit(tenantA, new LaunchRequest("corr-3", specV1));
        em.getTransaction().commit();
        em.clear();

        boolean[] stopConfirmed = {false};
        PipelineRunDispatcher dispatcher =
            new PipelineRunDispatcher(
                repo,
                new PipelineRunDispatcher.ClusterDispatchPort() {
                  @Override
                  public PipelineRunDispatcher.DispatchReceipt dispatch(PipelineRunEntity run) {
                    return new PipelineRunDispatcher.DispatchReceipt(
                        "DataPipeline", "fdp-" + run.getUuid(), "uid-" + run.getUuid(), "ext-1");
                  }

                  @Override
                  public boolean requestStop(PipelineRunEntity run) {
                    return stopConfirmed[0];
                  }
                });

        em.getTransaction().begin();
        int handledFirst = dispatcher.reconcileOnce(10);
        em.getTransaction().commit();
        em.clear();
        assertEquals(1, handledFirst);
        var thirdAfterDispatch =
            repo.findByTenantAndUuid(
                    idA.value().toString(), java.util.UUID.fromString(third.runId()))
                .orElseThrow();
        assertEquals(
            PipelineRunEntity.DispatchState.DISPATCHED, thirdAfterDispatch.getDispatchState());
        assertEquals(RunState.ACCEPTED, thirdAfterDispatch.getState());
        assertEquals("DataPipeline", thirdAfterDispatch.getChildKind());
        assertEquals("ext-1", thirdAfterDispatch.getExternalJobId());
        assertEquals(
            RunState.CANCEL_REQUESTED,
            repo.findByTenantAndUuid(
                    idA.value().toString(), java.util.UUID.fromString(second.runId()))
                .orElseThrow()
                .getState());

        // Once cluster confirms termination, CANCEL_REQUESTED transitions to CANCELLED/STOPPED
        stopConfirmed[0] = true;
        em.getTransaction().begin();
        int handledSecond = dispatcher.reconcileOnce(10);
        em.getTransaction().commit();
        em.clear();
        assertEquals(1, handledSecond);
        var secondAfterStop =
            repo.findByTenantAndUuid(
                    idA.value().toString(), java.util.UUID.fromString(second.runId()))
                .orElseThrow();
        assertEquals(RunState.CANCELLED, secondAfterStop.getState());
        assertEquals(PipelineRunEntity.DispatchState.STOPPED, secondAfterStop.getDispatchState());
      } finally {
        em.close();
      }
    }
  }

  @Test
  void writesRowsToPostgresViaBeamJdbcIoOnFlink22UsingSecretRef() throws Exception {
    try (Connection conn =
            DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        Statement st = conn.createStatement()) {
      st.execute("CREATE TABLE fdp_ext_items (id VARCHAR(32) PRIMARY KEY, country VARCHAR(16))");
    }

    String yaml =
        """
        pipeline:
          transforms:
            - type: Create
              name: Events
              config:
                elements:
                  - {id: "001", country: "GB"}
                  - {id: "002", country: "CA"}
            - type: WriteToJdbc
              name: Sink
              input: Events
              config:
                jdbc_url: "%s"
                username: "%s"
                password: "secret://tenant-a/pg-password"
                statement: "INSERT INTO fdp_ext_items (id, country) VALUES (?, ?)"
                columns: [id, country]
        """
            .formatted(POSTGRES.getJdbcUrl(), POSTGRES.getUsername());

    PipelineSpec spec =
        new PipelineSpec(
            FdpPlanner.API_VERSION,
            "jdbc-ext-write",
            "tenant-a",
            ExecutionMode.BOUNDED,
            DeliverySemantics.AT_LEAST_ONCE,
            new ErrorPolicy("dlq", 0.0, true),
            1,
            yaml,
            Backend.AUTO);

    FdpExecutionPlan plan = new FdpPlanner().plan(spec);
    SecretResolver secrets =
        SecretResolver.fromMap(Map.of("secret://tenant-a/pg-password", POSTGRES.getPassword()));
    PipelineResult res = FdpFlinkRuntime.run(plan, FdpJdbcBindings.all(secrets), "[local]", 5_000L);
    assertEquals(PipelineResult.State.DONE, res.waitUntilFinish());

    List<String> loaded = new ArrayList<>();
    try (Connection conn =
            DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        Statement st = conn.createStatement();
        ResultSet rs = st.executeQuery("SELECT id, country FROM fdp_ext_items ORDER BY id")) {
      while (rs.next()) {
        loaded.add(rs.getString(1) + "=" + rs.getString(2));
      }
    }
    assertEquals(List.of("001=GB", "002=CA"), loaded);
  }
}
