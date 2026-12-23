package com.forwardmeasure.dataprocessing.launcher.jpa.repository;

import com.forwardmeasure.dataprocessing.launcher.jpa.entity.PipelineRunEntity;
import com.forwardmeasure.dataprocessing.launcher.jpa.entity.PipelineRunEntity_;
import com.forwardmeasure.jpa.core.repository.AbstractAuditedEntityRepository;
import jakarta.inject.Singleton;
import jakarta.persistence.LockModeType;
import jakarta.persistence.criteria.CriteriaBuilder;
import jakarta.persistence.criteria.CriteriaQuery;
import jakarta.persistence.criteria.Root;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Tenant-confined repository built on {@link AbstractAuditedEntityRepository} using JPA Criteria
 * queries over the Hibernate static metamodel ({@link PipelineRunEntity_}). Zero hand-written
 * JPQL/HQL strings and zero native SQL (technical-vision §18).
 */
@Singleton
public class PipelineRunRepository
    extends AbstractAuditedEntityRepository<PipelineRunEntity, Long> {

  /** Finds a run strictly within {@code tenantId} by its idempotency {@code correlationId}. */
  public Optional<PipelineRunEntity> findByCorrelationId(String tenantId, String correlationId) {
    Objects.requireNonNull(tenantId, "tenantId");
    Objects.requireNonNull(correlationId, "correlationId");
    CriteriaBuilder cb = criteriaBuilder();
    CriteriaQuery<PipelineRunEntity> query = criteriaQuery();
    Root<PipelineRunEntity> root = root(query);
    query
        .select(root)
        .where(
            cb.and(
                cb.equal(root.get(PipelineRunEntity_.tenantId), tenantId),
                cb.equal(root.get(PipelineRunEntity_.correlationId), correlationId)));
    return entityManager().createQuery(query).getResultStream().findFirst();
  }

  /** Finds a run strictly within {@code tenantId} by its external {@code uuid}. */
  public Optional<PipelineRunEntity> findByTenantAndUuid(String tenantId, UUID uuid) {
    Objects.requireNonNull(tenantId, "tenantId");
    Objects.requireNonNull(uuid, "uuid");
    CriteriaBuilder cb = criteriaBuilder();
    CriteriaQuery<PipelineRunEntity> query = criteriaQuery();
    Root<PipelineRunEntity> root = root(query);
    query
        .select(root)
        .where(
            cb.and(
                cb.equal(root.get(PipelineRunEntity_.tenantId), tenantId),
                cb.equal(root.get(PipelineRunEntity_.uuid), uuid)));
    return entityManager().createQuery(query).getResultStream().findFirst();
  }

  /** Pessimistically locks an existing run for safe state transition. */
  public Optional<PipelineRunEntity> lockByTenantAndUuid(String tenantId, UUID uuid) {
    Objects.requireNonNull(tenantId, "tenantId");
    Objects.requireNonNull(uuid, "uuid");
    CriteriaBuilder cb = criteriaBuilder();
    CriteriaQuery<PipelineRunEntity> query = criteriaQuery();
    Root<PipelineRunEntity> root = root(query);
    query
        .select(root)
        .where(
            cb.and(
                cb.equal(root.get(PipelineRunEntity_.tenantId), tenantId),
                cb.equal(root.get(PipelineRunEntity_.uuid), uuid)));
    return entityManager()
        .createQuery(query)
        .setLockMode(LockModeType.PESSIMISTIC_WRITE)
        .getResultStream()
        .findFirst();
  }

  /** Lists durable runs awaiting initial dispatch to the Kubernetes operator/runner. */
  public List<PipelineRunEntity> findByDispatchState(
      PipelineRunEntity.DispatchState dispatchState, int limit) {
    Objects.requireNonNull(dispatchState, "dispatchState");
    CriteriaBuilder cb = criteriaBuilder();
    CriteriaQuery<PipelineRunEntity> query = criteriaQuery();
    Root<PipelineRunEntity> root = root(query);
    query
        .select(root)
        .where(cb.equal(root.get(PipelineRunEntity_.dispatchState), dispatchState))
        .orderBy(cb.asc(root.get(PipelineRunEntity_.id)));
    return entityManager().createQuery(query).setMaxResults(Math.max(1, limit)).getResultList();
  }
}
