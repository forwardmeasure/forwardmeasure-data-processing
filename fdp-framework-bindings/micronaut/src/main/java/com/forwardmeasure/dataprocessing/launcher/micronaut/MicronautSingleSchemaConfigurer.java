package com.forwardmeasure.dataprocessing.launcher.micronaut;

import com.forwardmeasure.jpa.micronaut.ForwardMeasureJpaFactory;
import io.micronaut.configuration.hibernate.jpa.conf.serviceregistry.builder.configures.StandardServiceRegistryBuilderConfigurer;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Replaces;
import jakarta.inject.Singleton;

/**
 * Disables {@code forwardmeasure-jpa-micronaut}'s per-tenant database router so the FDP launcher
 * writes directly to its single {@code fdp} schema datasource (matching Quarkus and Spring Boot).
 */
@Factory
public class MicronautSingleSchemaConfigurer {

  @Singleton
  @Replaces(
      bean = StandardServiceRegistryBuilderConfigurer.class,
      factory = ForwardMeasureJpaFactory.class)
  StandardServiceRegistryBuilderConfigurer singleSchemaConfigurer() {
    return (jpaConfiguration, registryBuilder) -> {};
  }
}
