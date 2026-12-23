package com.forwardmeasure.dataprocessing.launcher.micronaut;

import io.micronaut.core.annotation.Introspected;
import jakarta.persistence.Entity;

/** Compile-time entity introspection for Micronaut Hibernate JPA. */
@Introspected(
    packages = "com.forwardmeasure.dataprocessing.launcher.jpa.entity",
    includedAnnotations = Entity.class)
public interface MicronautLauncherEntityIntrospection {}
