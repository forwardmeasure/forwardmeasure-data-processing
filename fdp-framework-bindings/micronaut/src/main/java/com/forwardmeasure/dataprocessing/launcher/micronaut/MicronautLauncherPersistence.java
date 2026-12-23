package com.forwardmeasure.dataprocessing.launcher.micronaut;

import io.micronaut.context.annotation.Import;

/**
 * Imports the precompiled {@code fdp-launcher-jpa} repository bean into Micronaut's compile-time
 * bean context (mirrors {@code forwardmeasure-data-streaming}).
 */
@Import(packages = "com.forwardmeasure.dataprocessing.launcher.jpa.repository")
final class MicronautLauncherPersistence {
  private MicronautLauncherPersistence() {}
}
