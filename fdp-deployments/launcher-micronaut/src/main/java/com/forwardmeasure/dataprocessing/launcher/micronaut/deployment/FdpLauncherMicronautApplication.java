package com.forwardmeasure.dataprocessing.launcher.micronaut.deployment;

import io.micronaut.runtime.Micronaut;

/** Bootable Micronaut launcher hosting the shared {@code fdp-launcher} JAX-RS API. */
public final class FdpLauncherMicronautApplication {

  private FdpLauncherMicronautApplication() {}

  public static void main(String[] args) {
    Micronaut.run(FdpLauncherMicronautApplication.class, args);
  }
}
