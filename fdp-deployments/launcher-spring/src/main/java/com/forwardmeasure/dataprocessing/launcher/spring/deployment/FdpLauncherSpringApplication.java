package com.forwardmeasure.dataprocessing.launcher.spring.deployment;

import com.forwardmeasure.dataprocessing.launcher.spring.SpringFdpBindingsConfiguration;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;

/** Bootable Spring Boot launcher hosting the shared {@code fdp-launcher} JAX-RS API. */
@SpringBootApplication
@Import(SpringFdpBindingsConfiguration.class)
public class FdpLauncherSpringApplication {

  public static void main(String[] args) {
    SpringApplication.run(FdpLauncherSpringApplication.class, args);
  }
}
