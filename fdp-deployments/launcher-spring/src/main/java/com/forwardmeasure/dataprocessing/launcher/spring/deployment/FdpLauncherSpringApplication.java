package com.forwardmeasure.dataprocessing.launcher.spring.deployment;

import com.forwardmeasure.dataprocessing.launcher.spring.SpringFdpBindingsConfiguration;
import com.forwardmeasure.jpa.spring.ForwardMeasureJpaAutoConfiguration;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.AutoConfigurationPackage;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;

/** Bootable Spring Boot launcher hosting the shared {@code fdp-launcher} JAX-RS API. */
@SpringBootApplication(exclude = ForwardMeasureJpaAutoConfiguration.class)
@AutoConfigurationPackage(basePackages = "com.forwardmeasure.dataprocessing.launcher.jpa.entity")
@Import(SpringFdpBindingsConfiguration.class)
public class FdpLauncherSpringApplication {

  public static void main(String[] args) {
    SpringApplication.run(FdpLauncherSpringApplication.class, args);
  }
}
