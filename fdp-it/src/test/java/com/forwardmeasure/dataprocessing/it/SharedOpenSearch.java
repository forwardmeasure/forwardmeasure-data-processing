package com.forwardmeasure.dataprocessing.it;

import org.opensearch.testcontainers.OpenSearchContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * JVM-wide shared {@code forwardmeasure/opensearch:3.10.1} container for {@code fdp-it} OpenSearch
 * integration tests. Each test class uses a distinct index name so tests stay isolated while paying
 * OpenSearch startup cost once per JVM instead of per class.
 */
final class SharedOpenSearch {
  private static OpenSearchContainer<?> instance;

  private SharedOpenSearch() {}

  static synchronized String httpHostAddress() {
    if (instance == null) {
      OpenSearchContainer<?> started =
          new OpenSearchContainer<>(
                  DockerImageName.parse("forwardmeasure/opensearch:3.10.1")
                      .asCompatibleSubstituteFor("opensearchproject/opensearch"))
              .withEnv("DISABLE_SECURITY_PLUGIN", "true");
      started.start();
      Runtime.getRuntime()
          .addShutdownHook(
              new Thread(
                  () -> {
                    try {
                      started.close();
                    } catch (RuntimeException ignored) {
                      // Ryuk reaps on exit.
                    }
                  },
                  "fdp-it-shared-opensearch-shutdown"));
      instance = started;
    }
    return instance.getHttpHostAddress();
  }
}
