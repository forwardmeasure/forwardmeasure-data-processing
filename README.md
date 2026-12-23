# forwardmeasure-data-processing

Kube-native, contract-first unified **batch, streaming, and CEP** platform built on **Apache Beam**, **`apache-beam-yaml-java`**, **Apache Flink 2.2**, and **Apache Pulsar** — replacing legacy `forwardmeasure-data-streaming`'s 2×2×2 Pekko/KafkaStreams/Spark matrix.

## Engineering Standards Followed (`forwardmeasure-platform/docs/technical-vision.md`)

- **Contract-first OpenAPI 3.1 (§17):** `fdp-api` generates immutable Java records using `openapi-generator-maven-plugin` + `forwardmeasure-platform-api-contracts` templates (`modelsAsRecords=true`), reusing shared RFC 9457 `Problem` (`com.forwardmeasure.openworkflow.common.model.Problem`).
- **Persistence (§18):** `fdp-launcher-jpa` uses `forwardmeasure-jpa-core` (`AuditedEntity`, `AbstractAuditedEntityRepository`) and **JPA Criteria API over Hibernate static metamodels (`PipelineRunEntity_`)** with greenfield **Liquibase** migrations — zero hand-written JPQL/HQL strings and zero native SQL.
- **No Mockito, no H2 (§23):** Banned transitively via `maven-enforcer-plugin` (along with Python-delegating `beam-sdks-java-extensions-yaml`).
- **AuthZEN (§16.1):** `fdp-launcher` enforces `forwardmeasure-authzen-api` (`ActiveOrganizationProvider`, `AuthorizationService`) on every launch/read/cancel/validate endpoint, mapping `401`/`403`/`503` to shared RFC 9457 `Problem` payloads.
- **Single version source of truth:** Zero version numbers in child POMs; all versions live in root `pom.xml`.
- **Zero checked-in generated code.**

## Modules (28 reactor projects)

| Module | Responsibility |
|---|---|
| `fdp-bom` | Consumer Bill of Materials |
| `fdp-api` | Contract-first OpenAPI 3.1 generated immutable records + shared RFC 9457 `Problem` builders + `SecretRef` / `SpecDigest` / `FdpEnvelope` / `SchemaResolver` (`file://`, `classpath://`, `http(s)://`, `apicurio://` v3) |
| `fdp-planner` | Pure-Java planner via `apache-beam-yaml-java` (`secret://` enforcement, plan-time schema resolution pinned into `specDigest`, CEP `within` / `max_states_per_key` guardrails) |
| `fdp-compiler` | Beam compilation + `NormalizeFields` + `ValidateContract` + `TransformPayload` (`jq` 1.7 / Saxon XSLT 3.0 / `delimited_to_json` / `jsonl_split` + 1-to-N fan-out) + `ValidateJsonSchema` (Draft 2020-12/7 & OpenSearch `dynamic: strict`) |
| `fdp-connectors` | Aggregator POM for isolated connector modules (cloud/storage/formats such as Azure, S3, GCS, SFTP, Parquet go through Camel): |
| `fdp-connectors/fdp-connectors-files` | `ReadDelimitedFile` (`duplicate_headers: first_wins` + path allowlist) wrapping `beam-yaml-bindings-files` |
| `fdp-connectors/fdp-connectors-pulsar` | **Default backbone:** `ReadFromPulsar` (`PulsarIO` + `PulsarBoundedReadDoFn`) & `WriteToPulsar` (`pulsar-client`) |
| `fdp-connectors/fdp-connectors-kafka` | **Opt-in, isolated:** reuses `beam-yaml-bindings-kafka` (`KafkaIO`, zero Kafka Streams) |
| `fdp-connectors/fdp-connectors-jdbc` | External user-configured JDBC source/sink (`JdbcIO`, requires `SecretRef`) |
| `fdp-connectors/fdp-connectors-opensearch` | Specialized OpenSearch sink on JDK `HttpClient` (`output_schema_url`, `ensureIndex`, pre-flight `dynamic: strict` validation, nested JSON `payload_field`, private-CA TLS, `_bulk`, idempotent `_id`, DLQ) |
| `fdp-connectors/fdp-connectors-camel` | **Opt-in generic Camel micro-routes** (`pre_steps -> endpoint -> post_steps`, shared `PayloadTransformStep`, 1-to-N fan-out, `charset`, scheme allowlist, `secret://`) |
| `fdp-cep` | Phase 2 native Flink 2.2 CEP: `MatchRecognizeSqlCompiler` (default) + `FlinkCepNfaCompiler` (`flink-cep`) |
| `fdp-runtime-flink` | Single unified Flink 2.2.1 runner host for `BOUNDED` and `CONTINUOUS` modes |
| `fdp-runtime-spark` | Optional Spark 4.2.1 batch runner host (`SparkRunner`, rejects `CONTINUOUS` & CEP nodes) |
| `fdp-operator` | Kube-native `DataPipeline` CRD + `DataPipelineReconciler` + `Fabric8WorkloadApplier` (SSA) + `DataPipelineOperatorMain` (`/q/health/*`) |
| `fdp-launcher-jpa` | `PipelineRunEntity`, `PipelineRunRepository` (`Criteria` + `PipelineRunEntity_`), Liquibase changelog |
| `fdp-migrations` | Standalone cloud-neutral Liquibase migration runner (`FdpMigrationsMain`) |
| `fdp-launcher` | Framework-neutral `PipelineLaunchService` + AuthZEN (`DataProcessingAuthorizationAction`) + JAX-RS `PipelineRunResource` |
| `fdp-framework-bindings` | Aggregator POM for thin multi-framework DI/CDI bindings (§20) + AuthZEN producers: |
| `fdp-framework-bindings/quarkus` | `fdp-launcher-quarkus-bindings` (`@ApplicationScoped` + `@UnlessBuildProfile("test")` AuthZEN + `quarkus-security`) |
| `fdp-framework-bindings/spring` | `fdp-launcher-spring-bindings` (`@Configuration` + `@ComponentScan` + `@Lazy` AuthZEN + `spring-security`) |
| `fdp-framework-bindings/micronaut` | `fdp-launcher-micronaut-bindings` (`@Factory` + `@Introspected`/`@SerdeImport` + `MicronautPipelineRunResource` + AuthZEN + serde tests) |
| `fdp-deployments` | Aggregator POM for bootable launcher leaves (enforces zero Flink/Spark engine JARs on launcher classpath): |
| `fdp-deployments/launcher-quarkus` | Bootable Quarkus launcher (`quarkus-rest-jackson`, `quarkus-smallrye-health`) |
| `fdp-deployments/launcher-spring` | Bootable Spring Boot launcher (`spring-boot-starter-jersey`, `spring-boot-starter-actuator`) |
| `fdp-deployments/launcher-micronaut` | Bootable Micronaut launcher (`micronaut-http-server-netty`, `micronaut-jaxrs-server`, `micronaut-serde-jackson`) |
| `fdp-it` | Deep Testcontainers ITs (Pulsar, PostgreSQL + Liquibase + Hibernate, Kafka opt-in, OpenSearch 3.10.1 3-URL nested ingestion, Camel micro-routes + mix-and-match formats, `SchemaResolver`, Flink 2.2, CEP, Operator) |

## Quickstart

```bash
# Compile full reactor (production + test sources, generates OpenAPI records & JPA metamodel)
./mvnw -B -ntp test-compile

# Full build + Testcontainers integration verification
./mvnw -B -ntp verify
```
