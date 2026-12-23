# Critique of `forwardmeasure-data-processing/docs/architecture-and-review-guide.md`

Reviewed 22 Dec 2026 against `develop` at 7c9c591 (the document's own commit; code at 9546603). Every main
source file (about 4,400 lines), the POMs, the tests and their latest reports, the uncommitted helmfile
and the published chart tag were read. Paths are relative to `forwardmeasure-data-processing/`.

## Verdict

The document describes a working, tested, deployable product. The code is a set of components that
pass tests in an embedded local Flink, joined by nothing that runs them in a cluster:

- The launcher records a row and never starts anything.
- The operator creates a Job or FlinkDeployment that is never told which pipeline to run.
- No runner image or entry point exists anywhere in the repo.
- CEP is not reachable from a pipeline.
- The plan-time schema pinning that the document calls its headline feature is switched off in both
  production paths.

"Complete greenfield implementation" is not true.

## 1. Nothing runs in a cluster (blocking)

1. **The launcher only writes a database row.** `PipelineLaunchService.admit` plans, persists an
   ACCEPTED row (`PipelineLaunchService.java:110`) and returns 202. It creates no `DataPipeline`, no Job,
   nothing.
   - No code ever moves a run to RUNNING, SUCCEEDED or FAILED.
   - Cancel only sets the row to CANCELLED (`:150`); nothing is stopped.
   - The chart grants the launcher a Role to create `datapipelines`, but the code never uses it.
2. **The operator's workloads carry no pipeline.** `Fabric8WorkloadApplier` gives the Job container only
   three environment variables (`FDP_PULSAR_SERVICE_URL`, `FDP_PARALLELISM`, `FDP_LOWERING_BACKEND`,
   `Fabric8WorkloadApplier.java:106`): no YAML, no plan, no ConfigMap, no args.
   - The FlinkDeployment's `job` block has no `jarURI` or entry class (`:144`), which the Flink
     Kubernetes Operator needs to start a job.
3. **There is no runner.** The default image is `docker.io/forwardmeasure/fdp-flink-runner:0.1.0-SNAPSHOT`,
   but nothing in the repo builds a runner image or has a `main` that reads a plan and calls
   `FdpFlinkRuntime.run`. `FdpFlinkRuntime.run` and `FdpSparkRuntime.run` are called only from tests.
4. **CEP is unreachable.** `FdpCompiler.compile` throws for any plan containing `DetectPattern`
   (`FdpCompiler.java:26`), and nothing maps a `DetectPattern` node's config to `CepRuleSpec`.
   - Both compilers are called only from `FdpCepIT`.
   - `CepRuleSpec` is not a general rule model either. It is one hard-coded rule, "N small transactions
     then a cross-border one" (`minSmallEvents`, `minAmount`, `crossBorderField`).
5. **Schema pinning is off in production.** All three framework bindings and the operator construct
   `new FdpPlanner()` with no `SchemaResolver` (`QuarkusFdpBindings.java:31`,
   `SpringFdpBindingsConfiguration.java:38`, `MicronautFdpBindingsFactory.java:66`,
   `DataPipelineOperatorMain.java:52`).
   - `resolveNodeSchemas` returns at once when the resolver is null (`FdpPlanner.java:126`), so no schema
     digest is folded into `specDigest` outside tests.
6. **No production secret resolution exists.** The only `SecretResolver` is `SecretResolver.fromMap`,
   used only by tests. Nothing reads Kubernetes secrets, Vault or files.
7. **Two of the three launchers have no datasource.** Only Quarkus maps `FDP_DB_JDBC_URL`.
   - Spring's `application.properties` and Micronaut's `application.yml` have no datasource settings,
     although the chart passes the same variables to all three.
   - No test boots any launcher; the only framework test is `MicronautSerdeMetadataTest`.
8. **The migration schema and the launcher's schema differ.** Migrations default to schema `fdp`
   (`FDP_DB_SCHEMA`), but the Quarkus launcher's URL sets no `currentSchema`. This is unverified
   against a running launcher, because none has been run.

## 2. Claims in the document that the code contradicts

| Document says | Code |
|---|---|
| §1.5: input data URL, input schema URL and output schema URL are "resolved at plan time" | The data URL is never resolved at plan time. The schema URLs are resolved only when a `SchemaResolver` is passed, which no production path does (1.5). |
| §4.1: digests pinned "so remote schema drift is explicit"; workers never refetch | `ValidateJsonSchema` and `WriteToOpenSearch` fetch the schema again at graph construction (`FdpCoreBindings.resolveValidationSchema`, `FdpOpenSearchBindings.resolveOutputSchemaJson`) and validate against whatever comes back, not the pinned content. |
| §1.4 and §3: everything else (Azure Blob/ADLS/Event Hubs/Service Bus, S3, GCS, SFTP, MQ, Parquet, Avro, BSON…) goes through Camel | The Camel module has only `camel-direct`, `camel-seda` and `camel-file`. The default allowlist excludes every Azure, AWS and Google scheme. `http`, `https`, `sftp`, `ftp`, `jms`, `rabbitmq`, `kafka` and `pulsar` are allowlisted, but none has a component on the classpath. In practice only `file:` works. |
| §1.2 and §3: a Spark 4.2.1 batch runtime | No test runs a Spark pipeline. `WorldCheckAndCustomerMasterIT` calls only `FdpSparkRuntime.optionsFor`. |
| §6: "Phase 2 CEP lives in fdp-cep", with planner guardrails | Not wired (1.4). The guardrails check YAML that can never execute. `within` is checked only for being non-blank; `"forever"` passes. |
| §7: operator dispatches BOUNDED to a Job and CONTINUOUS to a FlinkDeployment, with status | It applies empty workloads (1.2). It sets `phase: Ready` right after apply (`DataPipelineReconciler.java:67`) and never reads Job or FlinkDeployment status. |
| §2: "Single version source of truth" | FDP pins its own versions, and some differ from the platform's: Jackson 2.22.3 vs 2.21.x, JUnit 6.1.3 vs 6.0.3. The platform rule is that versions are pinned at the platform. |
| §2: Java 17 "for broad runtime compatibility" | It depends on platform 1.1.0 jars compiled for Java 25 (class version 69), so it cannot run on Java 17. |
| §2: contract-first OpenAPI with generated JAX-RS contract (§17) | `generateApis` is `false` (`fdp-api/pom.xml:88`). `PipelineRunResource` is hand-written and implements no generated interface. The spec declares no `securitySchemes` and no 401, 403 or 503 responses, though the resource returns all three. `Problem` is an empty placeholder schema. |
| §3 and the NormalizeFields javadoc: rules `trim`, `upper`, `lower`, `default_if_blank` | `default_if_blank` throws "Unsupported normalize rule" (`FdpCoreBindings.java:638`). The error comes per row at run time, not at plan time. |
| §4.4: "Zero driver buffering" (worker-side Camel streaming) | True only for `ReadFromCamel`'s fast path. `ReadDelimitedFile`, the files connector, still calls `Files.readAllLines` and `Create.of(rows)` at graph construction (`FdpFileBindings.java:70`, `:105`), so the whole file goes into the job graph. Camel's general path still reads the whole body into one string (`FdpCamelBindings.java:249`). |
| §1.5: payloads validated against OpenSearch mappings with `dynamic: strict` before `_bulk` | The mapping check catches undeclared fields and object or nested shape only. It never checks types: a string in an `integer` or `date` field passes and fails at `_bulk`. For a single nested object it drops the parent's `strict` (`JsonSchemaValidatorSupport.java:95`), while the array branch keeps it. |
| `FdpEnvelope` carries binary "without lossy double-encoding" | `payload` is a `String`. `FdpEnvelope` is used nowhere. |
| Header and §8: "full `mvn verify` green"; "18 Testcontainers ITs"; "12 test classes (18+ tests)" | The last full run was at dbcbcf4, per the document's own footnote. The latest reports show 22 tests in 13 classes, all passing. Six classes (13 tests) use containers. `FdpOperatorReconcilerIT` uses no Kubernetes; its applier is a lambda that appends to a list. |
| `DeliverySemantics.EXACTLY_ONCE`, which is also the CR default | Only Flink's checkpointing mode is set. None of the sinks is transactional (OpenSearch `_bulk`, synchronous Pulsar `send`, JdbcIO, Camel `requestBody`). `ErrorPolicy.max_error_ratio` is read nowhere. |
| §7: chart "validated with … `publish_charts.sh --dry-run`" | Tag `forwardmeasure-data-processing-helm-chart-v0.1.1` is on origin, created 22 Dec at 17:34. |

## 3. Defects beyond the document's own list

**Security**
- **`ReadFromCamel` can read any file on the worker.** The `file:` scheme is allowlisted with no root
  confinement, so a pipeline can read
  `/var/run/secrets/kubernetes.io/serviceaccount/token` or anything else on the worker. Allowlisted
  `http` would add SSRF from workers once a component is added. `ReadDelimitedFile` confines paths;
  Camel doesn't.
- **Credentials are serialized into the job graph in two more connectors** besides the Camel one the
  document notes:
  - JDBC resolves the password at graph construction into `DataSourceConfiguration`
    (`FdpJdbcBindings.java:62`, `:101`).
  - OpenSearch builds the Basic `authHeader` and stores it as a field of the serialized `BulkWriteDoFn`
    (`FdpOpenSearchBindings.java:109`, `:357`).
- **Literal credentials are accepted.** OpenSearch takes a literal username, password or CA
  (`resolveOptionalSecret` passes non-`secret://` values through). `SchemaResolver` uses a non-ref
  `schema_auth_secret` directly as the bearer token (`SchemaResolver.java:165`).
- **The inline-secret check is easy to get past.** It matches exact key names only (`FdpPlanner.java:35`),
  recurses into objects but not arrays (`:155`), and ignores non-text values. So secrets get through
  inside `pre_steps` lists, in Camel URI query strings (`?password=…`), in JDBC URL parameters and under
  `schema_auth_secret`.
- **No tenant check in the operator.** Any user who can create a CR can set any `tenantId`; nothing
  checks it against the namespace.

**Correctness**
- **Changing a pipeline leaves the old one running.** The target name embeds the digest, and no
  `ownerReferences` are set or old targets deleted. So after a spec change the old CONTINUOUS
  FlinkDeployment keeps running beside the new one and processes the same data twice. Old Jobs are never
  cleaned up. `FdpOperatorReconcilerIT` asserts the drift path without noticing this.
- **The operator gives up on transient errors.** Any `RuntimeException`, including a transient API
  error, marks the CR `Invalid` with no retry.
- **Launcher idempotency races.** It does find-then-insert (`PipelineLaunchService.java:92`); two
  concurrent requests with one correlation id hit the unique constraint and get a 500. It also fetches
  schemas over HTTP while holding the `@Transactional` database transaction (once a resolver is wired).
- **The launcher trusts the tenant in the body.** `PipelineSpec.tenant_id` comes from the body and goes
  into the digest and Flink job name, but is never checked against the caller's organization.
- **`ReadFromCamel` silently truncates and loses data:**
  - `max_records` defaults to 1000 (`FdpCamelBindings.java:100`).
  - A 500 ms poll that returns nothing ends the read.
  - When `max_records` is reached mid-file, `doneUoW` commits the exchange. Without `noop=true`,
    Camel's file consumer then moves the file, and the unread rows are lost.
  - The source is a single reader with no checkpoint, so a bundle retry re-reads (duplicates) or finds
    the file gone (loss). The parity test sets `max_records: 50` for a 4-row file.
- **`WriteToCamel` throws away its `post_steps` result** (`FdpCamelBindings.java:454`).
- **Type conversion fails or corrupts silently.** `payloadToRow` turns `"abc"` into 0 for INT64 or INT32
  (`asLong`/`asInt`), and puts `""` into a missing non-nullable non-string field, which then fails at
  `Row.build`. JDBC reads every column as a string, `""` for null, whatever the declared type.
- **Pulsar, the "default backbone", is the weakest connector:**
  - It writes a home-made `key=value` text body and parses `=` back out on read.
  - It sends synchronously, one message at a time.
  - It has no authentication or TLS settings.
  - Its bounded read opens a new client and reads from `earliest` for every element.
- **Dead-letter records are not one shape, and some aren't valid JSON.** They are hand-concatenated
  strings that replace `"` but not backslashes or control characters. Elsewhere they are raw exception
  messages (`FdpCoreBindings.java:588`). `failed_record` is Beam's `Row.toString()`, not JSON. The
  generated `ErrorRecord` model exists and is unused.
- **`jsonl_split` never checks that a line is JSON** before joining lines into an array string.

**Performance**
- **Work is redone for every row.** jq compile plus builtin load, Saxon `newTransformer`, a new
  `ObjectMapper` (`PayloadTransformStep.java:166`, `:201`), and parse plus compile of the JSON Schema
  (`JsonSchemaValidatorSupport.java:32`). OpenSearch pre-flight repeats the schema work for every
  document.
- **`_bulk` batches by count only** (default 100), with no byte cap. HTTP ≥300 fails the bundle. A
  per-item 429 goes to the dead-letter output as if permanent.
- **Every sink makes one blocking call per element.** Pulsar `send`, Camel `requestBody`.

## 4. Platform standards

- **Not on the platform build:** no parent POM, groupId `io.github.forwardmeasure`, its own version pins,
  Java 17.
- **Depends on `apache-beam-yaml-java 0.1.0-SNAPSHOT`**, a sibling repo built locally.
- **JSON rules broken:**
  - `new ObjectMapper()` in 6 main files.
  - `SpecDigest` canonicalizes with its own mapper, not `CanonicalJson`. `ResolvedSchema` hashes raw
    text, so a whitespace change counts as drift.
  - `Map<String, Object>` in `FdpCoreBindings`, `DataPipelineReconciler`, `Fabric8WorkloadApplier` and
    `FdpOpenSearchBindings`. The operator builds an untyped manifest map only to rebuild it with typed
    builders.
  - Dead-letter JSON is hand-built instead of using the generated `ErrorRecord`.
- **Testcontainers used directly**, not through `forwardmeasure-testcontainers`. Container tests are
  `disabledWithoutDocker = true`, so they skip silently where there is no Docker.
- **An ASF licence header on a ForwardMeasure file** (`fdp-changelog.xml`). The repo's LICENSE is
  Apache 2.0.

## 5. The document's own section 9, checked

- **Confirmed:**
  - A.1 (per-row compilation).
  - A.2 (no retry, no byte cap).
  - A.3 (string-built error JSON).
  - A.4 (split on the delimiter, so quoted fields break).
  - A.5 (four-country lookup).
  - B.1, partly: no host allowlist, no size cap, no URL-encoding of Apicurio path segments.
  - B.2 (Camel secrets in the job graph). The same problem is also in JDBC and OpenSearch.
  - B.3 (`index_settings_file` reads any path, `FdpOpenSearchBindings.java:333`).
  - C.1 (`schema_auth_secret`), which is worse than stated (§3).
  - C.2 (a broken schema sends every record to the dead-letter output).
  - C.3 (§3).
  - C.4: data loss, per §3.
  - D.1 (hardcoded resources, read-only root with no writable `/tmp`, no status, no owner references).
- **Wrong:** B.1's redirect concern. JDK `HttpClient` defaults to `Redirect.NEVER`, and the resolver
  doesn't change that (`SchemaResolver.java:59`). A 302 comes back as non-200 and fails.
- **Not verified by me:** B.4 (whether Saxon's secure-processing mode blocks `doc()` and
  `unparsed-text`).
- **Missing from section 9 entirely:** everything in §1, which matters more than the whole list.

## 6. What holds up

- The 336-line OpenSearch settings fixture is byte-identical to FDS's.
- The persistence layer follows the rules: Criteria over `PipelineRunEntity_`, an `AuditedEntity` base,
  CHECK constraints in Liquibase.
- AuthZEN is called on every launcher operation.
- The Problem type is the platform's shared one. It lives in `forwardmeasure-platform-api-contracts`
  under a historical `openworkflow` package name.
- `fdp-api.yaml` has no vendor extensions.
- The CEP NFA test does run a real Flink CEP pattern, though outside any pipeline.
