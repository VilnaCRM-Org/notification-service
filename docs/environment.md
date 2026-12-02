# Environment variables

This is the reference of every variable the template reads: the service settings, the compose and Make variables, and the two test seeds. Each row names the default, the consumer and the name the PHP service template used (empty when there was none). The document-drift check (`make docs-check`, rule 5) keeps this file equal to the sources: the help of `service serve` and `service healthcheck`, the variables of the four compose files, the names in `.env` and `.env.test`, the variables the `Makefile` and its fragments declare with `?=`, and the keys of `[env]` in `.cargo/config.toml`.

A service that adds variables for its own adapters adds their rows here. The sync never overwrites this file.

## Service settings

"Required" means the command fails with exit status 2 when the variable is missing. A duration is one or more numbers, each with a unit: `h`, `m` (minutes), `s`, `ms`, `us` or `ns`, or a long name such as `min` or `seconds`, the largest unit first, for example `500ms`, `2s`, `1m` or `1m30s`; `0` alone stands for zero, and units of days and longer are refused.

| Name | Type | Default | Required | Consumer | PHP name |
| --- | --- | --- | --- | --- | --- |
| `APP_ENV` | `dev`, `test` or `prod` | `prod` | no | `service` (the GraphQL explorer is on in `dev` only); compose | `APP_ENV` |
| `APP_HOST` | IP address | `0.0.0.0` | no | `service serve`; `service healthcheck` (probes this address, or the loopback address when this one is `0.0.0.0` or `::`) | none (Caddy) |
| `APP_PORT` | integer 0 to 65535 (0 = any free port, for tests) | `8081` | no | `service serve`, `service healthcheck`; compose | listener `:8081` in the Caddyfile |
| `LOG_LEVEL` | `tracing` filter directives | `info` | no | `service serve` (the other commands write plain text) | none |
| `DATABASE_URL` | `postgres://` or `postgresql://` URL; carries the password, so it is never printed or logged (a rejected value is not echoed) | unset (the notification history is disabled) | no for `serve` and `check-config` (unset or blank disables the history); yes for `migrate`, `migrate revert` | `service` (the PostgreSQL pool of the notification history, built lazily: a node starts while the database is down or when none is configured, [ADR 0030](adr/0030-notification-history-is-stored-in-valkey-cluster.md)); `#[sqlx::test]`; compose | none |
| `VALKEY_URLS` | comma-separated seed URLs of the Valkey Cluster, all `redis://` or all `rediss://`; may carry a user and password, so it is never printed or logged | unset (the notification history is disabled) | no | compose files and `.env` (the cluster of `make ensure-valkey` for the tests on the host, `valkey-1` to `valkey-3` inside the compose network, [ADR 0030](adr/0030-notification-history-is-stored-in-valkey-cluster.md)); the history reads it from story 2.3 of the plan | none |
| `DATABASE_MAX_CONNECTIONS` | integer 1 to 100 | `10` | no | `service` (the upper bound of open connections) | none |
| `DATABASE_ACQUIRE_TIMEOUT` | duration | `2s` | no | `service` (how long a caller waits for a free connection) | none |
| `DATABASE_STATEMENT_TIMEOUT` | duration, `1ms` to `24d` (`0`, a value below `1ms` and a value above `24d` are rejected, because PostgreSQL reads 0 as no limit and refuses more than about 24.8 days) | `5s` | no | `service` (the `statement_timeout` of every connection), including `service migrate` | none |
| `HEALTH_PROBE_TIMEOUT` | duration | `3s` | no | `service` | none |
| `HTTP_REQUEST_TIMEOUT` | duration | `10s` | no | `service` | none |
| `HTTP_MAX_BODY_BYTES` | integer 1 024 to 10 485 760 | `65536` | no | `service` | none |
| `SHUTDOWN_GRACE_PERIOD` | duration, longer than `STREAM_KEEP_ALIVE` (a value that is not longer is an invalid configuration, exit status 2) | `30s` | no | `service` (the time the in-flight requests and streams get to finish after a termination signal; the orchestrator's termination timeout must exceed it, see the shutdown sequence in `docs/operations.md`) | none |
| `EVENT_TYPES` | comma-separated event type names, 1 to 1 000 distinct names, each 1 to 128 characters matching `^[a-z][a-z0-9]*([._-][a-z0-9]+)*$`; no empty value or entry; a repeated name counts once | unset (an empty catalog) | no | `service` (the catalog of `GET /api/event-types`) | none |
| `KAFKA_BOOTSTRAP_SERVERS` | comma-separated `host:port`, 1 to 16 entries; host a DNS name, an IPv4 address or a bracketed IPv6 address; port 1 to 65 535; no empty entry | none | yes for `serve`, `check-config` | `service`; compose (`docker-compose.yml` sets `kafka:9092` in the `app` container, `docker-compose.prod.yml` requires it from the environment); `.env` holds `localhost:9095`, the host listener of the local broker that `make ensure-kafka` publishes | none |
| `KAFKA_TOPIC` | Kafka topic name: 1 to 249 characters of `A-Z a-z 0-9 . _ -`, not `.` or `..` | `notifications` | no | `service` (the topic of the events) | none |
| `KAFKA_SECURITY_PROTOCOL` | `plaintext`, `ssl`, `sasl_plaintext` or `sasl_ssl` | `plaintext` | no | `service`; TLS verifies the broker against the public root certificates the client ships, or against `KAFKA_TLS_CA_FILE` when that is set | none |
| `KAFKA_SASL_MECHANISM` | `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512` | unset | yes with `sasl_plaintext` or `sasl_ssl`; must be unset otherwise | `service` | none |
| `KAFKA_SASL_USERNAME` | text, not empty | unset | yes with `sasl_plaintext` or `sasl_ssl`; must be unset otherwise | `service` | none |
| `KAFKA_SASL_PASSWORD` | secret text, not empty; never logged or printed | unset | yes with `sasl_plaintext` or `sasl_ssl`; must be unset otherwise | `service` | none |
| `KAFKA_TLS_CA_FILE` | path of a PEM file with one or more CA certificates; never printed | unset (the public root certificates) | no; allowed only with `ssl` or `sasl_ssl` | `service` (the certificate authorities that the certificate of a broker must chain to, instead of the public roots, for example the Strimzi cluster CA mounted from its secret; the file is read again at every new Kafka connection, so a replaced file needs no restart) | none |
| `KAFKA_CLIENT_ID` | text, 1 to 128 characters | `notification-service` | no | `service` (the client id of every Kafka connection of the node) | none |
| `KAFKA_REQUEST_TIMEOUT` | duration, `1s` to `30s` | `3s` | no | `service` (the request time-out of the client and the base of the time-out of every broker call) | none |
| `KAFKA_CONNECT_TIMEOUT` | duration, `100ms` to `30s`, not longer than `KAFKA_REQUEST_TIMEOUT` | `2s` | no | `service` (the connect time-out of the client) | none |
| `KAFKA_FETCH_MAX_WAIT` | duration, `50ms` to `5s` | `500ms` | no | `service` (the long-poll wait of the tail) | none |
| `KAFKA_RETRY_DELAY` | duration, `100ms` to `1m` | `1s` | no | `service` (the pause after a failed round of the tail, and of the history consumer and sweep, which are supervised apart from the tail) | none |
| `EVENT_MAX_DATA_BYTES` | integer 1 to 1 048 576 | `65536` | no | `service` (the size limit of a record value) | none |
| `EVENT_WINDOW_MAX_EVENTS` | integer 1 to 10 000 000 | `100000` (the production reference `docker-compose.prod.yml` defaults to `20000`) | no | `service` (events in the memory window); compose | none |
| `EVENT_WINDOW_MAX_BYTES` | integer 2 097 152 to 17 179 869 184 | `67108864` (64 MiB; the production reference `docker-compose.prod.yml` defaults to `16777216`, 16 MiB, so the window stays small against its 256M memory limit) | no | `service` (bytes in the memory window); compose | none |
| `EVENT_WINDOW_START_EVENTS` | integer 0 to 10 000 000 | `100000` (the production reference `docker-compose.prod.yml` defaults to `20000`) | no | `service` (offsets below the end of the topic read at start); compose | none |
| `EVENT_REPLAY_MAX_EVENTS` | integer 1 to 100 000 000 | `1000000` | no | `service` (offsets below the tail a replay may reach) | none |
| `EVENT_REPLAY_PERMITS` | integer 1 to 64 | `4` | no | `service` (concurrent replay reads and Kafka replay connections of a node) | none |
| `EVENT_TAIL_STALE_AFTER` | duration, `1s` to `5m` | `10s` | no | `service` (the age at which the readiness probe of the event stream fails) | none |
| `SUBSCRIBER_BUFFER` | integer 1 to 65 536 | `256` | no | `service` (queued events per subscriber) | none |
| `MAX_SUBSCRIBERS` | integer 1 to 1 000 000 | `100000` (the production reference `docker-compose.prod.yml` defaults to `5000`) | no | `service` (the subscriber cap of a node); compose | none |
| `STREAM_KEEP_ALIVE` | duration, `1s` to `5m` | `15s` | no | `service` (keep-alive, WebSocket ping, send bound and write deadline of the streams) | none |
| `HISTORY_CONSUMER_GROUP` | Kafka consumer group name: 1 to 255 characters of `A-Z a-z 0-9 . _ -` | `notification-history` | no | `service` (the consumer group in which the history reads `KAFKA_TOPIC`; a new group starts at the earliest retained offset, and one partition means one active member while the other nodes stand by; used only while `DATABASE_URL` is set, but validated always) | none |
| `HISTORY_BATCH_MAX_RECORDS` | integer 1 to 10 000 | `500` | no | `service` (the most records one round of the history consumer reads and stores in one transaction; the offsets are committed after the transaction) | none |
| `HISTORY_EVENT_TYPES` | comma-separated entries `<type>` or `<type>:<member>+<member>`; a type is an event type name, listed once; a member is a name matching `^[a-z][A-Za-z0-9]{0,63}$`; blanks around an entry and an empty entry are ignored | unset (the history stores nothing) | no | `service` (the types the history stores and, for each, the members of `data` that become the parameters of a notification; any other member is dropped; the registry `event-types.yaml` carries the same list under `history`, and `make check-event-types` checks a configured value against it; `notification.unread-count` is never stored) | none |
| `HISTORY_RETENTION_DAYS` | integer 1 to 3 650 | `90` | no | `service` (how long a notification is kept: a record older than the period is not stored and the sweep removes the stored ones) | none |
| `HISTORY_SWEEP_INTERVAL` | duration, `1m` to `24h` | `1h` | no | `service` (the time between two retention sweeps; a sweep runs at start-up too, and after a failed one the node waits `KAFKA_RETRY_DELAY`) | none |
| `HISTORY_SWEEP_BATCH` | integer 1 to 100 000 | `1000` | no | `service` (the most rows one delete statement of the sweep removes; a sweep repeats the statement, with a pause of 100 ms, until one removes fewer) | none |
| `CORS_ALLOWED_ORIGINS` | exactly `*`, or comma-separated origins as a browser sends them: scheme `http` or `https`, a host, an optional port, lower case, nothing else; `*` inside a list and an empty entry are invalid | unset (no other origin: no CORS header, and a WebSocket handshake with an `Origin` header is refused) | no | `service` (the CORS layer of the HTTP routes and the origin check of the WebSocket handshake) | none |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | base URL of an OTLP/HTTP collector: `http` or `https`, a host, no credentials, query or fragment, at most 2 048 characters; the node appends `/v1/traces` | unset (no traces are exported and no exporter is built) | no | `service` (the trace export; see [Tracing](operations.md#tracing)) | none |
| `OTEL_TRACES_SAMPLER_ARG` | number from 0 to 1 | `1` | no | `service` (the share of the traces this node starts that is exported; a trace that a producer or the gateway started follows their decision, as the sampler `parentbased_traceidratio` does; checked also while `OTEL_EXPORTER_OTLP_ENDPOINT` is unset) | none |

**The wait of `migrate`.** `service migrate` and `service migrate revert` take the flag `--wait-timeout` (a duration, default `30s`; it has no environment variable): they try to open a connection once per second until it elapses and then fail with exit status 1. The other commands do not read it.

**No variable for scoped subscriptions.** The `userId` and `projectId` of a subscription and of an event ([ADR 0025](adr/0025-scoped-subscriptions.md)) have no setting: the bounds are fixed (1 to 128 characters of `A-Z a-z 0-9 . _ : -`), and a scoped event adds the bytes of its ids to what it costs in `EVENT_WINDOW_MAX_BYTES`. The service does not check who may subscribe for a scope; the API gateway does, and the pods must be reachable only from it (see [The edge proxy](operations.md#the-edge-proxy)).

Cross-field rules checked at start-up: `HTTP_REQUEST_TIMEOUT > HEALTH_PROBE_TIMEOUT`. `KAFKA_CONNECT_TIMEOUT` is not longer than `KAFKA_REQUEST_TIMEOUT`; the three `KAFKA_SASL_*` variables are each required when `KAFKA_SECURITY_PROTOCOL` is `sasl_plaintext` or `sasl_ssl` and must be unset otherwise; `KAFKA_TLS_CA_FILE` must be unset unless `KAFKA_SECURITY_PROTOCOL` is `ssl` or `sasl_ssl`, and must name a file the service can read that holds at least one PEM certificate (`check-config` and `serve` check this at start-up and read the file; they open no connection). The rules between variables are reported after the problems of single variables. A configuration problem never prints the value of a variable.

## Compose and local stack

| Name | Type | Default | Required | Consumer | PHP name |
| --- | --- | --- | --- | --- | --- |
| `DB_VERSION` | string | `16` | no | compose (the tag of the `postgres` image of the `database` service) | none |
| `DB_HOST` | host name | `localhost` | no | `.env` interpolation of `DATABASE_URL`; compose sets `database` inside containers | none |
| `DB_PORT` | integer | `5432` | no | compose (the host port of `database`, published by `docker-compose.database-host.yml`, which `make ensure-database` reads and `make start` does not); `.env` interpolation of `DATABASE_URL`; compose sets `5432`, the port inside the compose network, in the `app` and `migrate` containers | none |
| `DB_NAME` | string | `app` | no | compose; `.env` interpolation of `DATABASE_URL` (the test URL appends `_test`) | none |
| `DB_USER` | string | `app` | no | compose; `.env` interpolation of `DATABASE_URL` | none |
| `DB_PASSWORD` | string | `local-dev-only` | no | compose; `.env` interpolation of `DATABASE_URL` | none |
| `STRUCTURIZR_PORT` | integer | `8080` | no | compose | `STRUCTURIZR_PORT` |
| `KAFKA_TLS_TEST_DIR` | directory | `$(CURDIR)/target/kafka-tls` from `make/service.mk` (absolute, so that a test run in a copy of the tree, as cargo-mutants makes, finds it); `/app/target/kafka-tls` in the development container (`docker-compose.override.yml`) | no | the integration tests (not the service): where the TLS test broker's setup service wrote `ca.pem` and `other-ca.pem` | none |
| `KAFKA_TLS_TEST_PASSWORD` | string | `local-dev-only` from `make/service.mk` | no | the integration tests and the TLS test broker (not the service): the password of the SCRAM-SHA-512 user `notification-service` that the broker's health check in `docker-compose.yml` creates; a local-only value | none |
| `KAFKA_TLS_TEST_BOOTSTRAP_SERVERS` | `host:port` | `localhost:9097` in `.env`; `kafka-tls:9096` in the development container (`docker-compose.override.yml`) | no | the integration tests (not the service): the SASL_SSL listener of the TLS test broker `kafka-tls`, whose certificate a private authority signed, started by `make ensure-kafka`; the tests read the authority from `target/kafka-tls/ca.pem` | none |
| `GITHUB_TOKEN` | token | unset | no | compose: the source of the build secret `github_token` of the development image; raises the rate limit of the tool downloads | none |

## Test seeds

The two seeds are test settings, not service settings. Cargo passes them to every test process from `[env]` of `.cargo/config.toml`, and a value set by the caller wins. `make` forwards both into the development container. The third row is a build setting from the same `[env]` table.

| Name | Type | Default | Required | Consumer | PHP name |
| --- | --- | --- | --- | --- | --- |
| `TEST_SEED` | unsigned 64-bit integer | `20261110`, the seed recorded in `.cargo/config.toml` | no | `test_support::seed::TestRng` | none (the PHP data was unseeded) |
| `PROPTEST_RNG_SEED` | unsigned 64-bit integer | `20261110`, recorded in `.cargo/config.toml` | no | property tests (`proptest` reads it) | none |
| `SWAGGER_UI_DOWNLOAD_URL` | `vendored-only` | `vendored-only` from `.cargo/config.toml` | no | the build script of `utoipa-swagger-ui`: with the `vendored` feature it uses the embedded assets and ignores the value; without the feature the build stops instead of downloading Swagger UI (FR8) | none |

## Make variables

Every variable a caller may set, except `PROJECT_NAME` (see below the table), is declared with `?=` in the `Makefile` or in one of its two fragments, so the caller's value always wins. Pass them on the command line (`make start BUILD_IMAGE=0`) or through the environment. `TEST_SEED` and `PROPTEST_RNG_SEED` are not Make variables; see the seeds above.

| Name | Default | Consumer | PHP name |
| --- | --- | --- | --- |
| `COMPOSE_PROJECT_NAME` | `$(PROJECT_NAME)`; a value set by the caller is kept | exported to Compose | none |
| `RUN_IN_CONTAINER` | empty | `1` or `true`: targets of class TOOL run in the `app` container | none |
| `CI` | from the environment | non-empty: native mode is forced, `COMPOSE_PROFILES` defaults to empty and `CARGO_BUILD_WARNINGS=deny` is exported | `CI` |
| `IN_DEV_CONTAINER` | from the environment (`1` in the `app` container of the development environment) | native mode is forced; `ensure-deps` and `ensure-kafka` start nothing | none |
| `CARGO_BUILD_WARNINGS` | `deny` when `CI` is set and inside `make ci`; otherwise from the environment | Cargo's `build.warnings`; unset again for cargo-mutants | none |
| `DOCKER` | `docker` | exported; container engine command, also used by the scripts | `DOCKER` |
| `DOCKER_COMPOSE` | `docker compose` | exported; Compose command, also used by the scripts | `DOCKER_COMPOSE` |
| `HOST_UID` | `$(shell id -u)` | exported; user of the development container and of `docker run` tools | none |
| `HOST_GID` | `$(shell id -g)` | exported; group of the development container and of `docker run` tools | none |
| `COMPOSE_PROFILES` | `docs` (empty when `CI` is set) | exported; `docs` starts the Structurizr viewer | none |
| `APP_IMAGE` | `$(PROJECT_NAME)-app:prod` | exported; image name used by the compose files | none |
| `DEV_IMAGE` | `$(PROJECT_NAME)-app:dev` | exported; image name used by the compose files | none |
| `BUILD_IMAGE` | `1` | exported; `0`: `start`, `build-prod-image` and the isolated-environment wrapper use images that are already built and pass `--no-build` | none |
| `DEPS` | `kafka` | compose services that `start-deps` starts | none |
| `base_ref` | `origin/main` | base of `validate-configuration`, `openapi-diff`, `graphql-diff` and `mutation-tests-diff` | `base_ref` |
| `CONFIG_CHANGE_APPROVED` | empty | `true` waives the approval of a protected-configuration change (set by CI from the label) | none |
| `BREAKING_CHANGE_APPROVED` | empty | `true` waives the approval of a breaking API change (set by CI from the label) | none |
| `LOAD_TEST_PROJECT` | `$(PROJECT_NAME)-load` | exported; compose project of the isolated production-image environment | none |
| `LOAD_TEST_APP_PORT` | `18081` | exported; host port of the service in that environment | none |
| `SCHEMATHESIS_URL` | `http://localhost:$(LOAD_TEST_APP_PORT)` | target of Schemathesis; when the caller sets it nothing is started | `SCHEMATHESIS_URL` |
| `scenario` | empty | parameter of `execute-load-tests-script` and `k8s-load-tests` (passed as `-s`) | `scenario` |
| `runSmoke` | `true` | parameter of `execute-load-tests-script` | `runSmoke` |
| `runAverage` | `true` | parameter of `execute-load-tests-script` | `runAverage` |
| `runStress` | `true` | parameter of `execute-load-tests-script` | `runStress` |
| `runSpike` | `true` | parameter of `execute-load-tests-script` | `runSpike` |
| `profile` | empty (`smoke` applies) | `k8s-load-tests`, passed as `-p` | none |
| `namespace` | empty (the namespace of the kubectl context) | `k8s-load-tests`, passed as `-n` | none |
| `api_host` | empty (`notification-service` applies) | `k8s-load-tests`, passed as `-H` | none |
| `api_port` | empty (`8081` applies) | `k8s-load-tests`, passed as `-P` | none |
| `remote_write_url` | empty (no export) | `k8s-load-tests`, passed as `-r` | none |
| `job_timeout` | empty (900 seconds apply) | `k8s-load-tests`, passed as `-t` | none |
| `keep_job` | empty (the Job is deleted) | `k8s-load-tests`; `true` passes `-k` | none |
| `group` | empty | parameter of `new-context` | none |
| `context` | empty | parameter of `new-context` | none |
| `MUTANTS_SHARD` | empty | `k/n`: adds `--shard k/n` to `mutation-tests` and `mutation-tests-diff` | none |
| `MUTANTS_IN_PLACE` | empty | set by CI only: exactly `1` adds `--in-place` to `mutation-tests` and `mutation-tests-diff`, so cargo-mutants builds in the checkout and reuses the restored `target/` (NFR40); any other value adds nothing. Leave it unset locally: in place, cargo-mutants rewrites source files of the working tree while it runs | none |
| `ARCH_ARGS` | empty | test hook of the negative Bats tests (`architecture`) | none |
| `DENY_ARGS` | empty | test hook of the negative Bats tests (`check-security`) | none |
| `BATS_PATH` | `tests/CLI/bats` | test hook: the suite `bats` runs | none |
| `BATS_ARGS` | empty | extra arguments of `bats`, for example a tag filter | none |
| `DOCKERFILES` | `Dockerfile` | test hook: the files `lint-docker` checks | none |
| `HELM_CHART_DIR` | `deploy/helm/notification-service` | the chart that `validate-helm-chart` checks; the negative tests point it at a copy | none |
| `HELM_EXAMPLES_DIR` | `deploy/strimzi` | the directory of Strimzi manifests that `validate-helm-chart` checks with kubeconform | none |
| `IMAGE_TO_SCAN` | empty | test hook: the image `image-scan` scans instead of the production image | none |
| `OPENAPI_DIFF_IMAGE` | the pinned oasdiff image | overrides the image of `openapi-diff`; the PHP variable name is kept | `OPENAPI_DIFF_IMAGE` |
| `CI_STAGES` | the seven stages of `make ci` | stages run by `ci`; lets Bats test the aggregate without running it | none |
| `BMALPH_PLATFORM` | `claude-code` | parameter of the bmalph targets (`claude-code` or `codex`) | none |
| `BMALPH_DRY_RUN` | `false` | `true`: the bmalph targets preview without changing files | none |

Four names that the `Makefile` computes are not rows of the table, because the drift check keeps the table equal to the `?=` declarations. `PROJECT_NAME` is the Compose project name and the prefix of the image names: the caller's `COMPOSE_PROJECT_NAME` when set, else the checkout directory name, lower-cased with characters outside `a-z0-9_-` replaced by `-`; a value from the command line or the environment wins. `EXEC` is the prefix of every class TOOL command: empty, or `docker compose exec -T --user <uid>:<gid> -e … app`; it is computed and not meant to be set. `EXEC_ENV` lists the variables that `EXEC` forwards into the container (`TEST_SEED PROPTEST_RNG_SEED CONFIG_CHANGE_APPROVED CARGO_BUILD_WARNINGS`). `TEST_ENV` is the prefix of commands that need the test configuration (`scripts/with-env.sh .env .env.test --`; see "Committed environment files").
`K8S_LOAD_RESULTS_DIR` is read by `tests/Load/k8s/run-k8s-load-test.sh` only, so it is not a row either. It is the directory that the log of a `make k8s-load-tests` run is written to; the default is `tests/Load/results/k8s`.

## PHP-to-Rust name mapping

| PHP name | Rust name | Note |
| --- | --- | --- |
| `APP_ENV`, `STRUCTURIZR_PORT` | same names | kept |

PHP variables that are not carried over: `APP_SECRET`, `EMAIL_QUEUE_NAME`, `MESSENGER_TRANSPORT_DSN`, `CADDY_MERCURE_JWT_SECRET`, `SERVER_NAME`, `APP_RUNTIME_HTTP_ENV`, `XDEBUG_MODE`, `KERNEL_CLASS`, `PANTHER_*`, `SYMFONY_DEPRECATIONS_HELPER`, `LOAD_TEST_CONFIG`, `HTTP_PORT`, `HTTPS_PORT`, `HTTP3_PORT`, the variables of the SQS client and `LOCALSTACK_PORT`. `DB_VERSION`, `DB_PORT`, `DB_NAME`, `DB_USER` and `DB_PASSWORD` are carried over for the notification history database ([ADR 0030](adr/0030-notification-history-is-stored-in-valkey-cluster.md)), and `DB_URL` is `DATABASE_URL`. The delivery path has no database ([ADR 0020](adr/0020-postgresql-is-removed.md)) and the service has no message queue ([ADR 0023](adr/0023-sqs-is-removed.md)), and the framework, the mail queue, Mercure, the Caddy server and the PHP debugger have no counterpart in the Rust service.

## Committed environment files

`.env` and `.env.test` are tracked and are not git-ignored. They hold placeholders for the local compose stack only: nothing in them is a secret, and a value must never be reused outside a developer machine.

- `.env` holds the development defaults, for the compose stack and for `cargo run -p service -- serve`.
- `.env.test` holds only the values that differ from `.env` (`APP_ENV=test` and `LOG_LEVEL=warn`), so each value is defined in one place. It is always read after `.env`.
- `${NAME}` references are resolved by the service (`dotenvy`), by Docker Compose and by `scripts/with-env.sh`, and in all three a value already present in the process environment wins. That is how the same file works on a host and inside a container: `.env` names the host listener of the broker (`localhost:9095`), and compose sets `KAFKA_BOOTSTRAP_SERVERS=kafka:9092`, the in-network listener, in the `app` container.
- The test targets run with the variables of `.env` and then of `.env.test` exported (`scripts/with-env.sh .env .env.test --`); a variable the caller has already set overrides both. The `Makefile` includes neither file.
- `scripts/with-env.sh` reads a value like the service and Compose do, for the forms the three read the same way: `NAME=value`, a value in double quotes (`\"`, `\\` and `\n` are unescaped) or in single quotes (literal), and an inline comment after whitespace (`NAME=value # comment`). It refuses with status 2 the forms they read differently: an unquoted value that holds whitespace, a quote or a backslash, a `$` that does not start `${NAME}`, an unknown escape, a quote that does not close on its line, and a comment right after the `=`. Write such a value in quotes.
- Sourcing a file in a shell (`set -a; . ./.env`) overrides the caller's values and must not be used.
- The production image contains no env file. Supply every required variable at run time: `KAFKA_BOOTSTRAP_SERVERS` has no default; `DATABASE_URL` is optional (without it the notification history is disabled).
