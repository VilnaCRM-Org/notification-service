---
stepsCompleted: [autonomous-create-epics-stories]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/25
  - specs/25-org-e2e-suite/prd.md
  - specs/25-org-e2e-suite/architecture.md
date: 2026-12-07
author: bmad-autonomous-planning (create-epics-stories stage, plan iteration 1)
---

# Epics and Stories: org-wide end-to-end integration suite (issue #25)

This file cuts `architecture.md` into stories and adds no component. `FR-<n>` and `NFR-<n>` are the requirements of `prd.md`; `D<n>` are the decisions and `XR-<n>` the cross-repository dependencies of `architecture.md`. The stories build on `main` at 2eee93e (#16, #17, #18 merged; #24 is PR #57, not merged): the service, its contracts and the in-process suite `tests/e2e` stay as built unless a story changes them, and no story changes `crates/`.

**How the stories run.** A story is ready when the stories of its `Depends on` line are done. Stories that share a wave run only the stack-free targets of `## Constraints` part (b) of `architecture.md`. A serialized verify step after each wave runs `make.integration_tests`, `make.tests_with_coverage` and `make.e2e_tests` (which start the brokers and the Valkey Cluster through `ensure-deps`) when a story touched `tests/e2e/world.rs` or the wire module, and `make e2e-org` after the waves that add scenarios, where a Docker daemon is reachable; `make.setup_test_db` and `make.sqlx_prepare` read `not available: capability absent` and are skipped and reported. Each story is committed on its own through the hooks as `<type>(#25): story N.M <title>`. Each story is sized for one implementation session of one agent.

**Proof marks.** An acceptance criterion that ends with `[stack]` is proved only by running the org stack (a Docker daemon, a hosted runner); every other criterion is proved by unit tests, `docker compose config`, a linter or a document check, which the planning sandbox and any agent session can run (NFR-12, D22). A story's results name which criteria it proved and which `[stack]` ones are left to story 6.2.

**Rules for every story.**

- Every story carries its own tests to the repository bar: both sides of every bound, every error branch asserted, every await of a test inside `tokio::time::timeout`, paused tokio time wherever a timer is involved; the harness code is covered by `org_harness` and by tests against fakes, and no story leaves a stub behind (a module file that holds only its doc comment, pre-declared by story 1.3, is filled by the story that owns it).
- No `#[allow]`, `#[mutants::skip]`, `#[coverage(off)]`, coverage or mutation exclusion, lowered bar or protected edit. No story edits `architecture.toml`, `deny.toml`, `clippy.toml`, `.config/nextest.toml`, `.cargo/mutants.toml`, `make/gates.mk`, `make/tool-versions.mk`, `scripts/check-*.sh`, `.claude/settings.json`, `tests/CLI/bats/`, `tests/Load/utils/thresholdsBuilder.js` or a budget of `tests/Load/config.json.dist`; if a gate seems to need it, the story stops with an escalation that names the line and says it needs the label `approved-config-change`.
- No story changes a file under `crates/` or a contract snapshot under `.github/` (FR-24, NFR-6).
- A story never logs, reports or uploads a token, a key, the SCRAM password, a user id outside the scenario that made it, or message data (NFR-5).
- A story that edits a file of the template (`tests/e2e/Cargo.toml`, `tests/e2e/world.rs`, `tests/e2e/main.rs`) relies on story 1.3 having listed it in `.templatesyncignore`.
- A story that adds a make target adds its row to `docs/make-targets-service.md` in the same commit; a story that adds a workflow job adds it to `docs/repository-settings-service.md`.
- A pending scenario is never executed against the stack and never counted as passed (FR-15, NFR-4).

**Waves.**

| Wave | Stories |
| --- | --- |
| 1 | 1.1, 1.2, 1.3, 1.4 |
| 2 | 2.1 |
| 3 | 2.2, 2.3 |
| 4 | 2.4, 3.1 |
| 5 | 3.2 |
| 6 | 3.3, 4.1, 4.2, 4.3, 5.1 |
| 7 | 4.4, 4.5, 4.6 |
| 8 | 4.7, 4.8, 5.2, 5.3 |
| 9 | 6.1 |
| 10 | 6.2 |

> Assumption: stories of one wave touch disjoint files. Wave 1: 1.1 the ADR files; 1.2 `tests/e2e/wire/`, `tests/e2e/world.rs` and `tests/e2e/main.rs`; 1.3 `tests/e2e/Cargo.toml`, the module skeleton under `tests/e2e/org/` (every module file with its doc comment, `harness.rs`, `main.rs` declaring all modules, `steps/mod.rs` declaring `s1` to `s8`), `images.lock`, `pins.rs`, `scripts/e2e-org-pins.sh`, `.templatesyncignore`; 1.4 `event-types.yaml` and the generated table of `docs/producer-contract.md`. Wave 3: 2.2 `compose/service.yml`; 2.3 `compose/iam.yml` and `config/`. Wave 4: 2.4 `gateway_seed.rs`, `recorder.rs`, `routes/`; 3.1 `stack.rs` and `scripts/e2e-org.sh`. Wave 6: 3.3 `pending.rs`, `report.rs`, `pending.toml` and the hooks of `main.rs`; 4.1, 4.2 and 4.3 each their own feature file and `steps/s<n>.rs`; 5.1 `make/service.mk` and `docs/make-targets-service.md`. Wave 7 and 8: each scenario story owns its feature file and its steps file; 5.2 owns the workflow, `docs/repository-settings-service.md` and `.claude/rust-sdlc.yml`; 5.3 owns `compose/real-producers.yml`.

## Epic 1: Decision and foundations

### Story 1.1: ADR 0033 records the decisions of the suite

As a maintainer, I want the decisions written down, so that reviewers know why the suite is a feature-gated second target, why the gateway is built from a pinned source, why the recorder lives in the test process and how pending and stand-in results are kept honest.

**Acceptance Criteria:**

- **Given** `docs/adr/` on `main`, **When** `docs/adr/0033-org-wide-end-to-end-suite.md` is written (the number is the next free one at commit time; 0032 is #24's), **Then** it states D1 to D20 in the repository's ADR form (context, decision, consequences, rejected alternatives), names the sources of the research (api-gateway-service `8342051`, user-service `176f402`, core-service `8304100`) and says which scenarios run on day one and which are pending.
- **Given** `docs/adr/README.md`, **When** the row of the new ADR is added, **Then** `make docs-check` and `make lint-repo` pass and no link is broken.
- **Given** ADR 0019 (the TLS test broker), ADR 0025 (the trust rule of the principal headers) and ADR 0026 (the CA file), **When** the ADR is read, **Then** it says it builds on them and amends none, and it records that the broker has no authorizer so the Strimzi ACLs are out of scope.

**Depends on:** none

### Story 1.2: The wire clients are shared by both suites

As a maintainer of the harness, I want the SSE, WebSocket and GraphQL-over-SSE parsing in one module, so that the org suite reads frames exactly as the in-process suite does and neither copies the other.

**Acceptance Criteria:**

- **Given** `tests/e2e/world.rs` and its parts, **When** the types `SseEvent`, `StreamBlock`, `SseStream` and the frame, comment and block parsing are moved to `tests/e2e/wire/` with no change of behaviour, **Then** `tests/e2e/world.rs` uses them, `make e2e-tests` passes with the same scenario count and the same results, and `git diff --stat` shows no feature file changed.
- **Given** the module, **When** it is built as part of the `e2e` target and (later) of `e2e_org`, **Then** it depends on `tokio`, `tokio-tungstenite`, `serde_json` and `futures-util` only, holds no reference to `AppWorld`, `tower` or the service crates, and is documented.
- **Given** fake servers on a loopback socket, **When** the parsers read an SSE stream with comments, multi-line `data`, an `id` line and a split chunk boundary, a WebSocket text and close frame, and a GraphQL-over-SSE `next`/`complete` block sequence, **Then** each parsed value is asserted, including a stream that ends without `complete` and a frame split over two reads.
- **Given** the move, **When** the unit tests of the wire module run through `make unit-tests` or the target's own tests, **Then** they pass without a broker; the `make e2e-tests` run stays a [stack] criterion of the verify step.

**Depends on:** none

### Story 1.3: The org feature, the targets, the module skeleton and the pins

As a maintainer, I want the suite's targets, modules and pin rules in place before any stack code, so that every later story adds one file and the repository's gates never compile the suite by accident.

**Acceptance Criteria:**

- **Given** `tests/e2e/Cargo.toml`, **When** the feature `org` and the targets `e2e_org` (`harness = false`, `path = "org/main.rs"`) and `org_harness` (`path = "org/harness.rs"`), both with `required-features = ["org"]`, are added together with the dev-dependencies `toml`, `serde`, `uuid` and `clap` from the workspace table, **Then** `cargo test --locked -p e2e-tests --test e2e` still builds only the old target, `make unit-tests`, `make tests-with-coverage` and `make mutation-tests-diff` neither compile nor run the new targets, `cargo clippy --locked --workspace --all-targets --all-features -- -D warnings` passes, `Cargo.lock` gains no package and `architecture.toml`, `deny.toml` and the workspace manifest are unchanged.
- **Given** `tests/e2e/org/`, **When** the skeleton exists (`main.rs` and `harness.rs` declare the modules `pins`, `stack`, `recorder`, `gateway_seed`, `world`, `clients`, `producer`, `contract`, `pending`, `report` and `steps`; every module file holds its doc comment and nothing else; `steps/mod.rs` declares `s1` to `s8`), **Then** the feature-enabled build passes `make lint-code` and `make format-check` and the module list is the only shared file of the later stories.
- **Given** `tests/e2e/org/images.lock` and `pins.rs`, **When** the checker parses the lock and scans the `image:` lines of every file under `tests/e2e/org/compose/`, **Then** it rejects `latest`, a tag without a digest, a digest that is not `sha256:` plus 64 lower-case hex digits, a source commit that is not 40 hex digits, a `${ORG_E2E_*}` variable that the lock does not define, a lock entry that no compose file uses, and a duplicate entry, each with its own named test; it accepts the pinned references of `docker-compose.yml`.
- **Given** `scripts/e2e-org-pins.sh`, **When** `--bump <name>` runs against a lock entry, **Then** it prints the remote `main` commit of a source (through `git ls-remote`) or the digest of a tag (through `docker buildx imagetools inspect`), rewrites exactly one line of the lock and the `bumped` date, passes `shellcheck`, and contains no download by URL.
- **Given** `.templatesyncignore`, **When** the rows `tests/e2e/Cargo.toml`, `tests/e2e/world.rs`, `tests/e2e/main.rs` and `tests/e2e/wire/` are added, **Then** `make docs-check` passes and the file stays sorted as it was.

**Depends on:** none

### Story 1.4: The registry lists the types the pinned producers write

As a producer author and a gateway maintainer, I want the registry to name the account types that user-service writes, so that scenario 2 can check the contract and a rename in a producer is caught.

**Acceptance Criteria:**

- **Given** `event-types.yaml` and the types of `AccountNotificationFactory` of user-service `176f402`, **When** the seven types `user.account.password_changed`, `user.account.password_reset`, `user.account.email_changed`, `user.account.name_changed`, `user.account.two_factor_enabled`, `user.account.two_factor_disabled` and `user.account.all_sessions_revoked` are added (owner `user-service`, scope `user`, `data` an object with the required string `code` and, for the last, the members `params {reason, revokedCount}`; `history: { parameters: [code] }`), **Then** `make check-event-types` passes and the table between the markers of `docs/producer-contract.md` is the regenerated one.
- **Given** the registry change, **When** `cargo run --locked -p xtask --bin event-types -- value` prints the `EVENT_TYPES` and `HISTORY_EVENT_TYPES` values, **Then** each lists the new types, and a unit or existing test that compares a configured value with the registry still passes.
- **Given** the type `crm.broadcast`, **When** the story is reviewed, **Then** the description in the pull request records that issue #25 writes `{code: new_version}` while the schema requires `message`, and that the suite uses `{"message", "title", "level"}` (FR-7); the schema is not changed.
- **Given** the owners' proposal (user-service #526 and its architecture), **When** a type name differs from the issue text, **Then** the story's results say that the code won, name the maintainers' approval of the registry change as part of its review, and leave `crm.customer.*` unregistered with a pointer to XR-4.

**Depends on:** none

## Epic 2: The stack

### Story 2.1: A TLS and SCRAM Kafka for the whole chain

As the suite, I want one KRaft broker with TLS from a private CA and SCRAM users for every component, so that every connection of the chain is the production shape.

**Acceptance Criteria:**

- **Given** `tests/e2e/org/compose/base.yml` and `kafka.yml`, **When** `docker compose -p notification-org-e2e -f base.yml -f kafka.yml config --quiet` runs, **Then** it passes with the variables of the lock and the pin checker accepts every `image:` line (the broker and the setup job use `apache/kafka:4.3.1@sha256:77e3df9054047a88b520d0cc46e16696d3b22022e1d580aeccd2632df6532837`).
- **Given** `scripts/kafka-tls-setup.sh`, **When** the one-shot `kafka-tls-setup` runs into `target/e2e-org/kafka-tls`, **Then** `ca.pem` and `server.p12` exist, the certificate's SAN names `kafka-tls`, `localhost` and `127.0.0.1`, and the script is reused unchanged [stack].
- **Given** the service `kafka-tls`, **When** it starts, **Then** it serves `SECURE` (`kafka-tls:9096`) and `SECURE_HOST` (`127.0.0.1:19097`) with `SASL_SSL` and `SCRAM-SHA-512`, `kafka-init` creates `notifications`, `iam.events.v1` and `iam.policy.state.v1` with one partition each and the users `notification-service`, `org-producer`, `iam-control`, `iam-gateway` and `iam-gateway-bootstrap` with the run's password, and the health check passes only when all of them exist [stack].
- **Given** `scripts/e2e-org-credentials.sh`, **When** it runs, **Then** it writes the key pair, the SCRAM password and the tokens of user A, user B, `org-admin` and `org-nobody` into `target/e2e-org/` (mode 0600 for the private key and the tokens), prints `::add-mask::` per token when `CI` is set, writes nothing outside `target/`, passes `shellcheck`, and `make secrets-scan` finds nothing; a unit test of the token claims (decoded in the harness) checks `iss`, `aud`, `sub`, `sid`, `jti`, `roles`, `iat`, `nbf` and the 15-minute `exp`.
- **Given** the compose service, **When** it is read, **Then** it follows NFR-8: `cap_drop: [ALL]`, `no-new-privileges`, ports on `127.0.0.1`, a health check, no `latest`.

**Depends on:** 1.3

### Story 2.2: The service and its Valkey Cluster

As the suite, I want notification-service running as an operator would run it behind the gateway, so that the scenarios exercise the real binary and the real history store.

**Acceptance Criteria:**

- **Given** `tests/e2e/org/compose/service.yml`, **When** `docker compose config --quiet` runs with `base.yml` and `kafka.yml`, **Then** it passes and the file defines three Valkey nodes with the setup script of `docker-compose.yml` (`scripts/valkey-cluster-node.sh`), the digest of `valkey/valkey:9.2.1@sha256:169567d6...`, and the service `notification-service` from the image `${ORG_E2E_SERVICE_IMAGE}` that the script builds from the checkout (`--target prod`).
- **Given** the service's environment, **When** it is read, **Then** it sets `KAFKA_BOOTSTRAP_SERVERS=kafka-tls:9096`, `KAFKA_SECURITY_PROTOCOL=sasl_ssl`, `KAFKA_SASL_MECHANISM=SCRAM-SHA-512`, `KAFKA_SASL_USERNAME=notification-service`, the password from the run, `KAFKA_TLS_CA_FILE` to the mounted `ca.pem`, `KAFKA_TOPIC=notifications`, `VALKEY_URLS` of the three nodes, `EVENT_TYPES` and `HISTORY_EVENT_TYPES` from the registry (story 1.4), `CORS_ALLOWED_ORIGINS=https://crm.example.test`, `EVENT_TAIL_STALE_AFTER=3s`, `APP_ENV=prod`, and publishes `127.0.0.1:18081` for the health probe only.
- **Given** the container, **When** it starts after the broker and the cluster are healthy, **Then** `GET /api/health` answers 204 and `GET /api/events/status` shows `ready`, with the service's own health check of `docker-compose.yml` [stack].
- **Given** a wrong CA file or a wrong SCRAM password, **When** the service starts, **Then** its readiness probe names the TLS or credentials cause (the documented reasons), which the harness maps to the component `notification-service` in story 3.1's wait error [stack].
- **Given** the service file, **When** it is read, **Then** it holds no secret literal, uses the hardening anchors of `docker-compose.yml`, and the pin checker accepts it.

**Depends on:** 2.1

### Story 2.3: The IAM control plane and the gateway data plane

As the suite, I want the real gateway behind real IAM, so that the principal headers, CORS and stream handling are the gateway's own.

**Acceptance Criteria:**

- **Given** `tests/e2e/org/compose/iam.yml` and `config/`, **When** `docker compose config --quiet` runs with the other files, **Then** it defines PostgreSQL (pinned by digest, which story 1.3's checker requires), a Valkey for the rate-limit store (`valkey/valkey:8.1.3-alpine@sha256:d827e7f7552cdee40cc7482dbae9da020f42bc47669af6f71182a4ef76a22773`), Loki (`grafana/loki:3.4.2@sha256:58a6c186ce78ba04d58bfe2a927eff296ba733a430df09645d56cdc158f3ba08`), the jobs `iam-migrate` and `iam-bootstrap`, the control plane `iam-control` (`serve`) and the data plane `iam-gateway` (`gateway`), all from `${ORG_E2E_GATEWAY_IMAGE}`, and the checker accepts every reference.
- **Given** the gateway's environment, **When** it is read, **Then** it sets `UPSTREAM_DISCOVERY=static` with the generated endpoints file naming Service `notification-service` at `host.docker.internal:${ORG_E2E_RECORDER_PORT}` (`extra_hosts: host-gateway`), `JWT_PUBLIC_KEYS_FILE` to the run's key, `KAFKA_SECURITY_PROTOCOL=SASL_SSL` with the run's CA and its own principals, `KAFKA_CONFIG_GATES=relaxed`, `APP_ENV=dev`, `FRESHNESS_HARD_BOUND=30s`, `STREAM_IDLE_TIMEOUT` above the service's keep-alive, and publishes `127.0.0.1:18443` (public) and the control plane on `127.0.0.1:18082` for the seed.
- **Given** the build, **When** the script builds `${ORG_E2E_GATEWAY_IMAGE}` from `source api-gateway-service@<commit>` of the lock with the Git URL context and `--target prod`, **Then** the build arguments, the cache arguments (`type=gha,scope=org-gateway` only when `ORG_E2E_BUILD_CACHE=gha`) and the named build context for a TLS-intercepting proxy are documented in a comment, and no tracked file of the gateway is needed [stack].
- **Given** the stack, **When** it starts, **Then** `iam-control` and `iam-gateway` report healthy (`/app/service healthcheck`, `--mode gateway`), the gateway has applied the bootstrap snapshot from `iam.policy.state.v1`, and a request without a token to an unknown path answers 401 or 404 from the gateway [stack].
- **Given** the gateway source commit, **When** `scripts/e2e-org-pins.sh --bump gateway` prints a commit, **Then** the story records the commit it pinned and the date it read it (the remote `main` is 8342051 on 2026-12-07).

**Depends on:** 2.1

### Story 2.4: Seed the gateway, the route fixture and the recorder

As the suite, I want the gateway configured through IAM's API and every request that reaches the service recorded, so that scenarios 2, 3 and 8 can see the headers that the service sees.

**Acceptance Criteria:**

- **Given** `tests/e2e/org/routes/notification-service.json`, **When** it is parsed, **Then** it lists `GET /api/events/stream`, `GET /api/events/ws`, `GET` and `POST /api/graphql` (with `graphql` and `streaming`), `GET /api/event-types`, `GET /api/events/status`, the notification routes (`GET /api/notifications`, `GET /api/notifications/state`, `GET /api/notifications/unread-count`, `PUT /api/notifications/{id}/read`, `POST /api/notifications/mark-all-read`, `DELETE /api/notifications/{id}`), `streaming: true` on the stream routes, `idleTimeoutMs` above 15 000, `forwardCredentials`-compatible `upstreamId` placeholder `UPSTREAM`, and a `cors` policy with the exact origin `https://crm.example.test`, the methods and the headers `Accept`, `Content-Type`, `Last-Event-ID` and `If-None-Match`; a unit test checks the file against the paths of `.github/openapi-spec/spec.yaml` so that no route of the file is missing from the contract.
- **Given** a fake IAM that records calls, **When** `gateway_seed` runs, **Then** it calls, in order, `POST /api/upstreams`, `POST /api/openapi-specs`, `POST /api/openapi-specs/{id}/permissions`, `PUT /api/route-configurations/{host}?dryRun=true` with the `If-Match` of the read, the same without `dryRun`, `POST /api/roles`, `PUT /api/roles/{id}/permissions` and `POST /api/user-roles` for user A, user B and the administrator, each with an `Idempotency-Key`, and a non-2xx answer at any step ends the run with the component `iam`, the step and the response body (the token redacted).
- **Given** the recorder bound to a fake socket, **When** it relays a request with `X-IAM-Subject`, `x_iam_subject`, a body of `Content-Length` bytes, an SSE answer that never ends, a WebSocket upgrade with frames both ways and a connection the client closes half way, **Then** the log holds one record per request with the headers by their exact names, the bytes pass unchanged in both directions, a chunked request body is refused with a 411 and a record, and no record holds an `Authorization` value (redacted by name).
- **Given** the recorder, **When** the harness queries the log by path and a time window, **Then** it returns the records in arrival order and the query for a path without records is empty, not an error.
- **Given** the stack, **When** the seed runs against the real IAM, **Then** every call answers 2xx, the dry run lists the routes as `added`, and a request with A's token to `GET /api/event-types` through the gateway reaches the recorder [stack].

**Depends on:** 1.3, 2.3

## Epic 3: The harness

### Story 3.1: The stack driver and the entry script

As the suite, I want one script and one driver that start, wait for, stop, restart and tear down the project, so that every scenario and every target uses the same lifecycle and a failure names the component that did not come up.

**Acceptance Criteria:**

- **Given** `scripts/e2e-org.sh`, **When** it is called with `up`, `run`, `down`, `check` or `guard`, **Then** each subcommand does what D16 and D18 say, an unknown subcommand prints the usage and exits 2, `set -euo pipefail` is on, the script passes `shellcheck` and `make lint-repo`, contains no download by URL and runs no make target (gate G31 (b) and (d)).
- **Given** `up`, **When** it runs, **Then** it runs `scripts/e2e-org-credentials.sh`, builds `${ORG_E2E_SERVICE_IMAGE}` and `${ORG_E2E_GATEWAY_IMAGE}` from the checkout and the lock, starts the recorder's port reservation, runs `docker compose -p "$ORG_E2E_PROJECT" -f base.yml -f kafka.yml -f service.yml -f iam.yml up --detach --wait` and prints the pins and the built image ids [stack].
- **Given** `stack.rs`, **When** a fake `docker` binary on `PATH` answers `compose ps` with a service `unhealthy`, **Then** `wait_healthy` fails at its deadline with the component name mapped from the service name (`kafka-tls` to `kafka`, `notification-service` to `notification-service`, `iam-gateway` to `gateway`, `iam-control` to `iam`, the Valkey nodes to `valkey`) and the last status; `stop(service)`, `start(service)` and `logs(service, lines)` call the matching compose commands with the project, and each failure of a command names the command and its exit status.
- **Given** `down`, **When** it runs twice, **Then** the second run succeeds, and `run` calls `down` in a trap on every exit path unless `ORG_E2E_KEEP=1`, collecting the logs of every service into `target/e2e-org/logs/` first when the test run failed.
- **Given** `guard`, **When** it is called with the head commit, the lock digest and the summary line of the last successful run as arguments, **Then** a table of cases decides `skip` or `run` (same commit and same lock for a scheduled event: skip; any difference or a dispatch: run; no previous run: run), and the unit tests in `org_harness` cover each row.

**Depends on:** 2.2, 2.3

### Story 3.2: The world, the clients through the gateway, the stand-in producer and the contract preflight

As the author of a scenario, I want a world with ready clients, principals and a producer, so that a scenario is a feature file and a short steps file.

**Acceptance Criteria:**

- **Given** `world.rs` and `main.rs`, **When** the runner is built, **Then** `OrgWorld` holds the run's directory, the principals (A, B, administrator, nobody) read from `target/e2e-org/`, the endpoints (gateway, service, broker, recorder), the open clients and a scenario's own ids; the runner uses `max_concurrent_scenarios(1)`, `fail_on_skipped_with` like the existing runner, reads `tests/e2e/org/features/`, and closes every client in `after`.
- **Given** `clients.rs` on the shared wire module and fake servers, **When** `open_sse`, `open_websocket` and `open_graphql_sse` connect with a bearer token to a `userId` and `types`, **Then** each yields frames with id, type, scope and data, a deadline-bound `next_frame`, the keep-alive comments, the end of the stream, the WebSocket close code and a reconnect with `Last-Event-ID` or `notificationCursor`; a deadline expiry names the component that should have produced the frame (the gateway for a refused open, the service for a missing event).
- **Given** `producer.rs` and a fake broker connection trait, **When** `produce(envelope)` builds an envelope, **Then** the `id` is a lowercase UUID whose version nibble is 7 and variant bits are 10, `occurredAt` ends with `Z`, `userId` is present exactly when the registry scope of the type says so, `data` follows the registry schema, the settings are `acks=all` and idempotent, and an envelope that any rule of `producer-kit/manifest.json` rejects (every sample is run) is refused with the component `producer` before it is written; the labelled `producer=stand-in` is attached to the world.
- **Given** `contract.rs`, **When** the preflight reads `event-types.yaml`, **Then** it fails with the component `contract` when a type the suite writes is not registered or its scope differs, and passes for `crm.broadcast` and the seven `user.account.*` types of story 1.4.
- **Given** the stack, **When** a smoke feature opens an SSE stream for user A through the gateway, writes one `crm.broadcast` with the stand-in and reads it, **Then** the frame arrives with the written `id` (the smoke feature is deleted by the first scenario story, which supersedes it) [stack].

**Depends on:** 1.2, 2.4, 3.1

### Story 3.3: The pending register, the report and the exit status

As a release manager, I want every scenario reported as passed, failed, pending or skipped with its component, so that a red nightly run points at the cause and a pending scenario is never mistaken for a green one.

**Acceptance Criteria:**

- **Given** `pending.toml` and `pending.rs`, **When** the register is loaded, **Then** each entry has `kind`, `repository`, `number`, `title`, `blocks`, `flip` and `proposal`, a `@pending(<id>)` tag whose id is missing fails the harness check, an entry that blocks no scenario fails it, and the entries XR-1 to XR-7 and `PR-57` (the pull request of #24) exist with their blocks.
- **Given** a scenario tagged `@pending(<id>)`, **When** the runner reaches it, **Then** the steps are not run, the scenario is recorded `pending` with its dependency, flip text and link, and the exit status stays as it was.
- **Given** a fake `gh` that answers `merged` or `closed` for a dependency of this repository, **When** the report's guard runs, **Then** the report gains the warning "dependency resolved, remove the tag <flip>"; a fake that fails yields a warning "state unknown", never a failure.
- **Given** `report.rs`, **When** a run result with passed, failed, pending and skipped scenarios and a failure that carries a component, a step, an expected and an actual value and a log excerpt is rendered, **Then** `report.json` has the schema of D15, `report.md` shows the table, a section per failure and the pins, a token pattern, a UUID of a user, a SCRAM password and a `data` member are redacted from every excerpt (one test per pattern), the producer label is shown for every scenario that used the stand-in, and the exit status is 1 exactly when a scenario failed or a pin or contract check failed.
- **Given** `$GITHUB_STEP_SUMMARY`, **When** it is set, **Then** the markdown report is appended to it and nothing else.

**Depends on:** 3.2

## Epic 4: The scenarios

### Story 4.1: Scenario 1, broadcast on three transports

As a CRM user on any transport, I want a broadcast to reach every connected client, so that an announcement is never missed because of how a client is connected.

**Acceptance Criteria:**

- **Given** `features/s1_broadcast.feature` tagged `@S1`, **When** two clients per transport (SSE, WebSocket, GraphQL over SSE) are connected through the gateway with the tokens of user A and user B and the type `crm.broadcast`, **Then** the step layer opens all six and each reports connected.
- **Given** the six clients, **When** the stand-in writes one `crm.broadcast` with `{"message": "A new version is available", "title": "new_version", "level": "info"}`, **Then** each client receives exactly one event with the written `id`, `type` `crm.broadcast` and the same `data`, within 15 s (FR-7) [stack].
- **Given** the scenario's end, **When** a second `crm.broadcast` is written, **Then** no closed client holds a pending read and the scenario leaves no open connection (the world's `after` closes them).
- **Given** a failure, **When** a client does not receive the event, **Then** the report names the component `notification-service` when the other transports got it and `gateway` when the gateway answered the open with a refusal, with the step text (asserted against fake clients in the steps' unit tests).

**Depends on:** 3.2

### Story 4.2: Scenario 3, a forged identity is stripped

As a security reviewer, I want proof that a client cannot choose its identity at the service, so that the principal headers can be trusted behind the gateway.

**Acceptance Criteria:**

- **Given** `features/s3_forged_identity.feature` tagged `@S3`, **When** user A's token opens `GET /api/events/stream?userId=<A>` with the extra headers `X-IAM-Subject: <B>`, `X_IAM_Subject: <B>`, `X-IAM-Session: forged` and `X-Forwarded-For: 203.0.113.9`, **Then** the recorder's record of that request holds `X-IAM-Subject` equal to A, `X-IAM-Subject-Kind` `user`, `X-IAM-Session` equal to A's `sid`, an `X-IAM-Policy-Version`, no header whose name folds to `x-iam-subject` other than the gateway's, and an `X-Forwarded-For` that is not `203.0.113.9` [stack].
- **Given** that stream and user B's stream, **When** the stand-in writes `user.account.name_changed` for B and then for A, **Then** A's stream receives only A's event and B's stream only B's, so the forged header changed nothing about delivery [stack].
- **Given** the same request on an anonymous route of the fixture (the health probe is not one; the story uses a request without a token to a protected route), **When** the gateway answers, **Then** it is 401 and the recorder holds no record for it, which shows the refusal happens before the upstream [stack].
- **Given** the step layer, **When** the record query is fed a record in which the forged header survived, **Then** the assertion fails with the component `gateway` and names the header (unit test).

**Depends on:** 3.2

### Story 4.3: Scenario 8, CORS and the security headers

As the CRM's maintainer, I want the browser rules of the edge proved from the CRM origin, so that a page of the CRM can open a stream through the gateway.

**Acceptance Criteria:**

- **Given** `features/s8_cors_csp.feature` tagged `@S8`, **When** the harness sends `OPTIONS /api/events/stream` with `Origin: https://crm.example.test`, `Access-Control-Request-Method: GET` and `Access-Control-Request-Headers: last-event-id`, **Then** the answer is 204 with `Access-Control-Allow-Origin: https://crm.example.test`, the methods and headers of the route policy and `Access-Control-Max-Age`, and no request reaches the recorder [stack].
- **Given** the same origin, **When** it opens `GET /api/events/stream` with a bearer token, **Then** the response carries exactly one `Access-Control-Allow-Origin` header equal to the origin and `Vary: Origin`, and the four security headers of the service including `content-security-policy: default-src 'none'; frame-ancestors 'none'` [stack].
- **Given** `Origin: https://evil.example.test`, **When** the preflight is sent, **Then** the answer is 403 with the problem type `cors_rejected` and nothing reaches the service [stack].
- **Given** a WebSocket handshake with `Origin: https://crm.example.test` through the gateway, **When** it opens, **Then** the answer is 101 and the recorder shows that the `Origin` reached the service; a handshake with another origin is refused by the gateway or the service with 403 [stack].
- **Given** the CSP half that belongs to the CRM page, **When** the feature is read, **Then** a separate scenario tagged `@S8 @pending(XR-6)` states the page's `connect-src` assertion and is reported pending.

**Depends on:** 3.2

### Story 4.4: Scenario 2, owner-only delivery through the gateway

As a CRM user, I want my password-change notification to reach me and nobody else, so that account events stay private end to end.

**Acceptance Criteria:**

- **Given** `features/s2_owner_only.feature` tagged `@S2`, **When** user A and user B each open an SSE stream through the gateway with `types=user.account.password_changed` and their own `userId`, **Then** both are connected and the recorder shows `X-IAM-Subject` equal to each user's subject on the respective requests [stack].
- **Given** the open streams, **When** the stand-in writes `user.account.password_changed` with `userId` A and then a marker `user.account.password_changed` with `userId` B, **Then** A's stream receives the first event once with `data` `{"code": "password_changed"}`, B's stream receives only the marker, and A's stream never receives the marker (the absence is fenced by the delivery of the marker to B) [stack]; the report labels the scenario `producer=stand-in`.
- **Given** the history of #17 and #18, **When** user A's stream is opened afterwards with `notificationCursor=0`, **Then** the stored notification of that event is replayed once with a cursor [stack].
- **Given** the extra assertion S2b, **When** B's token opens a stream with `userId` A, **Then** the step is written to expect 403 from the gateway and is tagged `@pending(XR-2)`, reported pending; the real-producer leg (user-service changes the password through its API and the same events are asserted) is written as a second scenario tagged `@pending(XR-1)` and `@pending(XR-3)`.
- **Given** the preflight, **When** the registry lacks `user.account.password_changed`, **Then** the run fails before the scenario with the component `contract` (the registry story 1.4 is the precondition).

**Depends on:** 1.4, 3.2

### Story 4.5: Scenario 5, resume without loss or repeat

As a CRM client that was offline, I want exactly the events I missed, so that a reconnect shows neither a gap nor a duplicate.

**Acceptance Criteria:**

- **Given** `features/s5_resume.feature` tagged `@S5`, **When** user A reads one notification event on an SSE stream through the gateway and stores its stream id and its `cursor`, then disconnects and the stand-in writes three events for A, **Then** the harness knows the three ids [stack].
- **Given** the stored position, **When** the client reconnects on SSE with `Last-Event-ID`, **Then** it receives exactly the three events once each in order and none that it had before [stack].
- **Given** the stored `cursor`, **When** the client reconnects on SSE, on WebSocket and on GraphQL over SSE with `notificationCursor` and `userId`, **Then** each transport replays exactly the three stored notifications once with their cursors, then the `CatchUp` signal with status `live`, and a fourth event written afterwards arrives once [stack].
- **Given** the same cursor, **When** `GET /api/notifications?userId=<A>&after=<cursor>` is called through the gateway, **Then** it returns the same three notifications and the `resumeCursor` of the page equals the last one's cursor [stack].
- **Given** a cursor of another user, **When** it is used, **Then** the answer is the documented 409 problem for REST and the `reset` signal on a stream, and nothing about the other owner is revealed (the two answers are equal in body) [stack].

**Depends on:** 3.2

### Story 4.6: Scenario 7, a Kafka outage

As an operator, I want to see readiness fail while streams stay open and delivery resume after Kafka returns, so that an outage costs no event.

**Acceptance Criteria:**

- **Given** `features/s7_kafka_outage.feature` tagged `@S7` (run last), **When** user A has an SSE, a WebSocket and a GraphQL stream open and the stand-in writes E1, **Then** all three deliver E1 [stack].
- **Given** the open streams, **When** the broker is stopped for `ORG_E2E_OUTAGE` seconds, **Then** `GET /api/health` of the service answers 500 with the event stream cause within 8 s, the three streams stay open, each still receives keep-alive comments or pings during the window, and the gateway still serves a new request with a valid token because the outage is shorter than its freshness bound [stack].
- **Given** the broker started again, **When** the harness waits up to 60 s, **Then** readiness answers 204 again, and E2 and E3 written afterwards are delivered once each in order to all three streams; a fourth client with `Last-Event-ID` equal to E1's id receives exactly E2 and E3 of its types [stack].
- **Given** a failing step, **When** the scenario ends, **Then** a drop guard starts the broker again and waits for its health so the teardown and the logs are collected; a unit test with a fake stack proves the guard runs on a panic and on a failed assertion.
- **Given** the finding of D12, **When** the docs are written, **Then** they say that an outage longer than the gateway's `FRESHNESS_HARD_BOUND` closes the streams through the gateway by design and the suite does not assert the opposite.

**Depends on:** 3.2

### Story 4.7: Scenario 4, core-service exactly once (pending)

As the owner of the customer events, I want the scenario written so that it runs the day core-service publishes, so that the first publish is already under test.

**Acceptance Criteria:**

- **Given** `features/s4_core_service.feature` tagged `@S4 @pending(XR-4)`, **When** the runner reaches it, **Then** it is reported `pending` with the dependency, the link to the core-service issues #396 and #397 and the flip text, and the stack is not touched.
- **Given** the written steps, **When** they are read, **Then** they describe: core-service creates a customer through its API with a token the gateway accepts, the publish is retried (the broker is blocked for one attempt), exactly one envelope `crm.customer.created` with a lowercase UUID id, the agreed owner as `userId` and no e-mail or phone in `data` exists on the topic, counted by envelope id over the retained topic, and the owner's stream receives it once; the steps compile against a `RealProducer` trait whose only implementation in this story reports "not available".
- **Given** the harness check, **When** it runs, **Then** it fails if the scenario loses its `@pending` tag while `RealProducer` has no implementation, so the scenario cannot turn green by accident.
- **Given** `docs/org-e2e.md` (story 6.1), **When** the register row of XR-4 is written, **Then** it carries the proposed issue text of `cross-repo-dependencies.md` and the observation that core-service's event id is `customer_created_<hex>` and its event name `customer.created`.

**Depends on:** 3.3

### Story 4.8: Scenario 6, revocation (pending on #24)

As a security reviewer, I want the closure of a revoked user's stream written down and ready, so that merging #24 turns it on.

**Acceptance Criteria:**

- **Given** `features/s6_revocation.feature` tagged `@S6 @pending(PR-57)`, **When** the runner reaches it, **Then** it is reported `pending` with the link to PR #57 and the flip text "remove the tag when notification-service#24 is on main".
- **Given** the written steps, **When** they are read, **Then** user A and user B have open streams, the administrator revokes A's sessions with `POST /api/session-revocations` (the gateway repository's contract), the harness asserts that A's streams end within the budget of #24 (2 s from the IAM event on the service's own closure, and within the gateway's own re-authorization time otherwise), that B's streams stay open and deliver a marker, and that the report says which line closed the stream by reading the service's closure metric `notification_iam_streams_closed_total` of #24 before and after (the metric is read when it exists; when it does not the step reports `unknown`).
- **Given** the guard of story 3.3, **When** PR #57 is merged or closed, **Then** the report warns "dependency resolved, remove the tag" on the next run.
- **Given** the stack's configuration, **When** #24 lands, **Then** the story's flip notes name the one setting to add to `service.yml`, `IAM_EVENTS_TOPIC=iam.events.v1` (the connection reuses the service's Kafka settings, #24 decision D7; `IAM_EVENTS_REQUIRED` stays at its default), and say that the topic and the SCRAM users already exist in `kafka.yml`.

**Depends on:** 3.3

## Epic 5: Delivery

### Story 5.1: The make targets

As a developer, I want `make e2e-org`, `make e2e-org-down` and `make e2e-org-check`, so that the suite runs locally as in CI.

**Acceptance Criteria:**

- **Given** `make/service.mk`, **When** the three targets are added as one-line wrappers of `scripts/e2e-org.sh run`, `down` and `check` (the first two after `$(REQUIRE_DOCKER)`), **Then** `make help` lists them with their descriptions, `make e2e-org-check` runs without a Docker daemon, and none of them is in `make ci-list`.
- **Given** `docs/make-targets-service.md`, **When** the three rows are added with their variables (`ORG_E2E_TAGS`, `ORG_E2E_KEEP`, the ports, `ORG_E2E_OUTAGE`), **Then** `make docs-check` passes and `scripts/check-invariants.sh` reports no violation.
- **Given** a machine without Docker, **When** `make e2e-org` runs, **Then** it exits 2 with the repository's "needs a reachable container engine" message and starts nothing.
- **Given** `ORG_E2E_TAGS=@S1`, **When** the target runs against the stack, **Then** only scenario 1 runs and the report lists the others as `skipped` with the reason "filtered" [stack].

**Depends on:** 3.1

### Story 5.2: The nightly workflow and the harness check

As a release manager, I want the suite to run every night with pinned versions and the harness to be checked cheaply on pull requests, so that drift between repositories shows within a day and the harness itself cannot rot.

**Acceptance Criteria:**

- **Given** `.github/workflows/org-e2e.yml`, **When** it is read, **Then** the job `suite` runs on `schedule` (one cron entry, `17 2 * * *`) and `workflow_dispatch` only, with `permissions: contents: read`, a `concurrency` group `org-e2e` without cancel, `runs-on: ubuntu-24.04`, `timeout-minutes: 45` and every action pinned by the SHA of the repository's other workflows (`actions/checkout@3d3c42e5...`, `docker/setup-buildx-action@f87e5991...`, `actions/upload-artifact@cf430e03...`, the Rust toolchain action `@a188e68d...`), and `make lint-workflows` (zizmor, yamllint) and the invariants gate G31 (a) and (d) report nothing.
- **Given** the job, **When** a scheduled run starts, **Then** its first step runs `scripts/e2e-org.sh guard` with the head commit, the lock digest and the last successful run's summary line (read with `gh api` and the job's token) and ends the job green with a notice when the guard says `skip`; a dispatch never skips [stack].
- **Given** the run steps, **When** the suite runs, **Then** `scripts/e2e-org.sh run` is called with `ORG_E2E_BUILD_CACHE=gha`, the report is appended to `$GITHUB_STEP_SUMMARY` with the line `lock=<sha256>` and the head commit, and `if: always()` uploads `target/e2e-org/report.json`, `report.md` and `logs/` (never keys or tokens) with a retention of 14 days; a failed scenario fails the job and the failed step's summary names the component and the scenario [stack].
- **Given** the job `harness`, **When** a pull request changes `tests/e2e/org/**`, `tests/e2e/Cargo.toml`, `scripts/e2e-org*.sh`, `make/service.mk`, `event-types.yaml` or the workflow, **Then** it runs `scripts/e2e-org.sh check` within `timeout-minutes: 10` and no other job of the workflow runs on a pull request.
- **Given** `docs/repository-settings-service.md` and `.claude/rust-sdlc.yml`, **When** the section for `org-e2e.yml` (job `harness`, Required no, with the reason that a path-filtered check is absent on other pull requests) and the profile entry are added, **Then** `make docs-check` and `make validate-invariants` pass.

**Depends on:** 3.3, 5.1

### Story 5.3: The real-producer profile and the publication switch

As a maintainer of a producer repository, I want a place where my real service can replace the stand-in, so that the day an image or a seam exists the scenario turns real by removing a tag.

**Acceptance Criteria:**

- **Given** `tests/e2e/org/compose/real-producers.yml`, **When** `docker compose --profile real-producers config --quiet` runs with the other files, **Then** it passes and defines user-service (the application and the workers from `${ORG_E2E_USER_SERVICE_*}`, MongoDB, Redis, `ACCOUNT_NOTIFICATIONS_ENABLED=true`, `KAFKA_*` of the org broker with SASL_SSL and its own SCRAM user `user-service`) and a commented placeholder for core-service; no service of the profile starts by default.
- **Given** `images.lock`, **When** the user-service entry is read, **Then** it is a `source` entry at the commit the story pinned (176f402 on 2026-12-07) and the checker accepts it; a comment shows the one-line change from `source` to `image` once a digest exists (XR-1, XR-5).
- **Given** `docs/org-e2e.md` input text (kept in the story's results for story 6.1), **When** the story is done, **Then** it lists the three conditions for the real leg of scenario 2 (an image or recipe, a seam for a confirmed user and token, a shared signing key), the three tags to remove and the check that confirms it.
- **Given** `kafka.yml`, **When** the profile is enabled, **Then** the user `user-service` exists in `kafka-init` (it is created always, so the profile adds no broker change) and the pin checker still finds every compose reference used.
- **Given** the profile, **When** it is started by hand on a machine with enough memory, **Then** the story's results say whether it was tried; if it was not, the results say "not started: no Docker daemon" and the real leg stays pending [stack].

**Depends on:** 2.1, 3.3

## Epic 6: Documentation and verification

### Story 6.1: Documentation, guidance and the dependency register

As a reader, I want the suite documented as built, so that a developer can run it, a maintainer can read a report and another repository's maintainers can find what the suite needs from them.

**Acceptance Criteria:**

- **Given** `docs/org-e2e.md`, **When** it is written, **Then** it states what is proved and what is not (the broker has no authorizer, no ACL is proved, no browser runs, the stand-in is not a real producer), the topology of D1, the pins and how to bump them, how to run (`make e2e-org`, the variables, `ORG_E2E_KEEP`, `ORG_E2E_TAGS`), how to read `report.md`, how to add a scenario, the outage rule of D12, the drift list (type names against the issue, the `crm.broadcast` payload, core-service's id format and event name, the route file, the unregistered types), and a section "Pending scenarios and cross-repository dependencies" with XR-1 to XR-7, PR #57, each with the repository, the missing piece, the scenario it blocks, the flip, and the proposed issue text of `cross-repo-dependencies.md`.
- **Given** `README.md`, `docs/README.md`, `docs/operations.md`, `docs/producer-contract.md` and `docs/getting-started.md`, **When** the links and one sentence each are added, **Then** `make docs-check` passes and every new variable and file is named.
- **Given** the repository guidance (`CLAUDE.md`, `AGENTS.md`) and the testing skill, **When** a sentence names the end-to-end targets, **Then** it says `make e2e-tests` is the in-process suite and `make e2e-org` the org suite (not a gate) and is correct; `make docs-check` passes.
- **Given** `CHANGELOG.md`, **When** the release tooling owns it, **Then** the story does not edit it (it is a template-sync-ignored, generated file).
- **Given** `workspace.dsl`, **When** the story checks whether the suite is part of the model, **Then** it records that the suite is test tooling outside the model and `make validate-architecture-model` passes unchanged.

**Depends on:** 4.1, 4.2, 4.3, 4.4, 4.5, 4.6, 4.7, 4.8, 5.1, 5.2, 5.3

### Story 6.2: Serialized verify step and the first run

As the maintainer, I want the whole tree verified once and the stack run once, so that the suite is proved as one and the first claim about the stack has evidence.

**Acceptance Criteria:**

- **Given** every other story is done, **When** the stack-free targets run (`make format-check`, `make lint-code`, `make unit-tests`, `make architecture`, `make complexity`, `make check-event-types`, `make docs-check`, `make lint-repo`, `make lint-workflows`, `make validate-invariants`, `make secrets-scan`, `make e2e-org-check`), **Then** each passes.
- **Given** the stack-backed targets, **When** they run one at a time (`make integration-tests`, `make tests-with-coverage`, `make e2e-tests`), **Then** each passes with the existing 100 % line and function coverage and the same scenario count of the in-process suite, which shows that the wire move of story 1.2 and the feature-gated targets changed nothing; `make setup-test-db` and `make sqlx-prepare` are reported as not available.
- **Given** a Docker daemon (a developer machine or a hosted runner), **When** `make e2e-org` or a manual `workflow_dispatch` of `org-e2e.yml` runs on the branch, **Then** scenarios 1, 2 (stand-in), 3, 5, 7 and 8 (the CORS half) pass, scenarios 4 and 6 and the three pending legs are reported pending with their dependencies, and the story's results quote the run's id, the report table and the pins; a scenario that fails is fixed in the story that owns it and this step repeats.
- **Given** a run without a Docker daemon, **When** the story is closed, **Then** its results say in the first line "the stack was not run" and list the `[stack]` criteria as unproved, and the pull request description says the same; no criterion is ticked that was not observed.
- **Given** the protected list, **When** the closing check runs against `main`, **Then** `cargo xtask config-guard` reports no protected file changed, `Cargo.lock` has no new package, `crates/` has no change, and a fault found here is fixed by a `fix(#25)` commit in the files of the owning story.

**Depends on:** 6.1
