---
stepsCompleted: [autonomous-create-epics-stories, review-round-1, review-round-2, spike]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/25
  - specs/25-org-e2e-suite/prd.md
  - specs/25-org-e2e-suite/architecture.md
date: 2026-12-07
author: bmad-autonomous-planning (create-epics-stories stage, plan iteration 1, revised in review rounds 1 and 2 and by the feasibility spike)
---

# Epics and Stories: org-wide end-to-end integration suite (issue #25)

This file cuts `architecture.md` into stories and adds no component. `FR-<n>` and `NFR-<n>` are the requirements of `prd.md`; `D<n>` are the decisions and `XR-<n>` the cross-repository dependencies of `architecture.md`. The stories build on `main` at 2eee93e (#16, #17, #18 merged; #24 is PR #57, not merged): the service, its contracts and the in-process suite `tests/e2e` stay as built unless a story changes them, and no story changes `crates/`. Review round 1 split stories 2.4 and 3.2 (now 2.4a, 2.4b, 3.2a, 3.2b) and reordered the waves; review round 2 split story 3.3 (now 3.3a, 3.3b), gave every harness test a named file and reordered the waves again; `run-summary.md` maps every finding to its resolution.

**How the stories run.** A story is ready when the stories of its `Depends on` line are done. Stories that share a wave run only the stack-free targets of `## Constraints` part (b) of `architecture.md`. A serialized verify step after each wave runs `make.integration_tests`, `make.tests_with_coverage` and `make.e2e_tests` (which start the brokers and the Valkey Cluster through `ensure-deps`) when a story of the wave touched `tests/e2e/world.rs`, `tests/e2e/main.rs` or the wire module (so after wave 2, which holds story 1.2, before wave 3 starts), and `make e2e-org` after the waves that add scenarios (8 and 9), where a Docker daemon is reachable; `make.setup_test_db` and `make.sqlx_prepare` read `not available: capability absent` and are skipped and reported. Each story is committed on its own through the hooks as `<type>(#25): story N.M <title>`. Each story is sized for one implementation session of one agent.

**Proof marks.** An acceptance criterion that ends with `[stack]` is proved only by running the org stack (a Docker daemon, a hosted runner); every other criterion is proved by unit tests, `docker compose config`, a linter or a document check, which the planning sandbox and any agent session can run (NFR-12, D22, D25). A story's results name which criteria it proved, with the command, and which `[stack]` ones are left to story 6.2.

**Rules for every story.**

- Every story carries its own tests: both sides of every bound, every error branch asserted, every await of a test inside `tokio::time::timeout`, paused tokio time wherever a timer is involved, no story leaves a stub behind (a module file that holds only its doc comment, pre-declared by story 1.3, is filled by the story that owns it). The harness tests are the target `org_harness`; no repository gate runs or measures them (D26), so this bar is enforced by the criteria below and by review and not by the coverage or mutation gate, and the story's evidence names the command `cargo test --locked -p e2e-tests --features org --test org_harness` (and `make e2e-org-check` once story 5.1 exists), together with `make lint-code` and `make format-check`.
- No `#[allow]`, `#[mutants::skip]`, `#[coverage(off)]`, coverage or mutation exclusion, lowered bar or protected edit. No story edits `architecture.toml`, `deny.toml`, `clippy.toml`, `.config/nextest.toml`, `.cargo/mutants.toml`, `make/gates.mk`, `make/tool-versions.mk`, `scripts/check-*.sh`, `.claude/settings.json`, `tests/CLI/bats/`, `tests/Load/utils/thresholdsBuilder.js` or a budget of `tests/Load/config.json.dist`; if a gate seems to need it, the story stops with an escalation that names the line and says it needs the label `approved-config-change`.
- No story changes a file under `crates/` or a contract snapshot under `.github/` (FR-24, NFR-6); `.github/dependabot.yml` and the new workflow are not snapshots.
- A story never logs, reports or uploads a token, a key, the SCRAM password, a user id outside the scenario that made it, or message data (NFR-5).
- `.templatesyncignore` already lists `tests/e2e/`, so the template-owned files `tests/e2e/Cargo.toml`, `world.rs`, `main.rs` and the new directories need no row (verified at the plan: line 71).
- A story that adds a make target adds its row to `docs/make-targets-service.md` in the same commit; a story that adds a workflow job adds it to `docs/repository-settings-service.md`.
- A pending scenario carries the tags `@pending` and `@dep_<id>` (the id with `-` written `_`, D11), is never started against the stack and never counted as passed (FR-15, NFR-4).

**Waves.**

| Wave | Stories |
| --- | --- |
| 1 | 1.1, 1.3, 1.4 |
| 2 | 1.2, 2.1, 2.4b |
| 3 | 2.2, 2.3 |
| 4 | 2.4a, 3.1 |
| 5 | 3.2a, 5.1 |
| 6 | 3.2b |
| 7 | 3.3a |
| 8 | 3.3b, 4.3, 4.4, 4.5, 4.7 |
| 9 | 4.1, 4.2, 4.6, 4.8, 5.2, 5.3 |
| 10 | 6.1 |
| 11 | 6.2 |

> Assumption: stories of one wave touch disjoint files. Wave 1: 1.1 the ADR files; 1.3 `tests/e2e/Cargo.toml`, the module skeleton under `tests/e2e/org/` (every module file with its doc comment, `harness.rs`, `main.rs` declaring all modules, `steps/mod.rs` declaring `s1` to `s8`; the modules are `pins`, `run_dir`, `stack`, `recorder`, `gateway_seed`, `world`, `clients`, `tokens`, `producer`, `contract`, `pending`, `report`, `compose_kafka`, `compose_service`, `compose_iam` and `steps`), `images.lock`, `pins.rs`, `scripts/e2e-org-pins.sh`; 1.4 `event-types.yaml` and the generated table of `docs/producer-contract.md`. Wave 2: 1.2 `tests/e2e/wire/`, `tests/e2e/world.rs`, `tests/e2e/main.rs` and the one `#[path]` line of `org/harness.rs` that includes the wire module; 2.1 `compose.base.yml`, `compose.kafka.yml`, `compose_kafka.rs` and `scripts/e2e-org-credentials.sh`; 2.4b `recorder.rs`. Wave 3: 2.2 `compose.service.yml` and `compose_service.rs`; 2.3 `compose.iam.yml`, `compose_iam.rs` and `config/`. Wave 4: 2.4a `gateway_seed.rs` and `routes/`; 3.1 `stack.rs`, `run_dir.rs` and `scripts/e2e-org.sh`. Wave 5: 3.2a `world.rs`, `clients.rs`, `tokens.rs` and `main.rs` of `org/`; 5.1 `make/service.mk` and `docs/make-targets-service.md`. Wave 6: 3.2b `producer.rs`, `contract.rs`, the smoke feature and the one preflight call in `org/main.rs`. Wave 7: 3.3a `pending.rs`, `pending.toml` and the filter of `org/main.rs`. Wave 8: 3.3b `report.rs` and the `after` hook and exit of `org/main.rs`; each scenario story owns its feature file and its steps file. Wave 9: the same for its stories; 5.2 owns the workflow, `.github/dependabot.yml`, `docs/repository-settings-service.md` and `.claude/rust-sdlc.yml`; 5.3 owns `compose.real-producers.yml`. A story that adds a check on a file owned by an earlier story (4.8 reads `compose.service.yml`, 4.7 reads `producer.rs`) puts its test in its own steps file (`steps/s6.rs`, `steps/s4.rs`), so no file has two owners in one wave. The size of a wave is a throttle for parallel agents, not an ordering constraint: 4.3, 4.4, 4.5 and 4.7 need only 3.3a, and only 4.1, 4.2, 4.6 and 5.2 need 3.3b (they assert failure attribution or the report), so a wave may be started as soon as its dependencies are done.

## Epic 1: Decision and foundations

### Story 1.1: ADR 0033 records the decisions of the suite

As a maintainer, I want the decisions written down, so that reviewers know why the suite is a feature-gated second target, why the gateway is built from a pinned source, why the recorder lives in the test process and how pending and stand-in results are kept honest.

**Acceptance Criteria:**

- **Given** `docs/adr/` on `main`, **When** `docs/adr/0033-org-wide-end-to-end-suite.md` is written (the number is the next free one at commit time; 0032 is #24's), **Then** it states D1 to D27 in the repository's ADR form (context, decision, consequences, rejected alternatives), names the sources of the research (api-gateway-service `8342051`, user-service `176f402`, core-service `8304100`) and says which scenarios run on day one and which are pending.
- **Given** `docs/adr/README.md`, **When** the row of the new ADR is added, **Then** `make docs-check` and `make lint-repo` pass and no link is broken.
- **Given** ADR 0025 (the trust rule of the principal headers) and ADR 0026 (the CA file and the TLS test broker of issue #19), **When** the ADR is read, **Then** it says it builds on them and amends none, and it records that the broker has no authorizer so the Strimzi ACLs are out of scope.
- **Given** D23, D25 and D26, **When** the ADR is read, **Then** it states the dead SQS endpoint (proved by the spike, no fallback needed), the measurements of the spike (cold gateway build, W, R, the 35 s fence), the pre-merge and post-merge evidence, and that no gate runs the harness tests.

**Depends on:** none

**Result (wave 1):** `docs/adr/0033-org-wide-end-to-end-suite.md` states D1 to D27 (context, decision, consequences, alternatives rejected), names the three source commits, lists the day-one scenarios (1, 2, 3, 5, 7, 8) and the pending ones (4 and 6), and the row is in `docs/adr/README.md` (the row says that 0032 is reserved for #24). Deviation: the story named ADR 0019 as the TLS test broker; ADR 0019 is "Readiness follows the freshness of the tail" and the broker with the private CA is part of ADR 0026 (issue #19), so the ADR builds on 0025 and 0026 and the criterion was amended. Proved by `make docs-check`, `make lint-markdown`, `make lint-spelling` and `make validate-invariants`.

### Story 1.2: The wire clients are shared by both suites

As a maintainer of the harness, I want the SSE, WebSocket and GraphQL-over-SSE parsing in one module, so that the org suite reads frames exactly as the in-process suite does and neither copies the other.

**Acceptance Criteria:**

- **Given** `tests/e2e/world.rs` and its parts, **When** the types `SseEvent`, `StreamBlock`, `SseStream` and the frame, comment and block parsing are moved to `tests/e2e/wire/` with no change of behaviour, **Then** `tests/e2e/world.rs` uses them, `make e2e-tests` passes with the same scenario count and the same results, and `git diff --stat` shows no feature file changed.
- **Given** the module, **When** it is built as part of the `e2e` target and of `e2e_org`, **Then** it depends on `tokio`, `tokio-tungstenite`, `serde_json` and `futures-util` only, holds no reference to `AppWorld`, `tower` or the service crates, and is documented.
- **Given** fake servers on a loopback socket, **When** the parsers read an SSE stream with comments, multi-line `data`, an `id` line and a split chunk boundary, a WebSocket text and close frame, and a GraphQL-over-SSE `next`/`complete` block sequence, **Then** each parsed value is asserted, including a stream that ends without `complete` and a frame split over two reads.
- **Given** that the `e2e` target has `harness = false` (a `#[test]` in it never runs) and `make unit-tests` runs only `--lib --bins`, **When** the wire module is included in `org/harness.rs` with `#[path = "../wire/mod.rs"]`, **Then** its tests run in the target `org_harness` through `cargo test --locked -p e2e-tests --features org --test org_harness` and pass without a broker; they are not run by `make unit-tests`, and the story's results say so. The `make e2e-tests` run stays a `[stack]` criterion of the verify step after wave 2.

**Depends on:** 1.3

**Result (wave 2, verify step: `make tests-with-coverage` passed with 100% of lines and functions, `make integration-tests` 366 of 366, `make e2e-tests` 94 of 94 scenarios):** `tests/e2e/wire/mod.rs` holds `SseEvent`, `StreamBlock`, `SseStream` (over any stream of byte chunks, `Chunks`), the WebSocket helpers `next_text` and `send_command` and the types `StreamError`, `UnexpectedField` and `SocketEnd`; `world.rs` and `steps/event_stream.rs` use them, `main.rs` declares `mod wire`, no feature file changed. Deviations: (1) the parsers return typed errors in place of panics (the org suite names the component that failed; `world.rs` turns them into the same panics); (2) `SseStream` no longer holds an axum `Body`: `world.rs` adapts a body with `next_chunk`, so the module has no HTTP dependency; (3) the dev-dependency `tokio` gains the features `io-util` and `test-util` for the fake servers and paused time of the tests (no new package in `Cargo.lock`); (4) the module contains only what `world.rs` uses, because an item that only the tests use would be dead code in the `e2e` target. Proved by `cargo test --locked -p e2e-tests --features org --test org_harness` (the 25 `wire_tests` pass without a broker; they run only there, not in `make unit-tests`), `make lint-code` and `make format-check`. `make e2e-tests` (verify step after wave 2): 12 features, 94 scenarios and 780 steps passed, the same features as before.

### Story 1.3: The org feature, the targets, the module skeleton and the pins

As a maintainer, I want the suite's targets, modules and pin rules in place before any stack code, so that every later story adds one file and the repository's gates never compile the suite by accident.

**Acceptance Criteria:**

- **Given** `tests/e2e/Cargo.toml`, **When** the feature `org` and the targets `e2e_org` (`harness = false`, `path = "org/main.rs"`) and `org_harness` (`path = "org/harness.rs"`), both with `required-features = ["org"]`, are added together with the dev-dependencies `toml`, `serde` and `yaml_serde` from the workspace table (`clap` is already one; `uuid` is added by the first story that uses it, because `make unused-dependencies` fails on an unused one), **Then** `cargo test --locked -p e2e-tests --test e2e` still builds only the old target, `make unit-tests`, `make tests-with-coverage` and `make mutation-tests-diff` neither compile nor run the new targets, `cargo clippy --locked --workspace --all-targets --all-features -- -D warnings` passes, `Cargo.lock` gains no package and `architecture.toml`, `deny.toml` and the workspace manifest are unchanged.
- **Given** `tests/e2e/org/`, **When** the skeleton exists (`main.rs` and `harness.rs` declare the modules `pins`, `run_dir`, `stack`, `recorder`, `gateway_seed`, `world`, `clients`, `tokens`, `producer`, `contract`, `pending`, `report`, `compose_kafka`, `compose_service`, `compose_iam` and `steps`; the three `compose_*` modules hold the compose-text tests of the stories 2.1, 2.2 and 2.3, `run_dir` the run-directory logic of story 3.1; every module file holds its doc comment and nothing else; `steps/mod.rs` declares `s1` to `s8`), **Then** the feature-enabled build passes `make lint-code` and `make format-check` and the module list is the only shared file of the later stories.
- **Given** `tests/e2e/org/images.lock` and `pins.rs`, **When** the checker parses the lock and scans the `image:` lines of every file under `tests/e2e/org/compose/` (named `compose.*.yml`, D1), **Then** it rejects `latest`, a tag without a digest, a digest that is not `sha256:` plus 64 lower-case hex digits, a source commit that is not 40 hex digits, a `${ORG_E2E_<NAME>_IMAGE}` variable that the lock does not define (the entry `[image.<name>]` or `[source.<name>]` defines `ORG_E2E_<UPPER(name)>_IMAGE`; `[source.service]` with `repository = "self"` and no commit defines `ORG_E2E_SERVICE_IMAGE`, the checkout under test, and `self` is accepted for no other entry), a source without a 40-hex commit that is not `self`, a lock entry that no compose file uses, and a duplicate entry, each with its own named test; it accepts the pinned references of `docker-compose.yml`.
- **Given** `scripts/e2e-org-pins.sh`, **When** `--bump <name>` runs against a lock entry, **Then** it prints the remote `main` commit of a source (through `git ls-remote`) or the digest of a tag (through `docker buildx imagetools inspect`), rewrites exactly one line of the lock and the `bumped` date, and `--print <name>` prints the commit or reference of one entry and changes nothing; both pass `shellcheck` and contain no download by URL.
- **Given** `.templatesyncignore`, **When** the story is done, **Then** the file is unchanged, because its line `tests/e2e/` already covers the manifest, `world.rs`, `main.rs`, `wire/` and `org/`.

**Depends on:** none

**Result (wave 1):** `tests/e2e/Cargo.toml` has the feature `org` and the targets `e2e_org` and `org_harness`; `tests/e2e/org/` holds the skeleton (each module file with its doc comment, `steps/mod.rs` with `s1` to `s8`), `images.lock`, `pins.rs` with its tests (`pins/tests.rs`, 31 tests, one named test for each rule) and `scripts/e2e-org-pins.sh` (`--print` and `--bump`, tested by hand with stand-ins for `git` and `docker`: one line of the entry and the `bumped` date change, `--print` changes nothing, `self` and an unknown entry exit 1). Deviations: (1) `uuid` is not added, because `cargo shear` (`make unused-dependencies`) fails on a dev-dependency that no code uses; the story that first uses it adds it (the criterion was amended). (2) `images.lock` holds only `[meta]` now: the checker rejects an entry that no compose file uses, so each of the stories 2.2 (`[source.service]`) and 2.3 (`[source.gateway]`) adds its entry in the commit that adds its compose file; the comment of the lock says so. (3) `main.rs` of `e2e_org` runs the pin check and exits with its result (a runner with no behaviour at all would leave `pins.rs` as dead code in that target); the tests of `pins.rs` are included by `harness.rs` only (`#[path = "pins/tests.rs"]`), so the runner has no code that only tests use, and later stories that put tests next to a module should do the same. (4) `Cargo.lock` gains the three edges `serde`, `toml` and `yaml_serde` of the package `e2e-tests` and no package. Proved by `cargo test --locked -p e2e-tests --features org --test org_harness` (31 passed), `cargo test --locked -p e2e-tests --features org --test e2e_org` (runs the check, exits 0), `cargo test --locked -p e2e-tests --test e2e --no-run` (the old target builds), `make lint-code`, `make format-check`, `make unused-dependencies` (passes; cargo-shear only warns that the comment-only module files are empty, which the story prescribes), `make lint-shell` and `make lint-toml`. `make unit-tests` and the coverage run do not compile the new targets (feature `org` is off).

### Story 1.4: The registry lists the types the pinned producers write

As a producer author and a gateway maintainer, I want the registry to name the account types that user-service writes, so that scenario 2 can check the contract and a rename in a producer is caught.

**Acceptance Criteria:**

- **Given** `event-types.yaml` and the types of `AccountNotificationFactory` of user-service `176f402`, **When** the seven types `user.account.password_changed`, `user.account.password_reset`, `user.account.email_changed`, `user.account.name_changed`, `user.account.two_factor_enabled`, `user.account.two_factor_disabled` and `user.account.all_sessions_revoked` are added (owner `user-service`, scope `user`, `data` an object with the required string `code` and, for the last, the members `params {reason, revokedCount}`; an empty `history`), **Then** `make check-event-types` passes and the table between the markers of `docs/producer-contract.md` is the regenerated one. The history is written as the block `history:` with `parameters: []` (the flow form `{}` fails yamllint, which wants `{ }`, and Prettier writes `{}` back) and never `parameters: [code]`, because `code` is a forbidden history parameter word (`FORBIDDEN_PARAMETER_WORDS` in `xtask/src/bin/event-types/registry.rs`); a type with an empty history is stored with its type code only, which is what scenario 5 needs.
- **Given** the registry change, **When** `cargo run --locked -p xtask --bin event-types -- value` and `history-value` print the `EVENT_TYPES` and `HISTORY_EVENT_TYPES` values, **Then** each lists the new types (the history value lists them without parameters), and a unit or existing test that compares a configured value with the registry still passes.
- **Given** the type `crm.broadcast`, **When** the story is reviewed, **Then** the description in the pull request records that issue #25 writes `{code: new_version}` while the schema requires `message`, and that the suite uses `{"message", "title", "level"}` (FR-7); the schema is not changed.
- **Given** the owners' proposal (user-service #526 and its architecture), **When** a type name differs from the issue text, **Then** the story's results say that the code won, name the maintainers' approval of the registry change as part of its review, and leave `crm.customer.*` unregistered with a pointer to XR-4.

**Depends on:** none

**Result (wave 1):** `event-types.yaml` lists the seven `user.account.*` types as built by user-service `176f402` (owner `user-service`, scope `user`, `data` with the required string `code`, and for `all_sessions_revoked` the required `params {reason, revokedCount}`), the table of `docs/producer-contract.md` is the regenerated one, and `event-types value` and `history-value` list the new types (the history value lists them without parameters). Deviation: the empty history is written as the block `history:` with `parameters: []`, because the flow form `{}` fails yamllint (`braces` wants `{ }`) and Prettier writes `{}` back; both forms parse to the same registry entry. The code won over the issue text (`user.account.password_changed`, not `user.password_changed`); the maintainers' approval of the registry change is part of the review of the pull request, and `crm.customer.*` stays unregistered (XR-4). For the description of the pull request: issue #25 writes `{code: new_version}` for `crm.broadcast` while the schema requires `message`; the suite uses `{"message", "title", "level"}` (FR-7) and the schema is unchanged. Proved by `make check-event-types` (10 types), `cargo run --locked -p xtask --bin event-types -- value` and `history-value`.

## Epic 2: The stack

### Story 2.1: A TLS and SCRAM Kafka for the whole chain

As the suite, I want one KRaft broker with TLS from a private CA and SCRAM users for every component, so that every connection of the chain is the production shape.

**Acceptance Criteria:**

- **Given** `tests/e2e/org/compose/compose.base.yml` and `compose.kafka.yml`, **When** `docker compose -p notification-org-e2e -f compose.base.yml -f compose.kafka.yml config --quiet` runs, **Then** it passes with the variables of the lock and the pin checker accepts every `image:` line (the broker and the setup job use `apache/kafka:4.3.1@sha256:77e3df9054047a88b520d0cc46e16696d3b22022e1d580aeccd2632df6532837`).
- **Given** `scripts/kafka-tls-setup.sh`, **When** the one-shot `kafka-tls-setup` runs into `<run dir>/kafka-tls`, **Then** `ca.pem` and `server.p12` exist, the certificate's SAN names `kafka-tls`, `localhost` and `127.0.0.1`, and the script is reused unchanged [stack].
- **Given** the service `kafka-tls`, **When** it starts, **Then** it serves `SECURE` (`kafka-tls:9096`) and `SECURE_HOST` (published as `127.0.0.1:19097:9097`) with `SASL_SSL` and `SCRAM-SHA-512`, `KAFKA_ADVERTISED_LISTENERS` contains `SECURE_HOST://localhost:19097` (a compose-text test in `compose_kafka.rs`; the root file advertises `localhost:9097`, which would send the host-side stand-in producer's metadata to the wrong port, and the certificate's SAN has `localhost`), `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR`, `KAFKA_TRANSACTION_STATE_LOG_MIN_ISR` and `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR` are 1 (the transactional producer of IAM's relay needs them; the spike ran with these values), and the health check passes only when the topics and all six users exist [stack]; a producer on the host reaches the broker through the advertised listener [stack].
- **Given** `kafka-init`, **When** it is read, **Then** it creates `notifications` (one partition), `iam.events.v1` (`cleanup.policy=delete`) and `iam.policy.state.v1` (`cleanup.policy=compact`), the two IAM topics with one partition, replication factor 1, `min.insync.replicas=1`, `unclean.leader.election.enable=false` and `message.timestamp.type=LogAppendTime` (exactly `scripts/kafka-topics-fixture.sh` of the gateway at the pinned commit: `relaxed` gates relax only replication and `min.insync.replicas`, the other rules still apply to the gateway's policy bootstrap and relay), and the SCRAM users `notification-service`, `org-producer`, `iam-control`, `iam-gateway`, `iam-gateway-bootstrap` and `user-service` with the run's password; a unit test of the compose text (`compose_kafka.rs`) asserts every setting, and `kafka-configs --describe` of each IAM topic reads back the four settings [stack].
- **Given** `scripts/e2e-org-credentials.sh`, **When** `init` runs, **Then** it writes the key pair (`jwt-public-keys.pem` is the gateway's file) and the SCRAM password into the run directory (mode 0600 for the private key and the password), signs no token, writes nothing outside `target/`, passes `shellcheck`, and `make secrets-scan` finds nothing; **and When** `token <principal>` runs for user A, user B, `org-admin` and `org-nobody`, **Then** it prints one RS256 token whose claims (decoded by the unit test of story 3.2a, which owns `tokens.rs`) are `iss`, `aud`, `sub`, `sid`, `jti`, `roles`, `iat`, `nbf` and an `exp` ten minutes after `iat` (below the gateway's 900 s `MAX_TOKEN_LIFETIME` and service-token limit), prints `::add-mask::` when `CI` is set, and writes no file.
- **Given** the compose service, **When** it is read, **Then** it follows NFR-8: `cap_drop: [ALL]`, `no-new-privileges`, ports on `127.0.0.1`, a health check, no `latest`.

**Depends on:** 1.3

**Result (wave 2):** `compose.base.yml` and `compose.kafka.yml` (services `kafka-tls-setup`, `kafka-tls`, `kafka-init`), `scripts/e2e-org-credentials.sh` (`init`, `token`) and the tests `compose_kafka/tests.rs` (14 compose-text and script tests, included by `harness.rs` only). Deviations: (1) `kafka-init` runs in the network namespace of the broker (`network_mode: service:kafka-tls`) so that it reaches the plaintext `INTERNAL` listener on `localhost:9094`, which is advertised as `localhost` and is not reachable from another container; (2) the health check of the broker verifies the three topics and the six users that `kafka-init` makes, and the project's other services wait for `kafka-init` as well; (3) the run directory and the password are required variables (`ORG_E2E_RUN_DIR`, `ORG_E2E_KAFKA_PASSWORD`, no default), so `docker compose config` needs them set (story 3.1 sets them for `check`); (4) `org-nobody` is a service principal (`ROLE_SERVICE`, subject `org-nobody`) like the gateway's own load-test "nobody", `user-a` and `user-b` carry `ROLE_USER` and a UUID v7 of `principals.env`; the run directory must be an absolute path with a `/target/` component. Proved [stack] on a real run of the two files: all three services reached their state (`kafka-init` exit 0, `kafka-tls` healthy), `kafka-topics --describe` and `kafka-configs --describe` read back the settings of the three topics, the certificate's SAN is `kafka-tls`, `localhost`, `127.0.0.1`, a TLS handshake with `ca.pem` against `127.0.0.1:19097` verified, the container has `cap_drop ALL` and `no-new-privileges`. Not proved: SASL login of a client with each of the six users and the host-side producer through the advertised listener (story 3.2b's stand-in producer is the first client). `docker compose config --quiet` passes; `make lint-shell` and `make secrets-scan` pass; `make lint-prettier` and `make lint-repo` (yamllint) could not run in the sandbox (no route to the package registries).

### Story 2.2: The service and its Valkey Cluster

As the suite, I want notification-service running as an operator would run it behind the gateway, so that the scenarios exercise the real binary and the real history store.

**Acceptance Criteria:**

- **Given** `tests/e2e/org/compose/compose.service.yml`, **When** `docker compose config --quiet` runs with the base and Kafka files, **Then** it passes and the file defines three Valkey nodes with the setup script of `docker-compose.yml` (`scripts/valkey-cluster-node.sh`), the digest of `valkey/valkey:9.2.1@sha256:169567d6...`, and the service `notification-service` from the image `${ORG_E2E_SERVICE_IMAGE}` (the lock entry `[source.service]` with `repository = "self"`, built from the checkout with `--target prod`, or loaded by the workflow, D3); the compose-text tests of this story are in `org/compose_service.rs`.
- **Given** the service's environment, **When** it is read, **Then** it sets `KAFKA_BOOTSTRAP_SERVERS=kafka-tls:9096`, `KAFKA_SECURITY_PROTOCOL=sasl_ssl`, `KAFKA_SASL_MECHANISM=SCRAM-SHA-512`, `KAFKA_SASL_USERNAME=notification-service`, the password from the run, `KAFKA_TLS_CA_FILE` to the mounted `ca.pem`, `KAFKA_TOPIC=notifications`, `VALKEY_URLS` of the three nodes, `EVENT_TYPES` and `HISTORY_EVENT_TYPES` from the registry (story 1.4), `CORS_ALLOWED_ORIGINS=https://crm.example.test`, `EVENT_TAIL_STALE_AFTER=6s` (it must stay above `KAFKA_REQUEST_TIMEOUT`, default 3 s, `docs/operations.md`, or a slow watermark read fails the probe; scenario 7's lower bound for W is derived from this line, D12), `STREAM_KEEP_ALIVE=2s` (default 15 s; range 1 s to 5 m; scenario 7 needs a keep-alive in every window of 9 s or more, and `SHUTDOWN_GRACE_PERIOD`, 30 s, stays longer as the service requires; the gateway's `STREAM_IDLE_TIMEOUT` and the route's `idleTimeoutMs` stay above it), `IAM_EVENTS_ENABLED=false` with a comment that scenario 6 flips it (PR #57 defaults the setting to `true`, so a merge of #24 would otherwise change the behaviour of every scenario while scenario 6 is pending; `main` ignores the variable), `APP_ENV=prod`, and publishes `127.0.0.1:18081` for the health probe and the recorder's forward target only.
- **Given** the container, **When** it starts after the broker and the cluster are healthy, **Then** `GET /api/health` answers 204 and `GET /api/events/status` shows `ready`, with the service's own health check of `docker-compose.yml` [stack].
- **Given** a wrong CA file or a wrong SCRAM password, **When** the service starts, **Then** its readiness probe names the TLS or credentials cause (the documented reasons), which the harness maps to the component `notification-service` in story 3.1's wait error [stack].
- **Given** the service file, **When** it is read, **Then** it holds no secret literal, uses the hardening anchors of `docker-compose.yml`, and the pin checker accepts it.

**Depends on:** 2.1

### Story 2.3: The IAM control plane and the gateway data plane

As the suite, I want the real gateway behind real IAM, so that the principal headers, CORS and stream handling are the gateway's own.

**Acceptance Criteria:**

- **Given** `tests/e2e/org/compose/compose.iam.yml` and `config/`, **When** `docker compose config --quiet` runs with the other files, **Then** it defines PostgreSQL (pinned by digest, which story 1.3's checker requires), a Valkey for the rate-limit store (the digest-pinned `valkey/valkey:9.2.1@sha256:169567d6288e5f08aa141847c0c3e0864a32e727682ca6f052a20567c7103ef8` of the service's cluster, which the spike ran as the store, so no second Valkey pin), Loki (`grafana/loki:3.4.2@sha256:58a6c186ce78ba04d58bfe2a927eff296ba733a430df09645d56cdc158f3ba08`, with the `config/loki.yaml` of the spike), the job `iam-migrate`, the control plane `iam-control` (`serve`) and the data plane `iam-gateway` (`gateway`, `read_only: true`, `cap_drop: [ALL]`), all from `${ORG_E2E_GATEWAY_IMAGE}`, and the checker accepts every reference; the administrator is created by the stack driver with `docker compose exec iam-control /app/service iam-bootstrap --admin-service org-admin --iam-host iam.org.test` (the measured form, so no bootstrap service); the compose-text tests of this story are in `org/compose_iam.rs`.
- **Given** the control plane's environment, **When** it is read, **Then** it sets `DATABASE_URL`, `KAFKA_BOOTSTRAP_SERVERS=kafka-tls:9096`, `KAFKA_SECURITY_PROTOCOL=SASL_SSL`, `KAFKA_SASL_USERNAME=iam-control`, `KAFKA_SASL_PASSWORD`, `KAFKA_CA_FILE` (the gateway's name of the CA file; the service's is `KAFKA_TLS_CA_FILE`), `KAFKA_CONFIG_GATES=relaxed`, `POLICY_TOPIC=iam.policy.state.v1`, `EVENTS_TOPIC=iam.events.v1`, `LOKI_QUERY_URL=http://loki:3100`, `JWT_PUBLIC_KEYS_FILE`, `FRESHNESS_HARD_BOUND=30s` (the variable belongs to the control plane as well as the gateway, whose `T_hard` it raises), `SYNC_FENCE_POD_DISCOVERY=static` and `SYNC_FENCE_STATIC_PODS=iam-gateway=iam-gateway:9090` (the default `kubernetes` discovery lists nothing outside a cluster, so a write in `propagated` mode would stay unconfirmed for `FRESHNESS_HARD_BOUND` plus `SYNC_FENCE_MARGIN`, 30.5 s; the gateway's documentation names `static` as the choice of compose and of the end-to-end suite), `APP_ENV=dev`, and publishes the control plane on `127.0.0.1:18082` for the seed; `USER_EVENTS_TOPIC` stays unset (no user-event consumer runs).
- **Given** the gateway's environment, **When** it is read, **Then** it sets `UPSTREAM_DISCOVERY=static` with the generated endpoints file naming Service `notification-service` at `host.docker.internal:${ORG_E2E_RECORDER_PORT}` (`extra_hosts: host-gateway`), `JWT_PUBLIC_KEYS_FILE` to the run's key, `KAFKA_SECURITY_PROTOCOL=SASL_SSL`, `KAFKA_SASL_USERNAME=iam-gateway`, `KAFKA_BOOTSTRAP_SASL_USERNAME=iam-gateway-bootstrap` with the run's passwords, `KAFKA_CA_FILE`, `KAFKA_CONFIG_GATES=relaxed`, `APP_ENV=dev`, `RATE_LIMIT_STORE_URL`, `LOKI_PUSH_URL`, `POD_NAME`, `POD_NAMESPACE=org`, `GATEWAY_ZONE`, `FRESHNESS_HARD_BOUND=30s`, `STREAM_IDLE_TIMEOUT` above the service's keep-alive (2 s, story 2.2), `GATEWAY_INTERNAL_LISTEN=0.0.0.0:9090`, and publishes `127.0.0.1:18443` (public) and `127.0.0.1:19090` (the internal listener, whose `/internal/freshness` scenario 7 reads, D12); the generated endpoints file names `notification-service` at the recorder and `iam-control` at `iam-control:8081`, as the spike's file does.
- **Given** D23, **When** the IAM services are read, **Then** `iam-migrate` and `iam-control` set `AWS_REGION=us-east-1`, the literal placeholders `AWS_ACCESS_KEY_ID=test` and `AWS_SECRET_ACCESS_KEY=test`, `AWS_ENDPOINT_URL_SQS=http://sqs.invalid:4566` and short `SQS_CONNECT_TIMEOUT` and `SQS_OPERATION_TIMEOUT`, no LocalStack or AWS service exists in any file, and the health checks and the stack wait use `/ping` (`service healthcheck`, `--mode gateway`), never `/api/health` (which answers 500 with a failure named `message_broker`, measured); a harness unit test asserts these lines and that no host AWS variable is passed through.
- **Given** the build, **When** the script builds `${ORG_E2E_GATEWAY_IMAGE}` from `source api-gateway-service@<commit>` of the lock with the Git URL context and `--target prod` (locally, no cache argument) or `ORG_E2E_PREBUILT=1` finds it loaded, **Then** the build arguments and the named build context for a TLS-intercepting proxy are documented in a comment and no tracked file of the gateway is needed [stack].
- **Given** the stack, **When** it starts, **Then** `iam-control` and `iam-gateway` report healthy (`/ping`) although IAM's own `/api/health` answers 500 with the failure `message_broker`, the gateway has applied the bootstrap snapshot from `iam.policy.state.v1` (it passed the topic-configuration check of the gateway), a request without a token to an unknown path answers 401 or 404 from the gateway, `GET http://127.0.0.1:19090/internal/freshness` answers with a `proofAgeMs`, and a write with `Prefer: wait=propagated` (for instance the role-permission PUT of story 2.4a) returns `complete` and not an unconfirmed outcome [stack]; the spike proved the dead endpoint (so the LocalStack fallback is dropped) but read the internal listener from inside the network and used `wait=published` only, so if the published listener does not answer the story switches to the `org-probe` sidecar of D12, and if `propagated` does not complete it records the failure and the fallback of D23.
- **Given** the gateway source commit, **When** `scripts/e2e-org-pins.sh --bump gateway` prints a commit, **Then** the story records the commit it pinned and the date it read it (the remote `main` is 8342051 on 2026-12-07).

**Depends on:** 2.1

### Story 2.4a: Seed the gateway and the route fixture

As the suite, I want the gateway configured through IAM's API from one route fixture, so that every scenario reaches the service through the real route table and policies.

**Acceptance Criteria:**

- **Given** `tests/e2e/org/routes/notification-service.json`, **When** it is parsed, **Then** it lists `GET /api/events/stream`, `GET /api/events/ws`, `GET` and `POST /api/graphql` (with `graphql` and `streaming`), `GET /api/event-types`, `GET /api/events/status`, `GET /api/notifications/status` (an operator route), the notification routes (`GET /api/notifications`, `GET /api/notifications/state`, `GET /api/notifications/unread-count`, `PUT /api/notifications/{id}/read`, `POST /api/notifications/mark-all-read`, `DELETE /api/notifications/{id}`), `streaming: true` on the stream routes, `idleTimeoutMs` 60 000, `forwardCredentials`-compatible `upstreamId` placeholder `UPSTREAM`, and a `cors` object with the keys `origins` (the exact origin `https://crm.example.test`), `methods`, `headers` (`Accept`, `Content-Type`, `Last-Event-ID` and `If-None-Match`), `allowCredentials` and `maxAgeSeconds` (the other spelling, `allowedOrigins`, is a 422 at IAM: `additionalProperties` is false), the route host `gw.org.test` (it must differ from IAM's `iam.org.test`) and no route that is not an operation of the snapshot (the gateway answers 403 `unknown_operation` for one); a unit test checks the file against the paths of `.github/openapi-spec/spec.yaml` so that no route of the file is missing from the contract and every path of the contract that the file leaves out (health, metrics, docs) is in a named omission list with a reason.
- **Given** the OpenAPI snapshot, **When** the seed prepares `document`, **Then** it is the JSON text of the snapshot (converted with `yaml_serde`; IAM refuses YAML: "The document must be a JSON object; YAML is not accepted"), a unit test parses it as a JSON object with `openapi` and `paths` and asserts that the unquoted timestamps of the snapshot (for instance `example: 2026-12-01T10:00:00Z`) are strings in the JSON, and the GraphQL SDL is the text of `.github/graphql-spec/spec`.
- **Given** a fake IAM that records calls, **When** `gateway_seed` runs, **Then** it calls, in order, `POST /api/upstreams` (with `name`, `namespace` equal to the gateway's `POD_NAMESPACE`, `service`, `catalogService`, `port` of the recorder, `protocol`), `POST /api/openapi-specs`, `POST /api/openapi-specs/{id}/permissions`, `POST /api/graphql-specs`, `POST /api/graphql-specs/{id}/permissions`, `PUT /api/route-configurations/{host}?dryRun=true` with the `If-Match` of the read, the same without `dryRun` and with `Prefer: wait=published`, `POST /api/roles` (the answer carries the role's ETag), `PUT /api/roles/{id}/permissions` with that ETag as `If-Match` (the keys `rest:notification:*` and `gql:notification:*` for `org-subscriber`) and `POST /api/user-roles` (`subject` kind `user`, `roleId`, `scope` kind `global`) for user A, user B and the administrator, each with an `Idempotency-Key`, and a non-2xx answer at any step ends the run with the component `iam`, the step and the response body (the token redacted); the administrator token is minted for the seed through the tokens module of story 3.2a's contract (a function argument here, so the seed is testable without it).
- **Given** the stack, **When** the seed runs against the real IAM, **Then** every call answers 2xx (the spike's recordings of the same calls against the real IAM are the fixtures of the fake-IAM test), the dry run lists the routes as `added`, and a request with `Host: gw.org.test` and A's token to `GET /api/event-types` through the gateway reaches the recorder [stack].

**Depends on:** 1.3, 2.3

### Story 2.4b: The recorder

As the suite, I want every request that reaches the service recorded with its headers as sent, so that scenarios 2, 3 and 8 can see what the service sees.

**Acceptance Criteria:**

- **Given** the recorder bound to a fake socket, **When** it relays a request with `X-IAM-Subject`, `x_iam_subject`, a body of `Content-Length` bytes, an SSE answer that never ends, a WebSocket upgrade with frames both ways and a connection the client closes half way, **Then** the log holds one record per request with the headers by their exact names, the bytes pass unchanged in both directions, a chunked request body is refused with a 411 and a record, and no record holds an `Authorization` value (redacted by name).
- **Given** the recorder, **When** the harness queries the log by path and a time window, **Then** it returns the records in arrival order and the query for a path without records is empty, not an error.
- **Given** the bind rule of D6, **When** the bind address is chosen, **Then** a unit test shows: on Linux the gateway address that `docker network inspect bridge` reports; on another host `127.0.0.1` (Docker Desktop forwards `host.docker.internal` to the host's loopback); and `ORG_E2E_RECORDER_BIND` overrides both. The default is never `0.0.0.0` and never the address of the compose network, which the gateway container cannot reach as `host.docker.internal`; `0.0.0.0` is used only when the probe of the next criterion fails on a non-Linux host, with a warning.
- **Given** the peer allowlist of D6 (loopback, the subnet of the `org` network, the bridge gateway address and the CIDRs of `ORG_E2E_RECORDER_ALLOW`), **When** a unit test connects from an allowed peer of each kind and from one outside them, **Then** the allowed requests are relayed and recorded, the other connection is closed before a byte is read and a `peer_rejected` record names the peer (the seed probe's failure message quotes it).
- **Given** the stack, **When** the gateway forwards a request to `host.docker.internal:<port>`, **Then** the recorder receives it from an allowed peer, on Linux and on Docker Desktop with the loopback default (the probe at the end of the seed; a failed probe on a non-Linux host rebinds to `0.0.0.0` with the allowlist and a warning, a failed probe on Linux fails with the component `recorder`) [stack]; the spike used a stub container as the upstream, so this path is not yet measured.

**Depends on:** 1.3

**Result (wave 2):** `recorder.rs`, `recorder/relay.rs`, `recorder/bind.rs` and `recorder/tests.rs` (16 tests on fake upstreams of a loopback socket, a non-loopback address of the host for the allowlist and a fake `docker` through `echo` and `false`). The recorder reads the requests on the client side only (head, then `Content-Length` bytes, then the next head) and copies the answer back as bytes, so keep-alive connections, event streams and WebSockets need no parsing of the answer; after an `Upgrade: websocket` head the client's bytes pass as they are. Deviations: (1) `mod recorder;` is removed from `org/main.rs` (the runner cannot hold an unused module, because the lint run builds it with `cfg(test)` and dead code fails); story 3.2a or 2.4a adds it back in the commit that uses it; (2) a head that is not a request, a bad `Content-Length` and a head above 64 KiB are refused with 400 or 431 and not recorded; a request whose service is down gets a 502; a client that closes its side ends the connection (an HTTP/1.0 client that half-closes and waits is not supported); (3) the redacted headers are `Authorization`, `Proxy-Authorization` and `Cookie`; (4) the peer allowlist always includes loopback, so the rejection test reaches the recorder from the host's own non-loopback address (it fails, not skips, on a host without one). Not proved (`[stack]`): the gateway container reaching the recorder as `host.docker.internal` on Linux and Docker Desktop (story 2.4a's probe, story 6.2). Proved by `cargo test --locked -p e2e-tests --features org --test org_harness`, `make lint-code`, `make format-check`.

## Epic 3: The harness

### Story 3.1: The stack driver and the entry script

As the suite, I want one script and one driver that start, wait for, pause, unpause and tear down the project, so that every scenario and every target uses the same lifecycle and a failure names the component that did not come up.

**Acceptance Criteria:**

- **Given** `scripts/e2e-org.sh`, **When** it is called with `up`, `run`, `down`, `check`, `guard`, `scope` or `redact`, **Then** each subcommand does what D16, D17 and D18 say (`check` skips `docker compose config --quiet` with a notice when the docker CLI or its compose plugin is absent, which a test with a fake `PATH` shows; `scope` prints `relevant=true` for each path of the `harness` job's list and `relevant=false` for a documentation-only change, from `BASE_SHA` and `HEAD_SHA`; `redact` replaces a JWT-shaped token and the run's SCRAM password in standard input and nothing else, one test per pattern), an unknown subcommand prints the usage and exits 2, `set -euo pipefail` is on, the script passes `shellcheck` and `make lint-repo`, contains no download by URL and runs no make target (gate G31 (b) and (d)).
- **Given** `up`, **When** it runs, **Then** it makes a fresh run directory, runs `scripts/e2e-org-credentials.sh init`, builds `${ORG_E2E_SERVICE_IMAGE}` and `${ORG_E2E_GATEWAY_IMAGE}` from the checkout and the lock with plain `docker build` (no cache argument) or, under `ORG_E2E_PREBUILT=1`, builds nothing and fails with the component `harness` and the image name when an image is not loaded, runs `docker compose -p "$ORG_E2E_PROJECT" -f compose.base.yml -f compose.kafka.yml -f compose.service.yml -f compose.iam.yml up --detach --wait` and prints the pins and the image ids [stack].
- **Given** `up` run twice, **When** the second run starts, **Then** `run_dir.rs` creates a new run directory (`target/e2e-org/run/<timestamp>-<pid>/`, recorded in `target/e2e-org/current`), so the CA is per run and a kept certificate of an earlier run is never reused (`scripts/kafka-tls-setup.sh` keeps existing files); the pruning keeps the last three run directories and a directory that cannot be removed (a file written by a container may belong to root) is a warning and not a failure (unit tests of the selection and of the warning with a fake directory; the difference of the two CA files is `[stack]`).
- **Given** `stack.rs`, **When** a fake `docker` binary on `PATH` answers `compose ps` with a service `unhealthy`, **Then** `wait_healthy` fails at its deadline with the component name mapped from the service name (`kafka-tls` to `kafka`, `notification-service` to `notification-service`, `iam-gateway` to `gateway`, `iam-control` to `iam`, the Valkey nodes to `valkey`) and the last status; `pause(service)`, `unpause(service)` and `logs(service, lines)` call `compose pause`, `compose unpause` and `compose logs` with the project, and each failure of a command names the command and its exit status.
- **Given** `down`, **When** it runs twice, **Then** the second run succeeds, a paused service is unpaused before the project is removed, and `run` calls `down` in a trap on every exit path unless `ORG_E2E_KEEP=1`, collecting the logs of every service into the run directory first when the test run failed.
- **Given** `guard`, **When** it is called as `guard <event> <leg> <head_sha> <last_success_sha>`, **Then** a table of cases decides `skip` or `run` (schedule, lock leg, equal shas: skip; schedule, lock leg, different shas or an empty last sha: run; schedule, heads leg: run; dispatch: run; labelled pull request: run), the unit tests in `org_harness` cover each row and an unknown event, and the call prints the gateway commit once (`--print gateway` of the lock for the lock leg, `git ls-remote` of the remote `main` for the heads leg, with a fake `git` in the test; a failure of `ls-remote` fails the guard with the component `harness` and never falls back to the lock silently), which the workflow gives to the build and to `run` as `ORG_E2E_GATEWAY_COMMIT` (D27).

**Depends on:** 2.2, 2.3

### Story 3.2a: The world, the principals and the clients through the gateway

As the author of a scenario, I want a world with ready clients and fresh principals, so that a scenario is a feature file and a short steps file.

**Acceptance Criteria:**

- **Given** `org/world.rs` and `org/main.rs`, **When** the runner is built, **Then** `OrgWorld` holds the run directory, the principals (A, B, administrator, nobody), the endpoints (gateway, service, broker, recorder), the open clients and a scenario's own ids; the runner uses `max_concurrent_scenarios(1)`, `fail_on_skipped_with` like the existing runner and `run` (not `run_and_exit`), reads `tests/e2e/org/features/`, runs the seed of story 2.4a once before the first scenario, and closes every client in `after`.
- **Given** `tokens.rs` and a fake `scripts/e2e-org-credentials.sh` on a temporary path, **When** a `before` hook of the runner runs, **Then** it calls `token` for the four principals, a unit test of this story runs the real `token` subcommand with `openssl` on a temporary key pair and decodes the claims (`iss`, `aud`, `sub`, `sid`, `jti`, `roles`, `iat`, `nbf` and an `exp` ten minutes after `iat`, below the 900 s limits), a scenario starts only with tokens whose `iat` is under two minutes old (asserted, with a clock fake), `world.refresh_tokens()` mints them again, a failing script ends the scenario with the component `harness`, and the token budget test of D8 passes (the sum of the deadlines of one scenario plus the repeatable stack wait is below the token lifetime minus two minutes).
- **Given** `clients.rs` on the shared wire module and fake servers, **When** `open_sse`, `open_websocket` and `open_graphql_sse` connect with a bearer token to a `userId` and `types`, **Then** each yields frames with id, type, scope and data, a deadline-bound `next_frame`, the keep-alive comments, the end of the stream, the WebSocket close code and a reconnect with `Last-Event-ID` or `notificationCursor`; a deadline expiry names the component that should have produced the frame (the gateway for a refused open, the service for a missing event).
- **Given** a request helper over the gateway (`get`, `options`, `post` with optional extra headers and an `Origin`), **When** it is run against a fake HTTP server, **Then** it returns status, headers (names as received) and body, sends `Host: gw.org.test` (the route host of story 2.4a; the connection goes to `127.0.0.1:18443`), and a connect failure names the component `gateway`.
- **Given** the stack, **When** the runner starts without a scenario, **Then** it reaches the gateway, the service and the recorder and the seed succeeds [stack].

**Depends on:** 1.2, 2.4a, 2.4b, 3.1

### Story 3.2b: The stand-in producer, the contract preflight and the smoke feature

As the author of a scenario, I want a producer and a contract check, so that a scenario writes valid events and a renamed type fails first.

**Acceptance Criteria:**

- **Given** `producer.rs` and a fake broker connection trait, **When** `produce(envelope)` builds an envelope, **Then** the `id` is a lowercase UUID whose version nibble is 7 and variant bits are 10, `occurredAt` ends with `Z`, `userId` is present exactly when the registry scope of the type says so, `data` is checked against the registry schema by the validator of `contract.rs`, the settings are `acks=all` and idempotent without transactions, and an envelope that any rule of `producer-kit/manifest.json` rejects (every sample is run) is refused with the component `producer` before it is written; the label `producer=stand-in` is attached to the world.
- **Given** `contract.rs`, **When** it validates `data` against a schema of `event-types.yaml`, **Then** the hand-written validator supports exactly the vocabulary that the registry uses (`type` object, string and integer, `required`, `properties`, `additionalProperties: false`, string `minLength` and `maxLength`, `enum`, integer `minimum`; no new crate is added), each keyword has a test for a value inside and one outside its bound, and an unknown keyword fails the check instead of passing silently.
- **Given** `contract.rs`, **When** the preflight reads `event-types.yaml`, **Then** it fails with the component `contract` when a type the suite writes is not registered or its scope differs, passes for `crm.broadcast` and the seven `user.account.*` types of story 1.4, and compares `EVENT_TYPES` and `HISTORY_EVENT_TYPES` of `compose.service.yml` with the output of the registry tool (`value`, `history-value`), failing on a difference; the runner calls it before the seed.
- **Given** the stack, **When** the smoke feature `00_smoke.feature` opens an SSE stream for user A through the gateway, writes one `crm.broadcast` with the stand-in and reads it, **Then** the frame arrives with the written `id` (story 4.1 deletes the smoke feature, which it supersedes) [stack].

**Depends on:** 1.4, 3.2a

### Story 3.3a: The pending register, the filter and the feature order

As a release manager, I want every scenario that waits on another repository tagged, registered and never started, so that a pending scenario is never mistaken for a green one.

**Acceptance Criteria:**

- **Given** `pending.toml` and `pending.rs`, **When** the register is loaded, **Then** each entry has `kind`, `repository`, `number`, `title`, `blocks`, `flip` and `proposal`, a `@dep_<id>` tag (the id with `-` written `_`) whose id is missing fails the harness check, a `@pending` tag without a `@dep_` tag fails it, an entry that blocks no scenario fails it, and the entries XR-1 to XR-8 and `PR-57` (the pull request of #24) exist with their blocks.
- **Given** the feature files, **When** the effective tags of a scenario are computed, **Then** they are the tags of the feature, of the enclosing rule and of the scenario together (the closure of `filter_run` receives `(feature, rule, scenario)` and cucumber's own filter chains the three), the line scanner of `Scenario:`, `Rule:` and tag lines does the same, and a test with a feature-level `@pending`, a rule-level tag and a scenario-level tag proves that a scenario of a feature tagged `@pending` is dropped and listed pending.
- **Given** the runner, **When** it is built with `filter_run`, **Then** the filter drops every scenario whose effective tags include `@pending` and every scenario outside the tag expression of the environment variable `ORG_E2E_TAGS` (parsed with `gherkin::tagexpr::TagOperation`, a test with `@S1`, `@S1 and not @destructive` and a malformed expression that fails the run with the component `harness`), no `--tags` or `--name` option of cucumber is accepted (it would replace the filter: a test builds the options and asserts the pending scenario is still dropped), a dropped scenario is never started and never counted as skipped by `fail_on_skipped_with`, and a unit test lists the feature files, asserts that the sorted order ends with the `@destructive` feature and that every scenario carries `@S<n>` and `@org`, both read from the effective tags.
- **Given** the feature files, **When** the scanner lists the scenarios that the run did not start, **Then** each is a record `pending` with the dependency of its register entry or `skipped (filtered)` with the reason "filtered" (the rendering is story 3.3b's).

**Depends on:** 3.2b

### Story 3.3b: The report, the exit status and the dependency guard

As a release manager, I want every scenario reported as passed, failed, pending or skipped with its component, so that a red nightly run points at the cause.

**Acceptance Criteria:**

- **Given** the `after` hook of the runner, **When** a started scenario finishes, **Then** its outcome comes from the `ScenarioFinished` value (`StepPassed`; `StepSkipped` fails the run; `StepFailed` and `BeforeHookFailed` carry the failure), and the records of story 3.3a complete the list of scenarios as `pending` with the dependency, flip text and link of the register entry or as `skipped (filtered)`.
- **Given** a fake `gh` that answers `merged` or `closed` for a dependency of this repository, **When** the report's guard runs, **Then** the report gains the warning "dependency resolved, remove the tag <flip>"; a fake that fails, and a `PATH` without `gh`, yield the warning "state unknown", never a failure; and, for each source of the lock, a line `lock is N commits behind <repository> main` from a fake `gh api compare` answer, or a warning when it fails (D27).
- **Given** `report.rs`, **When** a run result with passed, failed, pending and skipped scenarios and a failure that carries a component, a step, an expected and an actual value and a log excerpt is rendered, **Then** `report.json` has the schema of D15, `report.md` shows the table, a section per failure, the pins, the producer label for every scenario that used the stand-in and, for scenario 7, W, R and the peak proof age; a token pattern, a UUID of a user, a SCRAM password and a `data` member are redacted from every excerpt (one test per pattern); and the exit status is 1 exactly when a scenario failed or a pin or contract check failed, which `run` returns by exiting itself.
- **Given** `$GITHUB_STEP_SUMMARY`, **When** it is set, **Then** the markdown report is appended to it and nothing else.

**Depends on:** 1.4, 3.3a

## Epic 4: The scenarios

### Story 4.1: Scenario 1, broadcast on three transports

As a CRM user on any transport, I want a broadcast to reach every connected client, so that an announcement is never missed because of how a client is connected.

**Acceptance Criteria:**

- **Given** `features/01_s1_broadcast.feature` tagged `@S1 @org`, **When** two clients per transport (SSE, WebSocket, GraphQL over SSE) are connected through the gateway with the tokens of user A and user B and the type `crm.broadcast`, **Then** the step layer opens all six and each reports connected; the story deletes `00_smoke.feature`, which this scenario supersedes.
- **Given** the six clients, **When** the stand-in writes one `crm.broadcast` with `{"message": "A new version is available", "title": "new_version", "level": "info"}`, **Then** each client receives exactly one event with the written `id`, `type` `crm.broadcast` and the same `data`, within 15 s (FR-7) [stack].
- **Given** the scenario's end, **When** a second `crm.broadcast` is written, **Then** no closed client holds a pending read and the scenario leaves no open connection (the world's `after` closes them).
- **Given** a failure, **When** a client does not receive the event, **Then** the report names the component `notification-service` when the other transports got it and `gateway` when the gateway answered the open with a refusal, with the step text (asserted against fake clients in the steps' unit tests, which need the failure attribution of story 3.3b).

**Depends on:** 3.2b, 3.3b

### Story 4.2: Scenario 3, a forged identity is stripped

As a security reviewer, I want proof that a client cannot choose its identity at the service, so that the principal headers can be trusted behind the gateway.

**Acceptance Criteria:**

- **Given** `features/03_s3_forged_identity.feature` tagged `@S3 @org`, **When** user A's token opens `GET /api/events/stream?userId=<A>` with the extra headers `X-IAM-Subject: <B>`, `X_IAM_Subject: <B>`, `X-IAM-Session: forged` and `X-Forwarded-For: 203.0.113.9`, **Then** the recorder's record of that request holds `X-IAM-Subject` equal to A, `X-IAM-Subject-Kind` `user`, `X-IAM-Session` equal to A's `sid`, an `X-IAM-Policy-Version`, no header whose name folds to `x-iam-subject` other than the gateway's, and an `X-Forwarded-For` that is not `203.0.113.9` [stack].
- **Given** that stream and user B's stream, **When** the stand-in writes `user.account.name_changed` for B and then for A, **Then** A's stream receives only A's event and B's stream only B's, so the forged header changed nothing about delivery [stack].
- **Given** the same request on an anonymous route of the fixture (the health probe is not one; the story uses a request without a token to a protected route), **When** the gateway answers, **Then** it is 401 and the recorder holds no record for it, which shows the refusal happens before the upstream [stack].
- **Given** the step layer, **When** the record query is fed a record in which the forged header survived, **Then** the assertion fails with the component `gateway` and names the header (unit test).

**Depends on:** 3.2b, 3.3b

### Story 4.3: Scenario 8, CORS and the security headers

As the CRM's maintainer, I want the browser rules of the edge proved from the CRM origin, so that a page of the CRM can open a stream through the gateway.

**Acceptance Criteria:**

- **Given** `features/08_s8_cors_csp.feature` tagged `@S8 @org`, **When** the harness sends `OPTIONS /api/events/stream` with `Origin: https://crm.example.test`, `Access-Control-Request-Method: GET` and `Access-Control-Request-Headers: last-event-id`, **Then** the answer is 204 with `Access-Control-Allow-Origin: https://crm.example.test`, the methods and headers of the route policy and `Access-Control-Max-Age`, and no request reaches the recorder [stack].
- **Given** the same origin, **When** it opens `GET /api/events/stream` with a bearer token, **Then** the response carries exactly one `Access-Control-Allow-Origin` header equal to the origin and `Vary: Origin`, and the four security headers of the service including `content-security-policy: default-src 'none'; frame-ancestors 'none'`; the harness also reads the same four headers from a direct response of the service on `127.0.0.1:18081` and from the recorder's record of the `Origin` that reached the service, and the step text says that equal values prove the client sees the policy and not which layer wrote it, because the gateway's default CSP is the same string [stack].
- **Given** `Origin: https://evil.example.test`, **When** the preflight is sent, **Then** the answer is 403 with the problem type `cors_rejected` and nothing reaches the service [stack].
- **Given** a WebSocket handshake with `Origin: https://crm.example.test` through the gateway, **When** it opens, **Then** the answer is 101 and the recorder shows that the `Origin` reached the service; a handshake with another origin is refused by the gateway or the service with 403 [stack].
- **Given** the CSP half that belongs to the CRM page, **When** the feature is read, **Then** a separate scenario tagged `@S8 @org @pending @dep_XR_6` states the page's `connect-src` assertion and is reported pending.

**Depends on:** 3.2b, 3.3a

### Story 4.4: Scenario 2, owner-only delivery through the gateway

As a CRM user, I want my password-change notification to reach me and nobody else, so that account events stay private end to end.

**Acceptance Criteria:**

- **Given** `features/02_s2_owner_only.feature` tagged `@S2 @org`, **When** user A and user B each open an SSE stream through the gateway with `types=user.account.password_changed` and their own `userId`, **Then** both are connected and the recorder shows `X-IAM-Subject` equal to each user's subject on the respective requests [stack].
- **Given** the open streams, **When** the stand-in writes `user.account.password_changed` with `userId` A and then a marker `user.account.password_changed` with `userId` B, **Then** A's stream receives the first event once with `data` `{"code": "password_changed"}`, B's stream receives only the marker, and A's stream never receives the marker (the absence is fenced by the delivery of the marker to B) [stack]; the report labels the scenario `producer=stand-in`, and the feature says in a comment that the stand-in's ids are UUID v7 while user-service's are v5 (XR-8).
- **Given** the history of #17 and #18, **When** user A's stream is opened afterwards with `notificationCursor=0`, **Then** the stored notification of that event is replayed once with a cursor [stack].
- **Given** the extra assertion S2b, **When** B's token opens a stream with `userId` A, **Then** the step is written to expect 403 from the gateway and is tagged `@pending @dep_XR_2`, reported pending; the real-producer leg (user-service changes the password through its API and the same events are asserted) is written as a second scenario tagged `@pending @dep_XR_1 @dep_XR_3`.
- **Given** the preflight, **When** the registry lacks `user.account.password_changed`, **Then** the run fails before the scenario with the component `contract` (the registry story 1.4 is the precondition).

**Depends on:** 1.4, 3.2b, 3.3a

### Story 4.5: Scenario 5, resume without loss or repeat

As a CRM client that was offline, I want exactly the events I missed, so that a reconnect shows neither a gap nor a duplicate.

**Acceptance Criteria:**

- **Given** `features/05_s5_resume.feature` tagged `@S5 @org`, **When** user A reads one notification event on an SSE stream through the gateway and stores its stream id and its `cursor`, then disconnects and the stand-in writes three events for A (types registered with `history: {}`, which keep the type code only), **Then** the harness knows the three ids [stack].
- **Given** the stored position, **When** the client reconnects on SSE with `Last-Event-ID`, **Then** it receives exactly the three events once each in order and none that it had before [stack].
- **Given** the stored `cursor`, **When** the client reconnects on SSE, on WebSocket and on GraphQL over SSE with `notificationCursor` and `userId`, **Then** each transport replays exactly the three stored notifications once with their cursors, then the `CatchUp` signal with status `live`, and a fourth event written afterwards arrives once [stack].
- **Given** the same cursor, **When** `GET /api/notifications?userId=<A>&after=<cursor>` is called through the gateway, **Then** it returns the same three notifications and the `resumeCursor` of the page equals the last one's cursor [stack].
- **Given** a cursor of another user and a forged cursor, **When** each is used, **Then** the two answers are equal to each other in their shape per transport (the documented 409 problem for REST, the `reset` signal on a stream; ADR 0031 D4), and nothing about the other owner is revealed; the REST problem and the stream signal are not compared with each other, because their shapes differ [stack].

**Depends on:** 3.2b, 3.3a

### Story 4.6: Scenario 7, a Kafka outage

As an operator, I want to see readiness fail while streams stay open and delivery resume after Kafka returns, so that an outage costs no event.

**Acceptance Criteria:**

- **Given** `features/99_s7_kafka_outage.feature` tagged `@S7 @org @destructive` (it is last by name, D11), **When** user A has an SSE, a WebSocket and a GraphQL stream open and the stand-in writes E1, **Then** all three deliver E1 [stack].
- **Given** `ORG_E2E_OUTAGE` (W, default 10 s) and `compose.service.yml`, **When** the unit test of the bounds reads `EVENT_TAIL_STALE_AFTER` and `STREAM_KEEP_ALIVE` from that file (not from a literal), **Then** W is accepted exactly when `EVENT_TAIL_STALE_AFTER + 3 s <= W <= 15 s` (9 s to 15 s with the 6 s of the file), each of the two bounds is tested on both sides, and the file's `STREAM_KEEP_ALIVE` must be at most `W / 3` for the smallest W (the keep-alive assertion below depends on it).
- **Given** the open streams, **When** the harness pauses `kafka-tls` at t0 and polls the service's `GET /api/health` every 500 ms until t0 + W, **Then** it observes an answer 500 with the event stream cause before t0 + W, every one of the three streams receives at least one keep-alive comment or ping inside the window, one request with a valid token through the gateway is served (not 503), and `proofAgeMs` read from `http://127.0.0.1:19090/internal/freshness` every 500 ms stays below `FRESHNESS_HARD_BOUND` (30 s); the broker is unpaused at exactly t0 + W (the measured W is reported) [stack].
- **Given** the unpause, **When** the harness measures R (the time from the unpause until `proofAgeMs` is below 1.5 s, deadline 20 s) and watches the three streams until the unpause plus 6 s (a fenced stream reaches EOF about 5 s after the unpause, so a shorter watch would miss it), **Then** the streams are still open, R is reported (the spike measured 0.3 to 0.5 s) together with W and the peak `proofAgeMs`, readiness answers 204 within 60 s, E2 and E3 written afterwards are delivered once each and in order to all three streams, and a fourth client with `Last-Event-ID` equal to E1's id receives exactly E2 and E3 of its types [stack].
- **Given** that the gateway fenced itself (a 503 `iam_stale`, a close code 1013, an EOF inside the watch, or a peak at or above the bound), **When** the scenario fails, **Then** it blames the component `gateway` and names W, R, the peak and the bound; it is not retried and the bound is not raised (a unit test with a fake stack and fake clients, including a fake stream that ends 5 s after the unpause, with paused time).
- **Given** a unit test of the timeline with a fake stack and paused time, **When** the scenario runs with W = 9 s, 10 s and 15 s, **Then** the pause precedes the unpause by exactly W, every poll and deadline of the steps above is derived from W and t0 only, and the sum of the scenario's deadlines stays below the token lifetime minus two minutes (D8, D14).
- **Given** a failing step or a panic, **When** the scenario ends, **Then** a drop guard unpauses the broker and waits for its health so the teardown and the logs are collected; a unit test with a fake stack proves the guard runs on a panic and on a failed assertion.
- **Given** the finding of D12, **When** the docs are written, **Then** they say that an outage longer than the gateway's `FRESHNESS_HARD_BOUND` closes the streams through the gateway by design (the spike: a 35 s pause fenced at 30 s and the clients saw EOF about 5 s after the unpause), that the window and R are measured on one stack and one four-vCPU machine, and that the suite does not assert the opposite.

**Depends on:** 3.2b, 3.3b

### Story 4.7: Scenario 4, core-service exactly once (pending)

As the owner of the customer events, I want the scenario written so that it runs the day core-service publishes, so that the first publish is already under test.

**Acceptance Criteria:**

- **Given** `features/04_s4_core_service.feature` tagged `@S4 @org @pending @dep_XR_4` at the feature level (every scenario inherits the tags, story 3.3a), **When** the runner reaches it, **Then** it is reported `pending` with the dependency, the link to the core-service issues #396 and #397 and the flip text, and the stack is not touched.
- **Given** the written steps, **When** they are read, **Then** they describe: core-service creates a customer through its API with a token the gateway accepts, the publish is retried (the broker is paused for one attempt), exactly one envelope `crm.customer.created` with a lowercase UUID id, the agreed owner as `userId` and no e-mail or phone in `data` exists on the topic, counted by envelope id over the retained topic, and the owner's stream receives it once; the steps compile against a `RealProducer` trait whose only implementation in this story reports "not available".
- **Given** the harness check, **When** it runs (the test lives in `steps/s4.rs` and reads the effective tags with the scanner of story 3.3a), **Then** it fails if the scenario loses its `@pending` tag while `RealProducer` has no implementation, so the scenario cannot turn green by accident.
- **Given** `docs/org-e2e.md` (story 6.1), **When** the register row of XR-4 is written, **Then** it carries the proposed issue text of `cross-repo-dependencies.md` and the observation that core-service's event id is `customer_created_<hex>` and its event name `customer.created`.

**Depends on:** 3.3a

### Story 4.8: Scenario 6, revocation (pending on #24)

As a security reviewer, I want the closure of a revoked user's stream written down and ready, so that merging #24 turns it on.

**Acceptance Criteria:**

- **Given** `features/06_s6_revocation.feature` tagged `@S6 @org @pending @dep_PR_57` at the feature level (inherited by every scenario, story 3.3a), **When** the runner reaches it, **Then** it is reported `pending` with the link to PR #57 and the flip text "remove the tags when notification-service#24 is on main".
- **Given** the written steps, **When** they are read, **Then** user A and user B have open streams, the administrator revokes A's sessions with `POST /api/session-revocations` (the gateway repository's contract), the harness asserts that A's streams end within the budget of #24 (2 s from the IAM event on the service's own closure, and within the gateway's own re-authorization time otherwise), that B's streams stay open and deliver a marker, and that the report says which line closed the stream by reading the service's closure metric `notification_iam_streams_closed_total` of #24 before and after (the metric is read when it exists; when it does not the step reports `unknown`).
- **Given** the guard of story 3.3b, **When** PR #57 is merged or closed, **Then** the report warns "dependency resolved, remove the tag" on the next run.
- **Given** `compose.service.yml`, **When** the story's flip notes are read, **Then** they say that the one change is to remove the line `IAM_EVENTS_ENABLED=false` (story 2.2 pins it because PR #57 defaults the setting to `true`, and the topic default `iam.events.v1` already equals the topic of `compose.kafka.yml`; `IAM_EVENTS_REQUIRED` stays at its default) together with the two tags, and that the topic and the SCRAM users already exist; `USER_EVENTS_TOPIC` is unset in `compose.iam.yml` (no user-event consumer runs in `iam-control`), and the notes say whether the revocation path needs one.
- **Given** the harness check, **When** it runs, **Then** it fails when scenario 6 is pending and `IAM_EVENTS_ENABLED=false` is absent from `compose.service.yml`, or when the scenario has no `@pending` tag and the line is still there, so the configuration and the tag always agree (unit test of both directions, in `steps/s6.rs`, which reads `compose.service.yml` as text and the effective tags through the scanner of story 3.3a).

**Depends on:** 3.3a

## Epic 5: Delivery

### Story 5.1: The make targets

As a developer, I want `make e2e-org`, `make e2e-org-down` and `make e2e-org-check`, so that the suite runs locally as in CI.

**Acceptance Criteria:**

- **Given** `make/service.mk`, **When** the three targets are added as one-line wrappers of `scripts/e2e-org.sh run`, `down` and `check` (the first two after `$(REQUIRE_DOCKER)`), **Then** `make help` lists them with their descriptions, `make e2e-org-check` runs without a Docker daemon (it needs the docker CLI with its compose plugin for `docker compose config --quiet`, which it skips with a notice when they are absent), and none of them is in `make ci-list`.
- **Given** `docs/make-targets-service.md`, **When** the three rows are added with their variables (`ORG_E2E_TAGS`, `ORG_E2E_KEEP`, `ORG_E2E_PREBUILT`, the ports, `ORG_E2E_RECORDER_BIND`, `ORG_E2E_RECORDER_ALLOW`, `ORG_E2E_OUTAGE`), **Then** `make docs-check` passes and `scripts/check-invariants.sh` reports no violation.
- **Given** a machine without Docker, **When** `make e2e-org` runs, **Then** it exits 2 with the repository's "needs a reachable container engine" message and starts nothing.
- **Given** `ORG_E2E_TAGS=@S1`, **When** the target runs against the stack, **Then** only scenario 1 runs and the report lists the others as `skipped (filtered)` with the reason "filtered" [stack].

**Depends on:** 3.1

### Story 5.2: The workflow, the harness check and the dependency bumps

As a release manager, I want the suite to run every night with pinned versions and the harness to be checked cheaply on every pull request, so that the harness cannot rot and drift shows within the periods of D27.

**Acceptance Criteria:**

- **Given** `.github/workflows/org-e2e.yml`, **When** it is read, **Then** at column 0 it declares `permissions:` with `contents: read` and `concurrency:` with the group `${{ github.workflow }}-${{ github.event.pull_request.number || github.ref }}-<suffix>` and `cancel-in-progress: ${{ github.event_name == 'pull_request' }}` (D17: the suffix is `ci`, or for a `labeled` event `stack` when the label is `org-e2e` and `github.run_id` otherwise), no job declares `concurrency`, and `make lint-workflows` and the invariants gate G31 (a) and (d) report nothing (G31 (a) fails a workflow without the two top-level keys).
- **Given** the triggers, **When** they are read, **Then** they are `schedule` (`17 2 * * *` and `47 3 * * 1`), `workflow_dispatch` (inputs `tags`, `pins`) and `pull_request` with `branches: [main]` and the types `opened`, `synchronize`, `reopened`, `labeled`; `run-name` is `org-e2e ${{ github.event_name }} ${{ github.event.schedule == '47 3 * * 1' && 'heads' || inputs.pins || 'lock' }}`, and a harness test reads that expression from the file and checks that the guard's match on the `display_title` suffix `lock` agrees with it for each of the three branches.
- **Given** the five jobs `harness`, `guard`, `build-gateway`, `build-service` and `suite`, **When** they are read, **Then** each has `runs-on: ubuntu-24.04`, the timeout of D17 (15, 5, 45, 30, 45), a job-level `permissions` only where it needs a read scope beyond the top level (`actions: read` for `guard`; `actions: read`, `pull-requests: read` and `issues: read` beside `contents: read` for `suite`), and every action pinned by the SHA of the repository's other workflows (`actions/checkout@3d3c42e5...`, `docker/setup-buildx-action@f87e5991...`, `docker/build-push-action@c3c9e263...`, `actions/upload-artifact@cf430e03...`, `actions/download-artifact` by a SHA that the story reads from a release and records, the Rust toolchain action `@a188e68d...`); every `${{ }}` value reaches `scripts/e2e-org.sh` through `env:` and is never interpolated into a `run:` line (zizmor template injection).
- **Given** the `if:` conditions, **When** they are read, **Then** `harness` runs for `pull_request` when `github.event.action != 'labeled'`; `guard` runs for `schedule`, `workflow_dispatch` and for a pull request only when `github.event.action == 'labeled' && github.event.label.name == 'org-e2e'` (a push to a labelled pull request or an unrelated label starts no stack run; a maintainer re-adds the label); and `build-gateway`, `build-service` and `suite` run only when `needs.guard.outputs.run == 'true'`, so an unlabelled pull request starts `harness` and nothing else.
- **Given** the job `harness`, **When** a pull request changes any path, **Then** it checks out with `fetch-depth: 0` and `persist-credentials: false` (as the `changes` job of `helm.yml`), its first step runs `scripts/e2e-org.sh scope` with `BASE_SHA` and `HEAD_SHA` in `env:` (no inline `git diff`), every later step carries `if: steps.scope.outputs.relevant == 'true'`, the job always ends green or red (never absent), so it can be a required check, and it runs `scripts/e2e-org.sh check` within `timeout-minutes: 15`.
- **Given** the job `guard`, **When** a scheduled run starts, **Then** it lists `actions/workflows/org-e2e.yml/runs?event=schedule&status=success` with `GH_TOKEN: ${{ github.token }}` (`actions: read`), takes the `head_sha` of the first run whose `display_title` ends with `lock`, calls `scripts/e2e-org.sh guard`, outputs `run=false` with a notice when it says `skip`, and outputs `gateway_commit` resolved once (the lock's commit, or `git ls-remote` for the heads leg); a dispatch and a labelled pull request never skip [stack, after the merge for the schedule].
- **Given** `build-gateway`, **When** it is read, **Then** it prints `df -h` (the spike measured 2.25 GB of disk net for a cold build, so it removes no toolchain), runs `docker/build-push-action` with the Git URL context at `needs.guard.outputs.gateway_commit` (the commit that `guard` resolved, not a second resolution), `target: prod`, `outputs: type=docker,dest=...`, `cache-from: type=gha,scope=org-gateway` and `cache-to: ${{ github.ref == 'refs/heads/main' && 'type=gha,scope=org-gateway,mode=max' || '' }}` (written on `main` only, as `tests.yml` and `helm.yml` do for `prod-image`, so the labelled pull-request run is always a cache-read of `main` and cold until `main` has written the scope), and uploads the tar for one day; `build-service` does the same for the checkout with the scope `prod-image` and the same conditional `cache-to`; neither calls `scripts/e2e-org.sh` (the Actions cache is reachable only from the action) [stack].
- **Given** `suite`, **When** it runs, **Then** it downloads and loads both images, runs `ORG_E2E_PREBUILT=1 ORG_E2E_GATEWAY_COMMIT=<guard output> scripts/e2e-org.sh run`, appends the report to `$GITHUB_STEP_SUMMARY` with the leg and the head commit, and `if: always()` uploads exactly `report.json`, `report.md` and `logs/` of the run directory with a retention of 14 days (an allowlist: never `kafka-tls/`, the keystore, the CA material, the key pair, the SCRAM password or a token), where `logs/` was written through `scripts/e2e-org.sh redact`; a failed scenario fails the job and the summary names the component and the scenario [stack].
- **Given** `docs/repository-settings-service.md`, `.github/dependabot.yml` and `.claude/rust-sdlc.yml`, **When** the section for `org-e2e.yml` (all five jobs by name in backticks, `harness` Required yes once a maintainer adds it, the others no, with the reason) and the profile entry are added, and the dependabot entry (`package-ecosystem: docker-compose`, `directory: /tests/e2e/org/compose`, weekly, the commit prefix of the others) is added, **Then** `make docs-check`, `make lint-repo` and `make validate-invariants` pass.

**Depends on:** 3.3b, 5.1

### Story 5.3: The real-producer profile and the publication switch

As a maintainer of a producer repository, I want a place where my real service can replace the stand-in, so that the day an image or a seam exists the scenario turns real by removing a tag.

**Acceptance Criteria:**

- **Given** `tests/e2e/org/compose/compose.real-producers.yml`, **When** `docker compose --profile real-producers config --quiet` runs with the other files, **Then** it passes and defines user-service (the application and the workers from `${ORG_E2E_USER_SERVICE_*}`, MongoDB, Redis, `ACCOUNT_NOTIFICATIONS_ENABLED=true`, `KAFKA_*` of the org broker with SASL_SSL and its own SCRAM user `user-service`) and a commented placeholder for core-service; no service of the profile starts by default.
- **Given** `images.lock`, **When** the user-service entry is read, **Then** it is the entry `[source.user_service]` (the variable `ORG_E2E_USER_SERVICE_IMAGE`) at the commit the story pinned (176f402 on 2026-12-07) and the checker accepts it; a comment shows the one-line change from `source` to `image` once a digest exists (XR-1, XR-5).
- **Given** `docs/org-e2e.md` input text (kept in the story's results for story 6.1), **When** the story is done, **Then** it lists the three conditions for the real leg of scenario 2 (an image or recipe, a seam for a confirmed user and token, a shared signing key), the three tags to remove and the check that confirms it, and the drift that user-service's ids are UUID v5 (XR-8).
- **Given** `compose.kafka.yml`, **When** the profile is enabled, **Then** the user `user-service` already exists (story 2.1 creates it always, so the profile adds no broker change) and the pin checker still finds every compose reference used.
- **Given** the profile, **When** it is started by hand on a machine with enough memory, **Then** the story's results say whether it was tried; if it was not, the results say "not started: no Docker daemon" and the real leg stays pending [stack].

**Depends on:** 2.1, 3.3a

## Epic 6: Documentation and verification

### Story 6.1: Documentation, guidance and the dependency register

As a reader, I want the suite documented as built, so that a developer can run it, a maintainer can read a report and another repository's maintainers can find what the suite needs from them.

**Acceptance Criteria:**

- **Given** `docs/org-e2e.md`, **When** it is written, **Then** it states what is proved and what is not (the broker has no authorizer, no ACL is proved, no browser runs, the stand-in is not a real producer, first-party components are pinned by source commit and not by image digest, no repository gate runs the harness tests, IAM runs with a dead SQS endpoint), the topology of D1, the pins and how to bump them, how to run (`make e2e-org`, the variables, `ORG_E2E_KEEP`, `ORG_E2E_TAGS`), how to read `report.md`, how to add a scenario, the outage rule of D12 (pause, the timeline, W, R and the measured values of the spike), the exposure of the recorder's bind address, what is proved before and after the merge (D25), the lock and heads legs (D27), the drift list (type names against the issue, the `crm.broadcast` payload, core-service's id format and event name, user-service's UUID v5 ids against the contract's v7, the route file, the unregistered types) and a section "Pending scenarios and cross-repository dependencies" with XR-1 to XR-8, PR #57, each with the repository, the missing piece, the scenario it blocks, the flip, and the proposed issue text of `cross-repo-dependencies.md`.
- **Given** `README.md`, `docs/README.md`, `docs/operations.md`, `docs/producer-contract.md` and `docs/getting-started.md`, **When** the links and one sentence each are added, **Then** `make docs-check` passes and every new variable and file is named.
- **Given** the repository guidance (`CLAUDE.md`, `AGENTS.md`) and the testing skill, **When** a sentence names the end-to-end targets, **Then** it says `make e2e-tests` is the in-process suite and `make e2e-org` the org suite (not a gate) and is correct; `make docs-check` passes.
- **Given** `CHANGELOG.md`, **When** the release tooling owns it, **Then** the story does not edit it (it is a template-sync-ignored, generated file).
- **Given** `workspace.dsl`, **When** the story checks whether the suite is part of the model, **Then** it records that the suite is test tooling outside the model and `make validate-architecture-model` passes unchanged.

**Depends on:** 4.1, 4.2, 4.3, 4.4, 4.5, 4.6, 4.7, 4.8, 5.1, 5.2, 5.3

### Story 6.2: Serialized verify step and the evidence of the stack

As the maintainer, I want the whole tree verified once and the stack run, so that the suite is proved as one and every claim about the stack names the run that observed it.

**Acceptance Criteria:**

- **Given** every other story is done, **When** the stack-free targets run (`make format-check`, `make lint-code`, `make unit-tests`, `make architecture`, `make complexity`, `make check-event-types`, `make docs-check`, `make lint-repo`, `make lint-workflows`, `make validate-invariants`, `make secrets-scan`, `make e2e-org-check`), **Then** each passes.
- **Given** the stack-backed targets, **When** they run one at a time (`make integration-tests`, `make tests-with-coverage`, `make e2e-tests`), **Then** each passes with the existing 100 % line and function coverage and the same scenario count of the in-process suite, which shows that the wire move of story 1.2 and the feature-gated targets changed nothing; `make setup-test-db` and `make sqlx-prepare` are reported as not available.
- **Given** a Docker daemon on a developer machine, **When** `make e2e-org` runs, **Then** scenarios 1, 2 (stand-in), 3, 5, 7 and 8 (the CORS half) pass, scenarios 4 and 6 and the three pending legs are reported pending with their dependencies, and the story's results quote the report table, the pins, W and R of scenario 7 and the time the stack took; a scenario that fails is fixed in the story that owns it and this step repeats. This local run is the primary pre-merge stack proof (D25).
- **Given** the pull request with the label `org-e2e`, **When** the workflow runs on a hosted runner, **Then** the story's results quote the run id, the duration of each of the five jobs (the cold gateway build is the number to read against the spike's 12.7 minutes on four vCPU: above 35 minutes the plan stops and XR-5 becomes a prerequisite, D25; the run is started by adding the label, and a later push does not rerun it), the report table and the pins; the label is removed afterwards.
- **Given** the proof that only exists after the merge, **When** the story is closed, **Then** its results list, as an unticked checklist for the maintainer, the `workflow_dispatch` on `main` (inputs, a warm cache), the first scheduled run and its guard, and the first heads leg; nothing on that list is claimed by the pull request.
- **Given** a run without a Docker daemon (the sandbox of the plan has none), **When** the story is closed, **Then** its results say in the first line "the stack was not run" and list the `[stack]` criteria as unproved, and the pull request description says the same; no criterion is ticked that was not observed.
- **Given** the protected list, **When** the closing check runs against `main`, **Then** `cargo xtask config-guard` reports no protected file changed, `Cargo.lock` has no new package, `crates/` has no change, and a fault found here is fixed by a `fix(#25)` commit in the files of the owning story.

**Depends on:** 6.1
