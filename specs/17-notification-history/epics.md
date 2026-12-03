---
stepsCompleted: [autonomous-create-epics-stories, autonomous-revise-epics-valkey]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/17
  - specs/17-notification-history/prd.md
  - specs/17-notification-history/architecture.md
date: 2026-12-02
author: bmad-autonomous-planning (create-epics-stories stage, plan iteration 2)
---

# Epics and Stories: per-user notification history (issue #17)

This file cuts `architecture.md` into stories and adds no component. `FR-<n>` and `NFR-<n>` are the requirements of `prd.md`; `D<n>` are the decisions of `architecture.md`. These are the stories of plan iteration 2: the move of the history store from PostgreSQL to a Valkey Cluster. The 19 stories of iteration 1 are done and committed on the branch; what they built (context, domain, use cases, consumer group, publisher, REST, GraphQL, metrics, alert, registry gate) stays unless a story below changes it.

**How the stories run.** A story is ready when the stories of its `Depends on` line are done. Stories that share a wave run only the DB-free targets of `## Constraints` part (b). A serialized verify step after each wave runs `make.integration_tests`, `make.tests_with_coverage` and `make.e2e_tests`, which start the Valkey Cluster and the brokers through `ensure-deps`; `make.setup_test_db` and `make.sqlx_prepare` read `not available: capability absent` and are skipped and reported. Each story is committed on its own through the hooks as `<type>(#17): story N.M <title>`.

**Rules for every story.**

- Every story carries its own tests to the repository bar: 100 % line and function coverage of its code, both sides of every bound, every error branch asserted, every awaited call of a test inside `tokio::time::timeout`, paused tokio time wherever a timer is involved.
- No `#[allow]`, `#[mutants::skip]`, `#[coverage(off)]`, coverage or mutation exclusion, lowered bar or protected edit other than the two `architecture.toml` lines of stories 2.2 and 2.3. Those two edits are made with the label `approved-config-change` on the pull request (the user authorized the switch from `sqlx` to `redis`); if the guard refuses the edit, the story stops with an escalation that names the line.
- Tests against Valkey use a fresh random owner each and never flush or scan the cluster.
- A story that changes `workspace.dsl` keeps `make.validate_architecture_model` passing; a story that changes a route description or the schema regenerates the snapshots in its own commit.
- A file that the template sync would restore and a story edits stays on `.templatesyncignore`; a file the story returns to its `main` state leaves the list.

**Waves.**

| Wave | Stories |
| --- | --- |
| 1 | 1.1, 1.2, 2.1 |
| 2 | 2.2 |
| 3 | 2.3 |
| 4 | 3.1, 3.2 |
| 5 | 3.3 |
| 6 | 3.4 |
| 7 | 4.1 |

> Assumption: wave 1 stories touch disjoint files (1.1 the ADR files and the links to the ADR; 1.2 the compose files, `make/service.mk`, `.env` and `.env.test`; 2.1 the history crates, `tests/support`, `crates/service` and `docs/environment.md`). Where two stories of one wave need the same file, the lower id owns it and the other waits for it.

## Epic 1: Decision and cluster

### Story 1.1: ADR 0030 records the Valkey Cluster store

As a maintainer, I want the storage decision recorded as it is now, so that reviewers know why the history lives in Valkey and what it may not affect.

**Acceptance Criteria:**

- **Given** ADR 0030 was written for PostgreSQL and never reached `main`, **When** it is rewritten in place and renamed with `git mv` to `docs/adr/0030-notification-history-is-stored-in-valkey-cluster.md`, **Then** it states D1, D2, D8, D12, D14, D17, D18, D20, D21 and D22: the cluster client from the first line, the hash tag `{<owner>}` and one slot per operation, no lock and no cross-node coordination, the TTL and the cap with no sweep, idempotent ingest with tombstones, synchronous user actions, and the durability caveat (AOF `everysec` can lose about one second of user actions; notifications are replayed from Kafka).
- **Given** the alternatives, **When** the ADR is read, **Then** it rejects PostgreSQL (iteration 1), ScyllaDB and a single Valkey node, citing the benchmark (Valkey 2 to 4 times faster on reads than PostgreSQL and ScyllaDB, about 10 times faster on mark-read, mark-all read in constant work).
- **Given** ADR 0013, ADR 0014, ADR 0020 and ADR 0021, **When** the ADR is read, **Then** it keeps the amendments of iteration 1 (the service writes `notification.unread-count`; a mutation root exists) and supersedes ADR 0020 for the history only.
- **Given** every link to the old file name (`docs/adr/README.md`, the amended records, `docs/`, `CLAUDE.md`, `AGENTS.md`), **When** the links are updated and the index row is retitled "The notification history is stored in a Valkey Cluster", **Then** no link to the old name remains (`git grep` finds none outside `specs/`) and `make.docs_check` passes.

**Depends on:** none

### Story 1.2: Valkey Cluster in the development and test stacks

As a developer, I want a real three-master Valkey Cluster locally and in CI, so that tests exercise slots, redirections and the `CROSSSLOT` rule.

**Acceptance Criteria:**

- **Given** `docker-compose.yml`, **When** the services `valkey-1`, `valkey-2` and `valkey-3` (image `valkey/valkey:9.2.1` with its digest, `--cluster-enabled yes`, `appendonly yes`, `appendfsync everysec`, announced by service name with `cluster-preferred-endpoint-type hostname`, hardened like the other services, no host port) are added, **Then** each node assigns its own third of the 16384 slots with `CLUSTER ADDSLOTSRANGE`, meets its peers, and its healthcheck passes only when `CLUSTER INFO` shows `cluster_state:ok` and `cluster_known_nodes:3`; there is no one-shot service.
- **Given** `docker-compose.valkey-host.yml`, **When** `make ensure-valkey` runs outside the development container, **Then** it starts the separate cluster `valkey-host-1` to `valkey-host-3`, which listens on, publishes on `127.0.0.1` and announces `localhost:7001` to `7003`, waits until it is healthy, and a second project of `docker-compose.yml` next to the development stack starts without a port conflict.
- **Given** `make/service.mk`, **When** `ensure-valkey` is added with a help line and made a prerequisite of `ensure-deps` next to `ensure-kafka`, **Then** `make help` lists it, `docs/make-targets-service.md` has its row, and `make.integration_tests`, `make.tests_with_coverage` and `make.e2e_tests` start the host cluster and the brokers before they run.
- **Given** `.env` and `.env.test`, **When** `VALKEY_URLS=redis://localhost:7001,redis://localhost:7002,redis://localhost:7003` is added, and the development container gets `redis://valkey-1:6379,redis://valkey-2:6379,redis://valkey-3:6379` from `docker-compose.override.yml`, **Then** `docker compose config` is valid for every file set the Makefile uses, the repository invariants pass (`make.validate_invariants`, image tag and digest), and `make.docs_check` passes (a row of `docs/environment.md` that `service serve --help` does not read yet moves to story 2.3).
- **Given** the load-test stack of the protected `scripts/with-load-test-stack.sh`, **When** it runs `compose up --wait`, **Then** the three nodes become healthy within its wait and the script is not edited.

**Depends on:** none

## Epic 2: The Valkey store

### Story 2.1: Ports, use cases and settings of the capped one-day history

As the history, I want the use cases to follow the TTL and the cap instead of a sweep, so that any store adapter implements the same semantics.

**Acceptance Criteria:**

- **Given** `StoreOutcome`, **When** it gains `OverCap` and loses `Rejected`, **Then** `StoreNotifications` counts `over_cap` as a skip reason of `notification_history_skipped_total`, the row-by-row fallback of iteration 1 is removed from the use case, and the PostgreSQL adapter still compiles and never returns `OverCap`.
- **Given** the port `NotificationRepository`, **When** `delete_expired` is removed with the use case `SweepExpired`, the sweep loop of the history supervisor, `HISTORY_RETENTION_DAYS`, `HISTORY_SWEEP_INTERVAL`, `HISTORY_SWEEP_BATCH` and `notification_history_swept_total`, **Then** the supervisor runs the consumer loop only and its paused-time restart test still passes.
- **Given** `HISTORY_TTL` (default `24h`, 1 minute to 7 days) and `HISTORY_CAP` (default 100, 10 to 100), **When** the settings are loaded, **Then** both sides of each bound are tested, a value outside is an invalid configuration naming the variable, `service check-config` validates them, and `docs/environment.md` has their rows in place of the removed ones.
- **Given** the score rule of D9 on `HistoryCursor`, **When** it is computed from `occurredAt` and a tie-break, **Then** `ms * 2048 + k` with `k` in 0 to 2047 is tested at 0, at 2047, at the epoch and at the largest supported time, and a value at or above 2^53 is refused.
- **Given** the in-memory fake of `tests/support`, **When** it implements D8, D9, D10 and D14 (score order, unique tie-break, cap trimming, TTL filtering on every read, tombstones counted in the cap), **Then** the use-case tests of store, list, count, mark, mark all and delete pass against it, including a replay after a delete, a replay after a cap trim (`over_cap`) and a page walk of 100 items with `limit=30`.

**Depends on:** none

### Story 2.2: Valkey cluster client and repository

As the history, I want a Valkey Cluster adapter of `NotificationRepository`, so that every owner's notifications live on one slot and the store scales out without locks.

**Acceptance Criteria:**

- **Given** `architecture.toml`, **When** `redis` is added to `external` of the infrastructure layer under the label `approved-config-change`, and `redis` 1.8.3 (`default-features = false`, features `cluster-async`, `tokio-comp`, `tokio-rustls-comp`, `script`) is added to `[workspace.dependencies]` and to `history-infrastructure`, **Then** `make.architecture`, `make.check_security` and `make.unused_dependencies` pass without a `deny.toml` edit, or the story stops with an escalation naming the advisory or licence.
- **Given** the client factory, **When** it is given seed URLs, a connect timeout and a command timeout, **Then** it builds a `ClusterClient` without I/O, accepts all `redis://` or all `rediss://` URLs with optional user and password, refuses an empty, mixed or malformed list with a typed error whose text holds no URL, connects on first use and rebuilds the connection after a connection-level failure.
- **Given** the key builder and the body codec, **When** they are unit-tested, **Then** the three keys of an owner are `nh:{<owner>}:z`, `:b` and `:u`, and a property test round-trips every valid notification through the codec, while a truncated body, an unknown version or an invalid value is a decode error.
- **Given** the ingest script against the three-master cluster, **When** a batch of one owner is written, **Then** a new id is `stored`, a replayed id is `duplicate` with no change, a deleted id stays deleted, a notification older than the TTL is `expired`, the 101st newest of an owner with the cap 100 is trimmed from all three keys (and is `over_cap` when it is the one just added), entries older than the TTL are removed, the three keys carry a TTL of `HISTORY_TTL`, and two notifications of the same millisecond get distinct scores in arrival order.
- **Given** the page, count, mark and delete scripts and mark all, **When** they run, **Then** pages are newest first, the cursor is the score of the last item, a walk with `limit=7` over 100 notifications with tombstones among them yields each live notification once, the unread count is exact after marks, deletes, trims and expiry, mark all is a `DEL` of the unread set, and mark or delete of an id of another owner, a tombstone or an expired id returns 0.
- **Given** a `CROSSSLOT` proof test, **When** 64 random owners are chosen so that their slots (from `CLUSTER KEYSLOT`) fall on all three masters and every operation of each owner runs through a connection seeded with one node only, **Then** every call succeeds, each owner's three keys share one slot, and a deliberate control `MGET` of two owners on different slots fails with `CROSSSLOT`, which proves the cluster enforces the rule.
- **Given** a redirection test, **When** the first call for an owner whose slot is served by another master goes through a seed that does not own it, **Then** the client follows the `MOVED` redirection and the call succeeds.
- **Given** an unreachable seed list, **When** any method runs, **Then** it returns `Unavailable` within `VALKEY_COMMAND_TIMEOUT` plus a small margin, logs a fixed text and no URL, and the store probe reports unreachable.

**Depends on:** 1.2, 2.1

### Story 2.3: The composition root on Valkey, PostgreSQL removed

As an operator, I want the service to run the history on Valkey only, so that no PostgreSQL is needed anywhere.

**Acceptance Criteria:**

- **Given** `VALKEY_URLS`, `VALKEY_CONNECT_TIMEOUT` (2s, 100ms to 30s) and `VALKEY_COMMAND_TIMEOUT` (1s, 50ms to 10s), **When** `serve` loads its settings, **Then** an unset or blank `VALKEY_URLS` disables the history (503 on the routes, status `degraded`), an invalid value exits with status 2 without printing it, each bound is tested on both sides, and `docs/environment.md` has one row per variable.
- **Given** the wiring of `serve`, **When** the history is enabled, **Then** it builds `ValkeyNotificationRepository` with `HISTORY_TTL` and `HISTORY_CAP`, the status probe is a `PING` within the command timeout feeding `databaseReachable` and `notification_history_database_up`, and the consumer stores through it.
- **Given** a node with an unreachable `VALKEY_URLS` and a running tail, **When** the stream, health and history routes are called, **Then** streams deliver, `GET /api/health` is ready and the history routes answer 503 (integration test).
- **Given** the PostgreSQL code, **When** it is removed, **Then** the `postgres` module and its tests, `persistence.rs` and its tests, `service migrate` with its integration test, `migrations/`, the `DATABASE_*` settings and their tests and rows, and every `sqlx` dependency (workspace, `shared-infrastructure`, `history-infrastructure`, `crates/service`, `tests/e2e`) are gone, and `shared-infrastructure` equals its `main` state.
- **Given** `architecture.toml`, **When** `sqlx` is removed from `external` of the infrastructure layer under the label `approved-config-change`, **Then** `make.architecture`, `make.unused_dependencies` and `make.check_security` pass, and the diff of `architecture.toml` against `main` is the single addition of `redis`.
- **Given** the contract snapshots, **When** they are regenerated, **Then** any description that names PostgreSQL or 90 days is updated and `make.openapi_diff` and `make.graphql_diff` report no breaking change.

**Depends on:** 2.2

## Epic 3: Delivery

### Story 3.1: The database leaves the stack

As a developer, I want the stack without PostgreSQL, so that `make start` and the test targets need Valkey and Kafka only.

**Acceptance Criteria:**

- **Given** the compose files, **When** the services `database` and `migrate`, the volume `db_data`, `docker-compose.database-host.yml` and the migration step of the development app's command are removed, and `app` depends on the three Valkey nodes being healthy with `VALKEY_URLS` naming them, **Then** `make start` brings the app up healthy and `docker compose config` is valid for every file set.
- **Given** `docker-compose.prod.yml` and `docker-compose.load_test.override.yml`, **When** they are edited, **Then** the production reference passes `VALKEY_URLS` through without requiring it and the load-test override has no `database` entry.
- **Given** `make/service.mk` and the `Makefile`, **When** `ensure-database`, `migrate`, `migrate-rollback`, `create-migration`, `setup-test-db`, `setup-load-test-db` and the `DATABASE_URL` handling of `TEST_ENV` and `EXEC_ENV` are removed with `scripts/setup-test-db.sh` and `scripts/setup-load-test-db.sh`, **Then** every target has a help line, no target of `make.ci_list` and none of the 39 template names is dropped, and `docs/make-targets.md` and `docs/make-targets-service.md` match.
- **Given** `.env` and `.env.test`, **When** the `DB_*` and `DATABASE_URL` lines are removed, **Then** `make.docs_check`, `make.validate_invariants`, `make.check_event_types` and `make.validate_configuration` pass and the Bats suite passes unedited (`make bats`).
- **Given** `.templatesyncignore` and `docs/extension-seams.md`, **When** they are edited, **Then** the section on the history store lists the files that differ from the template for Valkey, and files back to their `main` state leave the list.

**Depends on:** 2.3

### Story 3.2: Helm chart and alert on Valkey

As an operator, I want the chart to point at a managed Valkey Cluster, so that a deployment needs no database and no migration.

**Acceptance Criteria:**

- **Given** the chart values, **When** `valkeyUrlsSecret` (`name`, `key` `valkey-urls`), `history.ttl`, `history.cap` and `valkey.connectTimeout` and `valkey.commandTimeout` replace `databaseUrlSecret`, the retention and sweep values and `migrate`, **Then** `values.schema.json` validates them, `VALKEY_URLS` reaches the pod only through `secretKeyRef`, and the names the chart sets are refused in `config`.
- **Given** `migrate-job.yaml.txt`, `networkpolicy-migrate.yaml.txt` and their tests, **When** they are removed, **Then** no template renders a Job or a hook NetworkPolicy and the chart tests pass.
- **Given** the NetworkPolicy, **When** the egress rule `database` becomes `valkey` (port `valkey.port`, default 6379, TCP, with `podSelector`, `namespaceSelector` and `additionalTo` as for Kafka), **Then** a chart test asserts the port and the selectors, and the rule is absent when the history is disabled.
- **Given** the chart without the Secret, **When** it renders, **Then** `VALKEY_URLS` is unset and the history disabled; with `history.enabled: true` and no Secret, rendering fails with a clear message; `ci/history-values.yaml` renders the enabled case.
- **Given** the alert `NotificationHistoryDown`, **When** its summary, description and runbook section name Valkey instead of PostgreSQL, **Then** `make validate-alerts` passes with the firing and the silent case, and `make validate-helm-chart` passes.

**Depends on:** 2.3

### Story 3.3: End-to-end scenarios against the cluster

As a reviewer, I want the acceptance criteria shown through the HTTP interface against the real cluster, so that the issue is proven end to end.

**Acceptance Criteria:**

- **Given** the e2e world with `VALKEY_URLS` of the host cluster, the brokers and the configured test type, **When** `features/notification_history.feature` runs, **Then** a scoped record is listed for its owner and not for another user, the count is correct, mark one, mark all and delete change it, and a foreign id gives the same 404 as an unknown id (AC1).
- **Given** the same record published twice, and a record deleted and then published again, **When** the owner lists, **Then** one notification is listed in the first case and none in the second (AC2).
- **Given** allow-list, offline and order scenarios, **When** 35 records are published while no client is connected, **Then** the client sees all 35 once, newest first, with `limit=30` and the cursor (AC3, AC4).
- **Given** a node with `HISTORY_CAP=10` and `HISTORY_TTL=1m`, **When** 12 records are published and one record carries an `occurredAt` older than the TTL, **Then** the 10 newest are listed, the old one never, and a listed notification is gone once its `occurredAt` plus the TTL has passed (AC5).
- **Given** owners whose slots lie on different masters, **When** the scenarios run for each, **Then** all pass, which proves the HTTP path across the cluster.
- **Given** an open SSE stream of the owner, **When** a mark all runs, **Then** the stream delivers `notification.unread-count` with `unread` 0.
- **Given** a node whose `VALKEY_URLS` names a closed port, **When** the stream, health and history routes are called, **Then** the stream delivers, health is ready and history answers 503; the database scenarios of iteration 1 are removed.

**Depends on:** 3.1

### Story 3.4: Documentation, model and smoke load on Valkey

As a reader, I want the feature documented as built, so that operation, limits and durability are clear.

**Acceptance Criteria:**

- **Given** `docs/notification-history.md`, **When** it is revised, **Then** it describes the store, the TTL and the cap with their variables, the key scheme and why one owner is one slot, the cursor, the durability caveat and the failure behaviour, with no PostgreSQL text left.
- **Given** `docs/environment.md`, `docs/architecture.md`, `docs/operations.md` (Valkey outage, durability with AOF `everysec`, sizing of about 100 notifications of at most 4 KiB per active owner), `docs/deployment.md`, `docs/getting-started.md`, `docs/new-service.md`, `README.md`, `CLAUDE.md`, `AGENTS.md`, `SECURITY.md` and the two skills edited in iteration 1, **When** they are updated, **Then** `git grep -i -e postgres -e sqlx -e DATABASE_URL` outside `specs/`, the ADRs, `xtask/` and `tests/CLI/bats/` finds only text that describes the template or history, and `make.docs_check` passes.
- **Given** `workspace.dsl`, **When** PostgreSQL is replaced by the external system "Valkey Cluster" with the relationships of the repository and the probe, **Then** `make.validate_architecture_model` passes.
- **Given** the smoke load scenario `history`, **When** it runs through `make.smoke_load_tests` against the load-test stack with the Valkey nodes, **Then** it passes its stated budget and no protected threshold changes.

**Depends on:** 3.2, 3.3

## Epic 4: Verification

### Story 4.1: Serialized verify step

As the maintainer, I want the whole tree verified once, so that the rework is proven as one change.

**Acceptance Criteria:**

- **Given** every other story is done, **When** the DB-backed targets run one at a time (`make.integration_tests`, `make.tests_with_coverage`, `make.e2e_tests`) with the Valkey clusters and the brokers, **Then** each passes with 100 % line and function coverage, and `make.setup_test_db` and `make.sqlx_prepare` are reported as not available.
- **Given** the whole-tree gates, **When** `make.ci_static_analysis`, `make.ci_contracts`, `make.ci_mutation` and `make.validate_configuration` run, **Then** all pass, `make.mutation_tests_diff` names no surviving mutant and the contract diffs report no breaking change.
- **Given** the protected list, **When** the closing check runs against `main`, **Then** the only protected change is the `redis` entry of `architecture.toml` under the label `approved-config-change`, `deny.toml` and `tests/CLI/bats/` are unchanged, and a fault found here is fixed by a `fix(#17)` commit in the owning story's files.

**Depends on:** 3.4
