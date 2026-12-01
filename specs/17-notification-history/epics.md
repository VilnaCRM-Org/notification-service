---
stepsCompleted: [autonomous-create-epics-stories]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/17
  - specs/17-notification-history/prd.md
  - specs/17-notification-history/architecture.md
date: 2026-12-01
author: bmad-autonomous-planning (create-epics-stories stage)
---

# Epics and Stories: per-user notification history (issue #17)

This file cuts `architecture.md` into stories and adds no component. `FR-<n>` and `NFR-<n>` are the requirements of `prd.md`; `D<n>` are the decisions of `architecture.md`.

**How the stories run.** A story is ready when the stories of its `Depends on` line are done. Stories that share a wave run only the DB-free targets of `## Constraints` part (b): `make.format`, `make.lint_code`, `make.unit_tests`, `make.architecture`, `make.complexity`. A serialized verify step after each wave runs the DB-backed targets `make.integration_tests`, `make.tests_with_coverage` and `make.e2e_tests`; `make.setup_test_db` and `make.sqlx_prepare` read `not available: capability absent` and are skipped and reported (story 1.4 adds the Make target `setup-test-db`, which `make.integration_tests`, `make.tests_with_coverage` and `make.e2e_tests` then use as a prerequisite). Each story is committed on its own through the hooks as `<type>(#17): story N.M <title>`.

**Rules for every story.**

- Every story carries its own tests to the repository bar: 100 % line and function coverage of its code, both sides of every boundary, every error branch and every log entry asserted, every awaited call of a test inside `tokio::time::timeout`, paused tokio time wherever a timer is involved.
- No story plans an `#[allow]`, `#[mutants::skip]`, `#[coverage(off)]`, a coverage or mutation exclusion, an allow-list edit, a lowered bar or an edit of a protected file. Story 1.3 needs `sqlx` on the allow-list of the infrastructure layer in `architecture.toml`; that is a protected change that a maintainer makes under the label `approved-config-change`, and story 1.3 stops with an escalation to the maintainer if the change is not in place when it starts the manifest edit.
- An item that has no production caller is added by the story of its first caller (`unused` and `unreachable_pub` are lints of `[workspace.lints]`).
- A story that changes `workspace.dsl` keeps `make.validate_architecture_model` passing in its own commit.
- The story that changes a route or the schema regenerates the snapshots with `make.generate_openapi_spec` and `make.generate_graphql_spec` in the same commit.
- A file that the template sync would restore and a story edits is added to `.templatesyncignore` by that story.

**Waves.**

| Wave | Stories |
| --- | --- |
| 1 | 1.1, 1.2, 2.2 |
| 2 | 1.3, 2.1 |
| 3 | 1.4, 2.3, 3.2, 3.3 |
| 4 | 2.4, 2.5, 3.1 |
| 5 | 4.1 |
| 6 | 4.2 |
| 7 | 4.3, 5.1 |
| 8 | 5.2, 5.3 |
| 9 | 6.1 |

> Assumption: wave 1 stories touch disjoint files (scaffold crates and `workspace.dsl`; ADR files; the registry tool and `event-types.yaml`). Where two stories of one wave need the same file, the lower id owns it.

## Epic 1: Decision, scaffold and database

### Story 1.1: Scaffold notification/history

As a maintainer, I want the bounded context `notification/history` scaffolded, so that every later story has its crates and its place in the architecture model.

**Acceptance Criteria:**

- **Given** `crates/notification/history` is absent from `[workspace].members`, **When** `make.new_context` runs with `group=notification context=history`, **Then** three crates `history-domain`, `history-application` and `history-infrastructure` exist with three sorted members and `make.architecture` and `make.check_crate_isolation` pass (C1).
- **Given** the three crates, **When** `workspace.dsl` is edited, **Then** it holds one component per crate and one relationship per workspace-internal dependency edge and `make.validate_architecture_model` passes (C2).
- **Given** the first crate that depends on a history crate, **When** the manifests are written, **Then** the three path entries are added to `[workspace.dependencies]` at first use and `make.check_security` and `make.unused_dependencies` pass (C3).
- **Given** the scaffold, **When** the domain and application skeletons are written, **Then** they hold the crate docs, the error enum shell and the dependencies of the layer only, and `make.static_analysis` and `make.complexity` pass (C4, C5).
- **Given** the infrastructure skeleton, **When** it is written, **Then** it holds no adapter yet and C6 reports `DONE` on the empty layer with `make.tests_with_coverage` passing (C6).
- **Given** `tests/support`, **When** `history-domain.workspace = true` is added, **Then** `make.unused_dependencies` passes and C7 reports `DONE` (C7).
- **Given** the context has no table yet, **When** C8 is checked, **Then** it reports `N/A: C8 the migration and its repository are delivered by story 3.1, which uses runtime queries and no offline metadata`.
- **Given** the skeleton, **When** the composition root is checked, **Then** C9 reports `DONE` for the manifest dependencies and `N/A` for state wiring that stories 4.1 to 4.3 add; the three `Adapters { .. }` literals still compile (C9).
- **Given** the skeleton, **When** the contracts are regenerated, **Then** the snapshots are unchanged and `make.validate_contract_snapshots` passes (C10).
- **Given** the context, **When** the documentation is checked, **Then** the bounded-context table of `docs/architecture.md` lists `history` and `make.docs_check` passes (C11).
- **Given** the scaffold commit, **When** the context gate set runs one stage per call and then `make.validate_configuration`, **Then** every stage passes and no protected file changed (C12).

**Depends on:** none

### Story 1.2: ADR 0030 supersedes ADR 0020 for the notification history

As a maintainer, I want the storage decision recorded, so that reviewers know why a database returns and what it may not affect.

**Acceptance Criteria:**

- **Given** ADR 0020 says the service stores nothing, **When** `docs/adr/0030-notification-history-is-stored-in-postgresql.md` is written, **Then** it states the decision (PostgreSQL through sqlx for the history only, the lazy pool, delivery independent of the database as in D2), the consequences and the alternatives rejected (a store in Kafka compaction, a per-service history, an in-memory history) and it supersedes ADR 0020 for this purpose.
- **Given** ADR 0013, ADR 0014 and ADR 0021 point 9, **When** the ADR is read, **Then** it amends them in exactly the points of D13 and `architecture.md` API (the service writes the record type `notification.unread-count`; a mutation root exists and a mutation sent with the event stream is still refused).
- **Given** the ADR index and ADR 0020, **When** they are edited, **Then** `docs/adr/README.md` lists 0030 and ADR 0020 and ADR 0013 carry a line that names the amendment, and `make.docs_check` passes.

**Depends on:** none

### Story 1.3: PostgreSQL pool, database settings and the migrate command

As an operator, I want the service to hold a lazy PostgreSQL pool and a migrate command, so that the history can persist without making a node depend on the database.

**Acceptance Criteria:**

- **Given** the template's `persistence.rs`, **When** the pool factory is added to `shared-infrastructure`, **Then** `connect_lazy` builds the pool without opening a connection, bounds the statement timeout between `MIN_STATEMENT_TIMEOUT` and `MAX_STATEMENT_TIMEOUT`, and `MIGRATOR` embeds `migrations/`, a directory this story creates with a `.gitkeep` so that the macro compiles until story 3.1 adds the first migration.
- **Given** `DATABASE_URL`, `DATABASE_MAX_CONNECTIONS` (default 10), `DATABASE_ACQUIRE_TIMEOUT` (2s), `DATABASE_STATEMENT_TIMEOUT` (5s) **When** the settings of `serve` are loaded, **Then** `DATABASE_URL` is optional (unset or blank disables the history: no pool, no consumer, no sweep, and the history routes of story 4.x answer the 503 problem `The notification history is unavailable.`), a non-PostgreSQL URL is an invalid configuration (exit status 2) that never prints the value, and `docs/environment.md` has one row per variable. `service migrate` requires `DATABASE_URL` and takes its wait as the flag `--wait-timeout` (30s), which is no environment variable. Decision of the orchestrator after story 1.4: a delivery-only deployment must keep working with no PostgreSQL.
- **Given** `service migrate` and `service migrate revert`, **When** they run against PostgreSQL, **Then** they apply or revert the embedded migrations with one attempt per second up to `--wait-timeout`.
- **Given** PostgreSQL is stopped, **When** `service serve` starts, **Then** it starts, `GET /api/health` answers as before and `GET /api/events/stream` delivers (NFR-1), shown by a test with an unreachable URL and by a test with no `DATABASE_URL` at all.
- **Given** `Cargo.toml`, **When** `sqlx` is added to `[workspace.dependencies]`, **Then** `make.check_security` passes without a `deny.toml` edit, or the story stops with an escalation that names the advisory or licence.

**Depends on:** 1.1, 1.2

### Story 1.4: The database in the stack, the Make targets and CI

As a developer, I want a local and CI database, so that the DB-backed gates run.

**Acceptance Criteria:**

- **Given** the template's compose files, **When** the services `database` (image `postgres:${DB_VERSION:-16}-alpine`, volume `db_data`, healthcheck) and `migrate` are added, **Then** `docker compose config` is valid, the `app` service waits for the migration, and `make.docs_check` and the repository invariants pass.
- **Given** `.env` and `.env.test`, **When** the `DB_*` and `DATABASE_URL` values are added (the test URL ends in `_test`), **Then** the rows of `docs/environment.md` match the declared variables.
- **Given** the template's scripts, **When** `scripts/setup-test-db.sh` and `scripts/setup-load-test-db.sh` are added, **Then** the first refuses any database whose name does not end in `_test`.
- **Given** the Makefile, **When** the targets `migrate`, `migrate-rollback`, `create-migration`, `setup-test-db`, `setup-load-test-db` and `ensure-database` are added with help lines, **Then** `make help` lists them, `make.integration_tests`, `make.tests_with_coverage` and `make.e2e_tests` depend on `setup-test-db`, and no target of `make.ci_list` is dropped.
- **Given** the GitHub workflows of the test jobs, **When** they are edited, **Then** each job that runs DB-backed targets starts the PostgreSQL service and the checks of the workflows (`make.validate_configuration`) pass with no protected file changed.
- **Given** `docs/extension-seams.md` and `.templatesyncignore`, **When** they are edited, **Then** the files that differ from the template are listed.

**Depends on:** 1.3

## Epic 2: Domain and application

### Story 2.1: History domain

As a developer, I want the value objects, ports and errors of the history, so that the use cases and adapters share one language.

**Acceptance Criteria:**

- **Given** `OwnerId`, **When** a value is parsed, **Then** 1 to 128 characters of `A-Za-z0-9._:-` are accepted and an empty, longer or other-character value is a typed error (both sides of 128).
- **Given** `NotificationId`, `TypeCode`, `OccurredAt`, `Parameters`, `HistoryCursor`, `PageSize` and `UnreadCount`, **When** each is constructed, **Then** it enforces its rule (a hyphenated UUID; the event type grammar; an RFC 3339 UTC time; a JSON object of at most 4096 bytes; ASCII digits only; 1 to 100 with default 30; a non-negative count).
- **Given** the entity `Notification`, **When** it is built, **Then** it carries id, owner, type code, occurred-at, parameters and read flag and its `Debug` output holds no parameter value and no owner id.
- **Given** the ports `NotificationRepository`, `EventSource`, `UnreadPublisher`, `HistoryMetrics` and `HistoryStatusSource`, **When** they are declared, **Then** they are dyn-compatible, `async_trait`-based and documented with their failure rules, and `HistoryError` has the variants `Unavailable`, `NotFound` and `InvalidInput`.

**Depends on:** 1.1

### Story 2.2: Registry member history and the gate

As a producer, I want to declare which parameters of a type reach the history, so that the allow-list of D7 is checked by a gate.

**Acceptance Criteria:**

- **Given** `xtask/src/bin/event-types`, **When** the registry schema gains the optional `history: { parameters: [..] }` per type, **Then** a type without it is unchanged and one with it must list members that exist as `data` properties of a scalar type, with names matching `^[a-z][A-Za-z0-9]*$`.
- **Given** a parameter named `password`, `token`, `secret`, `code`, `otp`, `recovery`, `email` or `mail` (case-insensitive, also as a part of the name), **When** the registry is checked, **Then** the gate fails and names the type and the member.
- **Given** the configuration files that set `HISTORY_EVENT_TYPES` (entries `<type>` or `<type>:<member>+<member>`), **When** `make.check_event_types` runs, **Then** it fails for a type that the registry does not mark with `history`, or a member list that differs from the registry, and passes for a value generated from it.
- **Given** the registry, **When** the type `notification.unread-count` (owner `notification-service`, scope `user`, `data` `{unread: integer >= 0}`) is added, **Then** the table of `docs/producer-contract.md` is regenerated and the gate passes.
- **Given** the new rules, **When** the tests of the tool run, **Then** its `tests.rs` covers each branch at 100 % and the Bats suite is not edited.

**Depends on:** none

### Story 2.3: Envelope reader and the store use case

As the history consumer, I want records turned into notifications, so that each valid scoped event is stored once.

**Acceptance Criteria:**

- **Given** a record value, **When** the history envelope reader parses it, **Then** it follows the envelope rules of `docs/producer-contract.md` (UTF-8 JSON object, `id`, `type`, `occurredAt`, `data`, optional `userId`) and gives a fixed skip reason (`invalid`, `too_large`, `not_scoped`) for the rest; a parity test in `crates/service` feeds the same samples of `producer-kit/` to this reader and to `event-stream-application` and asserts they agree on validity, id, type and owner.
- **Given** `HISTORY_EVENT_TYPES` entries, **When** `StoreNotifications` handles a batch, **Then** a type not listed is skipped as `type_not_stored`, a listed one stores only the allow-listed scalar members as parameters (D7) and a record over 4096 parameter bytes is skipped as `too_large`.
- **Given** the type `notification.unread-count`, **When** a batch holds it, **Then** it is skipped even if it were listed (loop guard).
- **Given** the same record twice, or a record older than the retention period, **When** the batch is stored, **Then** the repository reports `duplicate` or `expired` and no second row is made.
- **Given** a stored batch, **When** the use case finishes, **Then** it asks the `UnreadPublisher` once per affected owner after the store succeeded, before it returns the offsets to commit; a store failure returns the error and publishes nothing.
- **Given** the in-memory fakes in `tests/support` for the five ports, **When** the use case is tested, **Then** each skip reason, the idempotency, the order store then publish and the failure paths are asserted.

**Depends on:** 2.1

### Story 2.4: Owner operations

As an owner, I want to list, count, mark and delete my notifications, so that the bell panel works.

**Acceptance Criteria:**

- **Given** `ListNotifications`, **When** it runs with `limit` and `cursor`, **Then** it returns the page newest first and `nextCursor` is the sequence of the last item when another page exists and `None` otherwise (the `limit + 1` rule of D9), with an empty history giving an empty page.
- **Given** `UnreadCountQuery`, **When** it runs, **Then** it returns the repository's exact count for the owner.
- **Given** `MarkRead`, `MarkAllRead` and `DeleteNotification`, **When** each runs, **Then** it changes only the owner's rows, maps zero affected rows of mark one and delete to `NotFound`, treats marking a read notification as a success, and after a change asks the `UnreadPublisher` for that owner's count.
- **Given** an unavailable repository, **When** any operation runs, **Then** it returns `Unavailable`, and a failed publish is logged and counted and never changes the result.
- **Given** the conversion of `HistoryError` into `Problem`, **When** it is tested, **Then** `NotFound` is the 404 `The notification was not found.`, `Unavailable` is the 503 `The notification history is unavailable.` and `InvalidInput` is the 422 problem with a violation on `userId`, `cursor`, `limit` or `id`, none holding a value of the request.

**Depends on:** 2.3

### Story 2.5: Retention sweep use case

As an operator, I want old notifications removed in bounded batches, so that the table stays within the documented period.

**Acceptance Criteria:**

- **Given** `HISTORY_RETENTION_DAYS` (default 90, 1 to 3650), `HISTORY_SWEEP_INTERVAL` (default 1h, 1m to 24h) and `HISTORY_SWEEP_BATCH` (default 1000, 1 to 100000), **When** the settings are validated, **Then** a value outside its bounds is an invalid configuration that names the variable and never prints a notification value.
- **Given** `SweepExpired`, **When** it runs against the fake, **Then** it deletes batches until a batch returns fewer rows than `HISTORY_SWEEP_BATCH`, pauses between batches, stops at once on shutdown and reports the total.
- **Given** a repository failure in the middle of a sweep, **When** it happens, **Then** the sweep ends with `Unavailable`, keeps what it deleted, and the next interval repeats it.

**Depends on:** 2.3

## Epic 3: Adapters

### Story 3.1: The notifications table and the PostgreSQL repository

As the history, I want a PostgreSQL adapter of `NotificationRepository`, so that notifications persist idempotently.

**Acceptance Criteria:**

- **Given** `migrations/<timestamp>_create_notifications.up.sql` and its down file, **When** `service migrate` runs, **Then** the table, the primary key `(owner_id, id)`, the identity `seq`, the check constraints and the three indexes of `architecture.md` exist, and `service migrate revert` removes them.
- **Given** `PgNotificationRepository` with `sqlx::query`, **When** a batch is inserted in one transaction, **Then** `ON CONFLICT DO NOTHING` makes a replay a no-op, a record older than the retention period inserts nothing, and the result reports stored, duplicate and expired counts.
- **Given** stored rows, **When** the list statement runs, **Then** it returns them by `seq` descending, `cursor` selects the rows with a smaller `seq`, tombstones are excluded, and the pages of a seeded history of 250 rows hold every row once.
- **Given** mark one, mark all and delete statements, **When** each runs for the wrong owner, **Then** zero rows are affected, and a delete clears `parameters` and sets `deleted_at` without removing the key.
- **Given** the sweep statement, **When** it runs with a batch size, **Then** it removes at most that many rows older than the period, tombstones included, using the `occurred_at` index.
- **Given** `EXPLAIN` of the list and count statements in an integration test, **When** it runs on a seeded table, **Then** the plan uses the list index and the partial index.
- **Given** the database is stopped, **When** any method runs, **Then** it returns `Unavailable` within `DATABASE_ACQUIRE_TIMEOUT` plus the statement timeout.

**Depends on:** 1.4, 2.1

### Story 3.2: The Kafka consumer-group source

As the history consumer, I want a krafka consumer-group adapter of `EventSource`, so that offsets are committed only after the notifications are stored.

**Acceptance Criteria:**

- **Given** `HISTORY_CONSUMER_GROUP` (default `notification-history`, 1 to 255 characters of `A-Za-z0-9._-`) and `HISTORY_BATCH_MAX_RECORDS` (default 500, 1 to 10000), **When** the adapter polls the krafka test broker, **Then** a new group starts at the earliest retained offset and a poll returns at most the batch maximum.
- **Given** a polled batch, **When** it is committed, **Then** a new consumer of the same group resumes after the committed offset, and without the commit it receives the batch again (at-least-once).
- **Given** a broker that is unreachable or refuses TLS or credentials, **When** a poll runs, **Then** it returns `Unavailable` within the request time-out, names the refusal as the topic adapter does and logs no credential.
- **Given** the Kafka settings of the node, **When** the adapter is built, **Then** it reuses `KAFKA_*` settings (security protocol, SASL, CA file, client id, time-outs) and adds only the two variables above. Their rows in `docs/environment.md` move to story 4.1: docs-check rule 5 rejects a row that `service serve --help` does not read, and `serve` reads the two variables only once story 4.1 wires them.
- **Given** the consumer lag, **When** it is read, **Then** the adapter reports it for `notification_history_consumer_lag`.

**Depends on:** 2.1

### Story 3.3: The unread-count publisher

As the owner of an open stream, I want the new unread count written as an event, so that every node delivers it on my streams.

**Acceptance Criteria:**

- **Given** the krafka producer adapter of `UnreadPublisher`, **When** it publishes for an owner, **Then** the record value is `{"id":<fresh UUID>,"type":"notification.unread-count","occurredAt":<now, UTC>,"userId":<owner>,"data":{"unread":N}}` and it passes the record rules of `event-stream-application::envelope::parse_event` in a test of `crates/service`.
- **Given** the test broker with a running tail of the event stream, **When** a record is published for owner A, **Then** a scoped subscriber of A receives the event with `data.unread` and a subscriber of owner B receives nothing.
- **Given** an unreachable broker, **When** a publish runs, **Then** it fails within the request time-out with `Unavailable` and the caller logs and counts the failure with the outcome `failed` of `notification_history_unread_published_total`.
- **Given** the type `notification.unread-count`, **When** `make.check_event_types` runs, **Then** it passes with the registry entry of story 2.2.

**Depends on:** 2.1, 2.2

## Epic 4: Runtime and API

### Story 4.1: History runtime in the composition root

As an operator, I want the history consumer and the sweep supervised apart from the tail, so that a database fault never stops delivery.

**Acceptance Criteria:**

- **Given** the settings of stories 1.3, 2.5 and 3.2 and `HISTORY_EVENT_TYPES`, **When** `service serve` starts, **Then** it builds the repository, source, publisher and use cases, registers them in `AppState`, and `service check-config` validates the history settings.
- **Given** `HISTORY_CONSUMER_GROUP` and `HISTORY_BATCH_MAX_RECORDS` of story 3.2, **When** `service serve --help` reads them, **Then** `docs/environment.md` holds a row for each (default, bounds and effect), and `make docs-check` passes.
- **Given** a history supervisor with the consumer loop and the sweep loop, **When** a loop returns an error, **Then** it is logged, counted and restarted after `KAFKA_RETRY_DELAY`, and the node does not stop and the tail is not touched (paused-time test).
- **Given** PostgreSQL is down while the tail runs, **When** the stream, health and history routes are called, **Then** streams deliver, `GET /api/health` is ready and history routes answer 503 (an integration test with the real tail and an unreachable URL).
- **Given** a shutdown signal, **When** the node stops, **Then** the history loops end within `SHUTDOWN_GRACE_PERIOD` and no offset of an unstored batch is committed.
- **Given** `GET /api/notifications/status`, **When** it is called, **Then** it returns `state`, `databaseReachable` and `consumerRunning` in the problem-aware JSON shape without owner data (the route is added to the OpenAPI document and the snapshot regenerated).

**Depends on:** 1.3, 2.4, 2.5, 3.1, 3.2, 3.3

### Story 4.2: REST operations

As the CRM frontend, I want the five operations over REST, so that the bell panel can call them through the gateway.

**Acceptance Criteria:**

- **Given** the router of `history-application`, **When** the routes of `architecture.md` API are registered through `routes!`, **Then** each is an operation of the OpenAPI document with its parameters, its 2xx body, and the 404, 422 and 503 problems, and the snapshot `.github/openapi-spec/spec.yaml` is regenerated.
- **Given** a request without `userId`, with an empty, longer or other-character `userId`, **When** any operation is called, **Then** the answer is the 422 problem with one violation on `userId` that does not echo the value.
- **Given** owner A has notifications and owner B calls with an id of A, **When** mark one or delete runs, **Then** the 404 body equals the body for an id that never existed, byte for byte.
- **Given** `cursor` that is not ASCII digits or `limit` outside 1 to 100, **When** the list is called, **Then** the answer is the 422 problem with the violation on `cursor` or `limit`.
- **Given** the list is called for a history of 250 notifications with `limit=100`, **When** the three pages are read, **Then** they hold every notification once, newest first.
- **Given** `docs/requests.http`, **When** it is edited, **Then** it holds a runnable example of every operation.

**Depends on:** 2.4, 4.1

### Story 4.3: GraphQL fields and the mutation root

As the CRM frontend, I want the same operations over GraphQL, so that one client library can use them.

**Acceptance Criteria:**

- **Given** the schema, **When** `NotificationsQuery` and `NotificationsMutation` are merged, **Then** the query fields `notifications` and `unreadNotificationCount` and the mutation fields `markNotificationRead`, `markAllNotificationsRead` and `deleteNotification` exist with the arguments of `architecture.md`, `EmptyMutation` is replaced by the merged mutation root, and `.github/graphql-spec/spec` is regenerated with `make.generate_graphql_spec`.
- **Given** an invalid `userId`, `cursor`, `limit` or `id`, **When** a field runs, **Then** the result is `VALIDATION_FAILED` with the violation of the REST problem, and a notification of another owner is `NOT_FOUND` with the same message as an absent one.
- **Given** a mutation sent with `Accept: text/event-stream`, **When** the transport handles it, **Then** it is refused as today (the same status and problem as before the root existed) and the JSON transport runs it; `docs/streaming-protocol.md` line on mutations and ADR 0021 point 9 are amended as ADR 0030 says.
- **Given** the depth and complexity limits, **When** a document selects `notifications` with its items, **Then** it stays within `MAX_COMPLEXITY`.
- **Given** the contract-pinning tests, **When** they run, **Then** `EXPECTED_SDL` and the documented operations are updated and `make.graphql_diff` reports only additions.

**Depends on:** 2.4, 4.2

## Epic 5: Delivery, end to end and documentation

### Story 5.1: Metrics, alert and Helm chart

As an operator, I want the history observable and deployable, so that a database fault is visible and a rollout migrates the schema.

**Acceptance Criteria:**

- **Given** the metrics of D16, **When** the history runs, **Then** the Prometheus registry exports them with fixed labels only and a test asserts that no label or value holds an owner id, a type or a parameter.
- **Given** `deploy/observability/prometheusrule.yaml`, **When** the alert `NotificationHistoryDown` is added (the database or the consumer down for 5 minutes, severity warning), **Then** `scripts/validate-alerts.sh` and `deploy/observability/tests/alerts.test.yaml` pass, with a test case that fires it and one that does not.
- **Given** the Helm chart, **When** values for the database secret (`databaseUrlSecret.name` and `key`), the `HISTORY_*` settings and a pre-upgrade migrate Job are added, **Then** `values.schema.json`, the `ci/` values and the chart tests pass, and the network policy allows the egress to the PostgreSQL port.
- **Given** the chart without a database secret, **When** it is rendered, **Then** it renders with `DATABASE_URL` unset and the history disabled (a delivery-only deployment); with the history enabled in the values, rendering without the secret fails with a clear message.

**Depends on:** 4.1

### Story 5.2: End-to-end scenarios

As a reviewer, I want the acceptance criteria shown through the HTTP interface, so that the issue is proven end to end.

**Acceptance Criteria:**

- **Given** a stack with PostgreSQL, the broker and the configured test type, **When** `features/notification_history.feature` runs, **Then** a scoped record is listed for its owner and not for another user, the unread count is correct, mark one, mark all and delete change it, and a foreign id gives the same 404 as an unknown id (AC1).
- **Given** the same record published twice, **When** the owner lists, **Then** one notification is listed (AC2).
- **Given** a record with members outside the allow-list, **When** it is stored, **Then** the listed `parameters` hold only the allow-listed members (AC3).
- **Given** 35 records published while no client is connected, **When** the client lists with `limit=30` and then the cursor, **Then** it sees all 35 once, newest first (AC4).
- **Given** a record older than the retention period and one inside it, **When** the sweep has run, **Then** only the second is listed (AC5).
- **Given** an open SSE stream of the owner, **When** a mark-all runs, **Then** the stream delivers a `notification.unread-count` event with `unread` 0.
- **Given** PostgreSQL is stopped in the scenario, **When** the stream, health and history routes are called, **Then** the stream delivers, health is ready and history answers 503.

**Depends on:** 4.2, 4.3

### Story 5.3: Documentation, security notes and the smoke load scenario

As a reader, I want the feature documented and its reads load-tested, so that the operation and its limits are clear.

**Acceptance Criteria:**

- **Given** `docs/notification-history.md`, **When** it is written, **Then** it documents the shape, the operations, the owner parameter and its trust model, the cursor, the retention period and its variables, the removal, the live event, the failure behaviour and the producer checklist for history types.
- **Given** the rows for the `DATABASE_*` and `HISTORY_*` variables, **When** `docs/environment.md`, `docs/architecture.md`, `docs/operations.md` (migrations, retention, database outage), `docs/producer-contract.md`, `docs/deployment.md`, `README.md` and `SECURITY.md` are updated, **Then** `make.docs_check` passes and `SECURITY.md` states that history holds user-scoped data, that the gateway authorizes `userId` and what is never stored.
- **Given** `tests/Load`, **When** a smoke scenario for the unread count and the first page is added with a budget it states, **Then** `make.smoke_load_tests` passes and the budget is described as a target, not a measurement, and no protected threshold changes.
- **Given** `workspace.dsl`, **When** the runtime relationships (PostgreSQL, the consumer group, the unread-count record) are added, **Then** `make.validate_architecture_model` passes.

**Depends on:** 4.3, 5.1

## Epic 6: Verification

### Story 6.1: Serialized verify step

As the maintainer, I want the whole tree verified once, so that the feature is proven as one change.

**Acceptance Criteria:**

- **Given** every other story is done, **When** the DB-backed targets run one at a time (`make.integration_tests`, `make.tests_with_coverage`, `make.e2e_tests`), **Then** each passes with 100 % line and function coverage and the skipped keys `make.setup_test_db` and `make.sqlx_prepare` are reported as not available.
- **Given** the whole-tree gates, **When** `make.ci_static_analysis`, `make.ci_contracts`, `make.ci_mutation` and `make.validate_configuration` run, **Then** all pass, `make.mutation_tests_diff` names no surviving mutant and the contract diffs report no breaking change.
- **Given** the protected list, **When** the closing check runs, **Then** the only protected change is the `sqlx` entry of `architecture.toml` made by the maintainer, and a fault found here is fixed by a `fix(#17)` commit in the owning story's files.

**Depends on:** 5.2, 5.3
