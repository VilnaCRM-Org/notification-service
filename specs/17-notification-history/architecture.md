---
stepsCompleted: [autonomous-create-architecture]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/17
  - specs/17-notification-history/research.md
  - specs/17-notification-history/product-brief.md
  - specs/17-notification-history/prd.md
date: 2026-12-01
author: bmad-autonomous-planning (create-architecture stage)
---

# Architecture: per-user notification history (issue #17)

This file places every new component and fixes every limit. `prd.md` holds the requirements (`FR-<n>`, `NFR-<n>`), `epics.md` cuts this file into stories. A decision taken while planning is a line `> Assumption:`.

## Tech Stack

- Rust toolchain 1.99.1 (channel of `rust-toolchain.toml`), edition 2024.
- Crates of `[workspace.dependencies]` that the change uses: axum, async-graphql, async-trait, serde, serde_json, thiserror, tokio, tracing, utoipa, utoipa-axum, uuid, validator, krafka, clap, futures-util.
- Crate that the change adds to `[workspace.dependencies]`: sqlx 0.9.0 with `default-features = false` and the features `runtime-tokio`, `tls-rustls-aws-lc-rs`, `postgres`, `macros`, `migrate`, `uuid` (the feature set of the template at `/home/user/rust-service-template`).

## Constraints

(a) Commit convention: commit each story with the hooks active as `<type>(#17): story N.M <title>` (type one of feat, fix, refactor, build, chore, ci, docs, style, perf, test). Stay on the branch the plugin checked out and never commit on `main`; never push, the plugin command pushes; never bypass a hook.

(b) Story dispatch: a story whose `Depends on:` stories are done is independent.
When the rust-backend-sdlc:rust-implementer agent is available, independent stories may run as parallel subagents under the DB rule; otherwise implement stories sequentially under the same DB rule.
DB rule: parallel agents run only the DB-free targets `make.format` (make format), `make.lint_code` (make lint-code), `make.unit_tests` (make unit-tests), `make.architecture` (make architecture) and `make.complexity` (make complexity); one serialized verify step at a time runs the DB-backed targets `make.setup_test_db` (not available: capability absent), `make.integration_tests` (make integration-tests), `make.tests_with_coverage` (make tests-with-coverage), `make.e2e_tests` (make e2e-tests) and `make.sqlx_prepare` (not available: capability absent). A target that reads not available is skipped and reported.

- Story 1.4 adds the Make targets `setup-test-db`, `migrate`, `migrate-rollback`, `create-migration` and `ensure-database`; the profile keys stay null until `/rs-sdlc-setup --refresh` runs on `main` after the merge.
- Queries use `sqlx::query` and `query_as` with bound parameters, never the `query!` macros: no `.sqlx` metadata and no change to `make/gates.mk`.
- Never edit a file of `protected-config.toml` (the one needed change, `sqlx` in `architecture.toml`, is listed in `run-summary.md` for a maintainer) and never `.claude/rust-sdlc.yml`.
- Context `notification/history` depends on itself and `shared` only; it never imports `event-stream-*`; the envelope reader is its own.
- No `#[allow]`, `#[mutants::skip]`, `#[coverage(off)]` or lowered bar; fix the code.
- Contract snapshots are regenerated in the story that changes a route or the schema, never edited by hand.
- A notification stores a type code and allow-listed parameters only; never log, label or return a parameter value or an owner id.

## Decisions

> Assumption: the numbers below are the decisions of the plan. D1 to D4 are the owner's decisions of 2026-12-01 given with the task (store, context, consumer, retention); the others are taken here.

**D1. Store.** PostgreSQL through sqlx, wired as in the template: the pool factory `connect_lazy` in `shared-infrastructure` (`persistence.rs`), `MIGRATOR` from `migrations/` at the workspace root, `service migrate [revert]`, the compose services `database` and `migrate`, and the Make targets of story 1.4. ADR 0030 supersedes ADR 0020 for this purpose only: the delivery path of the service still stores nothing and still reads Kafka without a group.

**D2. Delivery never depends on the database.** `DATABASE_URL` is optional for `serve`: unset or blank disables the history (no pool, no consumer, no sweep), so a delivery-only deployment runs with no PostgreSQL at all; the history routes (story 4.x) are mounted and answer the 503 problem `The notification history is unavailable.`, and `GET /api/notifications/status` reports `state` `degraded` with `databaseReachable` false and `consumerRunning` false. `service migrate` requires `DATABASE_URL`. (Change after story 1.4, decision of the orchestrator.) The pool is lazy, so a node starts and serves streams while PostgreSQL is down. A history operation that cannot reach the database answers the 503 problem `The notification history is unavailable.`; the consumer pauses without committing and retries after `KAFKA_RETRY_DELAY`; `GET /api/health` is unchanged and has no history probe, so a database outage never removes a node from a load balancer. The readiness of history is reported by `GET /api/notifications/status`, the metrics and one alert. The history tasks run in their own supervisor, and the death of one of them is logged and restarted, never a `TaskFailed` stop of the node.

**D3. Context.** `crates/notification/history/{domain,application,infrastructure}`, packages `history-domain`, `history-application`, `history-infrastructure`, created by `make new-context group=notification context=history` (story 1.1). `architecture.toml` `[contexts]` stays: the context depends on itself and `shared`.

**D4. Owner.** The owner of a notification is the `userId` member of the envelope (ADR 0025 grammar: 1 to 128 characters of `A-Za-z0-9._:-`). Every REST operation and GraphQL field takes the required `userId` parameter with the same grammar, and the API gateway with IAM authorizes it, exactly as for subscriptions in ADR 0025 (the service reads no token). > Assumption: the gateway-forwarded principal reaches the service as this `userId` parameter, because #16 defines no header; issue #24 (IAM) may move it into a header later without changing the stored data.

**D5. What is stored.** A record becomes a notification when it is a valid envelope, carries a `userId`, and its `type` is listed in `HISTORY_EVENT_TYPES`. Unscoped records and records with only a `projectId` are for no single owner and are not stored. `projectId` is not stored. The type `notification.unread-count` is never stored (loop guard, a constant of the use case).

**D6. Notification shape.** `id` (the envelope id, a UUID), `type` (the stable type code: the envelope `type`), `occurredAt`, `read` (boolean), `parameters` (a JSON object). The service renders no sentence; the CRM localizes `type` plus `parameters` into `uk` and `en`.

**D7. No secret reaches the table.** `HISTORY_EVENT_TYPES` entries are `<type>` or `<type>:<member>+<member>`; only the listed members of `data`, at the top level, whose value is a string of at most 256 characters, a number or a boolean, are copied into `parameters`; everything else of `data` is dropped. The registry (`event-types.yaml`, story 2.2) records the same list under `history.parameters`, and the gate G32 checks the configured value against it and refuses a member named like a credential or an address (`password`, `token`, `secret`, `code`, `otp`, `recovery`, `email`, `mail`). A record whose parameters exceed `HISTORY_MAX_PARAMETERS_BYTES` (4096) is skipped and counted. A copied string with a control character other than tab, line feed and carriage return (a NUL makes PostgreSQL refuse the `jsonb` cast of the whole batch) skips the record as `invalid`. A row that PostgreSQL still refuses as data (SQLSTATE class 22 or 23) is stored on its own after the batch failed, skipped and counted as `invalid`, and the batch commits; only an availability error leaves the batch uncommitted.

**D8. Idempotency.** `PRIMARY KEY (owner_id, id)` and `INSERT .. ON CONFLICT DO NOTHING`. A delete is a tombstone (`deleted_at` set, `parameters` cleared) kept until retention, so a replayed event does not bring a deleted notification back.

**D9. Order and pagination.** Newest first by the insertion sequence `seq BIGINT GENERATED ALWAYS AS IDENTITY`. `cursor` is the `seq` of the last item of the previous page, written as ASCII digits (the grammar of `Cursor::parse` of the event stream); `limit` is 1 to 100, default 30 (the bounds of the shared `PageRequest`). A page holds `items` and `nextCursor` (`null` on the last page). A page reads `limit + 1` rows to know whether another page exists. Offset pages are rejected: an insert between two requests would shift them.

**D10. Unread count.** `COUNT(*) WHERE owner_id = $1 AND read_at IS NULL AND deleted_at IS NULL`, served by the partial index `(owner_id) WHERE read_at IS NULL AND deleted_at IS NULL`. The count is exact.

**D11. Owner scoping without an oracle.** Mark one and delete are one statement with `WHERE owner_id = $1 AND id = $2 AND deleted_at IS NULL`; zero rows is the same 404 problem (`The notification was not found.`) for an id that does not exist, belongs to another owner or is deleted. Marking a read notification read again is a success (204).

**D12. Consumer.** A krafka consumer group `HISTORY_CONSUMER_GROUP` (default `notification-history`) reads `KAFKA_TOPIC`, starts at the earliest retained offset, and takes at most `HISTORY_BATCH_MAX_RECORDS` (500) records per round. A round stores the batch in one transaction, commits the offsets after the commit of the transaction, then publishes the unread counts. A crash between the two repeats the batch, which the unique key absorbs (at-least-once, ADR 0017). One partition means one active member; the other nodes stand by.

**D13. Live unread count.** After a change of the store (a stored batch, mark one, mark all, delete) the use case publishes one record per affected owner to `KAFKA_TOPIC`: type `notification.unread-count`, `userId` set, `data` `{"unread": N}`, a fresh UUID, `occurredAt` now. Every node's existing tail delivers it to the owner's SSE, WebSocket and GraphQL streams by the scoped path of ADR 0025, with no new transport. The publish is best effort: a failure is logged and counted and never fails the operation; the next change publishes the current count. A batch publishes once per owner. ADR 0030 amends ADR 0013 and ADR 0014: the service writes to the topic, only this record type, and still reads every record directly.

**D14. Retention.** `HISTORY_RETENTION_DAYS` (default 90, 1 to 3650). A record whose `occurredAt` is older than the period is skipped at insert (`WHERE` clause of the insert), so a replay never revives an expired notification. A sweep every `HISTORY_SWEEP_INTERVAL` (default 1 hour) deletes at most `HISTORY_SWEEP_BATCH` (default 1000) rows older than the period per statement and repeats until a statement deletes fewer, with a pause between statements; tombstones go with them. The index `(occurred_at)` serves it. Every node runs the sweep, and the batches are idempotent.

**D15. Retention and the offline client.** A client that was offline lists everything from the retention window, newest first, so it sees each missed notification of a stored type once. This is the list operation of the issue, not the stream catch-up of #18.

**D16. Metrics.** `notification_history_stored_total`, `notification_history_skipped_total{reason}` (fixed reasons: `not_scoped`, `type_not_stored`, `invalid`, `too_large`, `expired`, `duplicate`), `notification_history_swept_total`, `notification_history_unread_published_total{outcome}`, `notification_history_database_up` (gauge), `notification_history_consumer_lag`. No label holds an owner id, a type or a parameter. One alert: the database or the consumer has been down for 5 minutes, severity warning, not paging for delivery.

## Component Placement

| Component | Place |
| --- | --- |
| `Notification`, `NotificationId`, `OwnerId`, `TypeCode`, `Parameters`, `OccurredAt`, `HistoryCursor`, `PageSize`, `UnreadCount`, `HistoryError` | `notification/history` domain |
| Ports `NotificationRepository`, `EventSource`, `UnreadPublisher`, `HistoryMetrics`, `HistoryStatusSource` | `notification/history` domain |
| Envelope reader, `StoreNotifications`, `ListNotifications`, `UnreadCountQuery`, `MarkRead`, `MarkAllRead`, `DeleteNotification`, `SweepExpired`, `HistoryError` to `Problem` | `notification/history` application |
| REST handlers, DTOs, router, GraphQL `NotificationsQuery` and `NotificationsMutation` | `notification/history` application (`http`, `graphql`) |
| `PgNotificationRepository`, migration `notifications`, krafka `GroupSource`, krafka `UnreadProducer`, Prometheus metrics | `notification/history` infrastructure |
| Pool factory `connect_lazy`, `MIGRATOR` | `shared` infrastructure (`persistence.rs`) |
| `DATABASE_*` and `HISTORY_*` settings, `migrate` command, history supervisor, `AppState` field, merged GraphQL `Mutation` root, OpenAPI router | `crates/service` |
| In-memory fakes of the ports | `tests/support` |

Table `notifications`: `seq BIGINT IDENTITY`, `owner_id TEXT`, `id UUID`, `type TEXT`, `occurred_at TIMESTAMPTZ`, `parameters JSONB`, `read_at TIMESTAMPTZ NULL`, `deleted_at TIMESTAMPTZ NULL`, `PRIMARY KEY (owner_id, id)`, `UNIQUE (seq)`, checks on the lengths, the indexes of D10 and D14 and `(owner_id, seq DESC)` for the list.

## API

REST, all under `/api`, all with the required `userId` query parameter (422 `/problems/validation-failed`, one violation on `userId`, code `required`, `length` or `pattern`):

- `GET /api/notifications?cursor=&limit=` returns `{"items":[{"id","type","occurredAt","read","parameters"}],"nextCursor"}`.
- `GET /api/notifications/unread-count` returns `{"unread": N}`.
- `PUT /api/notifications/{id}/read` returns 204; 404 per D11; 422 for an id that is not a hyphenated UUID.
- `POST /api/notifications/mark-all-read` returns 204.
- `DELETE /api/notifications/{id}` returns 204; 404 per D11.
- `GET /api/notifications/status` returns `{"state","databaseReachable","consumerRunning"}` and takes no `userId`.

GraphQL: query fields `notifications(userId, cursor, limit): NotificationPage!` and `unreadNotificationCount(userId): Int!`; mutation fields `markNotificationRead(userId, id): Boolean!`, `markAllNotificationsRead(userId): Boolean!` and `deleteNotification(userId, id): Boolean!`, with the same problems as `VALIDATION_FAILED` and `NOT_FOUND` errors. The mutation root is new (ADR 0021 point 9 and `docs/streaming-protocol.md` say there is none); a mutation sent with the event stream is refused as it is today, and ADR 0030 amends the text. Only additions to both contracts: no breaking-change label.

## Test Strategy

- Domain: unit and property tests of every value object and rule (grammar, bounds, cursor digits).
- Application: use cases against the in-memory fakes of `tests/support` (store, idempotency, skip reasons, parameter allow-list, every owner operation, publish once per owner, retention batches); handlers through the router with `tower::oneshot`; GraphQL through the schema.
- Infrastructure: integration tests against PostgreSQL (statements, indexes, ordering, tombstone, sweep) and against the krafka test broker (group commit, redelivery, producer record).
- Composition root: supervisor tests under paused tokio time (restart after failure, database down while the tail runs), contract-pinning tests of the OpenAPI and GraphQL snapshots.
- End to end (`features/notification_history.feature`): publish a scoped record, list, count, read, read all, delete, foreign id 404, replay, retention, unread-count event on the owner's stream.
- 100 % line and function coverage and zero surviving mutants hold for every story.

## Protected and approval-gated changes

- `architecture.toml`: add `sqlx` to `external` of the `infrastructure` layer (label `approved-config-change`, a maintainer). Nothing else in the file changes.
- `deny.toml`: expected unchanged (the template's file, which admits the same sqlx tree, differs from this one only by the `humantime` advisory entry); a finding of `make check-security` after story 1.3 escalates instead of being edited.
- `.claude/rust-sdlc.yml`: not edited; refreshed by `/rs-sdlc-setup --refresh` after the merge.
- No other protected file changes. `tests/CLI/bats/` is not touched.
