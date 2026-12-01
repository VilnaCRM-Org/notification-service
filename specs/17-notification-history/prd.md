---
stepsCompleted: [autonomous-create-prd]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/17
  - specs/17-notification-history/research.md
  - specs/17-notification-history/product-brief.md
date: 2026-12-01
author: bmad-autonomous-planning (create-prd stage)
---

# PRD: per-user notification history (issue #17)

Notation: `AC1` to `AC6` are the acceptance criteria of issue #17 in the order the issue lists them; `T1` to `T5` are its five tasks in order (ADR, consumer, operations, retention, live updates). `D<n>` are the decisions of `architecture.md`.

## Executive Summary

notification-service gains a per-user notification history for the CRM bell. A history consumer reads the audience-scoped events of the topic in its own Kafka consumer group and stores one notification per event for its owner, idempotently on the envelope `id`, in PostgreSQL. The owner lists the notifications (cursor, newest first), reads the unread count, marks one or all as read and deletes one, over REST and GraphQL, scoped to the owner given as `userId`. A notification is a stable type code plus allow-listed parameters, never a sentence, a secret or an e-mail address. Notifications older than 90 days are removed. After each change of the store the service writes a `notification.unread-count` event for the owner, which the existing tails deliver on the owner's streams. A database outage degrades only the history operations and the history consumer, never live delivery. ADR 0030 supersedes ADR 0020 for this purpose.

## Functional Requirements

- **FR-1 (T2, AC2).** The history consumer reads `KAFKA_TOPIC` in the consumer group `HISTORY_CONSUMER_GROUP` and stores one notification for each valid record that carries a `userId` and whose `type` is listed in `HISTORY_EVENT_TYPES` (D5, D12). Records that are not stored are skipped with a counted reason and never fail the consumer.
- **FR-2 (AC2).** A record is stored at most once per owner and envelope `id`; replaying the same `id` creates no second notification and does not change an existing one (D8).
- **FR-3 (AC3).** A notification has `id`, `type` (the stable type code), `occurredAt`, `read` and `parameters`; only the members of `data` listed for the type in `HISTORY_EVENT_TYPES`, as strings of at most 256 characters, numbers or booleans, are stored; the rest of `data`, the owner id in logs and any e-mail address, password, token, recovery code or one-time code never reach the table, a log line, a metric label or a response (D6, D7).
- **FR-4 (T3, AC4).** `GET /api/notifications` and the GraphQL query `notifications` list the owner's notifications newest first with `cursor` and `limit` (1 to 100, default 30) and return `items` and `nextCursor` (D9); the pages together hold every stored, not deleted notification of the owner exactly once.
- **FR-5 (T3).** `GET /api/notifications/unread-count` and the GraphQL query `unreadNotificationCount` return the exact number of unread, not deleted notifications of the owner (D10).
- **FR-6 (T3).** `PUT /api/notifications/{id}/read` and the mutation `markNotificationRead` mark one notification read; repeating it succeeds.
- **FR-7 (T3).** `POST /api/notifications/mark-all-read` and the mutation `markAllNotificationsRead` mark every unread notification of the owner read.
- **FR-8 (T3).** `DELETE /api/notifications/{id}` and the mutation `deleteNotification` delete one notification of the owner (a tombstone, D8).
- **FR-9 (AC1).** Every operation is scoped to the `userId` it carries; a notification id that does not exist, belongs to another owner or is already deleted gives the same 404 problem (`NOT_FOUND` on GraphQL) with the same body and the same single statement (D11); a missing or malformed `userId` is the 422 problem with one violation on `userId`.
- **FR-10 (T4, AC5).** Notifications whose `occurredAt` is older than `HISTORY_RETENTION_DAYS` (default 90) are removed by a periodic in-process sweep in bounded batches, and a record that arrives older than the period is not stored (D14); the period, the variables and the removal are documented.
- **FR-11 (T5).** After a stored batch, a mark, a mark-all or a delete, the service writes one `notification.unread-count` record per affected owner, scoped by `userId`, with `data` `{"unread": N}`; the owner's SSE, WebSocket and GraphQL streams deliver it through the existing scoped path; a failed publish is logged and counted and never fails the operation (D13).
- **FR-12 (AC6).** The six REST operations (five plus the status route) and the five GraphQL fields appear in the published OpenAPI document and GraphQL schema, with the problems they return, and both snapshots are regenerated; the contracts only gain elements.
- **FR-13 (T1).** ADR 0030 supersedes ADR 0020 for the notification history: the choice of PostgreSQL and sqlx, how it coexists with the stateless delivery nodes, the amendment of ADR 0013 and ADR 0014 (the service writes the unread-count record), the amendment of ADR 0021 point 9 (a mutation root exists), and the alternatives rejected.
- **FR-14.** With PostgreSQL unreachable, a node starts, serves SSE, WebSocket and GraphQL streams, and answers `GET /api/health` as before; each history operation answers the 503 problem `The notification history is unavailable.`; the consumer commits no offset and retries (D2).
- **FR-15.** `GET /api/notifications/status` reports `state` (`ready`, `starting` or `degraded`), `databaseReachable` and `consumerRunning`, without owner data.
- **FR-16.** The type `notification.unread-count` is registered in `event-types.yaml` with scope `user`; the registry accepts an optional `history.parameters` list per type, and the gate `check-event-types` checks the configured `HISTORY_EVENT_TYPES` against it and refuses a member named like a credential or an address (D7).
- **FR-17.** The database wiring of the template is restored for this purpose: the pool factory, the `service migrate` command, the migration of the `notifications` table with its down migration, the compose services, `.env` and `.env.test` values, the Make targets of story 1.4 and the database service of the test jobs of CI.
- **FR-18.** The Helm chart takes the database URL from a secret, runs the migration before an upgrade, allows the egress to PostgreSQL in its network policy and carries the alert of D16; the metrics of D16 are exported.
- **FR-19.** The documentation describes the feature: a page `docs/notification-history.md`, the rows of `docs/environment.md`, the ADR index, `docs/architecture.md`, `docs/operations.md`, `docs/producer-contract.md`, `docs/streaming-protocol.md` (the amended mutation text), `docs/requests.http`, `SECURITY.md` and `workspace.dsl`.

## Non-Functional Requirements

- **NFR-1.** Live delivery does not depend on PostgreSQL: no history task failure stops the node, and `GET /api/health` has no history probe (FR-14).
- **NFR-2.** Design budgets, not measurements: the unread count and the first page answer in under 50 ms at the 99th percentile on a database of one million rows; the budget is stated as a design target until a load scenario measures it. A smoke load scenario for the two reads is added and run through `make.smoke_load_tests` against a budget it states.
- **NFR-3.** No secret or owner id appears in a log entry, metric label, problem or status answer; fixed texts only (FR-3).
- **NFR-4.** The repository bars hold and are never lowered: 100 % line and function coverage, zero surviving mutants, zero clippy and complexity findings, zero architecture violations, zero unused dependencies.
- **NFR-5.** Layer and context boundaries hold (`make.architecture`): domain framework-free; `history-application` never reaches sqlx; `notification/history` uses itself and `shared` only.
- **NFR-6.** Every resource is bounded: batch of 500 records, pool of `DATABASE_MAX_CONNECTIONS`, sweep batches of `HISTORY_SWEEP_BATCH`, parameters of at most 4096 bytes, page of at most 100 items.
- **NFR-7.** The migration is forward-only safe: it creates a new table and indexes, has a down migration, and the old binary runs against the migrated schema.
- **NFR-8.** Delivery semantics stay at least once; consumer and publisher are idempotent or best effort as stated (D8, D12, D13).
- **NFR-9.** Both contract snapshots only gain elements; the breaking-change gates report none.
- **NFR-10.** No protected file is edited by an agent; the one change that needs the label `approved-config-change` (`sqlx` in `architecture.toml`) is escalated to a maintainer.
- **NFR-11.** The metrics of D16 exist, carry only fixed labels, and one alert covers a database or consumer down for 5 minutes.

## Product Scope

In scope: FR-1 to FR-19. Out of scope: the catch-up of live streams (#18), IAM and the gateway's authorization of `userId` (#24), the registration of the account event types of user-service #526, the CRM client and its localization files, push and e-mail delivery, notification preferences and per-project filtering.

## Traceability

| Issue item | Requirements |
| --- | --- |
| T1 ADR | FR-13 |
| T2 consumer, idempotent | FR-1, FR-2, FR-3, FR-16 |
| T3 five operations, REST and GraphQL | FR-4 to FR-9, FR-12, FR-15 |
| T4 retention | FR-10 |
| T5 live unread count | FR-11 |
| AC1 owner scoping | FR-9 |
| AC2 idempotent replay | FR-2 |
| AC3 shape without secrets | FR-3, FR-16, NFR-3 |
| AC4 offline client sees everything | FR-4 |
| AC5 retention removal | FR-10 |
| AC6 published specs | FR-12, NFR-9 |
| Coexistence with delivery nodes (decision of 2026-12-01) | FR-14, FR-15, FR-17, FR-18, NFR-1 |
