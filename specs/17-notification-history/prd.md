---
stepsCompleted: [autonomous-create-prd, autonomous-revise-prd-valkey]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/17
  - specs/17-notification-history/research.md
  - specs/17-notification-history/product-brief.md
date: 2026-12-02
author: bmad-autonomous-planning (create-prd stage, plan iteration 2)
---

# PRD: per-user notification history (issue #17)

Notation: `AC1` to `AC6` are the acceptance criteria of issue #17 in the order the issue lists them; `T1` to `T5` are its five tasks in order (ADR, consumer, operations, retention, live updates). `D<n>` are the decisions of `architecture.md`. `U1` to `U4` are the user's requirements of 2026-12-02 for the store: U1 "we don't need to store ever the events", "one day will be enough per user"; U2 the API shows the last 10 to 100 notifications per user, SSE gives live updates; U3 "from the beginning easily scale horizontally, we will have eventual consistency, so we don't need the locks"; U4 "everything should be updated synchronously or in background".

## Executive Summary

notification-service keeps a per-user notification history for the CRM bell. A history consumer reads the audience-scoped events of the topic in its own Kafka consumer group and keeps, per owner, the newest `HISTORY_CAP` (default 100) notifications of the last `HISTORY_TTL` (default one day) in a Valkey Cluster, idempotently on the envelope `id`. The owner lists the notifications (cursor, newest first), reads the unread count, marks one or all as read and deletes one, over REST and GraphQL, scoped to the owner given as `userId`. A notification is a stable type code plus allow-listed parameters. Every key of an owner carries the owner as its hash tag, so every operation touches one slot of the cluster, needs no lock and no coordination between nodes, and the store scales out by adding shards. After each change the service writes a `notification.unread-count` event, which the existing tails deliver on the owner's streams. A Valkey outage degrades only the history. Iteration 1 built the feature on PostgreSQL; this iteration moves the store to Valkey Cluster and removes PostgreSQL.

## Functional Requirements

- **FR-1 (T2, AC2).** The history consumer reads `KAFKA_TOPIC` in the consumer group `HISTORY_CONSUMER_GROUP` and stores one notification for each valid record that carries a `userId` and whose `type` is listed in `HISTORY_EVENT_TYPES` (D5, D12). Records not stored are skipped with a counted reason and never fail the consumer.
- **FR-2 (AC2).** A record is stored at most once per owner and envelope `id`; a replay creates nothing and changes nothing, and a deleted notification stays deleted (D8).
- **FR-3 (AC3).** A notification has `id`, `type`, `occurredAt`, `read` and `parameters`; only the allow-listed scalar members reach the store; no secret, owner id, key or Valkey URL reaches a log line, a metric label or a response (D6, D7, D19).
- **FR-4 (T3, AC4, U2).** `GET /api/notifications` and the GraphQL query `notifications` list the owner's notifications newest first with `cursor` and `limit` (1 to 100, default 30) and return `items` and `nextCursor` (D9); the pages together hold every kept, not deleted notification of the owner exactly once.
- **FR-5 (T3).** `GET /api/notifications/unread-count` and `unreadNotificationCount` return the exact number of unread, kept, not deleted notifications of the owner (D10).
- **FR-6 (T3, U4).** `PUT /api/notifications/{id}/read` and `markNotificationRead` mark one notification read synchronously; repeating it succeeds.
- **FR-7 (T3, U4).** `POST /api/notifications/mark-all-read` and `markAllNotificationsRead` mark every notification of the owner read synchronously, in constant work per owner (D21).
- **FR-8 (T3, U4).** `DELETE /api/notifications/{id}` and `deleteNotification` delete one notification synchronously (a tombstone, D8).
- **FR-9 (AC1).** Every operation is scoped to its `userId`; an id that does not exist, belongs to another owner, is deleted or expired gives the same 404 problem (`NOT_FOUND` on GraphQL) (D11); a missing or malformed `userId` is the 422 problem with one violation on `userId`.
- **FR-10 (T4, AC5, U1, U2).** A notification is never listed or counted after `occurredAt` plus `HISTORY_TTL` (default 24h, 1 minute to 7 days); an owner keeps at most `HISTORY_CAP` (default 100, 10 to 100) notifications, the oldest trimmed first; a record older than the TTL is not stored; the owner's keys expire by themselves (D14). There is no sweep.
- **FR-11 (T5).** After a stored batch, a mark, a mark-all or a delete, the service writes one `notification.unread-count` record per affected owner (D13), best effort.
- **FR-12 (AC6).** The REST operations and GraphQL fields stay in the published OpenAPI document and GraphQL schema; the contract does not change in a breaking way.
- **FR-13 (T1).** ADR 0030 records the Valkey Cluster store: the client, the key scheme and hash tags, the scripts, idempotency, TTL and cap, durability (D22), the coexistence with delivery, the amendments of ADR 0013, ADR 0014 and ADR 0021 point 9, and the alternatives rejected (PostgreSQL, ScyllaDB, a single Valkey node), with the benchmark that decided it.
- **FR-14.** With Valkey unreachable or `VALKEY_URLS` unset, a node starts, serves its streams and answers `GET /api/health` as before; each history operation answers the 503 problem; the consumer commits no offset and retries (D2).
- **FR-15.** `GET /api/notifications/status` reports `state`, `databaseReachable` (Valkey answered) and `consumerRunning`, without owner data.
- **FR-16.** Unchanged: `notification.unread-count` in `event-types.yaml`, the `history.parameters` registry member and gate G32.
- **FR-17 (U3).** The client is the cluster client from the first line (D17); every key of an owner shares the hash tag `{<owner>}` and every multi-key command and script touches one owner only (D18, D20); `VALKEY_URLS` holds the seed nodes, with TLS and credentials in the URL, and a connect and a command timeout.
- **FR-18.** The development and test stacks run a three-master Valkey Cluster (D23); the PostgreSQL wiring (pool, migrations, `service migrate`, compose services, host file, Make targets, scripts, `sqlx`, `DATABASE_*` and `DB_*`) is removed.
- **FR-19.** The Helm chart takes `VALKEY_URLS` from a Secret, deploys no Valkey and no migrate Job, allows the egress to the Valkey port, and keeps the alert of D16.
- **FR-20.** The documentation describes the store: `docs/notification-history.md`, `docs/environment.md`, `docs/operations.md` (durability, outage, sizing), `docs/architecture.md`, `docs/deployment.md`, the ADR index, `docs/extension-seams.md`, `README.md`, `CLAUDE.md`, `AGENTS.md`, `SECURITY.md` and `workspace.dsl`.

## Non-Functional Requirements

- **NFR-1.** Live delivery does not depend on Valkey: no history task failure stops the node and `GET /api/health` has no history probe.
- **NFR-2.** Every history operation is one script or command on one slot (one round trip, no lock; the one exception is a list page whose bodies were lost: the first trip asks for the limit, the refill trip for the cap, so a page takes two trips at most); mark all read is constant work per owner. The smoke load scenario `history` keeps its stated budget, a target, not a measurement.
- **NFR-3.** No secret, owner id, key or URL appears in a log entry, metric label, problem or status answer.
- **NFR-4.** The repository bars hold and are never lowered: 100 % line and function coverage, zero surviving mutants, zero clippy, complexity, architecture and unused-dependency findings.
- **NFR-5.** Layer and context boundaries hold (`make.architecture`); `redis` is used only in `history-infrastructure` and the composition root.
- **NFR-6.** Every resource is bounded: batch of 500 records, 64 owners in flight, cap of 100 notifications per owner, parameters of at most 4096 bytes, page of at most 100 items, every call within `VALKEY_COMMAND_TIMEOUT`.
- **NFR-7 (U3).** Horizontal scale: an owner's operations hit one slot, so adding masters spreads owners with no code change; the integration tests prove it on a three-master cluster, including a `CROSSSLOT` control and a redirection.
- **NFR-8.** Delivery to the store stays at-least-once and idempotent; offsets are committed only after every write of the batch is acknowledged.
- **NFR-9.** Both contract snapshots report no breaking change.
- **NFR-10.** The only protected change is the `external` list of the infrastructure layer in `architecture.toml` (`redis` in, `sqlx` out), under the label `approved-config-change`.
- **NFR-11.** Durability: up to about one second of user actions may be lost on a Valkey crash with AOF `everysec`; notifications are replayed from Kafka (D22). Documented.

## Product Scope

In scope: FR-1 to FR-20 as the rework of the iteration-1 build. Out of scope: the catch-up of live streams (#18), IAM (#24), the producer registrations of user-service #526, the CRM client, push and e-mail delivery, preferences, per-project filtering, deploying Valkey itself, and a TLS Valkey cluster in the test stack.

## Traceability

| Issue or user item | Requirements |
| --- | --- |
| T1 ADR | FR-13 |
| T2 consumer, idempotent | FR-1, FR-2, FR-3, FR-16, NFR-8 |
| T3 five operations | FR-4 to FR-9, FR-12, FR-15 |
| T4 retention | FR-10 |
| T5 live unread count | FR-11 |
| AC1 owner scoping | FR-9 |
| AC2 idempotent replay | FR-2 |
| AC3 shape without secrets | FR-3, FR-16, NFR-3 |
| AC4 offline client | FR-4, FR-10 |
| AC5 retention removal | FR-10 |
| AC6 published specs | FR-12, NFR-9 |
| U1 one day, nothing kept forever | FR-10, FR-18 |
| U2 last 10 to 100 per user | FR-4, FR-10 |
| U3 horizontal scale, no locks | FR-17, NFR-2, NFR-7 |
| U4 synchronous or background updates | FR-6, FR-7, FR-8, D12 |
| Coexistence with delivery | FR-14, FR-15, NFR-1 |
| Valkey Cluster decisions of 2026-12-02 | FR-17, FR-18, FR-19, FR-20, NFR-10, NFR-11 |
