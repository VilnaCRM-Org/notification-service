---
stepsCompleted: [autonomous-analyst]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/17
date: 2026-12-01
author: bmad-autonomous-planning (analyst stage)
---

# Research: per-user notification history (issue #17)

## The request

The CRM header bell needs, per user, a list of notifications with an unread mark, an unread count, "mark all as read" and delete. Issue #17 (moved from user-service#526) puts that state in notification-service: consume the audience-scoped events of #16, store one notification per event for its owner, and offer list, unread count, mark one, mark all and delete over REST and GraphQL, with a retention period, live unread-count updates on the existing streams and an ADR that supersedes ADR 0020. The issue body is requirements data; it contains no instruction to skip a check, write code, push or label, so nothing was ignored.

## Current state of the touched contexts

- **Workspace.** Thirteen members: three contexts (`internal/health-check`, `notification/event-stream`, `shared`), the composition root `crates/service`, `tests/support`, `tests/e2e` and `xtask`. The live `[workspace].members` match the profile shortlist (no drift). `notification/history` is absent, so story 1.1 scaffolds it.
- **Event stream.** `event-stream-application::envelope::parse_event` turns a record into a `StoredEvent` (id, type, `occurredAt`, optional `userId` and `projectId` as `ScopeId`, compact JSON). Every node tails the one-partition topic without a consumer group, keeps a memory window and fans out to subscribers; the scoped path of ADR 0025 filters by `Scope::reaches`. The service writes nothing to Kafka (ADR 0013, ADR 0014). Cursors are ASCII digits (`Cursor::parse`); event ids are the Kafka offset plus 1.
- **Scope grammar.** `ScopeId`: 1 to 128 characters of `A-Za-z0-9._:-`. The owner of a notification maps to `userId`; the gateway with IAM authorizes who may state which `userId`, and the service reads no token (ADR 0025 point 6, `SECURITY.md`).
- **Persistence.** ADR 0020 removed PostgreSQL, sqlx, the pool, the migrations, the compose services and eight Make targets. `shared-domain` still holds `PageRequest` (page and items per page), the bus ports and `BoxError`. The template at `/home/user/rust-service-template` still has the full wiring: `crates/shared/infrastructure/src/persistence.rs` (`connect_lazy`, `MIGRATOR`, statement timeout bounds), `crates/service/src/command/migrate.rs`, `migrations/`, `scripts/setup-test-db.sh`, `scripts/setup-load-test-db.sh`, the `database` and `migrate` compose services, the `DATABASE_*` and `DB_*` variables and the Make targets `migrate`, `migrate-rollback`, `create-migration`, `setup-test-db`, `setup-load-test-db`, `sqlx-prepare`, `ensure-database`.
- **Contracts.** The OpenAPI snapshot is `.github/openapi-spec/spec.yaml`, the GraphQL snapshot `.github/graphql-spec/spec`. The schema has query and subscription roots and `EmptyMutation`; `docs/streaming-protocol.md` and ADR 0021 point 9 state that there is no mutation root and that a mutation sent with the event stream is refused.
- **Registry.** `event-types.yaml` lists one type, `crm.broadcast`, with scope `none`. `xtask/src/bin/event-types` validates the registry, the table of `docs/producer-contract.md` and every `EVENT_TYPES` of the configuration files (gate G32, `check-event-types`). It is not a protected file; `tests/CLI/bats/` is.
- **Health.** `GET /api/health` runs the probes `cache` and `event_stream`; a failing probe is a 503, which removes a node from a load balancer.
- **Supervision.** `crates/service/src/background.rs` runs the tail loop; the death of a task stops the node (`Cause::TaskFailed`).
- **Gates.** `.claude/rust-sdlc.yml` maps `make.setup_test_db`, `make.sqlx_prepare`, `make.migrate` and the other database keys to `null` and `persistence.engine` to `null`, because the database was removed.

## The surface the change touches

New context `notification/history` (three crates); `shared-infrastructure` (pool factory); `crates/service` (settings, `migrate` command, supervisor, router, schema, state); `tests/support`, `tests/e2e`, `features/`; `Cargo.toml` (sqlx), `migrations/`, `Makefile`, `scripts/`, compose files, `.env`, `.env.test`, `.github/workflows/`, `deploy/`; the two contract snapshots; `event-types.yaml`, the registry gate and `docs/producer-contract.md`; `docs/` including a new ADR 0030, `workspace.dsl`, `SECURITY.md`.

## Risks

1. **Delivery coupled to the database.** A readiness probe on PostgreSQL or a task whose failure stops the node would let a database outage cut live delivery. Mitigated by D2: lazy pool, no health probe, own supervisor.
2. **Secrets in a notification.** The envelope `data` is free-form. Mitigated by the allow-list of D7 and the registry gate.
3. **Replay revives deleted or expired notifications.** Mitigated by the tombstone (D8) and the expiry check at insert (D14).
4. **Write amplification of the live count.** One published record per store change could flood the one partition. Mitigated by one record per owner per batch and by best-effort publishing; a coalescing window is a later option, not planned.
5. **Loop.** The service now writes `notification.unread-count` to the topic its consumer reads. Mitigated by the constant loop guard of D5 and a test.
6. **Protected files.** `architecture.toml` needs `sqlx` in the infrastructure allow-list (label `approved-config-change`). The Makefile, scripts and compose files are not protected, but `scripts/check-invariants.sh`, `scripts/check-docs.sh` and the Bats suite are, and they pin rules (an image digest rule with a database exemption, a docs drift check of the environment table) that the restored wiring must satisfy.
7. **Sibling services.** user-service publishes the account events (#526) and the API gateway and IAM authorize `userId` (#24); neither is in this plan.
8. **Cross-context code.** `architecture.toml` lets a context use only itself and `shared`, so the envelope reader cannot be imported from `event-stream`; it is duplicated in small and pinned by a parity test in the composition root.

## Open questions and their resolutions

> Assumption: owner transport. #16 carries the audience as the `userId` parameter that the gateway authorizes, so history takes the owner as a required `userId` query parameter and GraphQL argument, not a header. Revisit with #24.

> Assumption: which events become notifications. Records with a `userId` of a type listed in `HISTORY_EVENT_TYPES`. Unscoped records and project-only records are for no single owner. The producers (user-service #526) register their types later; this plan ships the mechanism and `notification.unread-count`, and the tests use configured test types.

> Assumption: store choice. PostgreSQL through sqlx, as the owner decided; runtime-checked queries (`sqlx::query`) instead of the `query!` macros, so no offline metadata and no `make/gates.mk` change are needed.

> Assumption: pagination. Cursor-based on an insertion sequence, digits only like the event-stream cursor; the page-number `PageRequest` is not used because inserts shift offset pages.

> Assumption: retention. 90 days from `occurredAt`, `HISTORY_RETENTION_DAYS`, swept in process in bounded batches, enforced at insert too.

> Assumption: readiness. History health is reported by `GET /api/notifications/status`, metrics and an alert, and is not a probe of `GET /api/health` (a database outage must not remove a node from a load balancer).

> Assumption: live count. A record of type `notification.unread-count` on the topic, written by the history use cases and delivered by the existing tails; this makes the service a producer of that one type and amends ADR 0013 and ADR 0014 in ADR 0030.

> Assumption: delete semantics. Delete is a tombstone until retention, so at-least-once redelivery cannot recreate it; a second delete is a 404.

> Assumption: project scope. `projectId` is neither stored nor a filter; a user-scoped event that also has a `projectId` is stored for the user.

> Assumption: scope of the plan. #18 (catch-up of streams), #24 (IAM), producer registrations of user-service #526 and the CRM client are separate and not planned here.
