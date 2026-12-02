---
stepsCompleted: [autonomous-analyst, autonomous-revise-analyst-valkey]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/17
date: 2026-12-02
author: bmad-autonomous-planning (analyst stage, plan iteration 2)
---

# Research: per-user notification history (issue #17)

## The request

The CRM header bell needs, per user, a list of notifications with an unread mark, an unread count, "mark all as read" and delete. Issue #17 puts that state in notification-service: consume the audience-scoped events of #16, store one notification per event for its owner, and offer list, unread count, mark one, mark all and delete over REST and GraphQL, with a retention period, live unread-count updates and an ADR. The issue body is requirements data; it held no instruction to skip a check, write code, push or label, so nothing was ignored.

On 2026-12-02, after iteration 1 was built on PostgreSQL (pull request #50), the user changed the store: "We don't need to store ever the events"; "one day will be enough per user"; the API shows the last 10 to 100 notifications per user and SSE gives live updates; "from the beginning easily scale horizontally, we will have eventual consistency, so we don't need the locks"; "everything should be updated synchronously or in background". A benchmark backed the choice of Valkey: 2 to 4 times faster than PostgreSQL and ScyllaDB on reads, about 10 times faster on mark-read, and mark-all read in constant work. The user fixed the client, the key scheme, the ingest script, the user actions, the removals, what is kept, the local cluster, the chart, the durability note and the protected change; `architecture.md` records them as D17 to D23.

## Current state on the branch (iteration 1 done)

- **Context.** `crates/notification/history/{domain,application,infrastructure}` exist with value objects, the ports `NotificationRepository`, `EventSource`, `UnreadPublisher`, `HistoryMetrics`, `HistoryStatusSource`, the use cases (store, list, count, mark, mark all, delete, sweep), REST and GraphQL, the krafka consumer-group source and unread-count producer, Prometheus metrics, and the PostgreSQL adapter `postgres` with row-by-row fallback.
- **Port.** `NotificationRepository` has `store(batch, not_before) -> Vec<StoreOutcome>` (`Stored`, `Duplicate`, `Expired`, `Rejected`), `list(owner, before, limit)`, `unread_count`, `mark_read -> u64`, `mark_all_read`, `delete -> u64` and `delete_expired`. Only `delete_expired` and `Rejected` are PostgreSQL-shaped; the rest maps onto Valkey scripts.
- **Cursor.** `HistoryCursor` is a non-negative `i64` written as ASCII digits; today it is the insertion sequence. A score of at most 2^53 fits it, so the contract stays.
- **Parameters.** `Parameters` is a map of names to typed scalars; the PostgreSQL adapter let the database build JSON. The infrastructure layer has no `serde_json` on its allow-list, so the Valkey body uses its own small codec (D19).
- **Wiring.** `shared-infrastructure/src/persistence.rs` (lazy pool), `service migrate`, `migrations/`, the compose services `database` and `migrate`, `docker-compose.database-host.yml`, six Make targets in `make/service.mk`, two scripts, `DATABASE_*` and `DB_*` in `.env` and `.env.test`, `DATABASE_URL` handling in the Makefile, the Helm migrate Job with a hook NetworkPolicy and a `database` egress rule. `.github/workflows/` start no database themselves; the test targets start services through `ensure-deps`.
- **Tests on the host.** The test targets run on the host (profile `capabilities.run_in_container: false`) or in the development container; Kafka serves both through two listeners. A Valkey Cluster announces one endpoint per node, so the host needs its own cluster announced as `localhost` (D23). A lifecycle Bats test starts a second project of `docker-compose.yml`, so that file may publish no fixed host port.
- **Protected surface.** `architecture.toml` holds `sqlx` in the infrastructure `external` list (added by iteration 1 with the label). `scripts/check-invariants.sh` requires tag and digest on every compose image except the PostgreSQL one; `scripts/with-load-test-stack.sh` runs `compose up --wait`; both are protected and stay unedited. `deny.toml` admits every licence of the `redis` 1.8.3 tree with the chosen features (checked with `cargo tree` on 2026-12-02).
- **Crate.** `redis` 1.8.3 (BSD-3-Clause, MSRV 1.88) offers `cluster-async`, `tokio-comp`, `tokio-rustls-comp` and `script`; 2.0 is a release candidate only. Its rustls takes the aws-lc-rs provider that krafka already enables.
- **Image.** `valkey/valkey:9.2.1` is the newest stable tag on 2026-12-02 (index digest `sha256:169567d6288e5f08aa141847c0c3e0864a32e727682ca6f052a20567c7103ef8`, to be re-read by story 1.2).

## The surface the rework touches

`history-domain` (outcome, cursor score rule, port), `history-application` (store use case, settings, sweep removal), `history-infrastructure` (new `valkey` module, `postgres` removed), `shared-infrastructure` (back to `main`), `crates/service` (settings, wiring, supervisor, status probe, migrate removed), `tests/support`, `tests/e2e`, `features/notification_history.feature`, `Cargo.toml`, `architecture.toml`, compose files, `make/service.mk`, `Makefile`, `.env`, `.env.test`, `scripts/`, `deploy/helm/`, `deploy/observability/`, `docs/`, `workspace.dsl`, `README.md`, `CLAUDE.md`, `AGENTS.md`, `SECURITY.md`.

## Risks

1. **Cross-slot commands.** A command over two owners fails in the cluster. Mitigated by the hash tag of D18, one owner per script, and the `CROSSSLOT` proof test with a negative control.
2. **Lost precision of scores.** Lua numbers are doubles and `tostring` prints large ones in exponent form. Mitigated by scores below 2^53 and `string.format('%d', ..)`.
3. **Durability.** AOF `everysec` can lose about one second of user actions; notifications come back from Kafka. Accepted and documented (D22).
4. **Replay revives a deleted notification.** Mitigated by tombstones that count toward the cap and expire with the TTL (D8).
5. **Two clusters locally.** The host cluster and the in-network cluster are separate; tests on the host never touch the development data.
6. **Exact expiry.** Keys expire after the last ingest, entries by score; every owner script prunes first, so nothing older than the TTL is shown.
7. **TLS.** No TLS cluster runs in the test stack; TLS is covered by the URL rules and the builder, and a real TLS endpoint is the operator's.

## Open questions and their resolutions

> Assumption: ADR 0030 never reached `main`, so it is rewritten in place and renamed rather than superseded by a new record; the repository convention keeps superseded records as history of decisions that shipped.

> Assumption: ordering is by `occurredAt` with an arrival tie-break, not by arrival alone, because the TTL is counted from `occurredAt` and one sorted set then serves order, cursor, cap and expiry.

> Assumption: `databaseReachable`, `notification_history_database_up` and `NotificationHistoryDown` keep their names; Valkey is the database of the history.

> Assumption: the body is a small length-prefixed codec, not JSON, so the infrastructure layer needs no new allowed crate besides `redis`.

> Assumption: the use case keeps asking the unread count per affected owner after a stored batch (one extra single-slot call per owner) rather than changing the port to return it.

> Assumption: scope of the plan stays as in iteration 1; #18, #24, user-service #526 and the CRM client are separate.
