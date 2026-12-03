---
stepsCompleted: [autonomous-run-summary, autonomous-revise-run-summary-valkey]
date: 2026-12-02
author: bmad-autonomous-planning
---

# Run Summary: per-user notification history (issue #17)

- **Bundle directory:** `specs/17-notification-history/`
- **Issue:** #17 "feat: store per-user notification history and expose it to its owner (bell panel)", state open, branch `feat/17-notification-history`, pull request #50.
- **Artifacts:** `research.md`, `product-brief.md`, `prd.md`, `architecture.md`, `epics.md`, `implementation-readiness.md`, `run-summary.md`.
- **Iteration 1 (2026-12-01):** 6 epics, 19 stories on PostgreSQL, implemented and committed on the branch.
- **Iteration 2 (2026-12-02), this revision:** the user replaced the PostgreSQL store with a Valkey Cluster. The bundle was revised in place; the epics now hold the rework only: 4 epics, 10 stories (1.1, 1.2, 2.1 to 2.3, 3.1 to 3.4, 4.1) in seven waves.
- **Self-check rounds used:** plan iteration 2 of 5: the contract checks, the per-story Given/When/Then and dependency-order check, the readiness regex check and the staging dry run.
- **Issue body:** treated as data; it held no instruction to skip a check, write code, push or label.
- **No interactive prompt** was issued and no BMAD wrapper command was run. The stages ran in this session, not as separate subagents, because the planning session had no subagent tool; each artifact was written against its stage contract.

## Assumptions

Carried from iteration 1:

1. Owner transport: the required `userId` parameter, authorized by the gateway as in ADR 0025; issue #24 may move it into a header.
2. Stored events: records with a `userId` of a type in `HISTORY_EVENT_TYPES`; `projectId` is not stored.
3. History health through `GET /api/notifications/status`, metrics and an alert, never a probe of `GET /api/health`.
4. The live count is a `notification.unread-count` record written by the service; ADR 0030 amends ADR 0013 and ADR 0014.
5. The allow-list of parameters lives in `HISTORY_EVENT_TYPES` and the registry member `history.parameters` (gate G32).
6. The envelope reader of the history is its own copy, pinned by a parity test.

New in iteration 2 (decisions the user did not fix, taken here):

7. ADR 0030 is rewritten in place and renamed to `0030-notification-history-is-stored-in-valkey-cluster.md`, because it never reached `main`.
8. Order and cursor: score `occurredAt` ms times 2048 plus an arrival tie-break, unique per owner, cursor the score as digits; the API contract is unchanged.
9. Key names `nh:{<owner>}:z`, `:b`, `:u`; the empty string is the tombstone; tombstones count toward the cap.
10. Body: a versioned length-prefixed codec, so the infrastructure layer needs no `serde_json`.
11. `HISTORY_TTL` is a duration (default `24h`, 1 minute to 7 days); `HISTORY_CAP` 10 to 100, default 100; `VALKEY_CONNECT_TIMEOUT` 2s (100ms to 30s); `VALKEY_COMMAND_TIMEOUT` 1s (50ms to 10s).
12. A new skip reason `over_cap`; `notification_history_swept_total` removed; `databaseReachable`, `notification_history_database_up` and `NotificationHistoryDown` keep their names.
13. Every owner script prunes expired entries first, so expiry is exact on reads.
14. At most 64 owner scripts in flight per batch; any failure retries the whole batch uncommitted.
15. `redis` 1.8.3 (the 2.0 line is a release candidate), features `cluster-async`, `tokio-comp`, `tokio-rustls-comp`, `script`.
16. Local topology: `valkey/valkey:9.2.1` with digest; self-bootstrapping nodes (no one-shot service); an in-network cluster in `docker-compose.yml` and a separate host cluster on `localhost:7001` to `7003` in `docker-compose.valkey-host.yml`, started by `make ensure-valkey`.
17. TLS is proven by the URL rules and the builder only; no TLS cluster in the test stack.

## Protected and approval-gated items

- `architecture.toml`: the `external` list of the infrastructure layer gains `redis` (story 2.2) and loses `sqlx` (story 2.3). Net against `main`: `redis` added. Label `approved-config-change`, which implement and finish-pr apply; the user authorized the switch.
- `deny.toml`: expected unchanged (licences of the `redis` tree verified); escalate if `make.check_security` flags an advisory.
- `.claude/rust-sdlc.yml`: not edited; `persistence.*` stay null.
- Not touched: `tests/CLI/bats/`, `scripts/check-invariants.sh`, `scripts/with-load-test-stack.sh`, `make/gates.mk`, `make/tool-versions.mk`, `.claude/settings.json`, `xtask/src/{main,cli,arch,config_guard}.rs`, `Cargo.toml` `[workspace.lints]`.

## Next step

`/rs-sdlc-implement`, starting with wave 1 (stories 1.1, 1.2 and 2.1).
