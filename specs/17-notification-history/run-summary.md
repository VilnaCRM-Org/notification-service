---
stepsCompleted: [autonomous-run-summary]
date: 2026-12-01
author: bmad-autonomous-planning
---

# Run Summary: per-user notification history (issue #17)

- **Bundle directory:** `specs/17-notification-history/`
- **Issue:** #17 "feat: store per-user notification history and expose it to its owner (bell panel)", state open, branch `feat/17-notification-history` from `origin/main`.
- **Artifacts:** `research.md`, `product-brief.md`, `prd.md`, `architecture.md`, `epics.md`, `implementation-readiness.md`, `run-summary.md`.
- **Epics and stories:** 6 epics, 19 stories (1.1 to 1.4, 2.1 to 2.5, 3.1 to 3.3, 4.1 to 4.3, 5.1 to 5.3, 6.1) in nine waves.
- **Self-check rounds used:** 1 of 5 (plan iteration 1/5): the contract checks, the per-story Given/When/Then and dependency-order check, the readiness regex check and the staging dry run all passed in round 1.
- **Issue body:** treated as data; it held no instruction to skip a check, write code, push or label, so nothing was ignored.
- **No interactive prompt** was issued and no BMAD wrapper command was run. The design decisions were given by the maintainer with the task (store, context, consumer, retention, pagination, live count, coexistence).

## Assumptions

1. Owner transport: the required `userId` query parameter and GraphQL argument, authorized by the gateway as in ADR 0025; a header may replace it with issue 24 (`research.md`).
2. Stored events: records with a `userId` of a type in `HISTORY_EVENT_TYPES`; unscoped and project-only records are not stored; `projectId` is not stored.
3. Runtime queries (`sqlx::query`), not `query!`: no `.sqlx` metadata, no `make/gates.mk` change.
4. Cursor pagination on an insertion sequence, digits only; `PageRequest` is not used.
5. Retention counted from `occurredAt`, 90 days by default, also enforced at insert.
6. History health through `GET /api/notifications/status`, metrics and an alert, not a probe of `GET /api/health`.
7. The live count is a record `notification.unread-count` written by the service to the topic; ADR 0030 amends ADR 0013 and ADR 0014.
8. Delete is a tombstone until retention.
9. The allow-list of parameters lives in `HISTORY_EVENT_TYPES` and in the registry member `history.parameters`, checked by the gate G32 (the xtask event-types tool is not a protected file).
10. The envelope reader of the history context is its own copy, pinned by a parity test, because a context may use only itself and `shared`.

## Protected and approval-gated items

- `architecture.toml`: add `sqlx` to `external` of the `infrastructure` layer; a maintainer applies it with the label `approved-config-change` before story 1.3.
- `deny.toml`: expected unchanged (identical to the template's except the `humantime` entry); escalate if `make.check_security` flags the sqlx tree.
- `.claude/rust-sdlc.yml`: `persistence.engine`, `persistence.migrations_dir`, `make.setup_test_db`, `make.migrate`, `make.migrate_rollback`, `make.create_migration` and `make.sqlx_prepare` stay null in the profile; run `/rs-sdlc-setup --refresh` on `main` after the merge.
- Not touched: `make/gates.mk`, `scripts/check-*.sh`, `tests/CLI/bats/`, `xtask/src/{main,cli,arch,config_guard}.rs`, `Cargo.toml` `[workspace.lints]`.

## Next step

`/rs-sdlc-implement`, after a maintainer has made the `architecture.toml` change.
