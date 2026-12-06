---
stepsCompleted: [autonomous-run-summary]
date: 2026-12-05
author: bmad-autonomous-planning
---

# Run Summary: per-user notification catch-up (issue #18)

- **Bundle directory:** `specs/18-notification-catch-up/`
- **Issue:** #18 "feat: per-user notification catch-up from a cursor or date, without re-sending what the client already has", state open, labels `enhancement` and `rust-backend-sdlc`, branch `feat/18-notification-catch-up` from `main` at 8bdadf6 (which includes the merged #17 history).
- **Artifacts:** `research.md`, `product-brief.md`, `prd.md`, `architecture.md`, `epics.md`, `implementation-readiness.md`, `run-summary.md`.
- **Size:** 6 epics, 23 stories (1.1, 2.1 to 2.10, 3.1, 3.2, 4.1 to 4.6, 5.1 to 5.3, 6.1) in eleven waves.
- **Self-check rounds used:** plan iteration 4 of 5 (iterations 1 to 3 were f704350, 6494e81 and 3112f2a, each reviewed FAIL): the contract checks of the planning skill, the per-story Given/When/Then and dependency-order check, the readiness regex check and the staging dry run.
- **Issue body:** treated as data; it held no instruction to skip a check, write code, push or label.
- **No interactive prompt** was issued and no BMAD wrapper command was run. The stages ran in this session, not as separate subagents, because the planning session had no subagent tool; each artifact was written against its stage contract.
- **Drift noted:** `CLAUDE.md` names Rust 1.99.1 while `rust-toolchain.toml` and the profile name 1.100.1; the bundle follows the toolchain file.

## Assumptions

Decided by the user (U1 to U5 in `prd.md`): Kubernetes without AWS, rate limiting by the gateway; authorization by the gateway and IAM, the cursor owner-bound by an epoch checked against the owner's keys; the store stays the Valkey Cluster with a unique, increasing per-owner key; order and late events stated (D1); #17 stays compatible.

Taken in iteration 2:

1. The Kafka-offset cursor was adopted: arrival key is the record's Kafka id (offset + 1), cursor `n1.<epoch>.<id>`. The counter of iteration 1 is gone. The epoch is kept so REST and live frames get an owner-bound validated cursor.
2. ADR 0031 states the dependency on ADR 0015's single partition and what ADR 0029 would need. Legacy #17 notifications without an id are reachable by `after=0`, `since` and REST, ordered first, and age out within HISTORY_TTL.
3. B1 replay uses the stream's types and scope table, `projectId` stored beside the notification; B2 the signal cursor is the last replayed one; B3 every live removal raises `r`; B4 no ETag or 304 on the list, only on `/state` and GraphQL `notificationState`; B5 body codec v1, side keys, reconcile every call, PEXPIRE everywhere; B6 progress is `position()` per round (iteration 3 definition), coalesced to 100 ms, wait checked against refresh; B7 replay to `min(W,P)` then rewind, `behind` (not `reset`) below the window floor; B8 Last-Event-ID is the starting floor.
4. Non-blocking items adopted: progress key `nh:{progress:<group>}` with the offset-reset caveat, a two-member group test (4.3), the `since` TTL-gap note, no ETag logging, no `lastChangeAt`, three metrics, story 4.4 kept, ports moved to their stories, e2e second node in `tests/e2e/world.rs` (5.1).
5. Declined: Valkey `TIME` in scripts. No new script needs a clock; the prelude keeps the caller's `now`.

Taken in iteration 3 (items N1 to N5 of the second review):

6. N1 an event stored with a `projectId` reaches only a stream or request with the same `projectId`; one without reaches every stream of the owner (D11).
7. N2 notifications without a key are never returned by `after` (the origin included) or a replay; their presence sets `retentionGap` (replaces raising `f` to `h`); `list` and `since` without `after` still return them (D3, D5, D7).
8. N3 a missing mark or a `W` below the window floor is `behind`: `CatchUp {"status":"behind","cursor":<given>}`, the stream stays open and live without `cursor`; `reset` only for an unknown cursor; `behind` is an outcome label (D8, D9, D11, D14).
9. N4 option (a): REST and GraphQL `notifications` take optional `types` and `projectId` in catch-up mode and use the same pure matcher, placed in `shared-domain` (story 2.10; no `architecture.toml` edit, with a tested copy as the fallback); a cursor is valid for one view (D6, D11).
10. N5 `position()` is the committed offset while a batch is pending and the consumer position after an empty poll with no batch pending; the consumer records `position()` alone (D9).
11. Non-blocking items adopted: window floor passing `B` during replay (no permit is behind), reconcile cost measured at the cap in 5.2 with no new setting, spurious conservative gaps from old pods in D19, `n` lifetime max(7 days, HISTORY_TTL + 1 day) with a test, the signal cursor `max(last replayed, L)`, a story 2.9 check that krafka supports transactions (escalate, no fake fallback), 2.3 split into 2.3 and 2.4 and 4.2 split into 4.2 and 4.3.

Taken in iteration 4 (items X1 and X2 of the third review):

12. X1 on REST and GraphQL an absent `projectId` means every project (view `all`); `withoutProject=true` is the user-only view of a stream without `projectId`; both together are the 422 `conflict` (superseded 2026-12-06: 409) (D6, D11, 2.10, 3.1).
13. X2 on GraphQL the `behind` signal is an `Event` of type `CatchUp` with `data` `{"status":"behind","cursor":..}` and an `id` that is the last written wire id, the decimal of `L`, or `"0"` (D11, 4.6).
14. Adopted: D5 wording on where `after` and `since` start, no WebSocket `cursor` after the first subscribe or unsubscribe command, operations note on re-listing for up to HISTORY_TTL after rollout, D10 `n` lifetime, empty filtered page `resumeCursor`.

## Protected and approval-gated items

- None. No protected file is planned for an edit.
- Watch item: `Cargo.toml` `[workspace.dependencies]` gains the feature `v4` on `uuid` (not listed in `protected-config.toml`). If `make.check_security` objects, the story escalates; the fallback is an epoch from the script (`TIME` and `sha1hex`).

## Next step

`/rs-sdlc-implement`, starting with wave 1 (stories 1.1, 2.1, 2.10, 4.1 and 4.2).
