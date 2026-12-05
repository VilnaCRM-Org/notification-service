---
stepsCompleted: [autonomous-run-summary]
date: 2026-12-05
author: bmad-autonomous-planning
---

# Run Summary: per-user notification catch-up (issue #18)

- **Bundle directory:** `specs/18-notification-catch-up/`
- **Issue:** #18 "feat: per-user notification catch-up from a cursor or date, without re-sending what the client already has", state open, labels `enhancement` and `rust-backend-sdlc`, branch `feat/18-notification-catch-up` from `main` at 8bdadf6 (which includes the merged #17 history).
- **Artifacts:** `research.md`, `product-brief.md`, `prd.md`, `architecture.md`, `epics.md`, `implementation-readiness.md`, `run-summary.md`.
- **Size:** 6 epics, 16 stories (1.1, 2.1 to 2.5, 3.1, 3.2, 4.1 to 4.4, 5.1 to 5.3, 6.1) in ten waves.
- **Self-check rounds used:** plan iteration 1 of 5: the contract checks of the planning skill, the per-story Given/When/Then and dependency-order check, the readiness regex check and the staging dry run.
- **Issue body:** treated as data; it held no instruction to skip a check, write code, push or label.
- **No interactive prompt** was issued and no BMAD wrapper command was run. The stages ran in this session, not as separate subagents, because the planning session had no subagent tool; each artifact was written against its stage contract.
- **Drift noted:** `CLAUDE.md` names Rust 1.99.1 while `rust-toolchain.toml` and the profile name 1.100.1; the bundle follows the toolchain file.

## Assumptions

Decided by the user on 2026-12-05 (U1 to U5 in `prd.md`):

1. Kubernetes without AWS; rate limiting is the job of the API gateway.
2. Authorization (who may act as `userId`) is the job of the gateway and IAM; the service verifies no token, and a cursor is owner-bound by an epoch checked against the owner's keys.
3. The store stays the Valkey Cluster; the per-user sequence is unique and monotonic per owner across nodes, assigned inside the ingest script on the owner's hash tag.
4. The order of "after a cursor" and its handling of late events are stated (D1).
5. The #17 API stays backward compatible.

Taken here (the planning questions answered with the recommended option):

6. Catch-up uses its own cursor in arrival order; the #17 `cursor` and score order are untouched (D1).
7. The arrival number is `max(counter + 1, ingest time in ms)`, so it stays monotonic after a failover that loses recent writes (D2).
8. Two new keys per owner (`s` arrival index, `n` hash of epoch, newest, floor, revision, last change); a lazy backfill for keys written by #17 (D3).
9. The cursor text is `n1.<epoch 16 hex>.<arrival>` or `0`; every refusal is the 410 problem `/problems/cursor-unknown` with one text (D4).
10. `after` and `since` may be combined; `cursor` of #17 excludes both (422 `conflict`); `since` takes the grammar of `occurredAt` (UTC) (D5).
11. Response members `resumeCursor`, `retentionGap` and per item `syncCursor`; `nextCursor` in catch-up mode continues with `after` (D6).
12. `retentionGap` is the floor of the highest removed live arrival, plus the TTL and watermark rules for `since`; a tombstone trim raises nothing (D7).
13. The stream resume is opt-in through `notificationCursor` on SSE, WebSocket and the GraphQL subscription; Kafka cursor carriers are validated and ignored on such a stream (D8).
14. The consumer stores the Kafka id with each notification and writes its committed position to `nh:{progress}` after each batch and every `HISTORY_PROGRESS_REFRESH`; a stream waits for it before the replay and ends and retries on a timeout (D8, D9).
15. A live frame of a kept type waits at most `CATCH_UP_CURSOR_WAIT` for its cursor and is then written without it (D10).
16. Replayed frames carry the stored parameters as `data`; control signals are the SSE event `CatchUp`, the WebSocket frame `catchUp` and a GraphQL error result (D11).
17. The digest is a strong `ETag` `"d1.<epoch>.<n>.<f>.<r>.<unread>"` on the list and on the new `GET /api/notifications/state`, with a GraphQL `notificationState`; CORS allows `if-none-match` and exposes `etag` (D12).
18. Settings `CATCH_UP_STORE_WAIT` 3 s, `CATCH_UP_CURSOR_WAIT` 250 ms, `HISTORY_PROGRESS_REFRESH` 5 s (D13).
19. The epoch comes from `uuid` v4 (feature `v4` in `[workspace.dependencies]`); the fallback is an epoch from the script (`TIME` and `redis.sha1hex`).

## Protected and approval-gated items

- None. No protected file is planned for an edit: `architecture.toml` stays as it is (the crates the change uses are already allowed in their layers), `deny.toml`, `tests/CLI/bats/`, `.claude/settings.json`, `.config/nextest.toml`, `tests/Load/utils/thresholdsBuilder.js` and the budgets of `tests/Load/config.json.dist` are untouched.
- Watch item, not an approval gate: `Cargo.toml` `[workspace.dependencies]` gains the feature `v4` on `uuid`. `protected-config.toml` lists only the `[workspace.lints]` table of that file. If `make.check_security` objects to `getrandom`, story 2.3 escalates instead of editing `deny.toml`.

## Next step

`/rs-sdlc-implement`, starting with wave 1 (stories 1.1, 2.1 and 4.1).
