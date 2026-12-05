---
stepsCompleted: [autonomous-implementation-readiness, autonomous-revise-readiness-review]
inputDocuments:
  - specs/18-notification-catch-up/research.md
  - specs/18-notification-catch-up/product-brief.md
  - specs/18-notification-catch-up/prd.md
  - specs/18-notification-catch-up/architecture.md
  - specs/18-notification-catch-up/epics.md
date: 2026-12-05
author: bmad-autonomous-planning (implementation-readiness stage, plan iteration 2)
---

# Implementation Readiness: per-user notification catch-up (issue #18)

Verdict: ready

## Cross-check findings

All findings are closed. Each names the artifact it implicated.

1. **Issue and user to PRD** (`prd.md`). Tasks T1 to T5, criteria AC1 to AC7 and the user's constraints U1 to U5 each map to at least one `FR-<n>` or `NFR-<n>` in the traceability table. Closed.
2. **PRD to stories** (`epics.md`). FR-1 by 2.2, 2.3 and 2.5; FR-2 by 2.1, 2.5 and 3.1; FR-3 by 2.5, 3.1 and 5.1; FR-4 by 2.5, 3.1 and 5.1; FR-5 by 2.5 and 5.1; FR-6 by 2.5, 3.1, 4.4 and 5.1; FR-7 by 2.3, 2.5 and 5.1; FR-8 by 3.1, 3.2 and 5.1; FR-9 by 3.1; FR-10 to FR-12 by 2.3, 2.6 and 3.2; FR-13 by 4.2, 4.3 and 4.4; FR-14 by 4.2 and 4.3; FR-15 by 4.2 and 4.4; FR-16 by 4.1, 4.2 and 4.4; FR-17 by 4.4 and 4.5; FR-18 by 3.1, 3.2 and 4.4; FR-19 and FR-20 by 2.2, 2.3, 2.4, 2.7 and 2.8; FR-21 by 4.2 and 4.4; FR-22 by 5.3; FR-23 by 1.1; FR-24 by 3.2; FR-25 by 2.7, 4.2 and 4.3; NFR-1 to NFR-14 by the stories that name them, NFR-4 and NFR-5 by every story and 6.1, NFR-14 by 2.3 and 2.4. Every story traces to a requirement. Closed.
3. **Architecture to stories** (`architecture.md`). D1 and D2 by 1.1, 2.1, 2.3 and 2.4; D3 by 2.3 and 2.4; D4 by 2.1, 2.5 and 3.1; D5 by 2.5 and 3.1; D6 by 3.1; D7 by 2.3 and 2.5; D8 by 4.2, 4.3 and 4.4; D9 by 2.2, 2.7 and 2.8; D10 by 4.2 and 4.4; D11 by 4.1, 4.2 and 4.4; D12 by 2.6 and 3.2; D13 and D14 by 2.7, 4.2 and 4.3; D15 by 1.1; D16 by 4.1 and 4.3; D17 by 3.1, 3.2 and 4.4; D18 by 2.3 and 2.6; D19 by 2.4. Every row of the placement table has a story. Closed.
4. **Story 1 rule** (`epics.md`). `crates/notification/history/` and `crates/notification/event-stream/` are in the live workspace members; no new context, so no scaffold story. Closed.
5. **Dependency order** (`epics.md`). Each story depends only on earlier ids and sits in a later wave than every dependency (checked by script); the eleven waves follow from the edges, and stories of one wave touch disjoint files as the assumption under the wave table states. Closed.
6. **Commit-by-commit health** (`epics.md`). Each port method arrives with its fake, adapter and tests in the story that implements it (`catch_up` 2.5, `digest` and `Listing` 2.6, `HistoryProgress` 2.7, `OwnerNotifications` 4.1 with its adapter in 4.3); the stream feed in 4.2 is wired only by 4.4; the scripts of 2.3 keep body v1 and 2.4 proves keys written by the unchanged #17 scripts. No commit leaves a stub or a broken #17 history or stream. Closed.
7. **Constraints section** (`architecture.md`). Part (a) with the literal `(#18)` and part (b) with the ten make keys; `make.setup_test_db` and `make.sqlx_prepare` read `not available: capability absent`; about 2,990 bytes, under 4,500. Closed.
8. **Protected files** (`architecture.md`, `run-summary.md`). None changes; `architecture.toml` is not edited. The one manifest edit is the feature `v4` of `uuid` in `[workspace.dependencies]`, which `protected-config.toml` does not list. Closed.
9. **Review items B1 to B8** (`epics.md`). B1 matching: 4.1, 4.2, 4.4, 4.5. B2 signal cursor: 4.2. B3 revision on every live removal and the expiry test: 2.3, 2.6. B4 no 304 on the list: 3.1, 3.2. B5 body v1, side keys, reconcile, PEXPIRE: 2.3, 2.4. B6 progress after empty polls, coalescing, wait versus refresh, marker test: 2.7, 2.8, 4.3. B7 min(W,P) fallback and reset: 4.2. B8 Last-Event-ID floor: 4.2, 4.4, 4.5. Closed.
10. **Late events and the boundary** (`architecture.md`, `epics.md`). D1 states the arrival order; 2.5, 3.1 and 5.1 carry a late-event criterion; 4.2 and 4.4 prove the boundary on fakes, and the real-broker tests assert exactly-once only. The single-partition dependency is recorded in ADR 0031 (1.1). Closed.
11. **Authorization and platform** (`architecture.md`). No token check, no rate limiter, no AWS; the cursor is owner-bound by a random epoch checked against the owner's keys with one refusal text. Closed.
12. **Contract impact** (`epics.md`). Every new parameter is optional, every argument nullable, every response member additive; contract-changing stories regenerate snapshots and run both diff gates. Closed.

## Risks accepted

Overlapping consumers can store a key out of order; the floor is raised and the client sees `retentionGap` (D2). A rolling deploy keeps old pods writing without the side data; the reconcile covers it and legacy notifications are reachable by `after=0`, `since` and REST until HISTORY_TTL (D19). A replayed frame holds the stored parameters (D11). A cursor covers the types and scope of the stream that produced it (D11). A store behind for longer than the wait falls back to the min(W,P) path or a `reset` (D8).

## Result

The bundle is complete, consistent and stageable. Next step: `/rs-sdlc-implement`.
