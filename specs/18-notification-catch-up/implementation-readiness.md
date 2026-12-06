---
stepsCompleted: [autonomous-implementation-readiness, autonomous-revise-readiness-review, autonomous-revise-readiness-review-2, autonomous-revise-readiness-review-3]
inputDocuments:
  - specs/18-notification-catch-up/research.md
  - specs/18-notification-catch-up/product-brief.md
  - specs/18-notification-catch-up/prd.md
  - specs/18-notification-catch-up/architecture.md
  - specs/18-notification-catch-up/epics.md
date: 2026-12-05
author: bmad-autonomous-planning (implementation-readiness stage, plan iteration 4)
---

# Implementation Readiness: per-user notification catch-up (issue #18)

Verdict: ready

## Cross-check findings

All findings are closed. Each names the artifact it implicated.

1. **Issue and user to PRD** (`prd.md`). Tasks T1 to T5, criteria AC1 to AC7 and the user's constraints U1 to U5 each map to at least one `FR-<n>` or `NFR-<n>` in the traceability table. Closed.
2. **PRD to stories** (`epics.md`). FR-1 by 2.2, 2.3 and 2.6; FR-2 by 2.1, 2.6 and 3.1; FR-3 by 2.6, 2.10, 3.1 and 5.1; FR-4 by 2.6, 3.1 and 5.1; FR-5 by 2.6 and 5.1; FR-6 by 2.6, 3.1, 4.5 and 5.1; FR-7 by 2.4, 2.6 and 5.1; FR-8 by 3.1, 3.2 and 5.1; FR-9 by 3.1; FR-10 to FR-12 by 2.4, 2.7 and 3.2; FR-13 by 2.10, 4.3, 4.4 and 4.5; FR-14 by 4.3 and 4.4; FR-15 by 4.2, 4.3 and 4.5; FR-16 by 4.1, 4.3 and 4.5; FR-17 by 4.5 and 4.6; FR-18 by 3.1, 3.2 and 4.5; FR-19 and FR-20 by 2.2, 2.3, 2.5, 2.8 and 2.9; FR-21 by 4.3 and 4.5; FR-22 by 5.3; FR-23 by 1.1; FR-24 by 3.2; FR-25 by 2.8, 4.3 and 4.4; NFR-1 to NFR-14 by the stories that name them, NFR-4 and NFR-5 by every story and 6.1, NFR-14 by 2.3 and 2.5. Every story traces to a requirement. Closed.
3. **Architecture to stories** (`architecture.md`). D1 and D2 by 1.1, 2.1, 2.3 and 2.5; D3 by 2.3, 2.4 and 2.5; D4 by 2.1, 2.6 and 3.1; D5 by 2.6 and 3.1; D6 by 2.10, 3.1; D7 by 2.4 and 2.6; D8 by 4.2, 4.3 and 4.5; D9 by 2.2, 2.8 and 2.9; D10 by 4.3 and 4.5; D11 by 2.10, 4.1, 4.3 and 4.5; D12 by 2.7 and 3.2; D13 and D14 by 2.8, 4.2 and 4.4; D15 by 1.1; D16 by 2.10, 4.1 and 4.4; D17 by 3.1, 3.2 and 4.5; D18 by 2.3 and 2.7; D19 by 2.5. Every row of the placement table has a story. Closed.
4. **Story 1 rule** (`epics.md`). `crates/notification/history/` and `crates/notification/event-stream/` are in the live workspace members; no new context, so no scaffold story. Closed.
5. **Dependency order** (`epics.md`). Each story depends only on earlier ids and sits in a later wave than every dependency (checked by script); the eleven waves follow from the edges, and stories of one wave touch disjoint files as the assumption under the wave table states. Closed.
6. **Commit-by-commit health** (`epics.md`). Each port method arrives with its fake, adapter and tests in the story that implements it (`catch_up` 2.6, `digest` and `Listing` 2.7, `HistoryProgress` 2.8, `OwnerNotifications` 4.1 with its adapter in 4.4); `rewind` (4.2) and the feed (4.3) are wired only by 4.5; the scripts of 2.3 and 2.4 keep body v1 and 2.5 proves keys written by the unchanged #17 scripts. No commit leaves a stub or a broken #17 history or stream. Closed.
7. **Constraints section** (`architecture.md`). Part (a) with the literal `(#18)` and part (b) with the ten make keys; `make.setup_test_db` and `make.sqlx_prepare` read `not available: capability absent`; about 2,990 bytes, under 4,500. Closed.
8. **Protected files** (`architecture.md`, `run-summary.md`). None changes; `architecture.toml` is not edited. The one manifest edit is the feature `v4` of `uuid` in `[workspace.dependencies]`, which `protected-config.toml` does not list. Closed.
9. **Review items** (`epics.md`). B1 to B8 of review one as before (matching 2.10 and 4.3; signal cursor 4.3; revision 2.4; no 304 on the list 3.1 and 3.2; body v1 and reconcile 2.3 and 2.5; progress 2.8 and 2.9; min(W,P) 4.3; Last-Event-ID 4.3 and 4.5). Review two: N1 project matching is the table of story 2.10, used by 3.1, 4.3 and 4.5; N2 notifications without a key are never returned by `after` or a replay and set the gap, in 2.5, 2.6 and 4.4; N3 a missing mark or a `W` below the window floor is `behind` and the stream stays open, `reset` for an unknown cursor only, in 4.3, 4.5 and 4.6; N4 `types` and `projectId` on REST and GraphQL with the same matcher and the stream-cursor-on-REST test, in 2.10, 3.1 and 5.1; N5 the definition of `position()` and its tests, in 2.2 and 2.9. Closed.
10. **Late events and the boundary** (`architecture.md`, `epics.md`). D1 states the arrival order; 2.5, 3.1 and 5.1 carry a late-event criterion; 4.2 and 4.4 prove the boundary on fakes, and the real-broker tests assert exactly-once only. The single-partition dependency is recorded in ADR 0031 (1.1). Closed.
11. **Authorization and platform** (`architecture.md`). No token check, no rate limiter, no AWS; the cursor is owner-bound by a random epoch checked against the owner's keys with one refusal text. Closed.
12. **Contract impact** (`epics.md`). Every new parameter is optional, every argument nullable, every response member additive; contract-changing stories regenerate snapshots and run both diff gates. Review three: X1 the view `all` and `withoutProject` in 2.10, 3.1 and 5.3; X2 the GraphQL `behind` as an `Event` of type `CatchUp` in 4.6. Closed.

## Risks accepted

Overlapping consumers can store a key out of order; the floor is raised and the client sees `retentionGap` (D2). A rolling deploy keeps old pods writing without the side data; the reconcile covers it, notifications without a key are never caught up and set the gap until HISTORY_TTL has passed, and an old pod that trims a tombstone gives a spurious but conservative gap (D19). A replayed frame holds the stored parameters (D11). A cursor is valid for one view (D11). A store that is behind leaves a stream live without cursors until the client retries (D8).

## Result

The bundle is complete, consistent and stageable. Next step: `/rs-sdlc-implement`.
