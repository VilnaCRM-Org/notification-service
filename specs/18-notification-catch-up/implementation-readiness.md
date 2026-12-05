---
stepsCompleted: [autonomous-implementation-readiness]
inputDocuments:
  - specs/18-notification-catch-up/research.md
  - specs/18-notification-catch-up/product-brief.md
  - specs/18-notification-catch-up/prd.md
  - specs/18-notification-catch-up/architecture.md
  - specs/18-notification-catch-up/epics.md
date: 2026-12-05
author: bmad-autonomous-planning (implementation-readiness stage, plan iteration 1)
---

# Implementation Readiness: per-user notification catch-up (issue #18)

Verdict: ready

## Cross-check findings

All findings are closed. Each names the artifact it implicated.

1. **Issue and user to PRD** (`prd.md`). Tasks T1 to T5, criteria AC1 to AC7 and the user's constraints U1 to U5 of 2026-12-05 each map to at least one `FR-<n>` or `NFR-<n>` in the traceability table. Closed.
2. **PRD to stories** (`epics.md`). FR-1 by 2.1 and 2.3; FR-2 by 2.1 and 2.4; FR-3 by 2.4, 3.1 and 5.1; FR-4 by 2.4, 3.1 and 5.1; FR-5 by 2.4, 3.1 and 5.1; FR-6 by 2.4, 3.1, 4.3 and 5.1; FR-7 by 2.4, 3.1 and 5.1; FR-8 by 3.1, 3.2 and 5.1; FR-9 by 3.1; FR-10 by 3.2; FR-11 by 3.2; FR-12 by 2.3, 2.4 and 3.2; FR-13 by 4.1, 4.3 and 4.4; FR-14 by 4.1 and 4.3; FR-15 by 4.1, 4.2 and 4.3; FR-16 by 4.1, 4.3 and 4.4; FR-17 by 4.3 and 4.4; FR-18 by 3.1, 3.2 and 4.3; FR-19 by 2.2 and 2.5; FR-20 by 2.3; FR-21 by 5.3; FR-22 by 1.1; FR-23 by 3.2; FR-24 by 2.5, 4.2 and 5.3; NFR-1 by 4.1, 4.3 and 6.1; NFR-2 by 2.3 and 2.4; NFR-3 by 2.4 and 4.1; NFR-4 by every story; NFR-5 by every story and 6.1; NFR-6 by 4.1 and 4.2; NFR-7 by 3.1, 3.2, 4.3 and 4.4; NFR-8 by 2.3 and 6.1; NFR-9 by 5.2; NFR-10 by 2.3 and 2.4; NFR-11 by 1.1 and 3.2; NFR-12 by 4.1 and 4.3; NFR-13 by 4.3. Every story traces to a requirement. Closed.
3. **Architecture to stories** (`architecture.md`). D1 by 1.1, 2.1 and 2.4; D2 by 2.3; D3 by 2.3; D4 by 2.1, 2.4 and 3.1; D5 by 2.4 and 3.1; D6 by 3.1; D7 by 2.4; D8 by 4.1, 4.3 and 4.4; D9 by 2.2, 2.4 and 2.5; D10 by 4.1 and 4.2; D11 by 4.1, 4.3 and 4.4; D12 by 2.3, 3.2 and 5.3; D13 by 2.5, 4.1 and 4.2; D14 by 4.2; D15 by 1.1; D16 by 4.1 and 4.2; D17 by 3.1, 3.2 and 4.3; D18 by 2.3. Every row of the placement table has a story. Closed.
4. **Story 1 rule** (`epics.md`). `crates/notification/history/` and `crates/notification/event-stream/` are in the live `[workspace].members`; no new context is needed, so no scaffold story. Closed.
5. **Dependency order** (`epics.md`). Each story depends only on earlier ids; the ten waves follow from the edges. Wave 1 stories touch disjoint trees (ADR files, the history domain and its fake, the event-stream crates and their fake); wave 5 (2.5, 3.1) and wave 6 (3.2, 4.2) touch disjoint files as the assumption under the wave table states. Closed.
6. **Commit-by-commit health** (`epics.md`). 2.1 adds port methods together with the in-memory fake, so every call site compiles; 2.2 keeps version 1 bodies decodable; 2.3 changes the scripts with a fixture test for keys written by #17; 2.4 adds reads; 2.5 adds the writer of the mark; 3.1 and 3.2 add optional parameters and members; 4.1 adds a port that nothing uses yet; 4.2 wires it with the history disabled path intact; 4.3 and 4.4 add an opt-in parameter. No commit leaves the tree without a working #17 history or a working stream. Closed.
7. **Constraints section** (`architecture.md`). Part (a) with the literal `(#18)` and the `story N.M` form, then part (b) with the five DB-free and five DB-backed keys; `make.setup_test_db` and `make.sqlx_prepare` read `not available: capability absent`. The section is about 2,800 bytes, under 4,500. Closed.
8. **Protected files** (`architecture.md`, `run-summary.md`). None changes. `architecture.toml` is not edited: `redis`, `krafka`, `uuid` and the other crates are on the lists of the layers that use them. The one manifest edit is the feature `v4` of `uuid` in `[workspace.dependencies]`, which `protected-config.toml` does not list (it lists the `[workspace.lints]` table only); a licence or advisory objection escalates and the Lua fallback for the epoch is recorded. `deny.toml`, `tests/CLI/bats/`, `.claude/settings.json`, `.config/nextest.toml`, the threshold builder and the budgets of the load config are never touched. Closed.
9. **Late and out-of-order events** (`architecture.md`, `epics.md`). D1 states the order and its consequences; stories 2.1, 2.4, 3.1 and 5.1 each carry a late-event criterion; the rules of #17 that still refuse some late events are named. Closed.
10. **The stream boundary** (`architecture.md`, `epics.md`). D8 to D10 give a disjoint split by Kafka id at the node position, a wait for the consumer's committed position, a floor as a safety net and bounded waits; stories 2.2, 2.5, 4.1, 4.3 and 4.4 prove it, including a notification created during the replay on both sides of the boundary and a consumer that is behind. The risk of the idle position past a marker is recorded and owned by story 2.5. Closed.
11. **Authorization and platform** (`architecture.md`). No token check, no rate limiter, no AWS; the cursor is owner-bound by a random epoch checked against the owner's keys, with one refusal text. Closed.
12. **Contract impact** (`architecture.md`, `epics.md`). Every new parameter is optional, every new argument nullable, every new response member additive; each story that changes a contract regenerates the snapshots and runs both diff gates. Closed.
13. **Open assumptions** (`research.md`). The order, `since` grammar and combination, the 410 versus `retentionGap` split, the opt-in parameter, the member `cursor`, the digest fields and the replay shape are recorded with their reasons; none blocks implementation. Closed.

## Risks accepted

A burst of more than one notification per millisecond for one owner inside the loss window of a failover can repeat an arrival number (D2). A replayed frame holds the stored parameters, not the whole `data` (D11). A live frame whose cursor is not ready within the wait is written without it, and a later resume may send that notification again, which the client removes by envelope id (D10). A catch-up stream ends and retries while the consumer is behind for longer than the wait (D8). All four are recorded in `research.md` and `architecture.md` and in the documentation of story 5.3.

## Result

The bundle is complete, consistent and stageable. Next step: `/rs-sdlc-implement`.
