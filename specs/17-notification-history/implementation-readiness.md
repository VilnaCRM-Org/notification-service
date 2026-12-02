---
stepsCompleted: [autonomous-implementation-readiness, autonomous-revise-readiness-valkey]
inputDocuments:
  - specs/17-notification-history/research.md
  - specs/17-notification-history/product-brief.md
  - specs/17-notification-history/prd.md
  - specs/17-notification-history/architecture.md
  - specs/17-notification-history/epics.md
date: 2026-12-02
author: bmad-autonomous-planning (implementation-readiness stage, plan iteration 2)
---

# Implementation Readiness: per-user notification history (issue #17)

Verdict: ready

## Cross-check findings

All findings are closed. Each names the artifact it implicated.

1. **Issue and user to PRD** (`prd.md`). Tasks T1 to T5, criteria AC1 to AC6 and the user's requirements U1 to U4 of 2026-12-02 each map to at least one `FR-<n>` or `NFR-<n>` in the traceability table. Closed.
2. **PRD to stories** (`epics.md`). FR-1 and FR-2 by 2.1, 2.2 and 3.3; FR-3 by 2.2 (codec) and 3.3; FR-4 to FR-9 by 2.1, 2.2 and 3.3; FR-10 by 2.1, 2.2 and 3.3; FR-11 by 3.3 (kept from iteration 1); FR-12 by 2.3 and 4.1; FR-13 by 1.1; FR-14 and FR-15 by 2.3 and 3.3; FR-16 kept from iteration 1 and re-proven by 3.1 (`make.check_event_types`); FR-17 by 2.2 and 2.3; FR-18 by 1.2, 2.3 and 3.1; FR-19 by 3.2; FR-20 by 1.1 and 3.4; NFR-1 by 2.3 and 3.3; NFR-2 by 2.2 and 3.4; NFR-3 by 2.2 and 2.3; NFR-4 by every story and 4.1; NFR-5 by 2.2 and 2.3; NFR-6 by 2.1 and 2.2; NFR-7 by 2.2 and 3.3; NFR-8 by 2.1 and 2.2; NFR-9 by 2.3 and 4.1; NFR-10 by 2.2, 2.3 and 4.1; NFR-11 by 1.1 and 3.4. Every story traces to a requirement. Closed.
3. **Architecture to stories** (`architecture.md`). D1 by 1.1; D2 by 2.3; D8 to D11 and D14 by 2.1 (fake, use cases) and 2.2 (scripts); D12 by 2.2 (per-owner scripts, commit after all) and the consumer of iteration 1; D16 by 2.1 and 3.2; D17 to D21 by 2.2 and 2.3; D22 by 1.1 and 3.4; D23 by 1.2, 3.1 and 3.2. Every removed item of the placement table has a story (2.1 sweep, 2.3 code and `sqlx`, 3.1 stack, 3.2 chart). Closed.
4. **Story 1 rule** (`epics.md`). `crates/notification/history/` is in the live `[workspace].members`; no new context is needed, so no scaffold story. Closed.
5. **Dependency order** (`epics.md`). Each story depends only on earlier ids; the seven waves follow from the edges; wave 1 stories touch disjoint files and 3.1 and 3.2 touch disjoint trees (compose and Make versus `deploy/`). Closed.
6. **Commit-by-commit health** (`epics.md`). 2.1 changes the port while the PostgreSQL adapter still compiles; 2.2 adds the Valkey adapter beside it; 2.3 switches the wiring and removes PostgreSQL code; 3.1 removes the database from the stack only after the app no longer migrates. No commit leaves the tree without a working store. Closed.
7. **Constraints section** (`architecture.md`). Part (a) with the literal `(#17)` and the `story N.M` form, then part (b) with the five DB-free and five DB-backed keys; `make.setup_test_db` and `make.sqlx_prepare` read `not available: capability absent`. Under 4,500 characters. Closed.
8. **Protected files** (`architecture.md`, `run-summary.md`). Only `architecture.toml` changes, in the infrastructure `external` list: `redis` in (2.2), `sqlx` out (2.3), label `approved-config-change`, authorized by the user. `deny.toml` is expected unchanged (licences of the `redis` tree checked); `scripts/check-invariants.sh` and `scripts/with-load-test-stack.sh` stay unedited because the Valkey image carries tag and digest and the nodes need no one-shot service; `tests/CLI/bats/` is never touched. Closed.
9. **Slot safety** (`architecture.md`, `epics.md`). The hash tag rule is a constraint, the scripts name one owner's keys only, and story 2.2 proves it on three masters with a failing `CROSSSLOT` control and a redirection; story 3.3 repeats the HTTP path for owners on different masters. Closed.
10. **Contract impact** (`architecture.md`). The routes, fields, cursor form and status members stay; only descriptions may change; the diff gates must report no breaking change. Closed.
11. **Open assumptions** (`research.md`). The in-place ADR rewrite, ordering by `occurredAt`, kept metric and status names, the body codec and the per-owner count call are recorded with their reasons; none blocks implementation. Closed.

## Risks accepted

About one second of user actions can be lost on a Valkey crash (D22). The test stack runs no TLS cluster. The host and in-network test clusters are separate. All three are recorded in `research.md` and `architecture.md`.

## Result

The bundle is complete, consistent and stageable. Next step: `/rs-sdlc-implement`.
