# Implementation readiness: scoped subscriptions (issue #16)

Bundle `specs/16-scoped-subscriptions/`, branch `claude/issue-16-scoped-subscriptions`, checked on 2026-11-29. This check cross-reads the five artifacts (`research.md`, `product-brief.md`, `prd.md`, `architecture.md`, `epics.md`) against each other, against issue #16 with its four acceptance criteria and its comment (history lives in #17), and against the working tree.

## 1. Issue criteria to requirements

| Criterion | Requirements | Stories | Check |
| --- | --- | --- | --- |
| AC1 two subscribers of one type with different user or project ids receive only their own events on all three transports | FR-3, FR-4, FR-5, FR-10 | 2.1, 3.1 | pass |
| AC2 a reconnect with `Last-Event-ID` replays only matching events | FR-6 | 2.1, 3.1 | pass |
| AC3 events with an invalid scope are rejected and counted | FR-1, FR-2 | 1.1, 3.1 | pass |
| AC4 load-test p99 budgets hold with scope filtering | FR-11, NFR-1 | 3.1 | pass |
| Tasks: ADR, envelope parsing, hub filter, contract snapshots, documents | FR-1 to FR-9 | 1.1 to 3.2 | pass |

## 2. Cross-checks

- Every FR and NFR of `prd.md` is covered by a story: FR-1, FR-2 by 1.1; FR-3 to FR-8 by 2.1; FR-9 by 3.2; FR-10, FR-11 by 3.1; NFR-1 and NFR-3 by 2.1; NFR-2 and NFR-6 by 1.1 and 2.1; NFR-4 and NFR-5 by every story.
- The field names `userId` and `projectId` equal those of user-service PR #549 (`docs/notification-events.md`) and the producer contract of #22 (lower-case hyphenated UUID strings, both optional).
- The matching table of `architecture.md` equals FR-4 and the `Scope::admits` rule; the hub index reads exactly the maps that rule needs.
- `workspace.dsl` needs no change: no crate, context, external system or relationship changes.
- No protected file, quality bar, manifest or configuration variable changes.
- Dependencies: 1.1, then 2.1, then 3.1 and 3.2 in one wave; no story depends on a later one.

## 3. Findings

- R1. The issue leaves open what a scoped subscription receives for global events and whether an unscoped subscription may receive scoped events. Resolved in `research.md` A3 and FR-4: global events reach everyone; scoped events never reach a subscription without the matching member.
- R2. Invalid scope on a subscription is a client fault (422), on a record a producer fault (reject and count). Resolved in A2.
- R3. A very large number of subscriptions per type would make a linear filter expensive. Resolved by the index of `architecture.md`.

No finding of this note is left open, so the verdict stays ready.

## 4. Self-check

The bundle commands of the planning skill print nothing, the staging dry run exits 0, the directory holds exactly the seven files.

Verdict: ready
