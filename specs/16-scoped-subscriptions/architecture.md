---
stepsCompleted: [autonomous-create-architecture]
inputDocuments:
  - specs/16-scoped-subscriptions/prd.md
  - specs/16-scoped-subscriptions/research.md
  - specs/4-realtime-event-delivery-hub/architecture.md
date: 2026-11-29
author: bmad-autonomous-planning (create-architecture stage)
---

# Architecture: scoped subscriptions (issue #16)

## Tech Stack

Rust 1.99.1, edition 2024. Crates of `[workspace.dependencies]` used: `uuid`, `serde`, `serde_json`, `axum`, `async-graphql`, `utoipa`, `tokio`, `rstest` and `proptest` for tests. No crate is added.

## Constraints

(a) Commit convention: commit each story with the hooks active as `<type>(#16): story N.M <title>` (type one of feat, fix, refactor, build, chore, ci, docs, style, perf, test), on the checked-out branch `claude/issue-16-scoped-subscriptions`, never on `main`; never push (the plugin command pushes); never bypass a hook.

(b) Story dispatch: a story whose `Depends on:` stories are done is independent.
When the rust-backend-sdlc:rust-implementer agent is available, independent stories may run as parallel subagents under the DB rule; otherwise implement stories sequentially under the same DB rule.
DB rule: parallel agents run only the DB-free targets `make.format` (make format), `make.lint_code` (make lint-code), `make.unit_tests` (make unit-tests), `make.architecture` (make architecture) and `make.complexity` (make complexity); one serialized verify step at a time runs the DB-backed targets `make.setup_test_db` (not available: capability absent), `make.integration_tests` (make integration-tests), `make.tests_with_coverage` (make tests-with-coverage), `make.e2e_tests` (make e2e-tests) and `make.sqlx_prepare` (not available: capability absent). A target that reads not available is skipped and reported.

- Scope: only issue #16. Domain `Scope` owns the one rule `admits`; no layer re-implements it.
- Placement: `crates/notification/event-stream/{domain,application}`, `tests/support`, `tests/Load`, `features`, `docs`, snapshots under `.github/`; infrastructure, shared crates and `crates/service` logic stay unchanged.
- Protected: no protected file or quality bar changes; manifests unchanged.
- Safe default: every doubt resolves to not delivered; an event member never falls back to unscoped.
- No suppression: no `#[allow]`, mutants skip, coverage exclusion; `#[expect]` only with a reason.
- Tools only through make targets.
- No new variable and no new log message; no scope value in any log, problem or reason.
- Contracts: regenerate both snapshots with `make generate-openapi-spec` and `make generate-graphql-spec` in the story that changes them.
- Tests: paused tokio time where timers matter; every await bounded by a timeout; broker tests only in the serialized step.

## Context and Goals

The hub keeps the queues of the subscribers of a type. The goal is to let an event reach exactly the queues its scope admits, on every path that writes a frame, with one rule and no scan.

## The scope model

`Scope { user_id: Option<Uuid>, project_id: Option<Uuid> }` lives in the domain crate (`value_object/scope.rs`) and describes both an event and a subscription. `Scope::admits(&self, event: &Scope)`: for each member the event carries, the subscription holds the same one; an absent event member passes. `Scope::parse_id` accepts only a lower-case hyphenated UUID. `StoredEvent` gains `scope`, set by the envelope parser; `Frame` copies it.

## The envelope

`Members` reads `userId` and `projectId` as JSON values; `scope_member` accepts a string that `Scope::parse_id` reads, and refuses every other value with `RejectReason::UserId` / `RejectReason::ProjectId` (fixed texts). The scope is checked after `occurredAt`, `userId` before `projectId`. `EventObject` appends the two members after `data` when set, so the four-member prefix of every existing event is byte-identical.

## The hub index

`by_type` maps an event type to a `TypeIndex { everyone, users, projects, pairs }`. A queue is in `everyone`, in `users[user]` when it has a user id, in `projects[project]` when it has a project id and in `pairs[(user, project)]` when it has both. `deliver` reads `everyone` for a global event, `users[u]`, `projects[p]` or `pairs[(u,p)]` for an event with that member set; it encodes the frame only when the chosen map is non-empty. `Entry` keeps the scope so `fall_behind`, `resume`, `subscribe` and `unsubscribe` re-index under the same scope. Empty maps are removed, so memory follows subscribers.

## The replay paths

`SubscriptionRequest` gains `scope`; `Subscription` keeps it. `Window::read` takes the scope and `wanted` checks `scope.admits(&event.scope)` before the type and since. `Subscription::{drain, keep, take_frame}` call the same `wanted` with the scope, so a Kafka page, the rest of a page and a queued frame are filtered again even though the hub already filtered the live queue (defence in depth).

## Transports

`StreamParams` and `WsParams` gain `userId` and `projectId`; `parse_scope` returns a `ScopeFault`, whose `violation` is the 422 problem (one violation per faulty member, code `format`, message without the value). The handlers check types, then scope, then cursor. The GraphQL field `events` gains the argument `scope: EventScopeInput`, an input object with the optional members `userId` and `projectId`, and the same order of checks. The OpenAPI parameters, the event object schema and the descriptions are updated; both snapshots are regenerated.

## Matching table

| Event carries | Subscription holds | Delivered |
| --- | --- | --- |
| nothing | anything | yes |
| user U | nothing, project only, other user | no |
| user U | U, with or without a project | yes |
| project P | nothing, user only, other project | no |
| project P | P, with or without a user | yes |
| user U and project P | U and P | yes |
| user U and project P | only U, only P, a different U or P | no |

## Test strategy

Domain: the `admits` table and `parse_id` forms. Envelope: members read, order, every invalid form, order of checks. Hub: delivery per scope for each index map, fall behind and resume keep the scope, drop and unsubscribe free every map. Window and subscription: scoped pages, replay from the window and from a scripted Kafka replay, wrong user, no scope, project only. Transports: parameters, 422 problems, GraphQL arguments and errors, OpenAPI document content. Integration: WebSocket with two users on one type. End to end: Gherkin scenarios for SSE, WebSocket and GraphQL with two users and a project. Load: K6 scoped subscribers plus one subscriber of another user that must receive nothing.

## Protected Changes

None.

## Architecture model

No crate, context, external system or relationship changes, so `workspace.dsl` stays unchanged; `make validate-architecture-model` proves it still validates.
