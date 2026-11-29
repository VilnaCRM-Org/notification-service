---
stepsCompleted: [autonomous-create-epics-stories]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/16
  - specs/16-scoped-subscriptions/prd.md
  - specs/16-scoped-subscriptions/architecture.md
date: 2026-11-29
author: bmad-autonomous-planning (create-epics-stories stage)
---

# Epics and Stories: scoped subscriptions (issue #16)

This file cuts `architecture.md` of this bundle into stories. It adds no component. `FR-<n>` and `NFR-<n>` are the requirements of this bundle's `prd.md`; `AC1` to `AC4` are the acceptance criteria of issue #16.

How the stories run: a story whose `Depends on:` stories are done is ready. Stories 3.1 and 3.2 are independent and share one wave; the others run alone. Each story is committed on its own through the hooks as `feat(#16): story N.M <title>` (or `docs(#16)` for story 3.2). Every story carries its tests to the bar of the repository: 100 % line and function coverage of its code, both sides of every boundary, every awaited call inside `tokio::time::timeout`, paused tokio time where a timer is involved. No story plans an `#[allow]`, a coverage or mutation exclusion, a lowered bar or a protected-file edit.

## Epic 1: Scope on the event

### Story 1.1: Scope value object and envelope members

The domain gets `Scope` and `Scope::admits`/`Scope::parse_id`; `StoredEvent` gets `scope`; the envelope parser reads, validates and writes `userId` and `projectId`; the test fixtures gain `scoped_event`. Covers FR-1, FR-2, NFR-2, NFR-6.

**Acceptance Criteria:**

- **Given** the 21 combinations of an event scope and a subscription scope (global event, user event, project event, event with both; subscription without scope, with one id, with both, with another id), **When** `Scope::admits` runs, **Then** it answers true only when every member the event carries equals the subscription's member
- **Given** a text that is a lower-case hyphenated UUID, an upper-case one, a simple, braced or URN form, an empty text or a multi-byte text, **When** `Scope::parse_id` runs, **Then** only the first is read
- **Given** an envelope with a valid `userId`, a valid `projectId` or both, **When** `parse_event` runs, **Then** the event holds the scope and its json is the four members followed by `userId` and `projectId` in that order
- **Given** an envelope with `null`, a number, an object, an empty string, an upper-case UUID or a non-UUID in `userId` or `projectId`, **When** `parse_event` runs, **Then** the reasons are `invalid userId` and `invalid projectId`, checked after `occurredAt` and `userId` first
- **Given** an envelope without scope members, **When** `parse_event` runs, **Then** the event has the global scope and the json of the four members, byte for byte as before

**Depends on:** none

## Epic 2: Scoped delivery

### Story 2.1: Scope-aware hub, window, replay and transports

`TypeIndex` in the hub, `Wanted` for the window and the subscription, `SubscriptionRequest::scope`, the parameters `userId` and `projectId` of the SSE and WebSocket routes, the arguments of the GraphQL field, the 422 problems, the OpenAPI and GraphQL descriptions and both regenerated snapshots. Covers FR-3 to FR-8, NFR-1, NFR-3, AC1, AC2.

**Acceptance Criteria:**

- **Given** two subscribers of one type with user ids A and B and one without a scope, **When** events of user A, user B, project P and no scope are delivered, **Then** A receives its own and the global ones, B its own and the global ones, the unscoped subscriber the global ones only, and no frame is encoded for an event nobody is admitted to
- **Given** a subscriber that fell behind and re-armed, or that subscribed to a type at run time, **When** the next scoped event is delivered, **Then** it is indexed under the same scope
- **Given** a subscriber that unsubscribes a type or is dropped, **When** the hub is inspected, **Then** no map of the index holds its queue and an emptied map is removed
- **Given** a window, a scripted Kafka replay and a page of events of other users and projects, **When** a connection of user A resumes below the window, inside it or by a queued frame, **Then** it writes only the events its scope admits, in id order, with no id twice
- **Given** an invalid `userId` or `projectId` on `/events/stream`, `/events/ws` or the GraphQL field, **When** the request is handled, **Then** the answer is the 422 problem or error with one violation per faulty member, code `format`, no value echoed, and no subscriber is registered; the order of checks is types, scope, cursor
- **Given** no scope parameter, **When** a connection opens, **Then** every answer, frame and id equals that of the previous version for global events
- **Given** the story is complete, **When** `make.generate_openapi_spec` and `make.generate_graphql_spec` run, **Then** both snapshots show the new parameters and `make.format`, `make.lint_code`, `make.unit_tests`, `make.architecture` and `make.complexity` pass

**Depends on:** 1.1

## Epic 3: Evidence and documentation

### Story 3.1: Integration, end-to-end and load tests

The WebSocket integration test with two users on one type, the Gherkin features for SSE, WebSocket and GraphQL (two users, a project, no scope, an invalid UUID, a resume), and the K6 scenario with scoped subscribers, scoped events from the load-test publisher and a subscriber of another user that must receive nothing. Covers FR-10, FR-11, AC1 to AC4.

**Acceptance Criteria:**

- **Given** two subscribers of one type for different users on all three transports, **When** one event per user is published, **Then** each subscriber receives only its own event
- **Given** a reconnect with `Last-Event-ID`, **When** events of other users are in the window and in Kafka, **Then** only the events of the subscription's scope are replayed
- **Given** a record with an invalid scope, **When** the node reads it, **Then** `rejectedRecords` counts it and no subscriber receives it
- **Given** the K6 scenario `subscriptions`, **When** it runs with scoped subscribers, **Then** every p99 budget of `tests/Load/config.json.dist` holds and the subscriber of another user receives no event

**Depends on:** 2.1

### Story 3.2: Documentation, ADR and examples

`docs/streaming-protocol.md` (the scoping model replaces "No subscriber authorization"), `SECURITY.md`, `docs/environment.md`, `docs/requests.http`, `docs/adr/0024-scoped-subscriptions.md` and its index entry, `docs/load-testing.md`. Covers FR-9.

**Acceptance Criteria:**

- **Given** the protocol document, **When** it is read, **Then** it states the envelope members, the parameters, the matching table, the answer for global events, the answer for an unscoped subscription, the replay rule, the invalid-scope answers and the gateway's responsibility, and no longer claims that every subscriber of a type receives every event
- **Given** the ADR, **When** it is read, **Then** it records the scope members, the matching rules, the index, the decision to trust the gateway and the NetworkPolicy requirement
- **Given** the documents, **When** `make.docs_check` and the Markdown and spelling linters run, **Then** they pass

**Depends on:** 2.1
