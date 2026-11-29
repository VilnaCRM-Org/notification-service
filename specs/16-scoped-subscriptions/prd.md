---
stepsCompleted: [autonomous-create-prd]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/16
  - specs/16-scoped-subscriptions/research.md
  - specs/16-scoped-subscriptions/product-brief.md
date: 2026-11-29
author: bmad-autonomous-planning (create-prd stage)
---

# PRD: scoped subscriptions (issue #16)

`AC1` to `AC4` are the acceptance criteria of issue #16 in the order the issue lists them. `4/FR-n` are the requirements of bundle 4.

## Executive Summary

A subscription gains an optional user id and an optional project id, and an event gains the same two optional members. One rule, "every member an event carries must equal the subscription's member", decides every delivery on SSE, WebSocket and the GraphQL subscription, live and in every replay. An event with a member never reaches a subscription without a matching one; an event without members stays global. The service still authenticates nobody: the API gateway authorizes the scope before it proxies, and the documentation says so.

## Functional Requirements

- **FR-1 Envelope members.** The envelope accepts the optional members `userId` and `projectId`, each a UUID string in the 36-character hyphenated form in lower case. The event object that every transport sends (4/FR-18) is `{"id","type","occurredAt","data"}` followed by `userId` and `projectId` when the envelope carried them, in this order. (AC1, AC3)
- **FR-2 Invalid scope.** A record whose `userId` or `projectId` is present and is not such a string (`null`, a number, an object, upper case, another UUID form, an empty string) is rejected like every invalid record: skipped by the tail and the replay, counted in `rejectedRecords`, logged as `event record rejected` with the fixed reason `invalid userId` or `invalid projectId`, and never delivered unscoped. A member written twice is the shape fault of 4/FR-19. (AC3)
- **FR-3 Subscription scope.** `GET /api/events/stream` and `GET /api/events/ws` accept the query parameters `userId` and `projectId`; the GraphQL field `events` accepts the argument `scope: EventScopeInput`, an input object with the optional members `userId` and `projectId`. Each parameter and each member is optional and has the grammar of FR-1. An invalid value is the 422 problem (REST) or the 422 error (GraphQL) with one violation, code `format`, on each faulty member, and no subscriber is registered. The checks run in the order types, scope, cursor. (AC1)
- **FR-4 Matching.** A subscription of scope S receives an event of scope E when, for each member E carries, S holds the same member. Consequences: a global event reaches every subscription of its type; a user event reaches only subscriptions for that user (whatever their project); a project event only subscriptions for that project; an event with both only subscriptions that hold both; a subscription without a scope receives global events only. (AC1, AC2)
- **FR-5 Live delivery.** The hub queues a frame only for the subscriptions whose type and scope admit the event, on all three transports. (AC1)
- **FR-6 Replay.** A resume applies FR-4 on every path that writes a frame: the window page, the Kafka page, the rest of a page and a queued frame. A reconnect with `Last-Event-ID` never replays an event of another user or project. (AC2)
- **FR-7 Fixed scope.** The scope of a connection is fixed when it opens. WebSocket commands add and remove types and never change the scope; a reconnect names the scope again.
- **FR-8 Contracts.** `.github/openapi-spec/spec.yaml` and `.github/graphql-spec/spec` are regenerated and show the new parameters, the 422 description and the event object members; the contract gates pass.
- **FR-9 Documentation.** `docs/streaming-protocol.md` replaces "No subscriber authorization" with the scoping model and the gateway's responsibility; `SECURITY.md`, `docs/environment.md`, `docs/requests.http` and a new ADR (`docs/adr/0024-scoped-subscriptions.md`) state the envelope members, the matching rules, the trust in the gateway and the NetworkPolicy requirement.
- **FR-10 Tests.** Unit, integration and end-to-end (Gherkin) tests cover FR-1 to FR-7, with the negative cases: wrong user, no scope, other project, invalid UUID on the envelope and on the subscription, an event with both ids against a subscription that holds one.
- **FR-11 Load.** The K6 scenario `subscriptions` subscribes with a scope and the load-test publisher writes scoped events; a subscriber for another user receives none; the p99 budgets hold. (AC4)

## Non-Functional Requirements

- **NFR-1 Delivery cost.** An event reads only the queues whose scope can admit it; no scan of every subscriber of a type. The publish path still allocates one frame per event and only when a queue admits it.
- **NFR-2 No value echo.** No log entry, problem or reason holds a scope value of a request or of a record; reasons are fixed texts (4/NFR-15 style).
- **NFR-3 Compatibility.** A subscription without a scope and an event without members behave as before FR-1 to FR-7: same frames, same ids, same order.
- **NFR-4 Quality bars.** 100 % line and function coverage of new code, zero surviving mutants in the changed code, clippy pedantic, complexity limits, `make architecture`; no lowered bar, no protected file changed.
- **NFR-5 Configuration.** No new environment variable and no new log message.
- **NFR-6 Safe default.** An event with a user id or a project id never goes to a subscription that lacks a matching one; every doubt (a parse failure, a missing member) resolves to "not delivered".

## Product Scope

In scope: FR-1 to FR-11. Out of scope: authentication and authorization of subscribers (API gateway, IAM), the NetworkPolicy and the Helm chart, the text of the producer contract (#22), notification history (#17), any change to the Kafka adapter or to readiness.
