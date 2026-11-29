---
stepsCompleted: [autonomous-analyst]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/16
  - specs/4-realtime-event-delivery-hub/architecture.md
  - specs/8-graphql-subscriptions-over-sse/architecture.md
  - docs/streaming-protocol.md
date: 2026-11-29
author: bmad-autonomous-planning (analyst stage)
---

# Research: scoped subscriptions (issue #16)

## Current state

Every node of the service reads the whole Kafka topic (ADR 0013) and hands each event to its own subscribers of the event's type. A subscription is identified by its event types only: `Hub::register(types)` indexes one queue per type (`by_type: type -> id -> sender`), `Hub::deliver` queues the shared `Frame` for every queue of the type, and the replay paths (`Window::read`, the Kafka page of `Subscription::keep`, the rest of a page in `Subscription::drain`, a queued frame in `Subscription::take_frame`) all filter by type and by the per-type `since` only.

`docs/streaming-protocol.md` states the consequence in the section "No subscriber authorization": every event on the topic can reach every subscriber of its type, so producers may write only events that are safe for every client. That rule keeps account notifications (user-service #526, PR #549) off the topic: user-service ships them behind `ACCOUNT_NOTIFICATIONS_ENABLED=false` until this issue lands.

The envelope parser (`crates/notification/event-stream/application/src/envelope.rs`) reads `id`, `type`, `occurredAt` and `data`, ignores every other member and writes the event object once as `StoredEvent::json`. A record that breaks a rule is skipped by the tail, counted in `rejectedRecords` and logged as `event record rejected` with a fixed reason; the Kafka replay skips the same records silently.

The three transports share one entry point: `Subscriptions::open(SubscriptionRequest { types, cursor })`. The SSE route and the WebSocket route read `types` and the cursor from the query string and the `Last-Event-ID` header; the GraphQL field `events(types, lastEventId)` reads them from its arguments. A WebSocket command changes the types at run time and nothing else.

## The producer

user-service PR #549 (`docs/notification-events.md` on `claude/issue-526-kafka-account-events`) writes the envelope `{id, type, occurredAt, userId, data}` and the record key `userId`. It declares `userId` the optional scope member of notification-service #16 and #22. The producer contract of #22 is written in parallel (`docs/producer-contract.md`, branch `claude/issue-22-producer-contract`); this bundle keeps the member names `userId` and `projectId`, both optional, both lower-case hyphenated UUID strings, so the two documents agree.

## The surface the change touches

- Domain: `StoredEvent` gains a scope; a new value object `Scope` holds the user id and the project id and owns the one matching rule.
- Application: the envelope parser, `Frame`, the hub index, the window read, the subscription filters, the request parameters of both REST routes, the GraphQL field arguments, the OpenAPI and GraphQL documents.
- Contracts: `.github/openapi-spec/spec.yaml`, `.github/graphql-spec/spec`.
- Documentation: `docs/streaming-protocol.md`, `SECURITY.md`, `docs/environment.md`, a new ADR, `docs/requests.http`.
- Tests: unit tests per crate, the WebSocket integration tests, the Gherkin features, the K6 scenario `subscriptions`.
- Not touched: the Kafka adapter, the tail, the readiness logic, the configuration (no new variable), `workspace.dsl` (no crate, context or relationship changes).

## Risks

- Delivery cost. The hub must not scan every subscriber of a type for every event: a deployment with one subscription per user would turn a constant lookup into a linear scan. The hub index keys queues by scope so an event reads only the queues it can reach.
- A scope leak by a path that forgets the filter. Four paths write a frame (rest of a page, window, Kafka page, live queue); each applies `Scope::admits`, and the tests cover each of them.
- Producer drift. A producer that writes `"userId": null` or an upper-case UUID would be rejected; the contract must say so.
- The matching rule for an event that carries both ids and a subscription that holds one of them is a product decision (Assumption A3).

## Assumptions

> Assumption: A1. A scope member is a UUID in the 36-character hyphenated form in lower case, on the envelope and on the subscription. Upper case, the simple, braced and URN forms and `null` are invalid, so one id has one spelling and a string comparison would equal the UUID comparison. The envelope `id` keeps its older, more lenient rule.

> Assumption: A2. An invalid scope on an envelope rejects the record (reasons `invalid userId` and `invalid projectId`, counted in `rejectedRecords`); an invalid scope on a subscription is a 422 problem (REST) or a 422 error (GraphQL) naming the parameter, never an unscoped subscription.

> Assumption: A3. Matching is by the members the event carries: every member an event carries must equal the member of the subscription. An event without members is global and reaches every subscription. An event with a user id reaches only subscriptions for that user, whatever their project; an event with a project id only subscriptions for that project; an event with both only subscriptions that hold both. A subscription without a scope receives global events only.

> Assumption: A4. The scope of a connection is fixed when it opens. A WebSocket command never changes it.

> Assumption: A5. The service authenticates nothing. The gateway authorizes the (user, project) pair before it proxies; the Helm chart's NetworkPolicy, which belongs to the deployment repository and not to this one, keeps the pods reachable from the gateway only. This repository documents the requirement in `SECURITY.md` and the protocol document.

## Open questions

- Does the gateway forward the query string and the GraphQL arguments unchanged, or does it set `userId` itself from the token? Resolved for this issue as "the gateway checks the values the client sent", per the issue text; the choice does not change this service.
- Should an event for a user in a project reach a subscription for that user alone? Resolved as no (A3); the producer contract states which ids an event type carries.
