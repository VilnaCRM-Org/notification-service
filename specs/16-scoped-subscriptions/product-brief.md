---
stepsCompleted: [autonomous-create-brief]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/16
  - specs/16-scoped-subscriptions/research.md
date: 2026-11-29
author: bmad-autonomous-planning (create-brief stage)
---

# Product Brief: scoped subscriptions (issue #16)

## Problem

A frontend subscribes to event types. Today every subscriber of a type receives every event of that type, so an account event for user A reaches every subscriber of `user.*`. Producers therefore cannot publish anything that belongs to one user or one project, which blocks account notifications (user-service #526) and every per-project feed.

## Users

- The frontend of VilnaCRM, which subscribes for the signed-in user and the open project.
- The API gateway and IAM, which decide whether a frontend may subscribe for a user or a project, then proxy the request.
- Producer services, which write events for one user or one project.
- Operators, who need to know what the service does and does not protect.

## Goals

1. A subscription names the event types and, optionally, a user id and a project id; it receives only the events that scope admits, on SSE, WebSocket and the GraphQL subscription.
2. An event may carry a user id and a project id; a malformed one rejects the record and is counted.
3. A resume with `Last-Event-ID`, a replay from the window and a replay from Kafka apply the same filter.
4. The delivery path stays constant-time per matching subscriber and the load-test p99 budgets hold.

## Scope

In: the envelope members `userId` and `projectId`, the subscription parameters, the matching rule, the hub index, the replay filters, the contract snapshots, the documentation and the tests. Out: authorization (API gateway, IAM, api-gateway-service#17), the NetworkPolicy of the Helm chart, the producer contract text (#22), notification history (#17).

## Success criteria

- SC1. Two subscribers of one type with different user ids (or project ids) receive only their own events on all three transports (test).
- SC2. A reconnect with `Last-Event-ID` replays only events matching the subscription's scope (test, window and Kafka paths).
- SC3. An event with an invalid scope is rejected, counted in `rejectedRecords` and never delivered unscoped (test).
- SC4. The K6 `subscriptions` scenario with scoped subscribers keeps every p99 budget of `tests/Load/config.json.dist`.
- SC5. A user- or project-scoped event never reaches a subscription without a matching scope (negative tests: wrong user, no scope, other project, invalid UUID).
