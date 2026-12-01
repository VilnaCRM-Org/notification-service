---
stepsCompleted: [autonomous-create-brief]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/17
  - specs/17-notification-history/research.md
date: 2026-12-01
author: bmad-autonomous-planning (create-brief stage)
---

# Product Brief: per-user notification history (issue #17)

## Problem

The CRM bell panel shows a list of notifications with an unread mark, a delete action, a "mark all as read" action and an unread count badge. Today the service keeps only a shared in-memory window and the Kafka retention: no per-user history and no read state. A user who was offline, or who reloads the page, cannot see what was missed or what was read.

## Users

- The CRM user who reads the bell panel (the owner of the notifications).
- The CRM frontend, which lists, counts, marks and deletes on behalf of that user through the API gateway.
- Producing services (user-service first), which publish audience-scoped events and need no storage of their own.
- The operator, who runs the service with a database and a retention period and needs to know what degrades when the database is down.

## Goals and scope

In scope: an ADR that supersedes ADR 0020 for this purpose; a consumer that stores audience-scoped events as notifications, idempotent on the envelope `id`; list (cursor, newest first), unread count, mark one, mark all and delete over REST and GraphQL, scoped to the owner; a retention period with removal; live unread-count updates on the existing streams; documentation and contracts.

Out of scope: the catch-up of the live streams (#18), IAM and gateway authorization (#24), the registration of the account event types of user-service #526, the CRM client, e-mail or push delivery, and a notification preference model.

## Success criteria

Each criterion traces to an acceptance criterion (AC) of the issue, numbered in its order: AC1 owner scoping, AC2 idempotency, AC3 shape without secrets, AC4 offline list, AC5 retention, AC6 published specs.

1. A request for another user's notification id answers the same 404 as for an id that does not exist (AC1), shown by an end-to-end scenario.
2. Publishing the same envelope `id` twice leaves one notification per owner (AC2), shown by an integration test against PostgreSQL and an end-to-end scenario.
3. A stored notification holds a type code and allow-listed parameters, and no member outside the allow-list reaches the table (AC3), shown by unit tests and an integration test.
4. A client that was away lists every stored notification newest first across pages with no gap and no repeat (AC4).
5. A notification older than `HISTORY_RETENTION_DAYS` (default 90) is gone after the next sweep and is not stored when it arrives late (AC5).
6. The five operations appear in `.github/openapi-spec/spec.yaml` and `.github/graphql-spec/spec`, and the contract gates pass (AC6).
7. With PostgreSQL stopped, the SSE and GraphQL streams keep delivering and `GET /api/health` stays ready, while the history operations answer 503 (the owner's task of coexistence).
8. After a mark, a mark-all, a delete or a stored event, the owner's open stream receives a `notification.unread-count` event with the new count (the live-update task).
