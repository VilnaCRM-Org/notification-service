---
stepsCompleted: [autonomous-create-brief, autonomous-revise-brief-valkey]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/17
  - specs/17-notification-history/research.md
date: 2026-12-02
author: bmad-autonomous-planning (create-brief stage, plan iteration 2)
---

# Product Brief: per-user notification history (issue #17)

## Problem

The CRM bell panel shows a list of notifications with an unread mark, a delete action, "mark all as read" and an unread count. The service keeps only a shared in-memory window and the Kafka retention: no per-user history and no read state. Iteration 1 built the history on PostgreSQL. The user then decided that the history is short-lived (one day, the last 10 to 100 per user), must scale out from the start without locks, and belongs in a Valkey Cluster, which a benchmark showed to be several times faster for exactly these operations.

## Users

- The CRM user who reads the bell panel (the owner).
- The CRM frontend, which lists, counts, marks and deletes through the API gateway and receives live counts over SSE.
- Producing services, which publish audience-scoped events.
- The operator, who runs the service against a managed Valkey Cluster and needs to know what degrades when it is down and what a crash can lose.

## Goals and scope

In scope: ADR 0030 rewritten for Valkey Cluster; the Valkey adapter with one slot per owner; TTL and cap instead of a sweep; the composition root, stacks, chart and documentation without PostgreSQL; tests that prove slot safety on a real three-master cluster.

Out of scope: catch-up of live streams (#18), IAM (#24), producer registrations of user-service #526, the CRM client, deploying Valkey itself, a TLS cluster in the test stack.

## Success criteria

Each criterion traces to an acceptance criterion (AC) of the issue or a user requirement (U, numbered in `prd.md`).

1. A request for another user's notification id answers the same 404 as for an unknown id (AC1), end to end.
2. Publishing the same envelope `id` twice leaves one notification; a deleted one stays deleted after a replay (AC2), by integration and end-to-end tests against the cluster.
3. A stored notification holds a type code and allow-listed parameters only (AC3).
4. A client that was away lists every kept notification newest first across pages with no gap and no repeat (AC4).
5. No notification is listed after its `occurredAt` plus `HISTORY_TTL` (default one day), and an owner never has more than `HISTORY_CAP` (default 100) (AC5, U1, U2).
6. The operations stay in both published contracts with no breaking change (AC6).
7. Every owner operation runs on one slot: the `CROSSSLOT` proof passes on three masters with a failing control, and no lock exists (U3).
8. Mark one, mark all and delete answer after the Valkey write; the owner's stream then receives the new count (U4, T5).
9. With Valkey down or unset, streams deliver and `GET /api/health` stays ready while history answers 503.
10. No PostgreSQL remains in code, stacks, chart or Make targets.
