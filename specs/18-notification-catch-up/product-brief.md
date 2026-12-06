---
stepsCompleted: [autonomous-create-brief]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/18
  - specs/18-notification-catch-up/research.md
date: 2026-12-05
author: bmad-autonomous-planning (create-brief stage, plan iteration 1)
---

# Product Brief: per-user notification catch-up (issue #18)

## Problem

A CRM client that was offline has two options today, and both are bad. Re-listing the history (#17) repeats notifications it already received live, so a toast fires twice and the client diffs the list itself. Resuming the event stream with `Last-Event-ID` uses a global Kafka offset: it walks every other user's events, stops at the memory window and the replay floor and skips what is older without a word. For per-user notifications that is both wasteful and lossy.

## Users

- The CRM user who comes back after a closed laptop, a network drop or a new tab, and wants exactly what was missed.
- The CRM frontend, which stores one cursor, asks "anything new?" cheaply and resumes its stream from the cursor.
- The API gateway and IAM, which alone decide who may act as `userId` and which alone limit request rates.
- The operator, who runs the service on Kubernetes with a managed Valkey Cluster and no AWS, and needs to know what degrades when the store or the history consumer is behind.

## Goals and scope

In scope: a per-user cursor in arrival order (the Kafka id of the record, unique and monotonic per owner across all nodes while the topic has one partition); `after` and `since` on the list operation of both transports; a seamless resume of the live stream from the cursor with no gap and no duplicate between the replay and the live phase; a state digest as `ETag` with `If-None-Match` and as a GraphQL field; bounded, paginated replay with a signal when the retention removed notifications; ADR 0031; the client algorithm in `docs/streaming-protocol.md`; the smoke load scenario and the end-to-end scenarios.

Out of scope: authentication and authorization of the owner (gateway and IAM, `docs/streaming-protocol.md` "No subscriber authorization"); rate limiting (gateway); a longer retention than #17 gives (one day, the newest 100 per owner); push or e-mail; preferences; project-scoped catch-up; replaying the full `data` of an event (the store keeps type code and allow-listed parameters); changing the #17 contract.

## Success criteria

Each criterion traces to an acceptance criterion (AC1 to AC7, in the order of the issue) or a user constraint (U1 to U5, numbered in `prd.md`).

1. A client that holds notifications 1 to 5, was away while 6 to 9 were created and reconnects with its cursor receives exactly 6 to 9, once, whichever node answers (AC1).
2. A notification created while a replay runs reaches the stream exactly once, whichever side of the boundary it falls on (AC2).
3. `since` returns every stored notification that occurred at or after the time, also those older than the memory window of the stream (AC3).
4. Another owner's cursor, a forged one, one from expired keys and one from the future all get the same refusal and reveal nothing (AC4, U2).
5. `If-None-Match` with the current digest answers `304` with no body; a new notification, a mark, a delete and an expiry each change the digest (AC5).
6. A replay is at most one page of at most 100 per call and at most `HISTORY_CAP` notifications in all; a client whose cursor lies below what the retention kept is told to list from scratch (AC6).
7. REST and GraphQL return the same page for the same cursor or date (AC7).
8. A late notification, older by `occurredAt` than one the client holds, is still delivered by the catch-up, and the catch-up order is arrival order (U4).
9. The #17 operations answer as before for every request that carries none of the new parameters (U5).
10. Delivery of events never waits for the store beyond a stated bound, and streams that do not opt in see no change (U1, U3).
