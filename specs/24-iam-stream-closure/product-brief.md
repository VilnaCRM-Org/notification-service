---
stepsCompleted: [autonomous-create-brief]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/24
  - specs/24-iam-stream-closure/research.md
date: 2026-12-06
author: bmad-autonomous-planning (create-brief stage, plan iteration 1)
---

# Product Brief: close the streams of revoked sessions and changed permissions (issue #24)

## Problem

A notification stream (SSE, WebSocket or GraphQL subscription) is authorized once, when it opens, by the API gateway with IAM. After that the service keeps delivering the owner's events until the client leaves or the gateway's lifetime cap of one hour ends the connection. When a user signs out everywhere, a session is revoked after a token theft, an operator sets a global token cutoff, or a role of the user is revoked, the stream keeps flowing on the service side. The gateway closes such streams itself when its re-evaluation runs, but the service has no line of its own and no way to tell which stream belongs to which session.

## Users

- The CRM user whose session or access was taken away: their open streams must stop.
- Every other user: their streams must not be touched.
- The security operator, who revokes sessions and sets cutoffs in IAM and expects every channel to honour them within seconds.
- The platform operator, who deploys the service with a Kafka principal and needs to know what the service needs from Kafka and what degrades when the IAM topic is missing.
- The API gateway team, whose `X-IAM-Session` header becomes an upstream contract.

## Goals and scope

In scope: a second Kafka tail on `iam.events.v1` with the read-committed, no-consumer-group design of the event tail; the mapping of IAM event types to "close the streams of session S", "of user U" or "of every stream"; the per-connection identity (subject and session from the gateway headers, the `userId` scope) and close in the hub for all three transports; the start position that misses no revocation at boot; status, metrics, alert, optional readiness; settings, Helm chart, KafkaUser ACL, documentation, ADR 0032 and the architecture model.

Out of scope: authorizing streams (the gateway's job), reading tokens, turning IAM events into bell notifications (gateway FR-48), mapping role-level permission changes to users, a second Kafka cluster connection, rate limiting reconnects.

## Success criteria

Each criterion traces to an acceptance criterion (AC) or task (T) of the issue, numbered in `prd.md`.

1. A committed `iam.session.revoked` record ends the SSE, WebSocket and GraphQL streams of that session within 2 s, asserted end to end (AC1).
2. A committed `iam.user_tokens.cut_off` record (the IAM form of user-service's `user.all_sessions_revoked`) ends every stream of that user within 2 s, asserted end to end (AC1).
3. In the same scenarios a stream of another user and another session stays open and receives its next event (AC2).
4. With `iam.events.v1` missing, unreadable or refused, the node starts, becomes ready, delivers `notifications` events, and reports the IAM tail as down on `GET /api/events/status`, the metric and the alert (AC3).
5. A revocation committed shortly before a node started, or while its IAM tail was cut off, still closes the streams it applies to (T1).
6. Replaying or re-delivering an old event never closes a stream opened after the change plus the grace.
7. The KafkaUser manifest and the deployment documentation state `Read` and `Describe` on `iam.events.v1` (T3).
8. No protected file changes; contracts change only additively.
