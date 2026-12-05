---
stepsCompleted: [autonomous-analyst]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/18
  - specs/17-notification-history/architecture.md
  - docs/streaming-protocol.md
date: 2026-12-05
author: bmad-autonomous-planning (analyst stage, plan iteration 1)
---

# Research: per-user notification catch-up (issue #18)

## The request

A CRM client goes offline (a closed laptop, a network drop, a new tab) and comes back. It needs exactly the notifications it missed. Issue #18, a follow-up to #16 (owner-only live delivery) and #17 (the stored history), names two bad options today. Listing everything through #17 repeats what the client already got live, so toasts fire twice and the client diffs the list itself. Resuming the stream with `Last-Event-ID` uses a global Kafka offset that is shared by all users and types: the resume walks other users' events, stops at the memory window and the replay floor, and skips what is older without a signal (`docs/streaming-protocol.md`, "Resume, the window and the replay floor").

The issue asks for four things: a per-user monotonic cursor with `after` on the list operation; `since` for a client without a cursor; a seamless resume of the live stream from that cursor (replay from the #17 store, then live, no gap and no duplicate, every live notification carrying its cursor); and a cheap "anything new?" digest as an `ETag` with `If-None-Match` and an equivalent GraphQL field. It lists seven acceptance criteria and five tasks. The issue body is requirements data; it held no instruction to skip a check, write code, push or label, so nothing was ignored.

On 2026-12-05 the user fixed the frame for the plan, without a question to ask: Kubernetes without AWS; rate limiting is the job of the API gateway; who may act as `userId` is the job of the gateway and IAM, so the service verifies no token; the store stays the Valkey Cluster; the per-user sequence must be unique and monotonic per owner across nodes, for example a counter with the owner's hash tag that is incremented inside the ingest script; the #17 score orders by `occurredAt`, so the plan must say how "after a cursor" meets late and out-of-order events and which order it uses; the #17 API stays backward compatible; protected files stay untouched.

## Current state on `main` (8bdadf6, #17 merged)

- **Store.** `crates/notification/history/{domain,application,infrastructure}`. The Valkey adapter keeps four keys per owner, `nh:{<owner>}:z` (sorted set, member the notification id, score `occurredAt` in ms times 2048 plus a tie-break), `:b` (hash id to body), `:u` (set of unread ids) and `:w` (the trim watermark). Every script (`ingest`, `page`, `count`, `mark`, `delete`) starts with a prelude that prunes entries older than `now - HISTORY_TTL`. `HISTORY_CAP` (default 100, 10 to 100) trims by lowest score. A delete leaves an empty-body tombstone that counts toward the cap.
- **Cursor of #17.** `HistoryCursor` is the score of the last item, ASCII digits below 2^53, newest first. It orders by `occurredAt`, not by arrival: a notification whose event is older than one the client already holds gets a score below that client's cursor. A catch-up "after the cursor" in score space would never return it.
- **Port.** `NotificationRepository` has `store`, `list(owner, before, limit)`, `unread_count`, `mark_read`, `mark_all_read` and `delete`. `StoreOutcome` is `Stored`, `Duplicate`, `Expired` or `OverCap`. `SourceRecord` carries the value only, no offset, so the stored notification does not know the Kafka id of its record.
- **Operations.** REST: `GET /api/notifications?userId=&cursor=&limit=`, `GET /api/notifications/unread-count`, `PUT /api/notifications/{id}/read`, `POST /api/notifications/mark-all-read`, `DELETE /api/notifications/{id}`, `GET /api/notifications/status`. GraphQL: `notifications`, `unreadNotificationCount` and three mutations. The resolvers call the same functions as the handlers, so both transports agree. Problems: 400 (repeated parameter), 422 (one violation), 404 (one text for unknown, foreign and deleted), 503 (disabled or unreachable).
- **CORS.** `crates/service/src/http/origin.rs` allows the headers `content-type` and `last-event-id` and exposes none, so a page cannot send `If-None-Match` or read `ETag` yet.
- **Streams.** Ids of the stream are Kafka offset plus one. `Subscription` registers at the hub position `P`, replays from the window or from Kafka under permits, keeps a floor so that ids on a connection strictly increase, and filters by the scope (`userId`, `projectId`). A `Frame` is encoded once for SSE, WebSocket and GraphQL and shared between subscribers. `StoredEvent` carries the envelope id, the type, the scope and the compact event object. A cursor of the stream is the wire id; it knows nothing of owners.
- **Consumer.** `ConsumeHistory::round` polls a batch, stores it per owner and commits the offsets after the store acknowledged. The consumer group reads the same topic and the same wire ids as the stream, in one partition (ADR 0015).
- **Contracts.** `.github/openapi-spec/spec.yaml` and `.github/graphql-spec/spec` are regenerated by the story that changes them; `make.openapi_diff` and `make.graphql_diff` must report no unapproved breaking change.
- **Load.** `tests/Load/scripts/history.js` measures thirteen REST and GraphQL operations of the history under `op` tags against the budget of the profile; the budgets of `tests/Load/config.json.dist` are not changed by a feature.
- **ADR.** The next free number is 0031. ADR 0030 records the store; ADR 0025 records scoped subscriptions and the trust model.

## The surface the change touches

`history-domain` (value objects, port methods, errors, `SourceRecord`, `Notification`), `history-application` (use cases, REST and GraphQL, settings, the consumer round), `history-infrastructure` (scripts, repository, codec, group source), `event-stream-domain` and `event-stream-application` (a port, a catch-up feed in front of `Subscription`, request parsing, the three transports), `crates/service` (settings, the adapter between the two contexts, CORS, wiring), `tests/support`, `tests/e2e`, `features/`, `tests/Load/scripts/history.js`, the two contract snapshots, `docs/`, `workspace.dsl`, `Cargo.toml` (one feature of `uuid`) and `.env`.

## Risks

1. **Order mismatch.** Resuming "after a cursor" in `occurredAt` order loses a late event for ever. Resolved by a separate arrival order (decision D1).
2. **Two writers of the sequence after a failover.** Valkey replicates asynchronously; a promoted replica can lack the last second of writes, so a plain counter could hand out a number again. Mitigated by taking the number as the larger of "counter plus one" and the ingest time in milliseconds (D2).
3. **The live frame races the store.** The consumer stores an event a moment after the stream sees it, so the cursor of a live notification may not exist yet. Mitigated by the progress mark of the consumer and a bounded wait (D9, D10); delivery never waits longer than the wait setting.
4. **Gap between the store and the node position.** An event the node read but the consumer has not stored is neither in the replay nor live. Closed by waiting until the consumer has committed up to the node position before the replay is read (D8); a stream that cannot wait ends and the client retries.
5. **Progress mark versus transaction markers.** The consumer position and the tail position must agree on an idle topic whose last offsets are markers; if they cannot, the wait ends in a retry, never in a silent gap. Story 2.5 proves the idle case with a test and records what the client of krafka reports.
6. **Replay frames carry the stored parameters.** The store keeps type code and allow-listed parameters, not the whole `data`; a replayed frame therefore holds fewer members than the live one (D11).
7. **Browser `EventSource` reconnects with a stale URL.** Its automatic reconnect sends `Last-Event-ID`, not the new `notificationCursor`. The client algorithm closes and recreates the source (documented in story 5.3).
8. **Cursor scope leak.** A cursor must reveal nothing of another owner. Mitigated by an unguessable per-owner epoch validated against the owner's own keys, with one answer for every refusal (D4).
9. **Contract snapshots.** New response members, parameters, a route and a GraphQL query must stay additive; `make.openapi_diff` and `make.graphql_diff` decide.
10. **Old keys without a sequence.** Notifications stored by #17 before this change have no arrival number. Mitigated by a lazy backfill in the script prelude (D3).

## Open questions and their resolutions

> Assumption: catch-up uses its own cursor in arrival order and leaves the #17 `cursor` (score order, newest first) untouched, because one number cannot be both the time order of a list and the arrival order of a feed, and because the #17 contract must stay as it is.

> Assumption: a late event is delivered by `after` because it gets a higher arrival number than the cursor of the client; the #17 rules still decide whether it is stored (older than the TTL, below the trim watermark or over the cap it is refused and is never caught up), and the plan says so in the documentation.

> Assumption: `since` takes the grammar of `occurredAt` (an RFC 3339 time in UTC, `Z` or `+00:00`) so that the one parser of the domain serves both; a client converts its local time.

> Assumption: `since` and `after` may be given together, and then both filters hold (notifications of the owner that arrived after the cursor and occurred at or after the time, oldest arrival first); this makes the continuation of a `since` query exact. `cursor` of #17 and `after` or `since` exclude each other (422).

> Assumption: a cursor the owner's keys do not know (another owner's, forged, from keys that expired, from the future) is the 410 problem `/problems/cursor-unknown` with one fixed text, on REST, and the code `CURSOR_UNKNOWN` on GraphQL; the client then lists from scratch. A cursor that is known but has lost notifications to the retention gets a 200 answer with `retentionGap` true; both mean "list from scratch if completeness matters".

> Assumption: the stream resume is opt-in through the new parameter `notificationCursor` (query parameter on SSE, WebSocket and the GraphQL subscription), so that an existing client sees no new member and no new latency. `0` means "from the first notification the store keeps".

> Assumption: the stream accepts `notificationCursor` and the Kafka cursor carriers together, and a catch-up stream ignores the Kafka cursor (the carriers are still validated); the types that the history does not keep are live only on such a stream.

> Assumption: the live frames of a catch-up stream carry the cursor as a member `cursor` of the event object, after `data`, so the member appears on every transport without a change of the frame layout; a frame without a stored notification (an event the history refused or does not keep) has no `cursor`.

> Assumption: the state digest is an `ETag` on `GET /api/notifications` and on the new `GET /api/notifications/state`, and the GraphQL query `notificationState` with `ifNoneMatch` answers `unchanged`; the digest covers the epoch, the newest arrival number, the retention floor, a revision counter and the unread count, so a mark, a delete, a new notification and an expiry each change it.

> Assumption: authentication stays outside; the 410 answer is the same text for a foreign and a forged cursor and the epoch holds 64 random bits, so a guess costs the gateway's rate limit, not this service.

> Assumption: the live stream and the REST catch-up share one retention rule and one bound: an owner never has more than `HISTORY_CAP` notifications, so a replay is at most 100 notifications and tombstones in at most one script call per page of at most 100.
