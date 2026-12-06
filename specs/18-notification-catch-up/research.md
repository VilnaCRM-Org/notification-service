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

1. **Order mismatch.** Resuming "after a cursor" in `occurredAt` order loses a late event for ever. Resolved by a separate arrival order, the Kafka id of the record (D1, D2).
2. **Single partition.** The Kafka id is a per-owner arrival key only while the topic has one partition (ADR 0015, enforced by its partition guard). ADR 0031 states the dependency and what ADR 0029 would need (D2).
3. **Overlapping consumers.** A zombie member of the consumer group could store an older offset after a newer one. Guarded by raising the retention floor when an out-of-order offset is stored (D2); a two-member group test proves it (story 4.3).
4. **Gap between the store and the node position.** An event the node read but the consumer has not stored is neither in the replay nor live. Closed by the progress mark `W` (D8, D9): the stream replays up to `min(W, P)` and resumes the live subscription from there through the existing window path, which delivers `(W, P]`; when that point lies below the window floor, or the mark is missing, the stream is behind: it writes `CatchUp` status `behind` and continues live without cursors; `reset` is for an unknown cursor only.
5. **Progress mark versus transaction markers.** The consumer position must pass markers so that `W` reaches `P` on an idle topic. The consumer records `position()` (committed offset while a batch is pending, consumer position after an empty poll) after every round and a test with a transactional producer against the real brokers proves the marker case (story 2.9).
6. **Replay must match like live.** A replay applies the opening request's types and the scope table; the store keeps the event's `projectId` outside the body (D3, D11).
7. **Rolling deploy.** Old pods run the #17 scripts against keys that new pods extend. The body stays at codec version 1, the extra data lives in same-tag keys, and every script reconciles the index with the sorted set on every call (D3, D19).
8. **Replay frames carry the stored parameters** (D11).
9. **Browser `EventSource` reconnects with a stale URL.** A catch-up stream replays every notification after the stale `notificationCursor` whatever `Last-Event-ID` it holds, so the reconnect may repeat and never loses (D10, review 6).
10. **Cursor scope leak.** Mitigated by an unguessable per-owner epoch validated against the owner's own keys, one answer for every refusal (D4).
11. **Contract snapshots.** New members, parameters, a route and a GraphQL query must stay additive; `make.openapi_diff` and `make.graphql_diff` decide.
12. **Notifications of old pods.** Notifications written without an offset are reachable by list and `since` without `after` only, never by `after` (the origin included) or a stream, set the retention gap while they live, and age out within `HISTORY_TTL` (D3, D5, D7).

## Open questions and their resolutions

> Assumption: catch-up uses its own cursor in arrival order and leaves the #17 `cursor` (score order, newest first) untouched, because one number cannot be both the time order of a list and the arrival order of a feed, and because the #17 contract must stay as it is.

> Assumption: the arrival key is the Kafka id of the notification's record (offset plus 1), not a counter: the topic has one partition (ADR 0015), so it is strictly increasing per owner on every node, a late event has a higher id, it survives a Valkey failover, and a live frame knows its cursor from its own id. A counter in the ingest script was considered first and dropped: it needs a clock floor against failover and a store lookup (with a wait) for every live frame.

> Assumption: a late event is delivered by `after` because its record has a higher offset than the cursor of the client; the #17 rules still decide whether it is stored (older than the TTL, below the trim watermark or over the cap it is refused and never caught up).

> Assumption: `since` takes the grammar of `occurredAt` (an RFC 3339 time in UTC, `Z` or `+00:00`); `since` and `after` may be given together and then both filters hold; `cursor` of #17 and `after` or `since` exclude each other (422; superseded 2026-12-06: 409).

> Assumption: a cursor the owner's keys do not know (another owner's, forged, from expired keys) is the 409 problem `/problems/cursor-unknown` on REST and the code `CURSOR_UNKNOWN` on GraphQL; a known cursor that lost notifications to the retention gets a 200 answer with `retentionGap` true.

> Assumption: the stream resume is opt-in through `notificationCursor` (SSE, WebSocket, GraphQL subscription), so an existing client sees no new member. A cursor is valid for one view (`types`, `projectId`); REST and GraphQL catch-up accept the same optional `types`, `projectId` and `withoutProject` (absent `projectId` means every project; `withoutProject=true` is the stream's user-only view) and the same matcher, so a stream cursor works for REST `after` with the same view; a client that changes the view lists from scratch.

> Assumption (changed in review 6, QA-R5-1): on a catch-up stream `Last-Event-ID` or `lastEventId` is validated, but it never limits the replay of the store: a reconnect repeats at worst and never loses a notification. It is the floor of the live frames of a stream that is behind only.

> Assumption: the state digest is an `ETag` with `If-None-Match` and `304` on the new `GET /api/notifications/state` only, and the GraphQL query `notificationState` with `unchanged`; the list route carries no `ETag` and never answers `304`, because its page depends on query parameters the digest does not cover.

> Assumption: authentication stays outside; the 409 text is the same for a foreign and a forged cursor and the epoch holds 64 random bits, so a guess costs the rate limit of the gateway, not this service.

> Assumption: an owner holds at most `HISTORY_CAP` notifications, so a replay is at most 100 notifications and tombstones, in pages of at most 100.
