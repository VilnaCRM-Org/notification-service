---
stepsCompleted: [autonomous-create-prd]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/18
  - specs/18-notification-catch-up/research.md
  - specs/18-notification-catch-up/product-brief.md
date: 2026-12-05
author: bmad-autonomous-planning (create-prd stage, plan iteration 1)
---

# PRD: per-user notification catch-up (issue #18)

Notation: `AC1` to `AC7` are the acceptance criteria of issue #18 in the order the issue lists them; `T1` to `T5` are its five tasks in order (per-user sequence, `after` and `since`, stream resume, state digest, client algorithm in the documentation). `D<n>` are the decisions of `architecture.md`. `U1` to `U5` are the user's constraints of 2026-12-05: U1 Kubernetes without AWS, rate limiting belongs to the API gateway; U2 who may act as `userId` is the gateway's and IAM's job, so the service verifies no token and meets "a cursor belongs to its owner only" with an owner-bound cursor validated against the owner's store; U3 the store stays the Valkey Cluster and the per-user sequence is unique and monotonic per owner across nodes, with the owner's hash tag, incremented inside the ingest script; U4 the plan states which order "after a cursor" uses and how it meets late and out-of-order events; U5 the #17 API stays backward compatible.

## Executive Summary

notification-service gives every owner of the #17 history a second cursor, in arrival order. The ingest script assigns each stored notification an arrival number, unique and monotonic per owner on the owner's one slot of the Valkey Cluster; the number never falls below the ingest time in milliseconds, so it stays monotonic after a failover that loses recent writes. The cursor the client sees is an opaque string made of a random per-owner epoch and the arrival number, validated against the owner's own keys, so another owner's or a forged cursor is refused with one answer and reveals nothing. With it the list operation of both transports accepts `after` (the owner's notifications that arrived later, oldest first, in pages) and `since` (those that occurred at or after a time), returns the cursor to store, and says when the retention removed notifications the client has not seen. A state digest, an `ETag` that changes with every new notification, mark, delete and expiry, answers `304` to `If-None-Match` and appears as a GraphQL query. The live streams (SSE, WebSocket, GraphQL subscription) gain the opt-in parameter `notificationCursor`: the stream replays the owner's missed notifications from the store up to the position of the node, then goes live from Kafka, so each notification is delivered once whichever side of that boundary it falls on, and every live notification carries its cursor. The consumer records the Kafka id of each notification and its own progress, which lets a catch-up stream wait, for a bounded time, until the store has seen everything the node has read. Nothing changes for a request without the new parameters.

## Functional Requirements

- **FR-1 (T1, AC1, U3).** Every notification the ingest script stores gets an arrival number, an integer unique and strictly increasing per owner across all nodes, taken inside the ingest script as the larger of the owner's last number plus one and the ingest time in milliseconds (D1, D2); a duplicate gets none and keeps its number.
- **FR-2 (T1, AC4, U2).** The cursor of the catch-up is the text `n1.<epoch>.<arrival>` (a random 64-bit epoch of the owner in 16 lower-case hexadecimal digits and the arrival number in decimal), or the origin `0`; it is opaque to clients and checked against the owner's keys, never against a secret (D4).
- **FR-3 (T2, AC1, U4).** `GET /api/notifications` and the GraphQL query `notifications` accept `after`: they return the owner's live notifications that arrived after the cursor, oldest arrival first, with `limit` (1 to 100, default 30), each notification once across pages; `nextCursor` is set when another page exists (D5, D6).
- **FR-4 (T2, AC3).** The same operations accept `since`, an RFC 3339 time in UTC: they return the owner's notifications whose `occurredAt` is at or after it, in the same order and pages, also those older than the memory window of the stream; `since` with `after` applies both filters (D5).
- **FR-5 (U4, AC1).** The catch-up order is arrival order, not `occurredAt` order: a notification that arrives late, with an `occurredAt` older than one the client holds, is delivered by the next `after` call; the #17 rules decide first whether it is stored (D1).
- **FR-6 (AC4, U2).** A cursor that is another owner's, forged, from keys that expired or from the future is refused with the 410 problem `/problems/cursor-unknown` (GraphQL code `CURSOR_UNKNOWN`) with one fixed text, byte for byte equal in the four cases, and the answer holds no data of any owner (D4).
- **FR-7 (AC6).** A page holds at most `limit` notifications; an owner holds at most `HISTORY_CAP`, so a catch-up never reads more than the cap in total; when the retention removed a notification the client has not seen, the answer has `retentionGap` true and still lists what remains after the cursor (D7).
- **FR-8 (AC7).** For the same owner, cursor, time and limit REST and GraphQL return the same items, the same `nextCursor`, the same `resumeCursor` and the same `retentionGap`, and the same refusals.
- **FR-9 (T2).** Every page of the list, in either mode, carries `resumeCursor`, the cursor to store when the page is handled (the cursor of its last item in catch-up mode, the newest cursor of the owner read with the first page in list mode), and every item carries its `syncCursor`.
- **FR-10 (T4, AC5).** `GET /api/notifications/state?userId=` returns `etag`, `newestCursor`, `unread` and `lastChangeAt`, and the header `ETag`; with `If-None-Match` holding the current digest it answers `304` with no body; `GET /api/notifications` carries the same `ETag` and answers `304` the same way (D12).
- **FR-11 (T4, AC5, AC7).** The GraphQL query `notificationState(userId, ifNoneMatch)` returns the same members plus `unchanged`, true when `ifNoneMatch` equals the current digest.
- **FR-12 (T4, AC5).** The digest changes when a notification is stored, when a notification is marked read or deleted, when mark-all changes anything, and when a notification expires or is trimmed; it does not change on a replayed duplicate or a repeated mark.
- **FR-13 (T3, AC1, AC2).** The SSE route, the WebSocket route and the GraphQL subscription `events` accept `notificationCursor` (with `userId` required): the stream first replays, in arrival order, the owner's stored notifications after the cursor whose Kafka id is at or below the node position `P` the stream registered at, then delivers the live events above `P`; no notification is written twice and none is skipped between the phases (D8).
- **FR-14 (T3).** Every notification the live phase of such a stream delivers carries its cursor as the member `cursor` of the event object, and so does every replayed one; an event the history does not hold has no `cursor`.
- **FR-15 (T3, AC6).** Before it reads the replay, a catch-up stream waits for the history consumer to report that it committed every record up to `P`, for at most `CATCH_UP_STORE_WAIT`; when the consumer is behind for longer or the store cannot be reached the stream ends without a frame (the client reconnects, as after a failed replay), and a live frame waits at most `CATCH_UP_CURSOR_WAIT` for its cursor and is then written without it (D9, D10).
- **FR-16 (T3, AC4).** An unknown `notificationCursor` ends the stream after one in-band signal (SSE event `CatchUp` with status `reset`, WebSocket frame `{"catchUp":{"status":"reset"}}`, GraphQL error result `CURSOR_UNKNOWN`); a replay that is complete is followed by the signal with status `live` and `retentionGap` (SSE and WebSocket) (D11).
- **FR-17 (T3).** A request with a malformed `notificationCursor`, or with it and no `userId`, is the 422 problem with one violation, before the node state is checked; while the history is disabled the request is the 503 problem `the notification catch-up is unavailable`; a stream without the parameter behaves exactly as before.
- **FR-18 (U5).** Every request and every stream that carries none of `after`, `since`, `notificationCursor` or `If-None-Match` gets the answer and the frames of #17 and #16 except the additive members named here: the `ETag` header, `resumeCursor`, `retentionGap` and `syncCursor`.
- **FR-19 (T1).** The consumer stores the Kafka id of each record with its notification and writes its progress (the highest id it committed) to the store after each committed batch and at least every `HISTORY_PROGRESS_REFRESH`, so that a stream can tell when the store has seen everything up to `P` (D9, D13).
- **FR-20 (T1).** Notifications stored by #17 before this change get arrival numbers, an epoch and no retention gap on first contact, in the order of their score, so no owner needs a migration (D3).
- **FR-21 (T5).** `docs/streaming-protocol.md` documents the client algorithm: store the last cursor, resume with it, fall back to `since`, use the digest for a cheap check, and re-list from scratch on `410` or `retentionGap`; `docs/notification-history.md`, `docs/environment.md`, `docs/operations.md` and the ADR index follow.
- **FR-22.** ADR 0031 records the catch-up cursor, its order, the digest and the stream boundary.
- **FR-23.** The browser can use the digest: `if-none-match` is an allowed request header and `etag` an exposed response header of the CORS layer.
- **FR-24.** Metrics count the catch-up outcomes with fixed label values and no owner, cursor or parameter value (D14); the settings `CATCH_UP_STORE_WAIT`, `CATCH_UP_CURSOR_WAIT` and `HISTORY_PROGRESS_REFRESH` have bounds, defaults and rows in `docs/environment.md`.

## Non-Functional Requirements

- **NFR-1 (U1).** Delivery does not depend on the store: a stream without `notificationCursor` is unchanged in frames and timing; a catch-up stream waits for the store only for the two bounded waits; no catch-up failure stops a node, fails `GET /api/health` or ends another stream.
- **NFR-2 (U3).** Every owner operation is one script on the owner's one slot, one round trip, no lock and no cross-owner command; the only other key is the single progress key, read and written by single-key commands. The `CROSSSLOT` proof of #17 is extended to every key and script of this change.
- **NFR-3.** Every read is bounded: at most 100 notifications and tombstones per script call, at most `HISTORY_CAP` per owner in all, one page per call, every call within `VALKEY_COMMAND_TIMEOUT`; a replay on a stream is at most `HISTORY_CAP` frames.
- **NFR-4.** No owner id, cursor, epoch, parameter value, key or URL appears in a log entry, a metric label or a problem text; the 410 text is fixed.
- **NFR-5.** The repository bars hold and are never lowered: 100 % line and function coverage, zero surviving mutants, zero clippy, complexity, architecture and unused-dependency findings, zero unapproved breaking changes in both contracts.
- **NFR-6.** Layer and context boundaries hold (`make.architecture`): the event stream never imports the history; the composition root joins them through a port of the event stream.
- **NFR-7 (U5).** Both contract snapshots change additively only; every new parameter is optional and every new GraphQL argument is nullable.
- **NFR-8.** No protected file changes. The only manifest edit is the feature `v4` of `uuid` in `[workspace.dependencies]`, which is not protected; an advisory or licence found by `make.check_security` escalates instead of being edited.
- **NFR-9.** The smoke load scenario `history` measures the new operations under the budget of its profile; no budget changes.
- **NFR-10 (U3).** Monotonic across nodes and failovers: the arrival number of an owner is strictly increasing on every node, also after a promoted replica lacks the last second of writes, because it never falls below the clock of the ingest.
- **NFR-11 (U1, U2).** The service adds no token check, no rate limiter and no AWS dependency; the digest keeps the load of polling clients low so that the gateway's limits are enough.
- **NFR-12.** Exactly-once is defined at the boundary of the stream: a notification the store holds with a Kafka id at or below `P` is written by the replay only, one above `P` by the live phase only, and a frame at or below the floor of the connection is dropped as a safety net.
- **NFR-13.** A catch-up stream adds no connection limit and no replay permit of its own: it counts as one subscriber of the node like every other stream.

## Product Scope

In scope: FR-1 to FR-24. Out of scope: authentication and authorization of the owner, rate limiting, a retention longer than #17, push, e-mail and preferences, project-scoped catch-up, the full `data` of replayed events, the CRM client, and changes to the #17 operations beyond the additive members above.

## Traceability

| Issue or user item | Requirements |
| --- | --- |
| T1 per-user sequence | FR-1, FR-2, FR-19, FR-20, NFR-2, NFR-10 |
| T2 `after` and `since` | FR-3, FR-4, FR-5, FR-8, FR-9 |
| T3 stream resume | FR-13 to FR-17, NFR-1, NFR-12, NFR-13 |
| T4 state digest | FR-10, FR-11, FR-12, FR-23 |
| T5 client algorithm | FR-21, FR-22 |
| AC1 exactly the missed ones | FR-1, FR-3, FR-5, FR-13 |
| AC2 created during replay | FR-13, NFR-12 |
| AC3 `since` beyond the window | FR-4 |
| AC4 cursor of its owner only | FR-2, FR-6, FR-16 |
| AC5 `If-None-Match` and 304 | FR-10, FR-11, FR-12 |
| AC6 bounded replay and retention signal | FR-7, FR-15, NFR-3 |
| AC7 REST and GraphQL parity | FR-8, FR-11 |
| U1 Kubernetes, gateway limits | NFR-1, NFR-11 |
| U2 no token check in the service | FR-2, FR-6, NFR-11 |
| U3 Valkey, sequence across nodes | FR-1, NFR-2, NFR-10 |
| U4 order and late events | FR-5 |
| U5 backward compatible | FR-18, NFR-7 |
