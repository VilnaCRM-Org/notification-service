---
stepsCompleted: [autonomous-create-prd, autonomous-revise-prd-review, autonomous-revise-prd-review-2]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/18
  - specs/18-notification-catch-up/research.md
  - specs/18-notification-catch-up/product-brief.md
date: 2026-12-05
author: bmad-autonomous-planning (create-prd stage, plan iteration 4)
---

# PRD: per-user notification catch-up (issue #18)

Notation: `AC1` to `AC7` are the acceptance criteria of issue #18 in the order the issue lists them; `T1` to `T5` are its five tasks in order (per-user sequence, `after` and `since`, stream resume, state digest, client algorithm in the documentation). `D<n>` are the decisions of `architecture.md`. `U1` to `U5` are the user's constraints of 2026-12-05: U1 Kubernetes without AWS, rate limiting belongs to the API gateway; U2 who may act as `userId` is the gateway's and IAM's job, so the service verifies no token and meets "a cursor belongs to its owner only" with an owner-bound cursor validated against the owner's store; U3 the store stays the Valkey Cluster and the per-user sequence is unique and monotonic per owner across nodes (the plan takes the Kafka id of the record, stored in an owner-tagged index by the ingest script, instead of a counter); U4 the plan states which order "after a cursor" uses and how it meets late and out-of-order events; U5 the #17 API stays backward compatible.

## Executive Summary

notification-service gives every owner of the #17 history a second cursor, in arrival order. The arrival key of a notification is the Kafka id (offset plus 1) of its record: the topic has one partition (ADR 0015), so the key is unique and strictly increasing per owner on every node, a late event has a higher key, and the key survives a Valkey failover. The ingest script stores it in an owner-tagged index. The cursor the client sees is an opaque string made of a random per-owner epoch and that key, validated against the owner's own keys, so another owner's or a forged cursor is refused with one answer and reveals nothing. With it the list operation of both transports accepts `after` (the owner's notifications that arrived later, oldest first, in pages) and `since` (those that occurred at or after a time), returns the cursor to store, and says when the retention removed notifications the client has not seen. A state digest, an `ETag` that changes with every new notification, mark, delete and removal, answers `304` to `If-None-Match` on a dedicated state route and appears as a GraphQL query. The live streams (SSE, WebSocket, GraphQL subscription) gain the opt-in parameter `notificationCursor`: the stream replays the owner's missed notifications from the store, with the same type and scope matching as live delivery, up to the point the consumer has committed, then resumes the live subscription from that point, so each notification is delivered once, and every notification of such a stream carries its cursor. The consumer stores the Kafka id and the `projectId` of each notification outside the body and records its own progress. Nothing changes for a request without the new parameters, and old and new pods can run side by side during a deploy.

## Functional Requirements

- **FR-1 (T1, AC1, U3).** Every notification the ingest script stores gets an arrival key, the Kafka id of its record, kept in the owner's index; for one owner the keys are strictly increasing in the order of storing across all nodes (D1, D2); a duplicate keeps its key; a notification stored by a pod that knows nothing of the index has none (D3).
- **FR-2 (T1, AC4, U2).** The cursor of the catch-up is the text `n1.<epoch>.<key>` (a random 64-bit epoch of the owner in 16 lower-case hexadecimal digits and the key in decimal), or the origin `0`; it is opaque to clients and checked against the owner's keys, never against a secret (D4).
- **FR-3 (T2, AC1, U4).** `GET /api/notifications` and the GraphQL query `notifications` accept `after`, and in catch-up mode the optional `types`, `projectId` and `withoutProject` (the view, matched as live delivery does, D11; absent `projectId` means every project, `withoutProject=true` the user-only view of a stream, both together the 409 `conflict`, changed to 409 per user decision 2026-12-06 (Schemathesis)): they return the owner's live notifications with a key above the cursor that match the view, oldest first, never one without a key, with `limit` (1 to 100, default 30), each once across pages; `nextCursor` is set when another page exists (D5, D6).
- **FR-4 (T2, AC3).** The same operations accept `since`, an RFC 3339 time in UTC: they return the owner's notifications whose `occurredAt` is at or after it, in the same order and pages, also those older than the memory window of the stream; `since` with `after` applies both filters (D5). Without `after`, `since` with no view parameter returns project-scoped notifications too, and `withoutProject=true` reproduces the view of a stream without `projectId` (D6).
- **FR-5 (U4, AC1).** The catch-up order is arrival order, not `occurredAt` order: a notification that arrives late, with an `occurredAt` older than one the client holds, is delivered by the next `after` call; the #17 rules decide first whether it is stored (D1).
- **FR-6 (AC4, U2).** A cursor that is another owner's, forged or from expired keys is refused with the 409 problem `/problems/cursor-unknown` (changed to 409 per user decision 2026-12-06 (Schemathesis); Schemathesis flags a 410 as a rejected schema-valid request) (GraphQL code `CURSOR_UNKNOWN`) with one fixed text, byte for byte equal in every case, and the answer holds no data of any owner (D4).
- **FR-7 (AC6).** A page holds at most `limit` notifications; an owner holds at most `HISTORY_CAP`, so a catch-up never reads more than the cap in total; when the retention removed a notification the client has not seen, or the owner holds a live notification without a key, the answer has `retentionGap` true and still lists what remains after the cursor (D7).
- **FR-8 (AC7).** For the same owner, cursor, time and limit REST and GraphQL return the same items, `nextCursor`, `resumeCursor` and `retentionGap`, and the same refusals.
- **FR-9 (T2).** Every page of the list, in either mode, carries `resumeCursor`, the cursor to store when the page is handled (the cursor of its last item in catch-up mode, the given cursor when the page is empty, the newest cursor of the owner read with the first page in list mode), and every item that has a key carries its `syncCursor`.
- **FR-10 (T4, AC5).** `GET /api/notifications/state?userId=` returns `etag`, `newestCursor` and `unread` and the header `ETag`; with `If-None-Match` holding the current digest it answers `304` with no body. The list route carries no `ETag` and answers no `304` (D12).
- **FR-11 (T4, AC5, AC7).** The GraphQL query `notificationState(userId, ifNoneMatch)` returns the same members plus `unchanged`, true when `ifNoneMatch` equals the current digest.
- **FR-12 (T4, AC5).** The digest changes when a notification is stored, when one is marked read or deleted, when mark-all changes anything, and whenever the TTL prune, the cap trim or the reconcile removes a live entry, also a read one; it does not change on a replayed duplicate or a repeated mark.
- **FR-13 (T3, AC1, AC2).** The SSE route, the WebSocket route and the GraphQL subscription `events` accept `notificationCursor` (with `userId` required): the stream replays, in arrival order, the owner's stored notifications after the cursor up to `B = min(W, P)`, where `P` is the node position at registration and `W` the committed position of the consumer, applying the view of the opening request (its `types`, a WebSocket without `types` replays nothing, and its `projectId`): an event stored with a `projectId` reaches only a stream with the same `projectId`, an event without one reaches every stream of the owner (D11); a cursor is valid for one view, and a stream cursor used for REST `after` with the same view returns exactly the matching notifications not yet seen; then the live subscription resumes from `B`; no notification is written twice and none is skipped between the phases (D8, D11).
- **FR-14 (T3).** Every notification a catch-up stream writes, replayed or live, carries its cursor as the member `cursor` of the event object; for a live frame the cursor is built from the frame's own id and the epoch of the owner; an event of a type the history does not keep has no `cursor`.
- **FR-15 (T3, AC6).** Before the replay a catch-up stream waits for the consumer's committed position to reach `P`, for at most `CATCH_UP_STORE_WAIT`. A missing mark, or a `B = min(W, P)` below the window floor, is *behind*: the stream writes `CatchUp` with status `behind` and the given cursor and goes on as a plain live stream from `P` without `cursor` on its frames; it does not end, and the client keeps its cursor, dedupes by envelope id and retries with back-off. When `W` is at or above the window floor but below `P`, the stream replays up to `W` and resumes the live subscription from `W` so that the window delivers `(W, P]`; when no replay permit is free after the replay it is behind as well. A store that cannot be reached ends the stream without a frame (D8).
- **FR-16 (T3, AC4).** An unknown `notificationCursor` ends the stream after one in-band signal (SSE event `CatchUp` with status `reset`, WebSocket frame `{"catchUp":{"status":"reset"}}`, GraphQL error result `CURSOR_UNKNOWN`); `reset` is for nothing else. A complete replay is followed by the signal with status `live`, `retentionGap` and the cursor `max(key of the last replayed notification, L)`, or the given cursor when nothing was replayed (D11).
- **FR-17 (T3).** A request with a malformed `notificationCursor`, or with it and no `userId`, is the 422 problem with one violation for a malformed value and the 409 problem (title `Conflict`, the same body, changed to 409 per user decision 2026-12-06 (Schemathesis)) for a well-formed one with no `userId`, before the node state is checked; while the history is disabled the request is the 503 problem `the notification catch-up is unavailable`; a stream without the parameter behaves exactly as before.
- **FR-18 (U5).** Every request and every stream that carries none of `after`, `since`, `notificationCursor` or `If-None-Match` gets the answer and the frames of #17 and #16 except the additive members named here: `resumeCursor`, `retentionGap` and `syncCursor`.
- **FR-19 (T1).** The consumer stores the Kafka id and the optional `projectId` of each notification in owner-tagged keys outside the body, which stays at codec version 1, and records `position()` (the committed offset while a polled batch is not yet committed; after an empty poll with no batch pending, the consumer position that passes markers) as its progress after every round, also an empty poll, coalesced to at most one write per 100 ms (D3, D9).
- **FR-20 (T1).** Old and new pods can run together: every script reconciles the index with the sorted set on every call, adds what the #17 scripts stored without a key (reachable by list and by `since` without `after`, never by `after`, the origin included, or a stream; the retention gap is true while it lives), removes what they trimmed and raises the floor and the revision for it, and sets the `PEXPIRE` of every key it creates (D3, D19).
- **FR-21 (T3).** On a catch-up stream `Last-Event-ID` or `lastEventId` is the starting floor of the connection: no frame with a wire id at or below it is written, replayed or live (D10).
- **FR-22 (T5).** `docs/streaming-protocol.md` documents the client algorithm: store the last cursor, resume with it, fall back to `since`, use the state route for a cheap check, re-list from scratch on `409` or `retentionGap`, and that a cursor covers the types and scope of the stream that produced it; `docs/notification-history.md`, `docs/environment.md`, `docs/operations.md` and the ADR index follow.
- **FR-23.** ADR 0031 records the cursor, its order, the digest and the stream boundary, states that the boundary, the progress mark and the cursor depend on the single partition of ADR 0015, and what ADR 0029 would require.
- **FR-24.** The browser can use the digest: `if-none-match` is an allowed request header and `etag` an exposed response header of the CORS layer.
- **FR-25.** Metrics count the catch-up outcomes with fixed label values and no owner, cursor or parameter value (D14); the settings `CATCH_UP_STORE_WAIT` and `HISTORY_PROGRESS_REFRESH` have bounds, defaults and rows in `docs/environment.md`, and `service check-config` refuses a `CATCH_UP_STORE_WAIT` that is not above `HISTORY_PROGRESS_REFRESH`.

## Non-Functional Requirements

- **NFR-1 (U1).** Delivery does not depend on the store: a stream without `notificationCursor` is unchanged in frames and timing; a catch-up stream waits for the store only for `CATCH_UP_STORE_WAIT`, and no live frame waits for the store at all; no catch-up failure stops a node, fails `GET /api/health` or ends another stream.
- **NFR-2 (U3).** Every owner operation is one script on the owner's one slot, one round trip, no lock and no cross-owner command; the one other key is the progress key of the consumer group, touched by single-key commands. The `CROSSSLOT` proof of #17 is extended to every key and script of this change.
- **NFR-3.** Every read is bounded: at most 100 notifications and tombstones per script call (the reconcile compares at most `HISTORY_CAP` members of each set), at most `HISTORY_CAP` per owner in all, one page per call, every call within `VALKEY_COMMAND_TIMEOUT`; a replay on a stream is at most `HISTORY_CAP` frames.
- **NFR-4.** No owner id, cursor, epoch, ETag, parameter value, key or URL appears in a log entry, a metric label or a problem text; the 409 text is fixed.
- **NFR-5.** The repository bars hold and are never lowered: 100 % line and function coverage, zero surviving mutants, zero clippy, complexity, architecture and unused-dependency findings, zero unapproved breaking changes in both contracts.
- **NFR-6.** Layer and context boundaries hold (`make.architecture`): the event stream never imports the history; the composition root joins them through a port of the event stream.
- **NFR-7 (U5).** Both contract snapshots change additively only; every new parameter is optional and every new GraphQL argument is nullable.
- **NFR-8.** No protected file changes. The one manifest edit is the feature `v4` of `uuid` in `[workspace.dependencies]`, which is not protected; an advisory or licence found by `make.check_security` escalates instead of being edited.
- **NFR-9.** The smoke load scenario `history` measures the new operations under the budget of its profile; no budget changes.
- **NFR-10 (U3).** Monotonic across nodes and failovers: the arrival key comes from Kafka, not from a counter or a clock of the store, so a promoted replica cannot repeat or reorder it; a stored out-of-order key (an overlapping consumer) raises the floor so that affected clients re-list.
- **NFR-11 (U1, U2).** The service adds no token check, no rate limiter and no AWS dependency; the digest keeps the load of polling clients low so that the gateway's limits are enough.
- **NFR-12.** Exactly-once is defined at the boundary of the stream: a notification the store holds with a key at or below `B` is written by the replay only, one above `B` by the live subscription only, and a frame at or below the floor of the connection is dropped as a safety net.
- **NFR-13.** A catch-up stream adds no connection limit and no replay permit of its own beyond what the resume from `B` uses: it counts as one subscriber of the node like every other stream.
- **NFR-14.** Rolling deploy safety: the body codec stays at version 1, so a pod of #17 reads everything a new pod writes, and a new pod reads what a pod of #17 writes.

## Product Scope

In scope: FR-1 to FR-25. Out of scope: authentication and authorization of the owner, rate limiting, a retention longer than #17, push, e-mail and preferences, the full `data` of replayed events, a multi-partition topic (ADR 0029), the CRM client, and changes to the #17 operations beyond the additive members above.

## Traceability

| Issue or user item | Requirements |
| --- | --- |
| T1 per-user sequence | FR-1, FR-2, FR-19, FR-20, NFR-2, NFR-10, NFR-14 |
| T2 `after` and `since` | FR-3, FR-4, FR-5, FR-8, FR-9 |
| T3 stream resume | FR-13 to FR-17, FR-21, NFR-1, NFR-12, NFR-13 |
| T4 state digest | FR-10, FR-11, FR-12, FR-24 |
| T5 client algorithm | FR-22, FR-23 |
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
| U5 backward compatible | FR-18, NFR-7, NFR-14 |
