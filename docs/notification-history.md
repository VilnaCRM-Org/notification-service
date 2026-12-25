# Notification history

The service keeps a per-user history of notifications, so that a client that was away still sees what it missed. A notification is made from an event that other services write to the Kafka topic: the service reads the topic in a consumer group, stores the events of the configured types that are scoped to one user, and serves them back over REST and GraphQL, newest first, with an exact unread count. After every change it writes the new unread count to the topic as an event, so that the open streams of the owner update without polling. A client that was away also reads exactly what it missed since a cursor, over REST, GraphQL or a stream that resumes ([Catching up](#catching-up)). The decisions are in [ADR 0030](adr/0030-notification-history-is-stored-in-valkey-cluster.md) and [ADR 0031](adr/0031-notification-catch-up-uses-an-arrival-cursor.md); the delivery path of events does not depend on any of this.

## Contents

- [The notification](#the-notification)
- [What is stored](#what-is-stored)
- [The operations](#the-operations)
- [The owner parameter and its trust model](#the-owner-parameter-and-its-trust-model)
- [Pages and the cursor](#pages-and-the-cursor)
- [Catching up](#catching-up)
- [The store](#the-store)
- [The TTL and the cap](#the-ttl-and-the-cap)
- [The progress mark of the consumer](#the-progress-mark-of-the-consumer)
- [A rolling deploy](#a-rolling-deploy)
- [Removal](#removal)
- [Durability](#durability)
- [The live unread count](#the-live-unread-count)
- [When the history is unavailable](#when-the-history-is-unavailable)
- [Checklist for a producer of a history type](#checklist-for-a-producer-of-a-history-type)

## The notification

One notification has five members, and a sixth when it has an arrival key:

| Member | Meaning |
| --- | --- |
| `id` | the `id` of the event that made it, a UUID in the 36-character hyphenated form |
| `type` | the stable type code: the `type` of the event, for example `order.paid` |
| `occurredAt` | when the event occurred, RFC 3339 in UTC |
| `read` | whether the owner marked it read |
| `parameters` | a JSON object with the allow-listed members of the event `data` |
| `syncCursor` | the arrival cursor of the notification, valid as `after` for the view it was read in; `null` for a notification stored without a key ([a rolling deploy](#a-rolling-deploy)) |

The service renders no sentence. The CRM turns `type` and `parameters` into text in the language of the user, so the history is the same for every language.

```json
{"id": "0b0a5d5e-2d34-4a53-8e1d-6f5f6f1c8a10", "type": "order.paid", "occurredAt": "2026-12-01T10:00:00Z", "read": false, "parameters": {"orderId": "A-1043", "amount": 25}, "syncCursor": "n1.00000000000000ff.1043"}
```

## What is stored

The history stores nothing until `HISTORY_EVENT_TYPES` names a type. A record becomes a notification when all of these hold:

1. it is a valid envelope ([producer contract](producer-contract.md));
2. it carries a `userId`: an event without a scope, or with a `projectId` only, is for no single owner and is not stored;
3. its `type` is listed in `HISTORY_EVENT_TYPES`;
4. it is not older than `HISTORY_TTL`;
5. the notification is not stored already (a replayed or duplicate event changes nothing), and, when the owner already holds `HISTORY_CAP` newer notifications, it is not among the newest ones.

The `projectId` is stored beside the notification, never in its body, so that a catch-up can apply the view of a request ([Catching up](#catching-up)). The type `notification.unread-count`, which the service writes itself, is never stored, so the service cannot feed itself.

Only the members of `data` that the entry of the type lists are copied into `parameters`, and only when the value is a string of at most 256 characters, a number or a boolean. Everything else of `data` is dropped. An entry is `<type>` (no parameters) or `<type>:<member>+<member>`, for example `HISTORY_EVENT_TYPES=order.paid:orderId+amount,user.created`. A record is skipped and counted, never stored, when its parameters exceed 4096 bytes, when a copied string holds a control character other than tab, line feed and carriage return. The reasons are the label `reason` of `notification_history_skipped_total` ([operations.md](operations.md#metrics)): `not_scoped`, `type_not_stored`, `invalid`, `too_large`, `expired`, `duplicate` and `over_cap`.

The registry [`event-types.yaml`](../event-types.yaml) records the same list under `history.parameters`, and `make check-event-types` fails when a configured value differs from it or names a member that looks like a credential or an address.

## The operations

Every operation takes the required parameter `userId` and acts on the notifications of that owner only.

| Operation | REST | GraphQL | Answer |
| --- | --- | --- | --- |
| List a page | `GET /api/notifications?userId=&cursor=&limit=` | `notifications(userId, cursor, limit)` | `{"items": [..], "nextCursor": "1043", "resumeCursor": "n1.00000000000000ff.1043", "retentionGap": false}` |
| Catch up | `GET /api/notifications?userId=&after=&since=&types=&projectId=&withoutProject=&limit=` | `notifications(userId, after, since, types, projectId, withoutProject, limit)` | the same page, oldest arrival first ([Catching up](#catching-up)) |
| Read the state | `GET /api/notifications/state?userId=` with `If-None-Match` | `notificationState(userId, ifNoneMatch)` | `{"etag": "\"d1....\"", "newestCursor": "n1.00000000000000ff.1043", "unread": 2}`, or 304 with no body |
| Count the unread | `GET /api/notifications/unread-count?userId=` | `unreadNotificationCount(userId)` | `{"unread": 2}` |
| Mark one read | `PUT /api/notifications/{id}/read?userId=` | `markNotificationRead(id, userId)` | 204 |
| Mark all read | `POST /api/notifications/mark-all-read?userId=` | `markAllNotificationsRead(userId)` | 204 |
| Delete one | `DELETE /api/notifications/{id}?userId=` | `deleteNotification(id, userId)` | 204 |
| Status of the history | `GET /api/notifications/status` | none | `{"state": "ready", "databaseReachable": true, "consumerRunning": true}` (`databaseReachable` is whether Valkey answered the last call; the member keeps its name for the contract) |

`consumerRunning` becomes true when a consumer round has succeeded (an empty poll counts) and is false again after a failed round or a restart, so it never flips back to true on a retry alone.

The unread count is exact: it counts the notifications of the owner that are not read and not deleted. Marking a notification that is read already succeeds, so a client may repeat the call.

An id that does not exist, belongs to another owner or is deleted gives the same 404 problem, `The notification was not found.`, byte for byte, so the answer tells nobody whether an id exists for somebody else. A missing or malformed `userId`, `cursor`, `limit` or `id` is a 422 problem with one violation named after the parameter, which never echoes the value. A repeated parameter is a 400 problem. The history routes and the other routes share the problem types of [the architecture overview](architecture.md#error-model).

## The owner parameter and its trust model

The owner of a notification is the `userId` of its event: 1 to 128 characters of `A-Za-z0-9._:-`, the same grammar as the scoped subscriptions ([ADR 0025](adr/0025-scoped-subscriptions.md)). The service reads no token and has no user session: it trusts the `userId` that the request states. The API gateway with IAM must authorize that the caller may act as that `userId` and only then proxy the request, exactly as it does for a subscription, and the pods must be reachable from the gateway only ([`SECURITY.md`](../SECURITY.md)). A client that reaches a pod directly reads, marks and deletes the notifications of any user. The frontend passes the id of its signed-in user, and the gateway rejects a request in which that id is not the caller's.

## Pages and the cursor

A page holds `items`, newest first, and `nextCursor`, which is `null` on the last page. `limit` is 1 to 100 and defaults to 30. The cursor is opaque to a client: pass the `nextCursor` of the last page as `cursor` to read the next one. It is the score of the last item of the page, a position in the order of the list and not an offset, so a notification that arrives between two requests does not shift the pages and no notification is listed twice. The order is newest first by `occurredAt` (kept with millisecond precision); notifications of the same millisecond keep the order in which they arrived. The pages together hold every stored, not deleted notification of the owner exactly once, at most `HISTORY_CAP` of them.

A client that opened after an absence lists from the first page until `nextCursor` is `null`; it sees each missed notification of a stored type once, from the last `HISTORY_TTL`, and at most the newest `HISTORY_CAP`. This is the list operation of the history. To read exactly what a client missed since it last looked, use the catch-up below: a stream resumes events from the topic with `Last-Event-ID` ([streaming protocol](streaming-protocol.md)) and is bounded by the retention of the topic, and resumes notifications from the history with `notificationCursor`.

## Catching up

The list is browsing: newest first, by `occurredAt`. A client that was away needs another thing, every notification it has not seen, once, and the list cannot give it: a late event, whose `occurredAt` is older than a notification the client holds, sorts below the client's position, so a page walk from that position would never return it. The catch-up therefore has an order of its own.

**Two orders.** The list stays as it was, newest first by `occurredAt`, with its `cursor`. The catch-up is oldest first by **arrival**, the order of the Kafka ids of the notifications of the owner: the key of a notification is the id of its record, `offset + 1`, the same number a stream uses as event id. A late event has a higher id than anything the client holds, so the next `after` returns it. A client that wants time order sorts by `occurredAt` itself. The history rules still decide what is stored: a late event older than `HISTORY_TTL`, or at or below the trim watermark, is skipped as `expired` or `over_cap`, and what is not stored is not caught up. A mark or a delete of a notification the client holds does not move its key, so the client learns read state from [the state route](#catching-up) and lists again.

**The cursor.** `after` takes `0` (every kept notification, oldest first) or a cursor from an earlier answer: `n1.<epoch>.<key>`, with the epoch as 16 lower-case hexadecimal digits and the key in decimal, at most 9007199254740991 (2^53 - 1). Treat it as opaque. The epoch is a random number that the owner's keys hold, so a cursor works only against the keys of its owner: another user's cursor, a forged one and one whose keys expired give the same answer, the 409 problem of the type `/problems/cursor-unknown` (title `Conflict`; a client tells it from the 409 `conflict` of a refused combination by the `type`) with the detail `The cursor does not belong to this user or is no longer valid; list the notifications from scratch.`, byte for byte, and a cursor that does not match the grammar, or whose key is above 9007199254740991, is a 422 violation `format` on `after`. A client stores `resumeCursor`: that of the first page of a list (the newest cursor of the owner, `null` for an owner with no notification yet), and that of the last page of a catch-up (the cursor of the last item, or the cursor it sent when the page is empty). It also stores the `cursor` of a stream frame and of the `CatchUp` signal ([streaming protocol](streaming-protocol.md#catching-up-a-notification-client)). A cursor is complete only for the view that produced it: the same `types` and `projectId` (or `withoutProject`) on REST and on the stream, so a client that changes its view lists from scratch.

**`after` and `since`.** `after` returns the notifications that arrived after the cursor. `since` is an RFC 3339 time in UTC and returns the notifications whose event occurred at or after it, in arrival order; a client that has no cursor uses it, or lists once and takes the `resumeCursor` of the first page. Given together, the catch-up starts after the cursor and keeps only the notifications from the time on. A page holds at most `limit` notifications (1 to 100, default 30); `nextCursor` is the `after` of the next call (with the same `since`) when another page exists, otherwise `null`. A page that is filtered to nothing still has a `resumeCursor`: that of the last notification the walk examined. The walk touches at most `HISTORY_CAP` entries. The `cursor` of the list with `after` or `since` is the 409 problem with the violation `conflict` on the later of the two (title `Conflict`).

**The view.** A catch-up can name `types` (comma-separated, 1 to 100 names; absent means every stored type), `projectId` and `withoutProject`, and returns what a stream of that view would deliver: a notification stored with a `projectId` reaches only a request with the same `projectId`; one stored without reaches every request of the owner. Without `projectId` and `withoutProject` the view is `all` projects. `withoutProject=true` is the user-only view, the view of a stream opened without `projectId`: to reuse the cursor of such a stream the client sends `withoutProject=true` and the same `types`; `withoutProject=false` is the same as absent. `projectId` with `withoutProject=true` is the violation `conflict` on `withoutProject`, and `types`, `projectId` or `withoutProject=true` without `after` or `since` is `conflict` on the first of them; a `conflict`, like `cursor` with `after` or `since`, is the 409 problem (title `Conflict`, the same body as a 422 problem, never echoing a value), answered only after every single parameter passed its own 422 check.

**The retention signal.** `retentionGap` says that a notification the client has not seen may be gone: the cap, the trim or the TTL removed a live notification whose key is above the cursor. The answer still lists what remains after the cursor, so a client shows it and lists from scratch only when it needs completeness. A `since` older than `now - HISTORY_TTL` normally reports a gap. The flag is also true while the owner holds a notification without a key ([a rolling deploy](#a-rolling-deploy)), and a conservative gap can come from an old pod that trims a tombstone. A list never has a gap: `retentionGap` is `false` for it.

**The state route.** `GET /api/notifications/state?userId=` is the one route with a digest: it returns `{"etag", "newestCursor", "unread"}`, the header `ETag` (a strong tag over the epoch, the highest key, the retention floor, a revision and the unread count) and `Cache-Control: private, no-cache`. A request whose `If-None-Match` holds the current tag, in a list of tags, as a weak tag or as `*`, is answered 304 with no body, so a client that polls costs one script call and no body. The revision rises whenever something a client can see changes: a stored notification, a mark that flipped a notification to read, a mark all that cleared an unread, a delete, and every removal by the TTL, the cap or the reconcile; a replayed duplicate, a repeated mark and an empty mark all change nothing. The list carries no `ETag` and answers no 304, because its page depends on `cursor`, `limit`, `after` and `since`, which the digest does not cover. GraphQL has `notificationState(userId, ifNoneMatch)` with the members `etag`, `newestCursor`, `unread` and `unchanged`. No log entry holds a tag. The browser can send `If-None-Match` and read `ETag` when the origin is allowed ([browser access](streaming-protocol.md#browser-access)).

**A worked example.** An owner `user-42` has five notifications and the client stored `resumeCursor` of the first page of the list, say `n1.5c1d0e2f9a4b7c31.5`. Four more arrive while the client is away (keys 6 to 9). Back online, the client asks for what it missed on any node:

```http
GET /api/notifications?userId=user-42&after=n1.5c1d0e2f9a4b7c31.5
```

```json
{"items": [{"id": "..6", "syncCursor": "n1.5c1d0e2f9a4b7c31.6"}, {"id": "..7"}, {"id": "..8"}, {"id": "..9", "syncCursor": "n1.5c1d0e2f9a4b7c31.9"}], "nextCursor": null, "resumeCursor": "n1.5c1d0e2f9a4b7c31.9", "retentionGap": false}
```

Exactly the notifications 6 to 9 come, once, oldest first (the items are shortened here to their ids and ends), and the client stores the new `resumeCursor`. The same call over GraphQL, `notifications(userId: "user-42", after: "n1.5c1d0e2f9a4b7c31.5") { items { id } resumeCursor retentionGap }`, returns the same page. A stream opened with `notificationCursor=n1.5c1d0e2f9a4b7c31.5` writes the four notifications with their cursors, the `CatchUp` signal, and then live events, and a notification that arrives during the replay is written once. The scenarios of `features/notification_catch_up.feature` run this and the other cases against the real cluster and brokers, with a second node.

## The store

The store is a Valkey Cluster ([ADR 0030](adr/0030-notification-history-is-stored-in-valkey-cluster.md)), reached with the `redis` crate through the seed URLs of `VALKEY_URLS` (comma-separated, all `redis://` or all `rediss://`, user and password in the URL). With `rediss://` it trusts the public roots, or the authorities in `VALKEY_TLS_CA_FILE` instead, which is read again whenever the client connects. The client connects on first use and follows `MOVED` and `ASK` itself. Every call is bounded by `VALKEY_COMMAND_TIMEOUT` and the connect by `VALKEY_CONNECT_TIMEOUT`. A slot move while one master is frozen (unresponsive with its connections open, or with its packets dropped) is a known, bounded transient of the cluster client: it stops dispatching during the slot refresh after `MOVED`, which pings the existing connection (`VALKEY_COMMAND_TIMEOUT`), reconnects (the connect limit of the node) and pings again, so calls for the owners of the healthy masters can answer 503 for at most 2 × `VALKEY_COMMAND_TIMEOUT` + min(`VALKEY_CONNECT_TIMEOUT`, `VALKEY_COMMAND_TIMEOUT`/2), which is 2.5 s with the defaults; lowering `VALKEY_COMMAND_TIMEOUT` shrinks it, and a stopped master, which refuses the connection, causes none (see [operations](operations.md#valkey-outage)).

**One owner is one hash slot.** For the owner `o` the history keeps seven keys, `nh:{o}:z`, `nh:{o}:b`, `nh:{o}:u`, `nh:{o}:w` (the four of the list) and `nh:{o}:s`, `nh:{o}:k` and `nh:{o}:n` (the arrival index of the catch-up). The owner grammar holds no `{` or `}`, so the owner is always the whole hash tag, and the seven keys lie on the same slot and so on the same master. Every operation is one Lua script (or a single `DEL`) over the keys of one owner, which it names in `KEYS`, so no command crosses a slot and the cluster never answers `CROSSSLOT`. The one other key, `nh:{progress:<group>}`, is read and written by commands that touch it alone ([the progress mark](#the-progress-mark-of-the-consumer)). A batch of the consumer with several owners runs one script per owner. Nothing in the code scans or lists keys.

| Key | Type | Holds |
| --- | --- | --- |
| `nh:{o}:z` | sorted set | the ids of the notifications, scored by `occurredAt` in milliseconds times 2048 plus a tie-break of 0 to 2047, so that the scores of one owner are unique and the list is newest first |
| `nh:{o}:b` | hash | id to body: `occurredAt`, the type code and the parameters in a versioned text record; the empty string is the tombstone of a deleted notification |
| `nh:{o}:u` | set | the ids of the unread notifications, so that the count is one `SCARD` and mark all is one `DEL` |
| `nh:{o}:w` | hash | the trim watermark: the field `m` is the highest score that the cap or the prune ever removed, and the other fields are the ids removed in its millisecond, at most the cap of them; an id that is not stored is `over_cap` when its millisecond is before `m` or it is one of those ids. When one more id would pass the cap, the whole millisecond is closed instead: `m` becomes its last score, the ids are dropped, and every id of that millisecond that is not stored is `over_cap`. A score is never moved, and a newcomer of a millisecond whose 2048 tie-breaks are used up is `over_cap` too |

| `nh:{o}:s` | sorted set | the ids of the notifications, scored by their arrival key (the Kafka id, `offset + 1`); a notification stored without a key has the score 0 and is never returned by a cursor |
| `nh:{o}:k` | hash | id to the `projectId` of the event, only for events that have one |
| `nh:{o}:n` | hash | `e` the epoch of the cursors of the owner, `h` the highest key stored, `f` the retention floor (the highest key of a live notification that the cap, the trim, the TTL prune or the reconcile removed) and `r` the revision of the state digest |

Every script reconciles `s` with `z` on every call, after the prune: a member of `z` that `s` lacks was stored by a pod without the index and enters `s` with the score 0, and a member of `s` that `z` lacks was trimmed or pruned by an older script and raises `f`. The key `n` expires after the larger of 7 days and `HISTORY_TTL` plus one day, refreshed by every script that writes, so the epoch outlives the other keys of an idle owner and an open stream keeps a valid epoch. When `n` expires while `s` lives, the next call creates a new epoch and every cursor of the old one is unknown; when `s` is gone while `h` is not, everything that was stored counts as removed. The key of a notification is the Kafka id, never a counter or a clock, so it survives a failover of Valkey that loses writes. The topic has one partition ([ADR 0015](adr/0015-one-topic-one-partition.md)), which is what makes the key increasing; more partitions would need the producer keyed by `userId` and the partition in the cursor ([ADR 0031](adr/0031-notification-catch-up-uses-an-arrival-cursor.md)). A consumer that overlaps with another member of its group could store an older key after a newer one: the ingest script sees a key below `h`, raises the floor to `h + 1` and the revision, and every client with a cursor lists from scratch.

A body that does not decode is left out of the page and counted as `invalid`, never a 500. There is no schema and no migration.

## The TTL and the cap

A notification lives `HISTORY_TTL` after its `occurredAt` (default 24 hours, 1 minute to 7 days), and an owner keeps at most `HISTORY_CAP` notifications (default 100, 10 to 100), the newest. There is no sweep:

An event whose `occurredAt` is more than 5 minutes ahead of the clock of the service is skipped as `invalid`. The TTL counts from `occurredAt`, so a far-future event would otherwise live, and as a tombstone keep its place, for much longer than the TTL; the 5 minutes allow for the skew between a producer clock and the service clock.

- A record older than the TTL is skipped when it arrives (`expired`), so a replay of an old topic never brings back an expired notification.
- Every script of an owner removes the entries whose `occurredAt` is older than the TTL before it reads or writes, so a notification is never shown, counted or marked after its `occurredAt` plus the TTL, even when Valkey has not expired the keys yet.
- A store trims the owner to the cap, lowest scores first, and removes the trimmed ids from the body hash and the unread set. A notification that is older than the newest `HISTORY_CAP` is skipped as `over_cap`.
- A store sets the Valkey `EXPIRE` of the keys to the TTL (the hash `n` lives longer, as above), so an owner that nobody touches again leaves no key behind.

A client that was away for longer than the TTL therefore sees nothing older, and an owner with more than `HISTORY_CAP` notifications in the TTL period sees the newest ones. Sizing, at about 100 notifications of at most 4 KiB for an active owner, is in [`operations.md`](operations.md#notification-history).

## The progress mark of the consumer

A stream that resumes from a cursor replays the history up to the position that the history consumer has stored, and then goes on from the topic. To know that position the consumer records its progress in `nh:{progress:<group>}` after every round, an idle one included: the committed offset while a polled batch is not committed yet, and the position of the consumer after an empty poll, which passes transaction markers and aborted records. The write is coalesced to one per 100 ms, keeps the maximum, and an unchanged value is rewritten every `HISTORY_PROGRESS_REFRESH` (default 1 second); the key expires after the longer of three times that period and `KAFKA_FETCH_MAX_WAIT` plus that period (one idle round of the consumer waits that long before it writes again), so a stopped consumer reads as a missing mark and a live one never lets it lapse. The group is in the name, so two groups never share a mark. A stream waits for the mark to reach the position of its node for at most `CATCH_UP_STORE_WAIT` (default 3 seconds, longer than the refresh) and then replays up to the mark it read; a missing mark, or one below the memory window, makes the stream `behind` and it goes on live ([streaming protocol](streaming-protocol.md#catching-up-a-notification-client)). **After an operator resets the offsets of the group, delete the key** `nh:{progress:<group>}`: the mark keeps the maximum while writers refresh it, so it would otherwise stay above the reset position ([operations](operations.md#the-catch-up)).

## A rolling deploy

Old pods run the scripts of [ADR 0030](adr/0030-notification-history-is-stored-in-valkey-cluster.md): four keys and the body of codec version 1. New pods keep that body and those four keys as they were, so an old pod reads everything a new pod writes, and a new pod finds what an old pod stored or removed through the reconcile on every call. Three effects remain until the old pods are gone:

- A notification that an old pod stored has **no key**. It is listed, counted and found by `since` without `after`, but it is never returned by `after` (the origin `0` included) or by a stream replay, and `retentionGap` is true while it lives, so the client is told to list from scratch. It ages out within `HISTORY_TTL`, so for up to that long after the rollout every client that reconnects lists again.
- An old pod that trims a tombstone makes the reconcile raise the floor for a key that nobody lost: a spurious but conservative gap.
- An old pod that deletes a notification that is already read changes nothing that the digest covers, so the `ETag` of the state route stays the same although the list changed: a client that revalidates gets a `304` and keeps the deleted one until anything else changes the owner (a notification, a mark or a delete by a new pod, a trim or an expiry). It lasts until the old pods are gone.

No owner needs a migration: an owner that never had an index gets its epoch and `h` 0 on first contact.

## Removal

Deleting a notification keeps a tombstone (its id stays in the sorted set, its body becomes the empty string, and it leaves the unread set) until it expires. The tombstone is what stops a replayed event from bringing the notification back: a replay of an id in the sorted set is a duplicate and changes nothing. Tombstones count toward the cap and expire with the TTL. A replay of an id whose tombstone was trimmed by the cap is `over_cap`, because the trim watermark knows it, and it neither comes back nor evicts a live notification, and a replay older than the TTL is `expired`, so no replay revives a deleted notification. A deleted notification is not listed and not counted, and asking for it again gives the 404 problem.

## Durability

The managed Valkey Cluster runs with AOF and `appendfsync everysec`. After a crash it can lose about one second of the writes it acknowledged. Two kinds of data are affected differently:

- A **user action** (mark one, mark all, delete) is a synchronous write. A crash can undo about one second of them: a notification that was marked read or deleted comes back as it was. The client sees the effect again at its next read and repeats the action.
- A **notification** is replayed from Kafka. The consumer commits its offsets only after the scripts of a batch are acknowledged, and a replay is idempotent, so a notification that Valkey lost is stored again when the offsets are reset or the batch is read again; none is lost while the topic retains the record. After a restore of the cluster, reset the offsets of `HISTORY_CONSUMER_GROUP` to the time of the snapshot ([`operations.md`](operations.md#notification-history)).

## The live unread count

After a change of the history (a stored batch, mark one, mark all, delete) the service writes one record per affected owner to the topic `UNREAD_COUNT_TOPIC`, or to `KAFKA_TOPIC` while that is unset ([ADR 0035](adr/0035-the-unread-counts-have-a-topic-of-their-own.md)): type `notification.unread-count`, `userId` the owner, `data` `{"unread": N}`. Every node reads it like any other event and delivers it to the SSE, WebSocket and GraphQL streams of that owner, by the scoped path of ADR 0025. A client therefore subscribes once and updates its bell:

```text
GET /api/events/stream?types=notification.unread-count&userId=user-42
```

The type must be in `EVENT_TYPES`, as the registry lists it. The counts of one stored batch are published once per owner. The write is best effort: a failure is logged and counted (`notification_history_unread_published_total{outcome="failed"}`) and never fails the operation, and the next change publishes the current count, so a client that wants the exact number reads `unread-count`.

With a topic of its own a count is not replayed. A stream that resumes gets the latest count of its user once, when the node still holds one, and the frame repeats the id of the position the stream has reached ([streaming-protocol.md](streaming-protocol.md#delivery-guarantee)).

## When the history is unavailable

The history never takes delivery down with it:

- `VALKEY_URLS` is optional. Unset or blank, the history is off: no client, no consumer, no history series in the metrics. The routes answer the 503 problem `The notification history is unavailable.`, and `GET /api/notifications/status` reports `state` `degraded` with `databaseReachable` and `consumerRunning` false.
- The client connects on first use. A node starts and serves its streams while Valkey is down.
- A history operation that cannot reach the cluster in `VALKEY_COMMAND_TIMEOUT` (redirections included) answers the same 503 problem. It is safe to retry.
- The consumer pauses without committing its offsets and retries after `KAFKA_RETRY_DELAY`. When Valkey returns, it continues from the committed offsets, so nothing is lost while Kafka still holds the records; an outage longer than the retention of the topic loses the records that Kafka deleted.
- `GET /api/health` has no history probe, so a Valkey outage never removes a node from a load balancer. The history reports its own health on `GET /api/notifications/status`, in the `notification_history_*` metrics and in the alert `NotificationHistoryDown` (warning, after 5 minutes, [runbook](operations.md#notificationhistorydown)).
- The history tasks run in a supervisor of their own. A task that dies is logged and restarted (`notification_history_restarts_total`) and never stops the node.

## Checklist for a producer of a history type

A service whose event should appear in the history of its user does the following. The [producer contract](producer-contract.md) has the rest of the rules.

1. Write the event with a `userId` (the user to notify), the id of the notification as the envelope `id` (retries reuse it) and `occurredAt` as the time of the fact.
2. Put in `data` only identifiers and short values that the CRM needs to write the sentence: a string of at most 256 characters, a number or a boolean, at the top level. No e-mail address, phone number, token, password, recovery code or other secret, even in a member that is not allow-listed: the allow-list is the last guard, not the first.
3. Add the type to [`event-types.yaml`](../event-types.yaml) with `history: { parameters: [..] }` that lists exactly the members to copy, and paste the output of `table` into [`producer-contract.md`](producer-contract.md). A member named like a credential or an address is refused.
4. Ask the operators to add the type to `HISTORY_EVENT_TYPES` and `EVENT_TYPES` (print the values with `cargo run --locked -p xtask --bin event-types -- history-value` and `value`), and to give the gateway the grant for the type.
5. Tell the CRM the type code and the parameters, so that it can render them in `uk` and `en`. A change of a parameter follows the additive rules of the contract; a breaking change is a new type.
