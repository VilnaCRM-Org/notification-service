# Notification history

The service keeps a per-user history of notifications, so that a client that was away still sees what it missed. A notification is made from an event that other services write to the Kafka topic: the service reads the topic in a consumer group, stores the events of the configured types that are scoped to one user, and serves them back over REST and GraphQL, newest first, with an exact unread count. After every change it writes the new unread count to the topic as an event, so that the open streams of the owner update without polling. The decisions are in [ADR 0030](adr/0030-notification-history-is-stored-in-valkey-cluster.md); the delivery path of events does not depend on any of this.

## Contents

- [The notification](#the-notification)
- [What is stored](#what-is-stored)
- [The operations](#the-operations)
- [The owner parameter and its trust model](#the-owner-parameter-and-its-trust-model)
- [Pages and the cursor](#pages-and-the-cursor)
- [Retention](#retention)
- [Removal](#removal)
- [The live unread count](#the-live-unread-count)
- [When the history is unavailable](#when-the-history-is-unavailable)
- [Checklist for a producer of a history type](#checklist-for-a-producer-of-a-history-type)

## The notification

One notification has five members:

| Member | Meaning |
| --- | --- |
| `id` | the `id` of the event that made it, a UUID in the 36-character hyphenated form |
| `type` | the stable type code: the `type` of the event, for example `order.paid` |
| `occurredAt` | when the event occurred, RFC 3339 in UTC |
| `read` | whether the owner marked it read |
| `parameters` | a JSON object with the allow-listed members of the event `data` |

The service renders no sentence. The CRM turns `type` and `parameters` into text in the language of the user, so the history is the same for every language.

```json
{"id": "0b0a5d5e-2d34-4a53-8e1d-6f5f6f1c8a10", "type": "order.paid", "occurredAt": "2026-12-01T10:00:00Z", "read": false, "parameters": {"orderId": "A-1043", "amount": 25}}
```

## What is stored

The history stores nothing until `HISTORY_EVENT_TYPES` names a type. A record becomes a notification when all of these hold:

1. it is a valid envelope ([producer contract](producer-contract.md));
2. it carries a `userId`: an event without a scope, or with a `projectId` only, is for no single owner and is not stored;
3. its `type` is listed in `HISTORY_EVENT_TYPES`;
4. it is not older than the retention period;
5. the notification is not stored already (a replayed or duplicate event changes nothing).

The `projectId` is not stored. The type `notification.unread-count`, which the service writes itself, is never stored, so the service cannot feed itself.

Only the members of `data` that the entry of the type lists are copied into `parameters`, and only when the value is a string of at most 256 characters, a number or a boolean. Everything else of `data` is dropped. An entry is `<type>` (no parameters) or `<type>:<member>+<member>`, for example `HISTORY_EVENT_TYPES=order.paid:orderId+amount,user.created`. A record is skipped and counted, never stored, when its parameters exceed 4096 bytes, when a copied string holds a control character other than tab, line feed and carriage return, or when PostgreSQL refuses the row as data. The reasons are the label `reason` of `notification_history_skipped_total` ([operations.md](operations.md#metrics)): `not_scoped`, `type_not_stored`, `invalid`, `too_large`, `expired` and `duplicate`.

The registry [`event-types.yaml`](../event-types.yaml) records the same list under `history.parameters`, and `make check-event-types` fails when a configured value differs from it or names a member that looks like a credential or an address.

## The operations

Every operation takes the required parameter `userId` and acts on the notifications of that owner only.

| Operation | REST | GraphQL | Answer |
| --- | --- | --- | --- |
| List a page | `GET /api/notifications?userId=&cursor=&limit=` | `notifications(userId, cursor, limit)` | `{"items": [..], "nextCursor": "1043"}` |
| Count the unread | `GET /api/notifications/unread-count?userId=` | `unreadNotificationCount(userId)` | `{"unread": 2}` |
| Mark one read | `PUT /api/notifications/{id}/read?userId=` | `markNotificationRead(id, userId)` | 204 |
| Mark all read | `POST /api/notifications/mark-all-read?userId=` | `markAllNotificationsRead(userId)` | 204 |
| Delete one | `DELETE /api/notifications/{id}?userId=` | `deleteNotification(id, userId)` | 204 |
| Status of the history | `GET /api/notifications/status` | none | `{"state": "ready", "databaseReachable": true, "consumerRunning": true}` |

`consumerRunning` becomes true when a consumer round has succeeded (an empty poll counts) and is false again after a failed round or a restart, so it never flips back to true on a retry alone.

The unread count is exact: it counts the notifications of the owner that are not read and not deleted. Marking a notification that is read already succeeds, so a client may repeat the call.

An id that does not exist, belongs to another owner or is deleted gives the same 404 problem, `The notification was not found.`, byte for byte, so the answer tells nobody whether an id exists for somebody else. A missing or malformed `userId`, `cursor`, `limit` or `id` is a 422 problem with one violation named after the parameter, which never echoes the value. A repeated parameter is a 400 problem. The history routes and the other routes share the problem types of [the architecture overview](architecture.md#error-model).

## The owner parameter and its trust model

The owner of a notification is the `userId` of its event: 1 to 128 characters of `A-Za-z0-9._:-`, the same grammar as the scoped subscriptions ([ADR 0025](adr/0025-scoped-subscriptions.md)). The service reads no token and has no user session: it trusts the `userId` that the request states. The API gateway with IAM must authorize that the caller may act as that `userId` and only then proxy the request, exactly as it does for a subscription, and the pods must be reachable from the gateway only ([`SECURITY.md`](../SECURITY.md)). A client that reaches a pod directly reads, marks and deletes the notifications of any user. The frontend passes the id of its signed-in user, and the gateway rejects a request in which that id is not the caller's.

## Pages and the cursor

A page holds `items`, newest first, and `nextCursor`, which is `null` on the last page. `limit` is 1 to 100 and defaults to 30. The cursor is opaque to a client: pass the `nextCursor` of the last page as `cursor` to read the next one. It is a position in the insertion order, not an offset, so a notification that arrives between two requests does not shift the pages and no notification is listed twice. The pages together hold every stored, not deleted notification of the owner exactly once.

A client that opened after an absence lists from the first page until `nextCursor` is `null`; it sees each missed notification of a stored type once, from the retention window. This is the list operation of the history, not the catch-up of the event stream: a stream resumes from the topic with `Last-Event-ID` ([streaming protocol](streaming-protocol.md)) and is bounded by the retention of the topic.

## Retention

A notification is kept for `HISTORY_RETENTION_DAYS` (default 90, 1 to 3650), counted from its `occurredAt`. A record older than the period is skipped when it arrives, so a replay of an old topic never brings back an expired notification. Every `HISTORY_SWEEP_INTERVAL` (default 1 hour, at least 1 minute), and once at start-up, the node deletes the rows older than the period, at most `HISTORY_SWEEP_BATCH` (default 1000) rows in one statement, and repeats the statement, with a pause of 100 ms, until one deletes fewer. Deleted notifications are removed with them. Every node runs the sweep; the statements are idempotent. The variables are in [`environment.md`](environment.md), and the runbook for a change of the period is in [`operations.md`](operations.md#notification-history).

## Removal

Deleting a notification keeps a tombstone (the row is marked deleted and its parameters are cleared) until it expires. The tombstone is what stops a replayed event from bringing the notification back. A deleted notification is not listed and not counted, and asking for it again gives the 404 problem. No operation removes a tombstone before its retention ends.

## The live unread count

After a change of the history (a stored batch, mark one, mark all, delete) the service writes one record per affected owner to the topic `KAFKA_TOPIC`: type `notification.unread-count`, `userId` the owner, `data` `{"unread": N}`. Every node reads it like any other event and delivers it to the SSE, WebSocket and GraphQL streams of that owner, by the scoped path of ADR 0025. A client therefore subscribes once and updates its bell:

```text
GET /api/events/stream?types=notification.unread-count&userId=user-42
```

The type must be in `EVENT_TYPES`, as the registry lists it. The counts of one stored batch are published once per owner. The write is best effort: a failure is logged and counted (`notification_history_unread_published_total{outcome="failed"}`) and never fails the operation, and the next change publishes the current count, so a client that wants the exact number reads `unread-count`.

## When the history is unavailable

The history never takes delivery down with it:

- `DATABASE_URL` is optional. Unset or blank, the history is off: no pool, no consumer, no sweep, no history series in the metrics. The routes answer the 503 problem `The notification history is unavailable.`, and `GET /api/notifications/status` reports `state` `degraded` with `databaseReachable` and `consumerRunning` false.
- The pool is lazy. A node starts and serves its streams while PostgreSQL is down.
- A history operation that cannot reach the database in `DATABASE_ACQUIRE_TIMEOUT` answers the same 503 problem. It is safe to retry.
- The consumer pauses without committing its offsets and retries after `KAFKA_RETRY_DELAY`. When the database returns, it continues from the committed offsets, so nothing is lost while Kafka still holds the records; an outage longer than the retention of the topic loses the records that Kafka deleted.
- `GET /api/health` has no history probe, so a database outage never removes a node from a load balancer. The history reports its own health on `GET /api/notifications/status`, in the `notification_history_*` metrics and in the alert `NotificationHistoryDown` (warning, after 5 minutes, [runbook](operations.md#notificationhistorydown)).
- The history tasks run in a supervisor of their own. A task that dies is logged and restarted (`notification_history_restarts_total`) and never stops the node.

## Checklist for a producer of a history type

A service whose event should appear in the history of its user does the following. The [producer contract](producer-contract.md) has the rest of the rules.

1. Write the event with a `userId` (the user to notify), the id of the notification as the envelope `id` (retries reuse it) and `occurredAt` as the time of the fact.
2. Put in `data` only identifiers and short values that the CRM needs to write the sentence: a string of at most 256 characters, a number or a boolean, at the top level. No e-mail address, phone number, token, password, recovery code or other secret, even in a member that is not allow-listed: the allow-list is the last guard, not the first.
3. Add the type to [`event-types.yaml`](../event-types.yaml) with `history: { parameters: [..] }` that lists exactly the members to copy, and paste the output of `table` into [`producer-contract.md`](producer-contract.md). A member named like a credential or an address is refused.
4. Ask the operators to add the type to `HISTORY_EVENT_TYPES` and `EVENT_TYPES` (print the values with `cargo run --locked -p xtask --bin event-types -- history-value` and `value`), and to give the gateway the grant for the type.
5. Tell the CRM the type code and the parameters, so that it can render them in `uk` and `en`. A change of a parameter follows the additive rules of the contract; a breaking change is a new type.
