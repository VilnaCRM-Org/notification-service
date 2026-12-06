# 0031. Notification catch-up uses an arrival cursor

Planning decisions: issue #18 (per-user notification catch-up); D1, D2, D4, D7, D8, D9, D12 of `specs/18-notification-catch-up/architecture.md`. Amends [ADR 0025](0025-scoped-subscriptions.md) with the opt-in parameter `notificationCursor` and [ADR 0030](0030-notification-history-is-stored-in-valkey-cluster.md) with the keys `s`, `k` and `n` and the progress key.

## Context

A client that was offline must learn every notification it missed, on REST, on GraphQL and on a stream that resumes, without a duplicate and without a gap. The cursor of [ADR 0030](0030-notification-history-is-stored-in-valkey-cluster.md) is the score of the sorted set: it orders by `occurredAt` and serves browsing, newest first. A late event, whose `occurredAt` is older than a notification the client already holds, gets a score below that client's cursor, so a catch-up in score space would never return it.

## Decision

- **Two orders, one per job (D1).** The list stays newest first by score and its `cursor` is unchanged. The catch-up is oldest first by **arrival**, the order of the Kafka ids of the owner's notifications. A late event has a higher Kafka id than the client's cursor and the next `after` call returns it. A client that wants a time order sorts by `occurredAt`. The history rules still decide what is stored (expired, over the cap, below the trim watermark); what is not stored is not caught up. A mark or a delete does not move a key, so a client learns read state from the digest (D12) and re-lists.
- **The Kafka id is the arrival key (D2).** The key `k` of a notification is `offset + 1` of its record, the id the streams use as event id. The topic has one partition ([ADR 0015](0015-one-topic-one-partition.md)), so `k` is unique and strictly increasing per owner on every node. It needs no counter and no clock, survives a Valkey failover that loses writes, and a live frame knows its cursor from its own id. The consumer stores one owner's group in one atomic script, so keys are stored in increasing order. An overlapping member of the consumer group could store an older key after a newer one; the ingest script detects a key below the highest stored (`h`), raises the floor to `h + 1` and the revision, and every client with a cursor re-lists.
- **The cursor is owner-bound and checked against the store (D4).** The text is `n1.<epoch>.<key>` with the epoch as 16 lower-case hex digits; `0` is the origin. The epoch is a random 64-bit number kept in the owner's hash `n`. A different, absent or expired epoch is `unknown`: another owner's cursor, a forged one and an expired one give the same answer, a fixed 409 text (the problem type `/problems/cursor-unknown`; changed from 410 to 409 on 2026-12-06 by the user decision after Schemathesis) that carries nothing of any owner. The service holds no secret and no key to rotate, and it does not verify the caller: the gateway and IAM authorize and rate-limit, the service filters by `userId`, so the trust model of ADR 0025 is unchanged. A cursor is complete only for the view (`types`, `projectId`) that produced it.
- **Notifications without a key.** What a pod without the index stored has no key. It is listed and found by `since` without `after`, never returned by `after` (the origin included) or by a replay, and the retention gap is true while it lives.
- **The retention floor (D7).** The field `f` is the highest key of a live notification that the cap, the trim, the TTL prune or the reconcile removed. A catch-up from cursor `c` reports a retention gap when `f > c`; the answer still lists what remains.
- **Replay up to `min(W, P)`, then resume (D8).** A stream with `notificationCursor` waits until the progress mark `W` of the consumer reaches the hub position `P` or `CATCH_UP_STORE_WAIT` passes, replays the owner's stored notifications up to `B = min(W, P)`, then resumes the subscription above `B` through the window, Kafka and live path. Every event at or below `B` was committed before the replay and every event above comes from the subscription, so the two sets are disjoint by id. A store that is behind (a missing mark, or `B` below the window floor) is not an unknown cursor: the stream writes the status `behind`, continues live and the client retries; `reset` is for an unknown cursor only.
- **The progress mark (D9).** The consumer records `EventSource::position()` after every round in `nh:{progress:<group>}`, a key that keeps the maximum and expires after three refresh periods.
- **The digest on the state route only (D12).** The revision `r` rises on every change a client can see; `GET /api/notifications/state` returns a strong `ETag` over the epoch, `h`, `f`, `r` and the unread count and answers `304` on a match. The list route carries no `ETag`.

### The single partition

The cursor, the boundary `P` of the stream and the progress mark `W` are positions in one log, so they depend on the partition guard of [ADR 0015](0015-one-topic-one-partition.md) and [ADR 0029](0029-multi-partition-design-and-trigger.md). Multiple partitions would require: keying the producer by `userId` so that one owner stays on one partition, carrying the partition in the cursor (`n1.<epoch>.<partition>.<offset>`), and making the progress mark and the boundary vectors of one position per partition. No code of this change prepares it.

## Consequences

The history gains three keys per owner and one progress key, a reconcile on every script call, and a rolling deploy stays safe because the body and the four old keys keep their meaning (an owner has seven keys now: the four of [ADR 0030](0030-notification-history-is-stored-in-valkey-cluster.md), which names this count in its amendments, and `s`, `k` and `n`). Clients must store `resumeCursor`, tolerate `retentionGap` and re-list on the `409` of the type `/problems/cursor-unknown`. The documentation states the order, the late-event rule and that a cursor is complete only for the view that produced it.

## Alternatives rejected

- **A cursor in score space.** It loses late events.
- **A counter in the ingest script.** It needs a clock floor against a failover and a store lookup for every live frame.
- **A signed cursor.** It needs a secret to rotate.
- **A dedupe set on the stream.** It needs the consumer's progress anyway.
- **A `304` on the list route.** Its page depends on `cursor`, `limit`, `after` and `since`, which the digest does not cover.
