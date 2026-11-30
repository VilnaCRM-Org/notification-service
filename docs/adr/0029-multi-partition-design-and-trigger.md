# 0029. The partition guard, and the design for more than one partition

Planning decisions: issue #23 (capacity on the target platform and the one-partition ceiling), which extends [ADR 0015](0015-one-topic-one-partition.md) and amends [ADR 0019](0019-readiness-follows-the-freshness-of-the-tail.md) in one sentence.

## Context

[ADR 0015](0015-one-topic-one-partition.md) fixes the topic at one partition so that the offset is one total order and the cursor is one number. The price is a ceiling: one partition is read by one consumer per node, so adding nodes adds subscribers and never event rate. The only measurement of that ceiling is a run on one vCPU of a laptop (`docs/load-testing.md`, "Capacity on one vCPU"): a fan-out p99 of 43 ms at 9 000 events per second, 86 ms at 18 000 and 165 ms at 27 000. The measurement on the target platform is pending (`docs/load-testing.md`, "Target-platform baseline").

Two things follow. An organization-wide bus will grow, and somebody will add partitions to the topic to scale producers. Until now a node did not notice that: it kept reading partition 0, and the events of the other partitions were lost silently until the node restarted. And the day to build the multi-partition design must be chosen by a number, not by a feeling.

## Decision

**Guard.** A node reads the partition count at start and then every 10 seconds (`TailEvents::PARTITIONS_CHECK_EVERY`). Its readers cache the metadata for at most 5 seconds (`METADATA_MAX_AGE`, five minutes by default in the client), so a partition added to the topic is found within about 15 seconds. A count other than one is the topic fault `partition-count`: a node that has not started stays `starting`, and a node that has started fails the readiness probe of `GET /api/health` with the cause `the topic must have exactly one partition, it has N`. Both write `event topic invalid` with the fields `topic` and `partitions`. A started node keeps serving what it reads from partition 0 and does not leave the load balancer's view on its own: the probe fails on every node at once, which is the intended signal, because the service is degraded for every client. One partition again clears the fault (`event topic valid again`). This amends [ADR 0019](0019-readiness-follows-the-freshness-of-the-tail.md), whose start-up fault could not occur on a started node.

**Trigger.** Work on the design below starts when the rate of events written to the topic, sustained, is above half of the ceiling of one node, and is planned to finish before it reaches 80%. The ceiling is the highest event rate at which the fan-out p99 stays below 100 ms on the target platform; it comes from the capacity run (`.github/workflows/capacity.yml`) and is recorded in `docs/load-testing.md`. Sustained means: the mean over 15 minutes is above 50% of the ceiling on three days of a rolling week. The rate is read from the broker (the Strimzi metric `kafka_server_brokertopicmetrics_messagesin_total` of the topic), which needs no change of the service. A rate above 80% pages.

**Design.** Not built; the decision is its shape, so that a later change follows it:

- *Topic.* The existing topic is grown in place. Partition 0 keeps its offsets, so every cursor a client holds stays valid; producers choose the partition by key and need no change.
- *Cursor.* The cursor is a set of pairs, one per partition, such as `0:1204,1:988`: for each partition, "every offset up to this one was seen". A partition that is absent counts as 0. A cursor of one number, as today, means `0:n`, so clients that never saw a second partition resume unchanged. The `id` of an event on the wire is the cursor of the connection after the event, so a client keeps the last `id` it got and any node understands it. The order of events across partitions is not defined; within a partition it is the order of the offsets.
- *Replay.* A resume reads, for each partition, the offsets above its entry of the cursor, within the replay window and the replay cap of that partition; `BelowEarliest` is reported per partition, and the client gets the oldest retained events of that partition, never a skip without a log entry.
- *Tail and window.* One consumer assigned every partition, with a position and a watermark pair per partition; the memory window keeps a floor per partition. A node is ready when every partition reached its start goal, and its readiness probe ages the catch-up time of the slowest partition.
- *Guard.* The check becomes "the partition count equals the number the node knows" (`KAFKA_PARTITIONS`, default 1), so growing the topic is a rollout in two steps: first every node runs the version that reads all partitions with the count unchanged, then the partitions are added and the setting raised. Nodes of the old version stay protected by the guard of this record, which fails their readiness.

## Consequences

An operator who adds a partition by mistake sees the readiness of every node fail within about 15 seconds and the log entry names the topic and the count, instead of losing events silently. The cost is one metadata request per node every 10 seconds, and a metadata refresh every 5 seconds on each of the three readers of a node.

The trigger turns the one-partition decision from a hope into a review date: the ceiling is measured, the rate is on a dashboard, and the design is waiting for a rate and not for an incident. The design costs a change of the wire id (compatible for one partition), of the replay and of the tail, and loses the single total order across event types; a client that needs an order across partitions must order by `occurredAt` itself.

Alternatives rejected: a topic per event type (a subscription to several types would need one cursor per topic and the guard would have no single topic to check), a service-minted cursor (it would need a single writer, [ADR 0014](0014-no-election-lock-or-link-between-nodes.md)), and bigger nodes only (it moves the ceiling by a constant and keeps the silent loss).
