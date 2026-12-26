# 0035. The unread counts have a topic of their own

Planning decisions: issue #53 (the service on the VilnaCRM clusters). Amends [ADR 0013](0013-every-node-reads-kafka-directly.md): with `UNREAD_COUNT_TOPIC` each node reads a third topic. Amends [ADR 0030](0030-notification-history-is-stored-in-valkey-cluster.md): the unread count is written to that topic instead of the event topic, and the store may be reached through a private authority. Follows [ADR 0026](0026-the-kafka-ca-file-is-read-at-every-connection.md) for the certificate file.

## Context

After a change of the history the service writes a record `notification.unread-count`, and every node delivers it to the streams of the user. Until now the record went to the event topic, `notifications`. On the VilnaCRM platform that topic belongs to user-service, and no grant gives a service the right to write to the topic of another one. The platform also names topics `<context>.<stream>.v<major>` and gives this service the prefix `notification.`.

The ids of a stream are the offsets of the event topic, and a client resumes with the last one. The offsets of a second topic cannot be compared with them.

The Valkey of the platform speaks TLS only, with a certificate of a private authority, and the service trusted public roots only.

## Decision

- **An own topic.** `UNREAD_COUNT_TOPIC` names the topic of the counts, `notification.unread-counts.v1` on the platform. The history writes there, with the same envelope, key and acknowledgement as before. Unset, the counts go to `KAFKA_TOPIC` as before, so an existing installation changes nothing. The name must differ from `KAFKA_TOPIC` and `IAM_EVENTS_TOPIC`.
- **A tail of its own.** Every node reads the topic with a second tail into a window of 10 000 counts and 8 MiB. The tail joins no group and commits nothing. A supervisor restarts it after a panic. Readiness does not depend on it: a node without it still delivers every event, and a client can read the count over REST. The gauge `notification_unread_counts_ready` reports it with the readiness rule of the event tail. When the tail has loaded its window, it sends the latest count of each user to the open streams. It sends them one by one and gives the lock of the streams free in between. This takes time for many users and many open streams together, which only a late or restarted tail meets.
- **Only counts of a user.** Any other type, and a count without a user, is dropped, so a record in this topic never reaches a stream that did not ask for the count of its user.
- **A count is no position.** Its frame repeats the id of the position the stream has reached, which is a safe cursor. A client removes duplicates by the `id` of the envelope, as before.
- **The latest count, not every count.** Counts are not replayed. A stream that resumes, or that fell behind and caught up, gets the latest count of its user once, after the replay and before live events.
- **A private authority of Valkey.** `VALKEY_TLS_CA_FILE` names a PEM file that replaces the public roots, for `rediss://` seeds only. The file is read again at every connect and after every failed call. When its content changed, the link gives its connection up, because the client keeps the old authority for its own reconnects; so a renewed authority needs no restart.

## Consequences

The service writes to no topic but its own, and the grant on `notifications` is Read and Describe. A node holds one more Kafka connection and the window. The 8 MiB are the budget for the counted size of the events in it, not for all the memory: the set of users, the list and the encoded frames of a send come on top. Counts and events are no longer in one order; a count is a hint and the next one corrects it, so nothing depends on that order. Two frames of one stream can have the same id, which the [streaming protocol](../streaming-protocol.md#delivery-guarantee) now says.

A resumed client no longer sees old counts one after the other. It gets the latest one the node holds; a user whose last change is not among the newest 10 000 counts gets none and reads `unread-count`.

While nodes with and without the variable run side by side, a count reaches only the streams on nodes that read the topic it was written to. On the platform the variable is set from the first release on, so this concerns other installations only: their clients read the count over REST until every node has restarted.

## Alternatives rejected

- **A grant to write to `notifications`.** It breaks the rule of the platform for one record type, and a mistake of this service could then forge events of every producer.
- **A second id space on the wire.** Every client would have to keep two cursors for a value of which only the latest matters.
- **Sending the count over Valkey pub/sub.** It is a second way of delivery beside Kafka, and it stops when the store stops.
