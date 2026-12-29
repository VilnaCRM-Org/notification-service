# Architecture decision records

These records explain why the structure of the service is what it is. Each one has the same parts: the context that forced a decision, the decision, and its consequences. Each names the planning decisions it summarises, so a reader can trace a record back to its planning bundle. Records 0001 to 0012 come from the template (`AD-nn` are its core architecture decisions, `DD-nn` its delivery decisions); the records 0013 to 0020 and 0023 are the decisions of the event stream and of the removal of PostgreSQL and of SQS and name the design decisions (`Dn`) and the requirements (`FR-n`, `NFR-n`) of the bundle `specs/4-realtime-event-delivery-hub/`; record 0026 is the decision of the private certificate authority of the Kafka connection; record 0021 is the decision of the GraphQL subscription and names the protocol choices (`P1` to `P20`) and the requirements of the bundle `specs/8-graphql-subscriptions-over-sse/`, and record 0022 the decision of that bundle to put every route in the OpenAPI document. The [architecture overview](../architecture.md) shows how the decisions fit together.

| Record | Title | Planning decisions |
| --- | --- | --- |
| [0001](0001-workspace-and-layers.md) | Workspace and layers | AD-01, AD-02 |
| [0002](0002-architecture-gate.md) | Architecture gate | AD-03, AD-25 |
| [0003](0003-error-model.md) | Error model | AD-06 |
| [0004](0004-configuration.md) | Configuration | AD-07 |
| [0005](0005-persistence-and-migrations.md) | Persistence and migrations (superseded by [0020](0020-postgresql-is-removed.md)) | AD-08, AD-20 |
| [0006](0006-health-and-liveness.md) | Health and liveness (amended by [0022](0022-every-route-in-the-openapi-document.md) and [0023](0023-sqs-is-removed.md)) | AD-11, AD-12 |
| [0007](0007-api-contracts.md) | API contracts (amended by [0021](0021-graphql-subscriptions-over-server-sent-events.md) and [0022](0022-every-route-in-the-openapi-document.md)) | AD-16, AD-17, AD-18, AD-19, DD-10 |
| [0008](0008-tests-coverage-mutation.md) | Tests, coverage and mutation | AD-23, AD-24, DD-09 |
| [0009](0009-make-execution-model.md) | Make execution model | DD-01, DD-02 |
| [0010](0010-workflow-layout.md) | Workflow layout | DD-08, DD-13 |
| [0011](0011-release-flow.md) | Release flow | DD-11, DD-12 |
| [0012](0012-container-images.md) | Container images | DD-19, DD-20 |
| [0013](0013-every-node-reads-kafka-directly.md) | Every node reads Kafka directly (amended by [0035](0035-the-unread-counts-have-a-topic-of-their-own.md), [0030](0030-notification-history-is-stored-in-valkey-cluster.md) and [0032](0032-streams-are-closed-on-iam-revocation-events.md), which adds a second topic, `iam.events.v1`) | D1, FR-17, FR-22, NFR-12 |
| [0014](0014-no-election-lock-or-link-between-nodes.md) | No election, no lock, no link between nodes (amended by [0030](0030-notification-history-is-stored-in-valkey-cluster.md)) | D1, FR-22, NFR-7 |
| [0015](0015-one-topic-one-partition.md) | One topic, one partition | D2, D3, FR-12, FR-15, FR-17 |
| [0016](0016-krafka-pinned-behind-a-port.md) | krafka pinned behind a port, rdkafka as the alternative | D9, FR-30, NFR-19 |
| [0017](0017-at-least-once-with-client-side-deduplication.md) | At least once, client-side deduplication | D4, D8, FR-18, FR-23, NFR-8 |
| [0018](0018-sqs-stays.md) | SQS stays (superseded by [0023](0023-sqs-is-removed.md)) | D11, FR-29 |
| [0019](0019-readiness-follows-the-freshness-of-the-tail.md) | Readiness follows the freshness of the tail (amended by [0023](0023-sqs-is-removed.md) and [0029](0029-multi-partition-design-and-trigger.md)) | design brief 3.7, FR-20, NFR-5, NFR-6 |
| [0020](0020-postgresql-is-removed.md) | PostgreSQL is removed (amended by [0023](0023-sqs-is-removed.md); superseded for the notification history by [0030](0030-notification-history-is-stored-in-valkey-cluster.md)) | D10, FR-31, FR-32, FR-33, FR-34 |
| [0021](0021-graphql-subscriptions-over-server-sent-events.md) | GraphQL subscriptions over Server-Sent Events (amended by [0022](0022-every-route-in-the-openapi-document.md), [0025](0025-scoped-subscriptions.md) and [0030](0030-notification-history-is-stored-in-valkey-cluster.md)) | P1 to P20, FR-1 to FR-21, NFR-3, NFR-5, NFR-7, NFR-8 |
| [0022](0022-every-route-in-the-openapi-document.md) | Every route in the OpenAPI document | maintainer decisions of 2026-11-17 and M5 of 2026-11-21, FR-26 to FR-29, NFR-13, NFR-16, NFR-17, NFR-20 |
| [0023](0023-sqs-is-removed.md) | SQS is removed | owner decision of 2026-11-22, D11 reversed, FR-29 |
| [0024](0024-producer-contract-and-event-type-registry.md) | Producer contract and event type registry | issue #22, scope design shared with issue #16 |
| [0025](0025-scoped-subscriptions.md) | Scoped subscriptions (amends [0021](0021-graphql-subscriptions-over-server-sent-events.md); amended by [0031](0031-notification-catch-up-uses-an-arrival-cursor.md) and [0032](0032-streams-are-closed-on-iam-revocation-events.md), which reads the gateway's principal headers) | issue #16, owner decisions on gateway authorization |
| [0026](0026-the-kafka-ca-file-is-read-at-every-connection.md) | The Kafka CA file is read at every connection | issue 19 |
| [0027](0027-metrics-tracing-and-alerts-as-code.md) | Metrics, tracing and alerts as code | issue 21 |
| [0028](0028-the-service-is-deployed-with-a-helm-chart.md) | The service is deployed with a Helm chart (amended by [0034](0034-the-service-runs-on-the-library-chart.md)) | issue 27 |
| [0029](0029-multi-partition-design-and-trigger.md) | The partition guard, and the design for more than one partition (amends [0019](0019-readiness-follows-the-freshness-of-the-tail.md)) | issue #23 |
| [0030](0030-notification-history-is-stored-in-valkey-cluster.md) | The notification history is stored in a Valkey Cluster (amended by [0035](0035-the-unread-counts-have-a-topic-of-their-own.md), [0031](0031-notification-catch-up-uses-an-arrival-cursor.md); supersedes [0020](0020-postgresql-is-removed.md) for the history; amends [0013](0013-every-node-reads-kafka-directly.md), [0014](0014-no-election-lock-or-link-between-nodes.md) and [0021](0021-graphql-subscriptions-over-server-sent-events.md)) | issue #17, owner decisions of 2026-12-02, D1, D2, D8, D12, D14, D17, D18, D20, D21, D22, FR-13, FR-14, FR-17, NFR-1 |
| [0031](0031-notification-catch-up-uses-an-arrival-cursor.md) | Notification catch-up uses an arrival cursor (amends [0025](0025-scoped-subscriptions.md) and [0030](0030-notification-history-is-stored-in-valkey-cluster.md)) | issue #18, D1, D2, D4, D7, D8, D9, D12 |
| [0032](0032-streams-are-closed-on-iam-revocation-events.md) | Streams are closed on IAM revocation events (amends [0013](0013-every-node-reads-kafka-directly.md) and [0025](0025-scoped-subscriptions.md)) | issue #24, D1 to D10 |
| [0033](0033-org-wide-end-to-end-suite.md) | The org-wide end-to-end suite (builds on [0025](0025-scoped-subscriptions.md) and [0026](0026-the-kafka-ca-file-is-read-at-every-connection.md)) | issue #25, D1 to D27 |
| [0034](0034-the-service-runs-on-the-library-chart.md) | The service runs on the library chart of the platform (amends [0028](0028-the-service-is-deployed-with-a-helm-chart.md)) | issue #53, stories S17.1 to S17.10 |
| [0035](0035-the-unread-counts-have-a-topic-of-their-own.md) | The unread counts have a topic of their own (amends [0013](0013-every-node-reads-kafka-directly.md) and [0030](0030-notification-history-is-stored-in-valkey-cluster.md)) | issue #53 |
| [0036](0036-the-log-is-safe-to-read.md) | The log is safe to read (takes over ADR 0020 of the template) | issue #53 |

A service keeps its own records in this directory next to the twelve of the template, as this one does from 0013 on. To add one, copy the form of an existing record, number it with the next free four-digit prefix and add a row to the table above. A superseded record stays as history: its title and first line name the record that replaces it. An amended record is not rewritten either: the record that amends it names the changed sentence, and the table above marks the amended record.
