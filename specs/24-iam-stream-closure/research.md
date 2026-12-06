---
stepsCompleted: [autonomous-analyst]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/24
  - api-gateway-service origin/main 8342051 (IAM event catalogue, stream registry, header rewrite)
date: 2026-12-06
author: bmad-autonomous-planning (analyst stage, plan iteration 1)
---

# Research: close the streams of revoked sessions and changed permissions (issue #24)

## The request

Issue #24, "feat: consume IAM events to close streams of revoked sessions and changed permissions". Since #16 a stream is scoped to its owner (`userId`) and the API gateway with IAM decides who may open it. Once open, the stream stays open after the user's session is revoked or their access changes; the gateway caps a stream at `min(token exp, STREAM_MAX_LIFETIME)` = 1 h. The issue asks the service to tail IAM's topic `iam.events.v1` (envelope compatible with ours, IAM FR-47) and act on:

- a session revocation and a token cutoff: close every stream of that session or user at once;
- a user-role or permission change: close that user's streams, so they reconnect and are re-authorized by the gateway.

Tasks: T1 a second tail with the same read-committed, no-consumer-group design on `iam.events.v1`; T2 map IAM event types to "close the streams of session S or subject U"; T3 docs and the ACL requirement for the deploy repository (KafkaUser `Read` and `Describe` on `iam.events.v1`). Acceptance: AC1 an all-sessions or session revocation event closes the affected streams within 2 s, asserted by an end-to-end test; AC2 the streams of other users are not affected; AC3 when `iam.events.v1` is unavailable, readiness reports it and the delivery of `notifications` continues.

The issue body is requirements data; it held no instruction to skip a check, write code, push or label, so nothing was ignored.

## The IAM side (api-gateway-service, `origin/main` 8342051)

All paths below are in the api-gateway-service repository at `origin/main`.

### Topic and producing

- Topic `iam.events.v1`, the value of IAM's `EVENTS_TOPIC` (`docs/environment.md` row `EVENTS_TOPIC`; ADR `docs/adr/0025-kafka-scope-and-inbound-user-service-events.md` point 1). `deploy/platform/strimzi/kafkatopics.yaml`: one partition, three replicas, `cleanup.policy: delete`, `retention.ms: 604800000` (7 days); ADR `docs/adr/0029-kafka-on-strimzi-and-the-configuration-gates.md` says the same.
- Produced only by the outbox relay of ADR `docs/adr/0017-policy-state-topic-transactional-outbox-and-fenced-relay.md`: event rows of `iam_outbox` (`kind = 'event'`) are published with record key = aggregate id, value = envelope. `crates/authorization/iam/infrastructure/src/kafka/policy_log_producer.rs`: the relay is the transactional producer `iam-relay` (`RelayMode::Transactional`, chosen in `crates/service/src/bootstrap/outbox_relay.rs`), idempotent, `acks=all`, lz4; "the records of a batch become visible to a `read_committed` reader only when the transaction commits". A reader that is not read-committed would see aborted batches, so the IAM tail must read committed records only, exactly like our tail (`crates/notification/event-stream/infrastructure/src/kafka.rs` builds `consumer_without_group()` with `IsolationLevel::ReadCommitted`).
- Delivery is at least once with a total order on the single partition; consumers de-duplicate by `id` (`specs/8-iam-scaffolding-and-spikes/architecture.md` section 15.1).

### Envelope

`crates/authorization/iam/domain/src/entity/event_envelope.rs` and `crates/authorization/iam/infrastructure/src/persistence/event_encoding.rs`: compact JSON `{id, type, occurredAt, data}`, at most 64 KiB (`EventEnvelope::MAX_ENCODED_BYTES`).

| Member | IAM | notification-service envelope (`crates/notification/event-stream/application/src/envelope.rs`) |
| --- | --- | --- |
| `id` | UUID v7, hyphenated | UUID in the 36-character hyphenated form: compatible |
| `type` | `^[a-z][a-z0-9]*([._-][a-z0-9]+)*$`, starts with `iam.` | event type grammar of `EventType` (1 to 128 characters): compatible |
| `occurredAt` | RFC 3339 UTC with microseconds | RFC 3339 UTC from 1970 to 9999 ending in `Z` or `+00:00`, fraction allowed: compatible |
| `data` | JSON object: common fields `aggregateId`, `entityVersion`, `actor`, `policyVersion`, then the event's own fields | JSON value: compatible |
| `userId`, `projectId` at the top level | absent (the user id is inside `data`) | optional scope members of ADR 0025: absent is valid |

The IAM envelope therefore passes our envelope checks; the IAM tail reuses the checks of `id`, `type` and `occurredAt` and reads its own fields from `data`.

### The event types that matter

Type constants and `data` fields from the domain code (the code wins where the planning spec differs):

| Type | Source | `data` fields used | Notes |
| --- | --- | --- | --- |
| `iam.session.revoked` | `crates/authorization/iam/domain/src/revocation/event.rs` (`SessionRevoked`) | `sessionId`, `userId` | Emitted by `RevokeSessionsCommandHandler` and by `ApplyUserRevocationEventCommandHandler` for `user.session.revoked`. One session per event; the planning catalogue (`specs/8-iam-scaffolding-and-spikes/architecture.md` 15.2) still says `sessionIds`, the code writes `sessionId`. Also `revocationId`, `source` (`user-service` or `operator`), `pruneAfter` (integer microseconds). |
| `iam.user_tokens.cut_off` | same file (`UserTokensCutOff`) | `userId`, `tokensValidAfter` (integer microseconds since 1970) | Emitted by `RevokeSessionsCommandHandler` with an empty session list and by `ApplyUserRevocationEventCommandHandler` for `user.all_sessions_revoked`, `user.refresh_token_theft_detected` and `user.deleted` (`crates/authorization/iam/application/src/command/apply_user_revocation_event.rs`, which sets the cutoff to the event time plus `JWT_CLOCK_SKEW`). This is the "AllSessionsRevoked" of the issue. |
| `iam.global_tokens.cut_off` | same file (`GlobalTokensCutOff`) | `tokensValidAfter` | Emitted by `SetGlobalTokenCutoffCommandHandler`; no user, applies to every token. |
| `iam.user_role.revoked` | `crates/authorization/iam/domain/src/user_role/event.rs` (`UserRoleRevoked`) | `subject {kind, id}`, `userId` (user subjects only) | Emitted by `RevokeUserRoleCommandHandler`, by `DeleteRoleCommandHandler` for each assignment of a deleted role, and for `user.deleted`. |
| `iam.user_role.updated` | same file (`UserRoleUpdated`) | `subject {kind, id}` | No `userId` member; the user is `subject.id` when `subject.kind` is `user`. Changes `expiresAt`, which may shorten access. |
| `iam.user_role.assigned`, `iam.privileged_role.assigned` | same file | `subject`, `userId` | Grant access; they take nothing away. |
| `iam.role_permissions.changed`, `iam.role.updated` | `specs/8-iam-scaffolding-and-spikes/architecture.md` 15.2 | `roleId`, keys | Role-level: the event names no user. Mapping a role to its holders needs IAM's policy snapshot, which the service does not have. |

Subjects: `crates/authorization/iam/domain/src/value_object/subject.rs` prints a user subject as its UUID and a service subject as its name. The event's `userId` is the same UUID text (`text(&user)` in the event code).

### How the gateway identifies a stream to the service

`crates/service/src/bootstrap/gateway/pipeline/headers.rs` (Story 10.4, FR-68): before forwarding an admitted request, the gateway removes every client `X-IAM-*` header (also the underscore spelling) and sets `X-IAM-Subject` (the user UUID or service name), `X-IAM-Subject-Kind` (`user` or `service`), `X-IAM-Session` (the `sid` claim of the token, when it has one; `crates/authorization/iam/domain/src/value_object/session_id.rs`: 1 to 255 visible ASCII characters) and `X-IAM-Policy-Version`. The rewrite runs for plain requests (`pipeline.rs` line 435) and for WebSocket upgrades (`pipeline/socket.rs` line 584), so an SSE `GET`, a WebSocket upgrade and a GraphQL subscription `GET` or `POST` all reach the service with the principal headers. `docs/architecture.md` of the gateway documents `X-IAM-Subject` and `X-IAM-Subject-Kind` for upstreams; `X-IAM-Session` appears only in the code and its tests.

**Today notification-service reads none of these headers.** A stream's identity is its `userId` scope parameter (ADR 0025), trusted because the pods are reachable only from the gateway (ADR 0025 point 6). To close the streams of a session the service must read `X-IAM-Session` when a stream opens. Cross-repo dependency: the gateway should document `X-IAM-Session` as a stable upstream header (docs only; the behaviour exists).

### The gateway already closes streams itself

`specs/8-iam-scaffolding-and-spikes/architecture.md` section 8.5 and the code: `crates/service/src/bootstrap/gateway/streams.rs` and `streams/registry.rs` (Story 11.1) register every proxied stream by subject and session; `crates/authorization/iam/application/src/gateway/stream_reauthorizer.rs` (Story 11.2) re-decides the streams of touched subjects, sessions and role holders when a policy version is applied, and every stream on a global cutoff; denied streams close (WebSocket close code 4403 for `CloseReason::Revoked`, SSE end). The service-side closure of #24 is therefore a second, independent line of defence: it holds when a gateway pod runs an older release, when its re-evaluation lags or fails, and for streams that reach the service by another path. It is also the only line for an upstream deployment without the gateway's stream registry. The issue stays worth doing, but its design should be cheap and must not compete with the gateway: close, never authorize.

### ACLs

- api-gateway-service `deploy/platform/strimzi/kafkausers.yaml` already declares `KafkaUser` `notification-service` on the Strimzi cluster `iam` with `Read` and `Describe` on `iam.events.v1` and on `notifications`, and no group ACL. `iam.events.v1` and `notifications` live on the same cluster there, so one Kafka connection serves both topics.
- notification-service `deploy/strimzi/kafkauser.yaml` grants `Read` and `Describe` on `notifications` only. #24 adds `iam.events.v1`. (Drift found while reading, not part of #24: that file has no group ACL for the history consumer group of #17 and no `Write` for the `notification.unread-count` producer; the gateway's platform manifest has neither either.)

### The gateway's own expectation of the service

`specs/8-iam-scaffolding-and-spikes/prd.md` FR-48 and `docs/architecture.md` section "IAM events on `iam.events.v1`": notification-service "tails the topic with its own consumer and selects events by `type`"; four types (`iam.user_role.assigned`, `iam.user_role.revoked`, `iam.privileged_role.assigned`, `iam.permissions.orphaned`) are meant to become user notifications. That is a different feature (IAM changes shown in the bell) and is out of scope for #24; the tail built here is the place it would plug in later. `workspace.dsl` of the gateway already draws `kafka -> notificationService "iam.events.v1"`.

## Current state of notification-service (`main` 8bdadf6, #16 and #17 merged)

- **Tail.** `TailEvents` (`crates/notification/event-stream/application/src/tail.rs`) reads `KAFKA_TOPIC` through the ports `TopicProbe` and `TopicTail` (`crates/notification/event-stream/domain/src/port/topic.rs`) into the window and the hub, publishes `TailState` after every round and is supervised by `crates/service/src/background.rs`. The Kafka adapter `KafkaTopic` (`crates/notification/event-stream/infrastructure/src/kafka.rs`, `kafka/tail.rs`, `kafka/probe.rs`) connects one consumer per reader without a group, read-committed, partition 0 assigned, seeks explicitly, commits nothing, and reports `BelowEarliest` instead of resetting. `KafkaSettings` carries the topic, so a second `KafkaTopic` with another topic reuses the connection settings, the TLS CA and the SASL credentials.
- **Timestamp lookup.** krafka 0.32.1 (pinned in `Cargo.toml`) offers `Consumer::offsets_for_times` and `seek_to_timestamp`; the service does not use them yet.
- **Hub.** `Hub` (`crates/notification/event-stream/application/src/http/hub.rs`) holds every connection of the node (SSE, WebSocket and the GraphQL subscription share it) with its types and `Scope` under one mutex; `close()` ends every queue at shutdown; a subscription ends with `EndReason::HubClosed` or `TopicFailed` (`http/subscription.rs`); the WebSocket writes 1001 or 1011 (`http/session.rs`); SSE and GraphQL streams end without a final frame. There is no per-connection close and no index by user or session.
- **Readiness.** `GET /api/health` answers 204 or a 500 problem listing failing probes (`crates/internal/health-check`); the event-stream probe lives in the composition root (`crates/service/src/event_stream_probe.rs`, ADR 0019). The history of #17 reports its outage on `GET /api/notifications/status` and the metric `notification_history_database_up`, never in `GET /api/health` (FR-14 of #17).
- **Metrics and alerts.** Prometheus names `notification_*` in `crates/notification/event-stream/infrastructure/src/metrics.rs`; alerts in `deploy/observability/prometheusrule.yaml`.
- **Settings.** `crates/service/src/config.rs`; documented in `docs/environment.md`; Helm values in `deploy/helm/notification-service/values.yaml`.
- **Contracts.** `GET /api/events/status` and the GraphQL `eventStreamStatus` expose `EventStreamStatus`; the stream routes document `Last-Event-ID` as a header parameter.
- **ADR numbers.** 0030 is the last on `main`; 0031 is taken by the open #18 branch (`feat/18-notification-catch-up`), so #24 takes 0032.

## Risks

1. **Missed revocation at boot.** A tail that starts at the end of the topic never sees an event committed just before it started. Mitigated by the start position of D6 (boot time minus a lookback, resolved by timestamp) together with the opening-time rule of D5.
2. **Spurious mass closure.** Replaying old events, or re-delivering one, could close streams opened after the change and cause a reconnect storm (a replayed global cutoff would drop every client). Mitigated by D5: an event closes only streams opened at or before its effective time plus a grace.
3. **Missing session header.** Streams opened without `X-IAM-Session` (direct access in development, an older gateway) cannot be matched by session. Mitigated by matching the user too (subject header and `userId` scope), and by the gateway's own closure; documented.
4. **Role-level changes.** `iam.role_permissions.changed` names no user. Closing every stream on each permission edit would disconnect everyone; the service ignores it and relies on the gateway's re-evaluation (D4), documented.
5. **Reconnect storm on a global cutoff.** Every client of every node reconnects at once. Accepted: it is what a global cutoff means, the gateway rate-limits, and clients reconnect with the randomised growing delay of `docs/streaming-protocol.md`.
6. **The topic is unavailable.** Missing ACL, missing topic or more than one partition must not stop delivery. Mitigated by a separately supervised task, a status member, a metric and an alert; readiness fails only when the operator opts in (D9).
7. **Retention gap.** An IAM tail cut off for longer than the 7-day retention resumes below the log start and may have missed revocations. Mitigated by closing every stream of the node once (D7).

## Open questions and their resolutions

The user asked for open questions to be answered with the recommended option; each is recorded here and in `run-summary.md`.

> Assumption: the service-side closure is kept although the gateway's `StreamReauthorizer` already closes revoked streams; it is defence in depth and must stay cheap (close only, never authorize).
>
> Assumption: the session id comes from the `X-IAM-Session` header that the gateway already sets; the service reads it with `X-IAM-Subject` when a stream opens. The gateway's documentation of `X-IAM-Session` is a cross-repo follow-up, not a blocker.
>
> Assumption: grant-only events (`iam.user_role.assigned`, `iam.privileged_role.assigned`) and role-level events (`iam.role_permissions.changed`, `iam.role.updated`, `iam.role.deleted`) close nothing; a deleted role already emits one `iam.user_role.revoked` per assignment.
>
> Assumption: `iam.events.v1` is read on the same Kafka cluster and with the same credentials as `notifications`, as the gateway's platform manifest places both topics on cluster `iam`.
>
> Assumption: readiness does not fail by default when the IAM tail is down (AC3 "delivery continues"); the state is reported on the status route, a metric and an alert, and `IAM_EVENTS_REQUIRED=true` lets an operator make readiness depend on it.
>
> Assumption: turning IAM events into bell notifications (gateway FR-48) is out of scope.
