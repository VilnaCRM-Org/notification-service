---
stepsCompleted: [autonomous-create-prd, autonomous-revise-prd-self-check, design-review-1]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/24
  - specs/24-iam-stream-closure/research.md
  - specs/24-iam-stream-closure/product-brief.md
date: 2026-12-06
author: bmad-autonomous-planning (create-prd stage, plan iteration 1)
---

# PRD: close the streams of revoked sessions and changed permissions (issue #24)

Notation: `T1` to `T3` are the tasks of issue #24 in order (second tail, event mapping, docs and ACL); `AC1` to `AC3` its acceptance criteria in order (2 s closure asserted end to end, other users unaffected, readiness reports an unavailable topic while delivery continues). `D<n>` are the decisions of `architecture.md`. Paths prefixed `gateway:` are in the api-gateway-service repository at `origin/main` 8342051. The requirements assume that #18 (PR #52, the notification catch-up) merges before #24 is implemented: a catch-up stream is a stream like any other here.

## Executive Summary

Every node of notification-service tails IAM's topic `iam.events.v1` with a second reader built like its event tail: no consumer group, partition 0 assigned, read-committed, explicit seeks, nothing committed. When a stream opens, the node records who opened it: the subject and the session that the API gateway sets in `X-IAM-Subject` and `X-IAM-Session`, the `userId` scope of the stream and the time it opened. The IAM tail maps a session revocation to "close the streams of session S", a user token cutoff or a revoked or changed role assignment to "close the streams of user U", and a global token cutoff to "close every stream", and the hub ends those streams on all three transports at once, so the client reconnects and the gateway decides again. An event closes only streams opened at or before its effective time plus a grace, which lets the tail start at boot from a lookback window without closing healthy streams. The IAM tail is supervised apart from delivery: when the topic is missing or refused, events keep flowing and the state is reported on the status route, a metric and an alert. The gateway already re-evaluates its own proxied streams (gateway Story 11.2); this is the service's own, independent line.

## Functional Requirements

- **FR-1 (T1).** When `IAM_EVENTS_ENABLED` is `true` (default), each node reads `IAM_EVENTS_TOPIC` (default `iam.events.v1`) with a consumer of its own that joins no consumer group, is assigned partition 0, reads committed records only, seeks to positions it chooses, commits nothing and never resets its offset by itself (D1, D2). It uses the bootstrap servers, security protocol, SASL credentials, CA file, client id and timeouts of the event tail. With `IAM_EVENTS_ENABLED=false` no IAM reader is built and nothing of this PRD applies except FR-10 (`state` `disabled`).
- **FR-2 (T1).** The first position of the IAM tail is the earliest offset whose record timestamp is at or after the boot instant of the process minus `IAM_EVENTS_LOOKBACK` (default 15 minutes); when no record is that new, the end of the topic; the lookup happens at the first successful connection, whenever that is, but always for the boot instant. After that the tail keeps its position across reconnects, so no record between two reads is skipped (D6).
- **FR-3 (T1, T2).** A record is accepted when it has a value of at most 65 536 bytes that is a JSON object with the members `id`, `type`, `occurredAt` and `data` under the rules of the service's envelope for the first three (hyphenated UUID, event type grammar, RFC 3339 UTC) and an object for `data`, and when `type` starts with `iam.`. Any other record is rejected with a fixed reason, counted and logged without its value, and closes nothing (D3).
- **FR-4 (T2).** Accepted records map to closures by `type` (D4):

  | `type` | Target | Effective time `E` |
  | --- | --- | --- |
  | `iam.session.revoked` | streams whose session is `data.sessionId` | `occurredAt` |
  | `iam.user_tokens.cut_off` | streams of user `data.userId` | the later of `data.tokensValidAfter` (microseconds since 1970) and `occurredAt` |
  | `iam.global_tokens.cut_off` | every stream of the node | the later of `data.tokensValidAfter` and `occurredAt` |
  | `iam.user_role.revoked` | streams of user `data.subject.id` when `data.subject.kind` is `user` | `occurredAt` |
  | `iam.user_role.updated` | streams of user `data.subject.id` when `data.subject.kind` is `user` | `occurredAt` |
  | any other `iam.` type (among them `iam.user_role.assigned`, `iam.privileged_role.assigned`, `iam.role_permissions.changed`, `iam.role.updated`, `iam.role.deleted`, `iam.permissions.orphaned`, `iam.policy.resynced`, `iam.bulk_operation.completed`), or a role event with a `service` subject | nothing; counted as `ignored` | – |

  A mapped type whose needed field is missing or malformed is rejected (`invalid data`), closes nothing and never widens to more streams. A cutoff's `tokensValidAfter` may lie before its `occurredAt` (a cutoff that IAM applies for a late user-service event is that event's time plus `JWT_CLOCK_SKEW`); the later of the two is taken, because the gateway enforces the cutoff only from its commit on. `iam.user_role.updated` closes on every change of the expiry, an extension included; an assignment that expires by time emits no event and closes nothing here.
- **FR-5 (T2).** When a stream opens on SSE, WebSocket or the GraphQL subscription and is admitted by the hub, the node records with it: the subject, from `X-IAM-Subject` when `X-IAM-Subject-Kind` is `user`; the session, from `X-IAM-Session`; its `userId` scope; and the instant it opened, from the `Clock` port. A header value that is not 1 to 255 visible ASCII characters is treated as absent, counted in `notification_iam_identity_headers_invalid_total{header}` and never refuses the stream (D8).
- **FR-6 (T2).** A stream belongs to user U when its subject or its `userId` scope equals U byte for byte, and to session S when its session equals S byte for byte. A closure ends exactly the streams of its target whose opening instant is at or before `E + IAM_CLOSE_GRACE` (default 30 s); streams opened later stay open (D5).
- **FR-7 (AC1).** A closed stream stops at once, without the frames still queued for it: an SSE response and a GraphQL subscription stream end without a final frame and without `complete`, and a WebSocket gets the close frame 1008 with an empty reason. A closed stream is marked revoked for good: it is never re-armed, a subscribe on it changes nothing, and every phase of it (start, the wait for the window, a window or Kafka replay page, the live phase, and the wait for the progress mark and every page of a catch-up replay of #18) ends it with the revoked end before doing any more work. The client reconnects through the gateway with its last id (`Last-Event-ID` or `lastEventId`) and, for a catch-up stream, its last `notificationCursor`, as after any other end that is resumed; the gateway authorizes the new stream again (D10).
- **FR-8 (AC2).** A closure never ends, delays or changes a stream outside its target; the other streams receive their events without a gap or a duplicate.
- **FR-9 (T1).** When the IAM tail's position is below the log start of the topic (it was cut off for longer than the retention), the node closes every stream opened before that moment once, counts the closure with reason `gap`, logs it at `warn`, and continues from the log start (D7).
- **FR-10 (AC3).** `GET /api/events/status` and the GraphQL field `eventStreamStatus` gain the member `iamEvents` with `state` (`disabled`, `starting`, `running` or `down`), `reason` (a fixed text or `null`), `position`, `endOffset` and `lag` (decimal strings or `null`), `rejectedRecords` and `closedStreams` (decimal strings); no identifier of a user or session appears (D9).
- **FR-11 (AC3).** AC3's "readiness reports it" is read as: by default `GET /api/health` keeps answering 204 and the status route, the metric and the alert report the outage; with the opt-in below the health route fails too. ADR 0032 and the pull-request body record this reading. `GET /api/health` does not depend on the IAM tail by default. With `IAM_EVENTS_REQUIRED=true` the probe `iam_events` (failure message `IAM event stream is not ready`) joins it and fails while `iamEvents.state` is not `running` or the tail's last successful read is older than `EVENT_TAIL_STALE_AFTER` (D9).
- **FR-12.** Metrics: `notification_iam_events_in_total{outcome}` with `applied`, `ignored`, `rejected`; `notification_iam_streams_closed_total{reason}` with `session`, `user`, `global`, `gap`; `notification_iam_events_tail_up` (1 or 0); `notification_iam_events_lag`; `notification_iam_close_duration_seconds`, the time from reading a record to the end of the last stream it closed; `notification_iam_events_restarts_total`, the restarts of the IAM task after a panic; `notification_iam_identity_headers_invalid_total{header}` with `subject`, `subject_kind`, `session`. Labels hold only these fixed values (D11).
- **FR-13 (T3).** Settings, validated by `service check-config` and at start: `IAM_EVENTS_ENABLED` (boolean, `true`), `IAM_EVENTS_TOPIC` (Kafka topic grammar of `KAFKA_TOPIC`, different from `KAFKA_TOPIC`, `iam.events.v1`), `IAM_EVENTS_LOOKBACK` (`0s` to `7d`, `15m`, at least `IAM_CLOSE_GRACE`), `IAM_CLOSE_GRACE` (`0s` to `10m`, `30s`), `IAM_EVENTS_REQUIRED` (boolean, `false`) (D12).
- **FR-14 (T3).** The Helm chart passes the five settings, and its `values.schema.json` (which refuses unknown keys) admits and checks the new `iamEvents` keys; `deploy/strimzi/kafkauser.yaml` grants `Read` and `Describe` on `iam.events.v1`; the alert `NotificationIamEventsDown` is added to `deploy/observability/prometheusrule.yaml` and to the chart's `templates/prometheusrule.yaml.txt`; `deploy/observability/grafana-dashboard.json` gains the IAM panels; the compose stacks and the test stacks create the topic; `docs/deployment.md` states the ACL requirement for the deploy repository, names the cluster that holds `iam.events.v1` (`iam` in the gateway's platform manifest) and the single owner of the `KafkaUser` `notification-service` there (D13).
- **FR-15 (T3).** Documentation: ADR 0032, `docs/streaming-protocol.md` (the gateway headers, the new end of a stream, the close code 1008 among the codes after which a client reconnects, and the resume after it with the last id or the catch-up cursor), `docs/environment.md`, `docs/deployment.md`, `docs/operations.md` (outage, panic restarts, retention gap, reconnect wave of a global cutoff, and why the position may stand still and the lag may look high: a read-committed reader does not pass an open transaction of the relay, which may stay open up to IAM's `KAFKA_TRANSACTION_TIMEOUT` (10 s), and the lag against the high watermark counts aborted records and transaction markers), `docs/architecture.md`, `docs/adr/README.md`, `README.md` where it lists dependencies, and `workspace.dsl` (D14).
- **FR-16.** The OpenAPI document lists `X-IAM-Subject`, `X-IAM-Subject-Kind` and `X-IAM-Session` as optional header parameters of the three stream routes and of `/api/graphql`, described as set by the API gateway; the status schemas gain `iamEvents` (D15).
- **FR-17.** Each applied record writes one `info` log entry `iam event applied` with its `type`, its offset and the number of streams closed; no subject, session or user id is logged, labelled or returned.

## Non-Functional Requirements

- **NFR-1 (AC1).** From the commit of a mapped IAM record to the end of every affected stream on a node whose IAM tail is running: at most 2 s, asserted end to end on SSE, WebSocket and GraphQL with the default `KAFKA_FETCH_MAX_WAIT` (500 ms). Applying one session or user closure to the hub touches only the index entries of its target, whatever the number of registered connections (asserted with a counting fake, not with a wall clock); the target of 50 ms for a global closure with `MAX_SUBSCRIBERS` connections is measured by an `#[ignore]` benchmark run by hand, recorded as evidence and not a gate.
- **NFR-2 (AC3).** Delivery does not depend on the IAM tail: its failure, a panic in its task (the task is restarted after `KAFKA_RETRY_DELAY` from its last position), a missing topic, a refused ACL or more than one partition never stops the event tail, the hub, the history or the HTTP server, and never fails `GET /api/health` unless `IAM_EVENTS_REQUIRED=true`.
- **NFR-3.** Security: only records of `IAM_EVENTS_TOPIC` with an `iam.` type can close streams; nothing from `KAFKA_TOPIC` can; unknown types and malformed records close nothing; a closure only ends streams, never opens, grants or widens one; the principal headers are trusted under ADR 0025 point 6 (pods reachable only from the gateway) and are never logged.
- **NFR-4.** Idempotency and order: applying a record twice ends nothing more than applying it once, except streams opened between the two that are still inside `E + IAM_CLOSE_GRACE`; records are applied in offset order, one at a time; every closure is monotone (an assignment never reopens a stream).
- **NFR-5.** Bounds: one fetch of at most 500 records and 1 MiB, values of at most 64 KiB, an index entry per stream and per distinct user or session of open streams, a closure in time proportional to the streams it ends (a global cutoff to all streams), every Kafka call inside the existing time limits.
- **NFR-6.** The repository bars hold and are never lowered: 100 % line and function coverage, zero surviving mutants on the diff, zero clippy, complexity, architecture and unused-dependency findings.
- **NFR-7.** Layer and context boundaries hold (`make.architecture`); the change stays inside the `event-stream` context and the composition root; `architecture.toml` is not changed.
- **NFR-8.** Both contract snapshots change additively only; `make.openapi_diff` and `make.graphql_diff` report no breaking change.
- **NFR-9.** No file of `protected-config.toml` changes.
- **NFR-10.** Observability: an operator can tell from the status route, the metrics and the alert whether the IAM tail runs, how far behind it is and how many streams it closed, and why it is down, without reading logs.

## Product Scope

In scope: FR-1 to FR-17. Out of scope: authorizing streams, token checks, bell notifications from IAM events (gateway FR-48), role-level permission changes (`iam.role_permissions.changed`, `iam.role.updated`), closures on the time-based expiry of an assignment (IAM emits no event for it), a separate Kafka cluster for IAM, rate limiting of reconnects, listing `X-IAM-Session` in the gateway's upstream header contract (a cross-repo follow-up; the gateway's `docs/operations.md` already names it among the principal headers).

## Traceability

| Issue item | Requirements |
| --- | --- |
| T1 second tail, read-committed, no group | FR-1, FR-2, FR-9, NFR-2, NFR-5 |
| T2 map IAM types to session or subject closures | FR-3, FR-4, FR-5, FR-6, FR-7, FR-17, NFR-3, NFR-4 |
| T3 docs and ACL for the deploy repository | FR-13, FR-14, FR-15, FR-16 |
| AC1 closure within 2 s, end to end | FR-7, NFR-1 |
| AC2 other users unaffected | FR-6, FR-8 |
| AC3 readiness reports, delivery continues | FR-10, FR-11, FR-12, NFR-2, NFR-10 |
| Boot gap, no missed revocation | FR-2, FR-6, FR-9 |
| Contracts and protected files | FR-16, NFR-8, NFR-9 |
