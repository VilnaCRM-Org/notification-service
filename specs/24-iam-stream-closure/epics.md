---
stepsCompleted: [autonomous-create-epics-stories, autonomous-revise-epics-self-check, design-review-1]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/24
  - specs/24-iam-stream-closure/prd.md
  - specs/24-iam-stream-closure/architecture.md
date: 2026-12-06
author: bmad-autonomous-planning (create-epics-stories stage, plan iteration 1)
---

# Epics and Stories: close the streams of revoked sessions and changed permissions (issue #24)

This file cuts `architecture.md` into stories and adds no component. `FR-<n>` and `NFR-<n>` are the requirements of `prd.md`; `D<n>` are the decisions of `architecture.md`. The stories build on `main` after #18 (PR #52, the notification catch-up) merged, on top of 8bdadf6 (#16 scoped subscriptions and #17 history merged); the branch is rebased onto that `main` before story 1.1 starts. They are written against the post-#18 code: `CatchUpFeed` in `http/catch_up.rs`, the reworked `http/subscription.rs` and ADR 0031 on `main`. The event tail, the hub, the three transports, the catch-up and the history stay as built unless a story changes them.

**How the stories run.** A story is ready when the stories of its `Depends on` line are done. Stories that share a wave run only the DB-free targets of `## Constraints` part (b) of `architecture.md`. A serialized verify step after each wave runs `make.integration_tests`, `make.tests_with_coverage` and `make.e2e_tests`, which start the brokers and the Valkey Cluster through `ensure-deps`; `make.setup_test_db` and `make.sqlx_prepare` are not available (capability absent) and are reported as skipped.

**Rules for every story.**

- Every story carries its own tests to the repository bar: 100 % line and function coverage of its code, both sides of every bound, every error branch asserted, every awaited call of a test inside `tokio::time::timeout`, paused tokio time wherever a timer is involved. A port method arrives in the story that implements it, with its fake and its adapter; no story leaves a stub.
- No `#[allow]`, `#[mutants::skip]`, `#[coverage(off)]`, coverage or mutation exclusion, lowered bar or protected edit. If a gate seems to need one, the story stops with an escalation that names the file and the gate.
- A story that changes a route, a header parameter, a GraphQL type or a description regenerates both snapshots in its own commit (`make.generate_openapi_spec`, `make.generate_graphql_spec`) and runs `make.openapi_diff` and `make.graphql_diff`, which must report no breaking change.
- A story never logs, labels or returns a subject, a session id, a user id or a record value (FR-17, NFR-3).
- Kafka tests use a topic of their own per test or scenario and never delete a shared topic.

**Waves.**

| Wave | Stories |
| --- | --- |
| 1 | 1.1, 2.1, 3.2 |
| 2 | 2.2, 3.4 |
| 3 | 2.3, 3.1 |
| 4 | 3.3 |
| 5 | 4.1 |
| 6 | 4.2, 4.3 |
| 7 | 5.1, 5.2, 5.3 |
| 8 | 6.1 |

> Assumption: stories of one wave touch disjoint files. Wave 1: 1.1 the ADR files; 2.1 new value objects of `event-stream-domain` and its `lib.rs`; 3.2 `port/topic.rs`, `kafka/probe.rs` and the topic fakes of `tests/support`. Wave 2: 2.2 `http/hub.rs`, `http/subscription.rs`, `http/catch_up.rs` and the `lib.rs` of `event-stream-application`; 3.4 `port/metrics.rs` and `lib.rs` of the domain and `metrics.rs` of the infrastructure. Wave 3: 2.3 the handlers, `session.rs`, the GraphQL subscription field, the GraphQL handler of the composition root and the snapshots; 3.1 the new module `iam` of the application and `envelope.rs`. Wave 5: 4.1 `config.rs`, the env files, the compose files and `docs/environment.md`. Wave 6: 4.2 the composition root, the status DTO, `health-check-domain` and the snapshots; 4.3 `deploy/` and `docs/deployment.md`. Wave 7: 5.1 `tests/e2e` and `features/`; 5.2 `docs/` other than `environment.md` and `deployment.md`, `README.md` and `workspace.dsl`; 5.3 `tests/Load/results/` only.

## Epic 1: Decision

### Story 1.1: ADR 0032 records the closure of streams on IAM events

As a maintainer, I want the decisions written down, so that reviewers know why the service closes streams the gateway also closes, which events it acts on and how it starts without missing a revocation.

**Acceptance Criteria:**

- **Given** 0031 is the last record on `main` once #18 merged, **When** `docs/adr/0032-streams-are-closed-on-iam-revocation-events.md` is written, **Then** it states D1 to D10, names the gateway's `StreamReauthorizer` (Story 11.2) as the first line and this as the second, cites the IAM sources of the event types, says why role-level events, grants and the other ignored types of D4 close nothing, and records the reading of AC3: by default `GET /api/health` stays 204 and the status route, the metric and the alert report the outage; with `IAM_EVENTS_REQUIRED=true` the health route fails too.
- **Given** ADR 0013 and ADR 0025, **When** the ADR is read, **Then** it says it amends ADR 0013 (each node reads `notifications` and `iam.events.v1`) and ADR 0025 (the service reads the gateway's principal headers, under the trust rule of point 6), and the rows of 0013 and 0025 in `docs/adr/README.md` name the amendment.
- **Given** `docs/adr/README.md`, **When** the row for 0032 is added, **Then** `make lint-repo docs-check` passes and no link is broken.

**Tests:** documentation only; `make.docs_check` and the Markdown lint.

**Depends on:** none

## Epic 2: The identity and the end of a stream

### Story 2.1: Value objects of the closure

As a developer, I want the closure and the identity of a stream as pure domain types, so that the matching rule is tested once and used by the hub.

**Acceptance Criteria:**

- **Given** a text, **When** `PrincipalText::new` reads it, **Then** 1 to 255 visible ASCII characters are accepted and the empty text, 256 characters, a space, a control and a non-ASCII character are refused.
- **Given** a `StreamIdentity { subject, session, opened_at }` and a scope with or without `userId`, **When** `Closure::applies_to(identity, scope, grace)` is asked, **Then** `Session(S)` matches only an equal session, `User(U)` matches an equal subject or an equal `userId` scope, `All` matches every identity, each only when `opened_at <= effective + grace` (D5).
- **Given** `opened_at` equal to `effective + grace`, one millisecond before and one after, and a grace of zero, **When** the rule is evaluated, **Then** the first two match and the third does not.

**Tests:** unit tests on every bound and every target; property test that `All` with an infinite effective time matches every identity; mutation run on the comparison.

**Depends on:** none

### Story 2.2: The hub registers identities and closes streams

As a node, I want the hub to find and end the streams of a session or a user in one step, so that a revocation reaches every transport at once.

**Acceptance Criteria:**

- **Given** `Hub::register(types, scope, identity)`, **When** a subscriber is admitted, **Then** its id is indexed under its subject, its `userId` scope and its session, and a dropped subscriber leaves no index entry.
- **Given** subscribers of two users and three sessions, **When** `close_streams(Closure::Session(S))` runs, **Then** exactly the subscribers of S are marked revoked and end with `EndReason::Revoked`, their queued frames are dropped, the count of subscribers falls by their number once each transport has ended (dropped its subscription), and the others receive the next event without gap or duplicate (FR-6, FR-8).
- **Given** a revoked subscriber, **When** its queue ended and the live step would re-arm it, or a command subscribes it to more types, **Then** `Subscriber::resume` answers `HubError::Revoked` and `Subscriber::subscribe` indexes nothing, so it never receives another frame (D10).
- **Given** a subscription revoked at each step, **When** the step runs (`start`, `wait_ahead`, `page` over the window, `kafka_page`, `live`, and while it is behind the hub), **Then** the step checks the flag first and returns `EndReason::Revoked` without another read.
- **Given** a `CatchUpFeed` of #18 whose subscription is revoked while it waits for the progress mark or between two replay pages, **When** it steps, **Then** it ends with `FeedEnd::Subscription(EndReason::Revoked)`, reads no further page and queues no `CatchUp` signal.
- **Given** a `User(U)` closure, **When** it runs, **Then** subscribers whose subject or scope is U end and no other; **Given** `All`, **Then** every subscriber opened by `effective + grace` ends.
- **Given** `MAX_SUBSCRIBERS` registered subscribers, **When** a session or user closure runs, **Then** it touches only the index entries of its target, counted by a counting fake (NFR-1); the 50 ms target of a global closure is measured by an `#[ignore]` benchmark run by hand and recorded in the pull-request body, not asserted in CI.
- **Given** the trait `StreamCloser`, defined in this story in `http/hub.rs` next to the hub that implements it, **When** the IAM tail of story 3.3 is built, **Then** it depends on the trait and on its fake in `tests/support`, added here.

**Tests:** unit tests of the indices, isolation and dropped frames; tests that revoke during a window replay, a Kafka replay, a wait ahead, while behind, live, during the mark wait and between two pages of a catch-up replay; a test that `resume` and `subscribe` refuse a revoked entry; a concurrency test of a closure racing `register` and a drop under the mutex; the counting test of the index touches; mutation on the index maintenance and on every revoked check.

**Depends on:** 2.1

### Story 2.3: The transports read the gateway headers and end revoked streams

As a client behind the gateway, I want my stream to end in the resumable way when my access is revoked, so that I reconnect and the gateway decides again.

**Acceptance Criteria:**

- **Given** an SSE, WebSocket or GraphQL subscription request with `X-IAM-Subject`, `X-IAM-Subject-Kind: user` and `X-IAM-Session`, **When** the stream is admitted, **Then** the hub receives that identity with the opening instant of the `Clock`; with kind `service` the subject is not kept; a missing value is absent; an invalid value is absent, counted in `notification_iam_identity_headers_invalid_total{header}`, and the stream still opens (D8).
- **Given** a revoked SSE stream or GraphQL subscription, **When** its step returns `EndReason::Revoked`, **Then** the body ends without a final frame and without `complete`; **Given** a revoked WebSocket, **Then** it receives the close frame 1008 with an empty reason (D10); a catch-up stream that ends revoked writes the same end, not the 1000 of a reset nor the 1011 of an unreadable store.
- **Given** the OpenAPI document, **When** the snapshots are regenerated, **Then** the three headers are optional header parameters of the three stream routes and of `/api/graphql` with the description of D15, and `make.openapi_diff` reports an additive change only.

**Tests:** application tests of each transport with a fake clock and a closure, a plain and a catch-up stream each; a test of the invalid-header counter per header; GraphQL handler test that the headers travel through the link like `Last-Event-ID`; contract tests; Schemathesis accepts arbitrary header values.

**Depends on:** 2.2, 3.4

## Epic 3: The IAM tail

### Story 3.1: Record checks and the mapping of IAM types

As a node, I want each IAM record turned into a closure, an ignore or a reject, so that only known revocations end streams.

**Acceptance Criteria:**

- **Given** the envelope checks of `envelope.rs`, **When** they are extracted into a function used by both tails, **Then** the event tail's behaviour and tests are unchanged.
- **Given** a record, **When** `parse_iam_record` reads it, **Then** every reason of D3 is returned for its case (missing value, more than 65 536 bytes, shape, id, type, a type without the `iam.` prefix, invalid data) and nothing closes.
- **Given** each row of the table of FR-4, **When** a valid record of that type is read, **Then** the closure has the target and the effective time of the row (`tokensValidAfter` read as microseconds since 1970, and for both cutoffs the later of it and `occurredAt`); a missing or malformed `sessionId`, `userId`, `subject`, `kind` or `tokensValidAfter` is `invalid data`; a `service` subject, a grant, each ignored type named in D4 (`iam.role.deleted`, `iam.permissions.orphaned`, `iam.policy.resynced`, `iam.bulk_operation.completed` among them) and an unknown `iam.` type are `ignored` (D4).
- **Given** a user or global cutoff whose `tokensValidAfter` lies before its `occurredAt` (a late user-service event), **When** it is mapped, **Then** the effective time is `occurredAt`; with `tokensValidAfter` after `occurredAt` (the 2 s `CUTOFF_MARGIN`) it is `tokensValidAfter` (D5).
- **Given** the complexity bars (cognitive complexity 8, 50 lines per function), **When** the mapping is written, **Then** it dispatches on `type` to one small function per mapped type (session, user cutoff, global cutoff, user role), each reading only its own fields.

**Tests:** table-driven unit tests over every type and every malformed field, with samples copied from the field layout of `gateway:crates/authorization/iam/infrastructure/src/persistence/event_encoding.rs`; both sides of the cutoff comparison; property test that no input outside the table yields a closure; mutation on every arm.

**Depends on:** 2.1

### Story 3.2: Looking up an offset by time

As the IAM tail, I want the first offset at or after an instant, so that I can start at the boot instant minus the lookback.

**Acceptance Criteria:**

- **Given** `TopicProbe::offset_at(time)`, **When** the Kafka probe answers it through `offsets_for_times` on partition 0 inside the request time limit, **Then** it returns the first offset whose timestamp is at or after `time`, `None` when no record is that new, and the port's errors for an unreachable broker, a missing topic and a security refusal.
- **Given** the fakes of `tests/support`, **When** they implement the method, **Then** the event tail's tests are unchanged.

**Tests:** integration tests against the brokers: before the first record, between two records, after the last, an empty topic, a missing topic; unit tests of the error mapping.

**Depends on:** none

### Story 3.3: `TailIamEvents`

As a node, I want a supervised loop that reads the IAM topic from the right place and applies closures in order, so that no revocation in the boot gap or an outage is missed.

**Acceptance Criteria:**

- **Given** a boot instant `B` and a probe that fails twice then answers, **When** the tail connects, **Then** it looks up `B - lookback` (not the time of the connection), starts there, or at the end when the answer is `None` (D6).
- **Given** a running tail, **When** a read fails and a later one succeeds, **Then** it continues from its last position; no record is skipped or applied twice in one life.
- **Given** a read that reports `BelowEarliest`, **When** the tail handles it, **Then** it closes every stream with reason `gap` once, logs `warn` and continues from the log start (D7).
- **Given** a batch with a rejected record, an ignored one and two closures, **When** it is applied, **Then** the closures reach the `StreamCloser` in offset order with the grace, the counters move, and `IamTailState` is published after the round with `state`, `reason`, position, end offset and last read (D9).
- **Given** a topic with two partitions, **When** the check runs, **Then** the fault is reported and partition 0 is still read.

**Tests:** unit tests on fakes with paused time; mutation on position handling; a test that the tail never calls any method of the event tail's publisher.

**Depends on:** 2.2, 3.1, 3.2

### Story 3.4: IAM metrics

As an operator, I want metrics of the IAM tail, so that I can alert on it.

**Acceptance Criteria:**

- **Given** the port `IamMetrics` and `NoIamMetrics`, **When** the Prometheus registry implements it, **Then** `/metrics` exposes the seven families of FR-12 (the restarts counter and the invalid-header counter included) with only their fixed label values, and the close duration uses the buckets of the fan-out histogram.

**Tests:** exposition tests of each family, label set and initial value; a test that no label value comes from a record.

**Depends on:** none

## Epic 4: Wiring and deployment

### Story 4.1: Settings and the topic in the stacks

As an operator, I want the five settings validated and the topic present locally, so that a misconfiguration fails at start and the stacks work out of the box.

**Acceptance Criteria:**

- **Given** the five settings of FR-13, **When** `service check-config` and `serve` parse them, **Then** defaults apply, every bound is refused with a message naming the variable, `IAM_EVENTS_TOPIC` equal to `KAFKA_TOPIC` and a lookback below the grace are refused.
- **Given** the parsed settings, **When** the configuration builds the `IamSettings` of story 3.3 (lookback, grace, the 65 536-byte bound) and the flags `enabled` and `required`, **Then** unit tests assert the built values, so no setting is dead before story 4.2 wires them.
- **Given** `.env`, `.env.test`, `docker-compose.yml` and the load-test override, **When** the stack starts, **Then** `iam.events.v1` exists with one partition next to `notifications`.
- **Given** rule 5 of `scripts/check-docs.sh` (every variable read by the code, the compose files or the env files has a row in `docs/environment.md`), **When** the five variables are added, **Then** `docs/environment.md` gains their five rows in this story and `make docs-check` passes.

**Tests:** config unit tests for every bound and refusal and for the built `IamSettings`; `make check-requirements` and `make docs-check` pass; the protected Bats tests are unchanged and pass.

**Depends on:** 3.3

### Story 4.2: The composition root runs the IAM tail and reports it

As an operator, I want the IAM tail running beside delivery and visible in the status, so that its outage is reported while events keep flowing.

**Acceptance Criteria:**

- **Given** `IAM_EVENTS_ENABLED=true`, **When** a node serves, **Then** it takes `B` once, builds the second `KafkaTopic`, runs `TailIamEvents` as a separate supervised task with the hub as `StreamCloser`, and stops it before the hub closes at shutdown.
- **Given** the IAM task fails, panics or the topic is missing, **When** the node runs, **Then** the event tail, the history and the HTTP server keep running and `GET /api/health` stays 204 (NFR-2).
- **Given** the IAM task panics, **When** the supervisor sees it, **Then** it logs and counts the restart in `notification_iam_events_restarts_total`, publishes `state` `down` with the reason `the IAM tail failed`, sets `notification_iam_events_tail_up` to 0, and starts the task again after `KAFKA_RETRY_DELAY` with the same `B` and from the last applied position, without a second boot lookup (D9).
- **Given** `GET /api/events/status` and `eventStreamStatus`, **When** they answer, **Then** `iamEvents` shows the state of D9 (`disabled` when the feature is off), and the snapshots are regenerated with an additive change only.
- **Given** `IAM_EVENTS_REQUIRED=true`, **When** the IAM tail is down or stale beyond `EVENT_TAIL_STALE_AFTER`, **Then** `GET /api/health` answers 500 listing `iam_events` with `IAM event stream is not ready`.

**Tests:** bootstrap and background tests with fakes (failure isolation, shutdown order; a panicking task restarted under paused time from its last position with the same `B`, its state, `tail_up` and restart count); status DTO and GraphQL tests; probe tests both ways; contract diff.

**Depends on:** 2.3, 3.4, 4.1

### Story 4.3: Chart, KafkaUser and alert

As a platform operator, I want the deployment artefacts to carry the new requirement, so that the service can read the IAM topic in the cluster.

**Acceptance Criteria:**

- **Given** `deploy/strimzi/kafkauser.yaml`, **When** it is updated, **Then** it grants `Read` and `Describe` on `iam.events.v1` (literal) besides `notifications`, and its comment says so.
- **Given** the Helm chart, **When** `values.yaml` gains `iamEvents.enabled`, `.topic`, `.lookback`, `.closeGrace` and `.required`, **Then** the ConfigMap passes the five settings and the chart tests cover defaults and overrides.
- **Given** `values.schema.json` with `additionalProperties: false`, **When** the object `iamEvents` is added with the type and bounds of each key, **Then** chart tests (and `ci/full-values.yaml`) render a valid override and the schema refuses an unknown key and a value out of range.
- **Given** `deploy/observability/prometheusrule.yaml` and the chart's `templates/prometheusrule.yaml.txt`, **When** the alert `NotificationIamEventsDown` is added to both, **Then** the observability tests under `deploy/observability/tests` cover it firing and resolving and `tests/prometheusrule_test.yaml` covers the rendered rule.
- **Given** `deploy/observability/grafana-dashboard.json`, **When** it is updated, **Then** it has panels for `notification_iam_events_tail_up`, the lag, the closures by reason and the records by outcome.
- **Given** `docs/deployment.md`, **When** it is updated, **Then** it states the `Read` and `Describe` ACL on `iam.events.v1` and no group ACL; names the Strimzi cluster that holds `iam.events.v1` and `notifications` in the platform (`iam`); names the gateway's platform manifest (`gateway:deploy/platform/strimzi/kafkausers.yaml` lines 101 to 123) as the single owner of the `KafkaUser` `notification-service` there, so the service's `deploy/strimzi/kafkauser.yaml` (cluster `kafka`) is for a standalone cluster and never applied beside it; and records the missing group ACL of the history consumer group as a follow-up.

**Tests:** chart unit tests and schema tests; `make validate-helm-chart` (needs Docker); the observability rule tests; `make docs-check`.

**Depends on:** 4.1

## Epic 5: Proof and documentation

### Story 5.1: End-to-end scenarios

As a reviewer, I want the acceptance criteria proven against real brokers, so that the 2 s bound and the isolation are facts.

**Acceptance Criteria:**

- **Given** a node, an IAM topic of the scenario and streams on SSE, WebSocket and GraphQL with gateway headers for user A session 1 and user B session 2, **When** a transactional producer commits `iam.session.revoked` for session 1, **Then** the three streams of session 1 end (WebSocket with 1008) within 2 s of the commit, and the streams of B receive the next published event (AC1, AC2).
- **Given** the same setup, **When** `iam.user_tokens.cut_off` for A is committed, **Then** every stream of A ends within 2 s and B's stay open (AC1, AC2).
- **Given** `iam.global_tokens.cut_off`, **When** committed, **Then** every stream ends.
- **Given** a catch-up stream of #18 opened with `notificationCursor` for user A and a history store with enough notifications that its replay takes several pages, **When** `iam.user_tokens.cut_off` for A is committed in the middle of the replay, **Then** the stream ends with the revoked end without its `CatchUp` signal, and a reconnect with the last cursor it showed resumes without a loss (D10).
- **Given** a revocation committed before the node started and a stream opened after start within the grace, **When** the IAM tail catches up, **Then** that stream ends; **Given** an event older than the grace, **Then** it closes nothing.
- **Given** the IAM topic does not exist and the default settings, **When** the node starts, **Then** `GET /api/health` answers 204, it delivers `notifications` events, and `iamEvents.state` is `down` with its reason on the status route (AC3, default reading).
- **Given** the IAM topic does not exist and `IAM_EVENTS_REQUIRED=true`, **When** the node starts, **Then** `GET /api/health` answers 500 listing `iam_events`, while the status route reports the same `down` state (AC3, opt-in reading).

**Tests:** `features/iam_stream_closure.feature` with its steps in `tests/e2e`; each wait bounded by a deadline; the 2 s measured from the producer's commit acknowledgement.

**Depends on:** 4.2, 4.3

### Story 5.2: Documentation, model and guidance

As an operator and a client developer, I want the documents to describe the new behaviour, so that deployment and reconnect handling are right.

**Acceptance Criteria:**

- **Given** FR-15, **When** the documents are updated, **Then** `docs/streaming-protocol.md` describes the principal headers, the revoked end of each transport, the close code 1008 in its table and among the codes after which a WebSocket client reconnects ("after 1001, 1008 or 1011"), and the resume after it with the last id and, for a catch-up stream, the last cursor, through the gateway that authorizes the new stream; `docs/operations.md` the outage, the panic restarts, the retention gap, the reconnect wave of a global cutoff, a position that stands still behind an open relay transaction for up to IAM's `KAFKA_TRANSACTION_TIMEOUT` (10 s), and a lag against the high watermark that overstates the records to read; `docs/architecture.md` the second tail. (`docs/environment.md` is written by story 4.1 and `docs/deployment.md` by story 4.3.)
- **Given** `workspace.dsl`, **When** the relationship and descriptions of D14 are added, **Then** `make.validate_architecture_model` passes.

**Tests:** `make lint-repo docs-check`; `make.validate_architecture_model`.

**Depends on:** 1.1, 4.2, 4.3

### Story 5.3: The smoke load run with the IAM tail enabled

As a maintainer, I want evidence that the second tail costs delivery nothing, so that the budgets stay honest.

**Acceptance Criteria:**

- **Given** the load-test stack with `IAM_EVENTS_ENABLED=true` and the topic present, **When** `make.smoke_load_tests` runs, **Then** every scenario keeps its budget and the results are recorded under `tests/Load/results/`; no budget or threshold file changes.

**Tests:** the smoke run itself.

**Depends on:** 4.2

## Epic 6: Verification

### Story 6.1: Serialized verify step

As a maintainer, I want the whole verification list run once on the finished branch, so that the pull request is green before review.

**Acceptance Criteria:**

- **Given** every story done, **When** the targets of the verification section of `AGENTS.md` run in order, **Then** each passes or is reported with its reason (Docker-bound targets where no engine runs), and `make validate-helm-chart` runs for the `deploy/` change.
- **Given** the pull-request body, **When** it is written, **Then** it states the reading of AC3 (default: health 204 and the status route, the metric and the alert report; opt-in: health 500) and carries the result of the `#[ignore]` closure benchmark of story 2.2.

**Tests:** the verification list.

**Depends on:** 5.1, 5.2, 5.3
