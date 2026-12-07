---
stepsCompleted: [autonomous-create-epics-stories, autonomous-revise-epics-self-check, design-review-1, design-review-2, design-review-3, design-review-4]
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

> Assumption: stories of one wave touch disjoint files. Wave 1: 1.1 the ADR files; 2.1 new value objects of `event-stream-domain` and its `lib.rs`; 3.2 `port/topic.rs`, `kafka/probe.rs`, `kafka.rs`, the topic fakes of `tests/support` and every file that builds a `TopicRecord` literal (the new `timestamp` field: the tests of `tail`, `http/subscription`, `http/catch_up`, `http/handler`, `graphql/subscription`, `port/topic`, `kafka` and `kafka/tail`, `crates/service/src/bootstrap/tests.rs` and `tests/metrics.rs`, `tests/support/src/static_topic.rs` and the tests under `tests/support/src`). Wave 2: 2.2 `http/hub.rs`, `http/subscription.rs`, `http/catch_up.rs` and the `lib.rs` of `event-stream-application`, and, for the new field `SubscriptionRequest::identity` (filled with `StreamIdentity::unknown()`) and the `Clock` injected into `Subscriptions`, every call site that builds either: `http/handler.rs`, `graphql/subscription.rs`, `http/test_node.rs`, `crates/service/src/bootstrap.rs`, and the tests that build them (`http/subscription/tests.rs`, `http/handler/tests.rs`, `graphql/tests.rs`, `graphql/subscription/tests.rs`, `tests/integration/support.rs` of the application crate, `crates/service/src/graphql/event_stream/tests.rs`, `graphql/handler/tests.rs` and `http/router/tests.rs`); 3.4 `port/metrics.rs` and `lib.rs` of the domain and `metrics.rs` of the infrastructure. Wave 3: 2.3 the handlers, `session.rs`, the GraphQL subscription field, the GraphQL handler of the composition root, `crates/service/src/bootstrap.rs` (where `IamMetrics` reaches the handlers) and the snapshots; 3.1 the new module `iam` of the application and `envelope.rs`. Wave 5: 4.1 `config.rs`, the env files, the compose files and `docs/environment.md`. Wave 6: 4.2 the composition root, the status DTO, `health-check-domain` and the snapshots; 4.3 `deploy/` and `docs/deployment.md`. Wave 7: 5.1 `tests/e2e` and `features/`; 5.2 `docs/` other than `environment.md` and `deployment.md`, `README.md` and `workspace.dsl`; 5.3 `tests/Load/results/` only.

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
- **Given** a text, **When** `PolicyVersion::new` reads it, **Then** a decimal integer from 0 to `i64::MAX` is accepted and a negative, a non-integer and an overflowing value are refused.
- **Given** a `StreamIdentity { subject, session, policy_version }`, its `opened_at` and a scope with or without `userId`, **When** the helper `Closure::applies_to` that the hub's `close_streams(&Closure, window)` uses is asked (`CloseWindow { grace, lookback }` holds the two durations), **Then** `Session(S)` matches only an equal session, `User(U)` matches an equal subject or an equal `userId` scope, `All` matches every identity; within the target, an identity with a policy version matches only when it is lower than the closure's, and one without (or a closure without a version, the gap closure) only when `opened_at <= effective + window.grace` (D5); `StreamIdentity::unknown()` has no subject, session or version.
- **Given** a closure of version `n`, **When** identities of version `n - 1`, `n` and `n + 1` are checked, **Then** only `n - 1` matches, whatever their `opened_at`.
- **Given** an identity without a version and `opened_at` equal to `effective + grace`, one millisecond before and one after, and a grace of zero, **When** the time rule is evaluated, **Then** the first two match and the third does not.

**Tests:** unit tests on every bound and every target, for both rules; property tests that `All` without a version and with `effective` at or after every generated `opened_at` matches every identity without a version, and that `All` with `policyVersion = i64::MAX` matches every identity of a lower version; mutation run on both comparisons.

**Depends on:** none

### Story 2.2: The hub registers identities and closes streams

As a node, I want the hub to find and end the streams of a session or a user in one step, so that a revocation reaches every transport at once.

**Acceptance Criteria:**

- **Given** `SubscriptionRequest` with the new field `identity` and a `Hub` built with the `Clock` port (a required argument of every constructor, the one clock of `register` and `close_streams`), **When** every existing call site is updated, **Then** the handlers, the GraphQL subscription field, `test_node.rs` and the composition root pass `StreamIdentity::unknown()` (story 2.3 reads the headers) and the composition root builds the hub with the system `Clock`, and the crate compiles with its tests unchanged in behaviour.
- **Given** `Hub::register(types, scope, identity)`, **When** a subscriber is admitted, **Then** `register` runs `admit` (the existing capacity check), `stamp` (the id and `opened_at` read from the hub's clock inside the registry mutex) and `marked` (the marks and the floor), each within the complexity bars, indexes the id under its subject, its `userId` scope and its session, and a dropped subscriber leaves no index entry.
- **Given** subscribers of two users and three sessions, **When** `close_streams(&closure, window)` runs for a closure of target `Session(S)`, **Then** exactly the subscribers of S are marked revoked and end with `EndReason::Revoked`, their queued frames are dropped, the count of subscribers falls by their number once each transport has ended (dropped its subscription), and the others receive the next event without gap or duplicate (FR-6, FR-8).
- **Given** a revoked subscriber, **When** its queue ended and the live step would re-arm it, or a command subscribes it to more types, **Then** `Subscriber::resume` answers `HubError::Revoked` and `Subscriber::subscribe` indexes nothing, so it never receives another frame (D10).
- **Given** a subscription revoked at each step, **When** the step runs (`start`, `wait_ahead`, `page` over the window, `kafka_page`, `live`, and while it is behind the hub), **Then** the step checks the flag first and returns `EndReason::Revoked` without another read; the flag is an `AtomicBool` (`Release` store, `Acquire` load, like `Hub::closed`) shared by the entry and the `Subscriber` in one `Arc` with a `Notify`, read without the registry mutex.
- **Given** a subscription that waits in an await (for one of the replay permits, in a Kafka page read, in `wait_ahead`, in the live `recv`) or a `CatchUpFeed` in `wait_for_store` or a store page read, **When** `close_streams` revokes it, **Then** the await, which goes through `RevocationSignal::race(fut) -> Result<T, Revoked>` (it enables the signal's `Notified` future, checks the flag, races the await in a `tokio::select!` and checks the flag again after it), ends at once with `EndReason::Revoked`, and a value the await returned after the revocation is `Err(Revoked)`, never `Step::Frame` or a feed item, so a frame returned by the await is not written (D10, NFR-1, FR-7).
- **Given** a fake page read whose `poll` calls `close_streams` for the subscription's target and then returns `Ready(batch)`, **When** `kafka_page` awaits it through `race`, **Then** the step ends with `EndReason::Revoked` and writes no frame of the batch, whatever branch `select!` polls first; every await site uses `race`, so this test covers the recheck of all of them (D10).
- **Given** a subscription revoked with the rest of a replay page in `pending` or with N frames queued in its receiver, **When** it steps or `try_next` is called, **Then** `step_with` checks the flag before it drains `pending` and ends with `EndReason::Revoked`, `try_next` returns `None`, `pending` is cleared, the receiver is closed and its frames dropped, so no frame of the page or the queue is written (D10, FR-7).
- **Given** a `CatchUpFeed` of #18 whose subscription is revoked while it waits for the progress mark or between two replay pages, **When** it steps, **Then** it ends with `FeedEnd::Subscription(EndReason::Revoked)`, reads no further page and queues no `CatchUp` signal; with items left in its queue, `try_next` of the feed returns `None` and the queue is cleared.
- **Given** a `User(U)` closure, **When** it runs, **Then** subscribers whose subject or scope is U end and no other; **Given** `All`, **Then** every subscriber that the rule of D5 matches ends (a lower version, or without a version opened by `effective + grace`), and one pass over the entries sets their flags and takes their senders under the mutex, without touching `by_type`, `by_user` or `by_session`; **When** a `deliver` of a type follows, **Then** it queues no frame to a revoked route and rebuilds the map of its type from the live routes, handing the dead ones back to be dropped after the mutex, and the drop of each subscriber removes what is left, so after the drops every index is empty; **Given** a global closure that ended every connection, **Then** it takes the three indices whole under the mutex and drops them after it, so no delivery has anything to prune; the wakes of the ended streams and the drops of their senders run after the mutex is released. **Given** a busy deliverer that relocks the registry back to back, **When** a global closure runs, **Then** it completes: a writer gate (`Hub::closing`, a `std` mutex that the closer holds from before it asks for the registry until it has it and that `deliver` passes through first) bounds its wait to the one delivery in flight (NFR-1).
- **Given** a closure applied before a racing registration of a stream of its target, and the same closure applied after it, **When** both orderings run, **Then** the stream ends revoked in both: in the first, `register` finds the closure's mark under the entry's subject, scope, session or the `All` slot (hash lookups, no scan) and registers the entry revoked, so its first step ends it; in the second, `close_streams` finds it in the index. A mark folds every closure of its target in two parts: the highest version, kept until `applied + IAM_EVENTS_LOOKBACK`, and the latest `E'`, kept until `max(applied, E') + IAM_CLOSE_GRACE`; the gap closure is never remembered (D10).
- **Given** a closure of version `pv` applied at `applied`, **When** streams of its target register at `applied + grace + 1 s` with `X-IAM-Policy-Version` `pv - 1` and `pv`, **Then** the one of `pv - 1` ends revoked and the one of `pv` opens; after `applied + lookback` a registration of `pv - 1` opens (D5, D10).
- **Given** a registration ended at once by a mark, the `All` slot or the floor, **When** it is registered, **Then** the hub's atomic `revoked_at_registration` grows by one (FR-12).
- **Given** closures of 1 025 distinct targets, **When** the first target's racing registration arrives, **Then** it still ends revoked through the floor mark into which the evicted mark was folded, the eviction is logged at `warn` with counts only and counted in the hub's `recent_closures_evicted`, and a registration that matches neither a mark nor the floor opens.
- **Given** 1 024 marks whose expiry passed and one closure of a new target, **When** it is remembered, **Then** the expired marks are dropped from the front of the expiry index `by_expiry` first, nothing is evicted, no floor is set and no `warn` is logged; **Given** a mark, the `All` slot or the floor whose part expired but was not dropped yet, **When** a registration of its target arrives, **Then** that part ends nothing (D10).
- **Given** a cutoff whose `E'` lies after its apply time (the 2 s `CUTOFF_MARGIN`, or a clamped user-service time), **When** a stream without a version registers at `E' + grace`, **Then** the time part of the mark still catches it, and one registering after `max(applied, E') + grace` opens; both edges are inclusive, like `Closure::applies_to`, so a registration exactly at `E' + grace` ends in both orderings. **Given** an `E'` beyond `applied + max(IAM_EVENTS_LOOKBACK, 360 s)` (`CloseWindow::effective_horizon`), **When** the closure is remembered, **Then** `E'` is clamped to that horizon, also for a lookback shorter than 360 s; story 3.3 clamps the `E'` it reads with the same method (D10).
- **Given** `MAX_SUBSCRIBERS` registered subscribers, **When** a session or user closure runs, **Then** it touches only the index entries of its target, counted by a counting fake (NFR-1); the global closure is measured by an `#[ignore]` benchmark in `tests/e2e/benchmark.rs` over 100 000 and 5 000 subscribers with 1 and with 10 types each, reporting the closure total split into the wait for the mutex, the hold under it (an upper bound: the wake of a probe stream) and the work after it, the delivery that overlaps the closure apart from the fan-out of the others, the first delivery of each other type after the closure (the cost of the prune), and an unpaced run (deliveries back to back, no sleep) that guards the writer gate (target: 50 ms for 100 000 subscribers), a release run (`cargo test --release`), a second test target `benchmark` of `e2e-tests` with the default harness (the cucumber target `e2e` has `harness = false`), timed with `tokio::time::Instant`, run by hand and recorded in the pull-request body, not asserted in CI and outside the coverage run.
- **Given** the trait `StreamCloser`, defined in this story in `http/hub.rs` next to the hub that implements it, **When** the IAM tail of story 3.3 is built, **Then** it depends on the trait and on its recording fake `RecordingCloser`, a `#[cfg(test)] pub(crate)` item of the application crate (`http/hub/recording_closer.rs`), added here. Deviation: the fake is not in `tests/support`, because `test-support` may depend only on the domain layer (`architecture.toml`, which an agent may not change) and the trait is an application-layer port (D10, Component Placement).
- **Deviation (review W2b, n3):** the test list of this story no longer names a counting fake for `register` against the marks. `Marks::ends` evaluates a fixed array of five `Option` lookups (three hash gets, the `All` slot and the floor), so a counting fake would only restate that array; the constant work of NFR-5 holds by construction. A closure that is applied before and after a racing registration, the edges and the expiries are tested instead.

**Tests:** unit tests of the indices, isolation and dropped frames; tests that revoke during a window replay, a Kafka replay, a wait ahead, while behind, live, during the mark wait and between two pages of a catch-up replay; tests that revoke while the subscription waits for a permit (every permit held) and during a page read (a fake read that never answers), ending with no frame; a test that a frame an await returns after the revocation is not written (the fake page read that revokes in its `poll`), and unit tests of `RevocationSignal::race` revoked before, during and after its await; "revoked with a pending page" and "revoked with N frames queued, `try_next` yields none", for `Subscription` and for `CatchUpFeed`; a test that `resume` and `subscribe` refuse a revoked entry; the closure racing `register` in both orderings, the time part's expiry at `max(applied, E') + grace`, the version part's expiry at `applied + lookback` (`pv - 1` at `applied + grace + 1 s` ends, `pv` opens), 1 025 targets and the floor, 1 024 expired marks plus one new mark with no eviction and no floor, expired parts ignored, the eviction and registration counters, the one pass over the entries and the lazy pruning of `All`, a closure that completes under back-to-back deliveries, the gap closure not remembered, and a closure racing a drop under the mutex; the counting test of the index touches; mutation on the index maintenance, on the marks, both expiries and the floor, on `race` and on every revoked check.

**Depends on:** 2.1

### Story 2.3: The transports read the gateway headers and end revoked streams

As a client behind the gateway, I want my stream to end in the resumable way when my access is revoked, so that I reconnect and the gateway decides again.

**Acceptance Criteria:**

- **Given** an SSE, WebSocket or GraphQL subscription request with `X-IAM-Subject`, `X-IAM-Subject-Kind: user`, `X-IAM-Session` and `X-IAM-Policy-Version`, **When** the stream is admitted, **Then** `SubscriptionRequest::identity` carries that identity in place of `StreamIdentity::unknown()` and the hub stamps the opening instant of the `Clock` at registration; with kind `service` the subject is not kept; a missing value is absent; an invalid value is absent, counted in `notification_iam_identity_headers_invalid_total{header}`, and the stream still opens (D8).
- **Given** a revoked SSE stream or GraphQL subscription, **When** its step returns `EndReason::Revoked`, **Then** the body ends without a final frame and without `complete`; **Given** a revoked WebSocket, **Then** it receives the close frame 1008 with an empty reason (D10); a catch-up stream that ends revoked writes the same end, not the 1000 of a reset nor the 1011 of an unreadable store.
- **Given** the OpenAPI document, **When** the snapshots are regenerated, **Then** the four headers are optional header parameters of the three stream routes and of `/api/graphql` with the description of D15, and `make.openapi_diff` reports an additive change only.

**Tests:** application tests of each transport with a fake clock and a closure, a plain and a catch-up stream each; a test of the invalid-header counter per header; GraphQL handler test that the headers travel through the link like `Last-Event-ID`; contract tests; Schemathesis accepts arbitrary header values.

**Depends on:** 2.2, 3.4

**Implementation notes (wave 3):**

- The identity is read in `http/identity.rs` (`read_identity` over a `HeaderMap`, `IamHeaders` as the copy the GraphQL link carries) and `EventStreamState` gains `iam_metrics`. The headers are read with the request but counted (`InvalidHeaders::report`) only once the stream is admitted: SSE after the hub took the subscriber, WebSocket after the upgrade check as well (a refused upgrade, a 4xx or a 503 counts nothing), GraphQL after the arguments, the notification cursor and the hub's answer (review W3, m2). The subject of a `service` kind is neither checked nor counted, because it is discarded (n5). A header that occurs twice is invalid, like a value that is not visible ASCII; a kind other than `user` and `service` is an invalid `subject_kind`.
- The four parameters are documented by `PrincipalHeaders` as plain `string` schemas without a pattern, so that Schemathesis may send any value; the three stream routes and `/api/graphql` (GET and POST) list them. The GraphQL snapshot does not change.
- Schemathesis was not run in this wave (it needs the delivery stack); the schemas accept every value and the service accepts every value.

## Epic 3: The IAM tail

### Story 3.1: Record checks and the mapping of IAM types

As a node, I want each IAM record turned into a closure, an ignore or a reject, so that only known revocations end streams.

**Acceptance Criteria:**

- **Given** the envelope checks of `envelope.rs`, **When** they are extracted into a function used by both tails, **Then** the event tail's behaviour and tests are unchanged.
- **Given** a record, **When** `parse_iam_record` reads it, **Then** every reason of D3 is returned for its case (missing value, more than 65 536 bytes, shape, id, type, a type without the `iam.` prefix, invalid data) and nothing closes.
- **Given** each row of the table of FR-4, **When** a valid record of that type is read, **Then** the closure has the target and the effective time of the row (`tokensValidAfter` read as microseconds since 1970, and for both cutoffs the later of it and `occurredAt`); a missing or malformed `sessionId`, `userId`, `subject`, `kind`, `tokensValidAfter` or `policyVersion` (absent, negative or not an integer) is `invalid data`; every closure carries the record's `policyVersion`; a `service` subject, a grant, each ignored type named in D4 (`iam.role.deleted`, `iam.permissions.orphaned`, `iam.policy.resynced`, `iam.bulk_operation.completed` among them) and an unknown `iam.` type are `ignored` (D4).
- **Given** a user or global cutoff whose `tokensValidAfter` lies before its `occurredAt` (a late user-service event), **When** it is mapped, **Then** the effective time is `occurredAt`; with `tokensValidAfter` after `occurredAt` (the 2 s `CUTOFF_MARGIN`) it is `tokensValidAfter` (D5).
- **Given** the complexity bars (cognitive complexity 8, 50 lines per function), **When** the mapping is written, **Then** it dispatches on `type` to one small function per mapped type (session, user cutoff, global cutoff, user role), each reading only its own fields.

**Tests:** table-driven unit tests over every type and every malformed field, with samples copied from the field layout of `gateway:crates/authorization/iam/infrastructure/src/persistence/event_encoding.rs`; both sides of the cutoff comparison; property test that no input outside the table yields a closure; mutation on every arm.

**Depends on:** 2.1

**Implementation notes (wave 3):**

- `parse_iam_record(Option<&[u8]>) -> Result<IamRecord, IamRejectReason>` lives in `iam.rs`; `IamRecord` is `Close(Closure)` or `Ignored`. The effective time is the `E` of FR-4 (the later of `tokensValidAfter` and `occurredAt` for the cutoffs); story 3.3 applies the maximum with the record timestamp and the clamp of D5.
- The seven reasons of D3 have no reason for an invalid `occurredAt`; it is reported as `not a JSON object with the envelope members`. The shared check is `envelope::check_members` (id, type, occurredAt in this order); `envelope::occurred_at_time` turns the validated text into an instant.
- A role event reads `subject.kind` first: a `service` subject is ignored before `subject.id` and `policyVersion` are read, an unknown or malformed kind is `invalid data`. `tokensValidAfter` must be a non-negative JSON integer that fits `i64`, like `policyVersion` and the gateway's value (a float, a negative number or one above `i64::MAX` is `invalid data`).
- The samples of the first tests follow the field layout of `architecture.md` D4 and `prd.md` FR-4. The module `gateway_samples` (review W3, m1) holds one full record per mapped type in the layout of `event_encoding.rs` and the `event_data` functions of the gateway at `8342051` (UUIDv7 ids, six fractional digits in `occurredAt`, the common fields and each event's own fields, `tokensValidAfter` in microseconds), so a later tightening of the parser cannot reject a real record unnoticed.

### Story 3.2: Looking up an offset by time

As the IAM tail, I want the first offset at or after an instant, so that I can start at the boot instant minus the lookback.

**Acceptance Criteria:**

- **Given** `TopicProbe::offset_at(time)`, **When** the Kafka probe answers it through `offsets_for_times` on partition 0 inside the request time limit, **Then** it returns the first offset whose timestamp is at or after `time`, `None` when no record is that new, and the port's errors for an unreachable broker, a missing topic and a security refusal.
- **Given** `TopicRecord`, **When** the Kafka adapter builds one, **Then** it carries the record's Kafka timestamp in the new field `timestamp`, which the IAM tail uses for `E'` (D5); every existing literal sets it and the event tail ignores it.
- **Given** the fakes of `tests/support`, **When** they implement the method, **Then** the event tail's tests are unchanged.

**Tests:** integration tests against the brokers: before the first record, between two records, after the last, an empty topic, a missing topic, the timestamp of a read record; unit tests of the error mapping.

**Depends on:** none

### Story 3.3: `TailIamEvents`

As a node, I want a supervised loop that reads the IAM topic from the right place and applies closures in order, so that no revocation in the boot gap or an outage is missed.

**Acceptance Criteria:**

- **Given** a boot instant `B` and a probe that fails twice then answers, **When** the tail connects, **Then** it reads the watermarks first, then looks up `B - lookback` (not the time of the connection), and starts there, or at the end offset it read before the lookup when the answer is `None` (D6).
- **Given** a fake topic where a record is committed after the watermark read and before `offset_at` answers `None`, **When** the tail starts, **Then** that record is read and applied (FR-2).
- **Given** the tail applies a closure, **When** it calls `StreamCloser::close_streams`, **Then** it calls it inline from the tail's task, like `publish` (`tail.rs`), with no `spawn_blocking`: the closures stay in order and `close_duration` (D11) has no blocking-pool scheduling in it; the call blocks one worker for the wait for the one delivery in flight plus 20 to 40 ms of its own work for 100 000 subscribers (up to about 190 ms when all of them hold 10 types each; 60 to 136 ms with 100 000 tasks waiting; reviews W2b and W2c).
- **Given** a running tail, **When** a read fails and a later one succeeds, **Then** it continues from its last position; no record is skipped or applied twice in one life.
- **Given** a read that reports `BelowEarliest`, **When** the tail handles it, **Then** it closes every stream with reason `gap` once, logs `warn` and continues from the log start (D7).
- **Given** a batch with a rejected record, an ignored one and two closures, **When** it is applied, **Then** each closure reaches `StreamCloser::close_streams(&closure, window)` in offset order, with the `CloseWindow` that `IamSettings` holds, with `effective` set to `E' = max(E, record timestamp)` and the record's `policyVersion`, the gap closure as `All` with `effective` equal to the read time and no version, the counters move through `IamMetrics`, `notification_iam_close_duration_seconds` observes the time from the read of the record to the return of `close_streams`, and `IamTailState` is published after the round with `state`, `reason`, position, end offset and last read (D9).
- **Given** a topic with two partitions, **When** the check runs, **Then** the fault is reported and partition 0 is still read.

**Tests:** unit tests on fakes with paused time; `E'` with a record timestamp before and after `E`; mutation on position handling; a test that the tail never calls any method of the event tail's publisher.

**Implementation notes (wave 5, review W4 fixes):**

- FR-17: `IamRecord::Close { closure, event_type }` carries the validated type; `apply_closure` logs `info` `iam event applied` with the fields `type`, `offset` and `closed` after `close_streams` returns (the gap closure has its own `warn` and writes no such entry).
- **Deviation (n2):** `IamSettings` is `{ lookback, grace }`; the 65 536-byte bound is the constant `MAX_IAM_RECORD_BYTES` that the parser checks, not a second setting. Story 4.1 therefore builds `IamSettings` from the lookback and the grace only.
- The test of the publisher is split: `the_tail_does_not_start_the_hub` and `the_tail_never_feeds_a_started_hub_as_a_publisher` (no frame, no revocation of an unrelated stream, the hub position unchanged); the type of `IamPorts` (only a `StreamCloser`) is the structural proof.

**Depends on:** 2.2, 3.1, 3.2, 3.4

**Implementation notes (wave 4):**

- The use case is `iam_tail.rs` (`TailIamEvents`, `IamPorts`), with `iam_tail/state.rs` (`IamSettings`, `IamTailState`, `IamState`, `IamReason`, `IamShared`) and `iam_tail/supervisor.rs` (`supervise_iam`). `IamShared` is the state the supervisor owns and hands to each task (D9): the boot instant `B`, the last position (set after every record and every batch), the counts of rejected records and closed streams (updated per record, so a panic loses none of them and `died()` publishes the position and counts of the last record applied) and the sender of the published state, so a restarted task seeks to the last position, without a second lookup, and keeps the counters.
- **Deviation (supervision, stories 3.3 and 4.2):** the supervisor that restarts a panicked task after `KAFKA_RETRY_DELAY` is written here, in the application crate, as `supervise_iam(shared, metrics, retry_delay, make, stop)`, because the restart from the last position is a hard requirement of the use case and is tested here with paused time. Story 4.2 only builds `IamShared` with `B`, a `MakeTail` factory for the second reader and spawns `supervise_iam` with the node's stop flag; it still owns the wiring, the shutdown order and the exposition. The supervisor counts the restart, sets `tail_up` to 0 and publishes `down` with `the IAM tail task died`; the task and the supervisor end when the stop flag is set, and dropping the supervisor aborts the task.
- **Deviation (more than one partition, revised after review W4, S1):** the check does not refuse the start, as the event tail does. A topic whose partition count is not 1 gives the state `down` with the reason `the topic must have exactly one partition, it has {n}` and `tail_up` 0 (so the opt-in probe and the alert fire) while partition 0 is still read; the count is read again every `PARTITIONS_CHECK_EVERY` (10 s) and the reason clears when it is 1 again. A missing topic (`partition_count() == None`) is `down` with `the topic does not exist`, an unreachable broker `down` with `the topic is unreachable`, a refused connection `down` with the security reason (D9).
- **Position:** the first start reads the watermarks, then calls `offset_at(B - lookback)` with `B.checked_sub(lookback)` (a result that is not a time starts at the log start), and `None` means the end offset of that watermark read. A failed round keeps the position and the next round checks the topic again, reads the watermarks and seeks the reader to the position; a panic keeps the position of the last record applied, so a record whose closure panicked is read again (at least once, never skipped).
- **Order of the metric calls of a closing record:** `close_streams` (inline, from the task), `iam_close_duration` (time since the batch was read, with its earlier records), `iam_streams_closed(reason, ended)`, then `iam_event(applied)`. An ignored record is `ignored`, a record that fails a check or whose value exceeds `MAX_IAM_RECORD_BYTES` is `rejected` (counted in the state, logged `warn` with its offset and fixed reason). The gap closure counts `gap` and observes its duration, without an outcome.
- The tail reads the end of the topic after an empty fetch and at most once a second otherwise, like the event tail, for `lag` and `end`; `observed_at` is the time of that read. The rounds yield to the runtime once each, so that a reader that never waits cannot starve it.

### Story 3.4: IAM metrics

As an operator, I want metrics of the IAM tail, so that I can alert on it.

**Acceptance Criteria:**

- **Given** the port `IamMetrics` and `NoIamMetrics`, **When** the Prometheus registry implements it, **Then** `/metrics` exposes the seven `IamMetrics` families of FR-12 (the restarts counter and the invalid-header counter included; the eighth and ninth, the eviction and registration counters, are the hub's and are rendered in story 4.2) with only their fixed label values, and the close duration uses the buckets of the fan-out histogram.

**Tests:** exposition tests of each family, label set and initial value; a test that no label value comes from a record.

**Depends on:** none

## Epic 4: Wiring and deployment

### Story 4.1: Settings and the topic in the stacks

As an operator, I want the five settings validated and the topic present locally, so that a misconfiguration fails at start and the stacks work out of the box.

**Acceptance Criteria:**

- **Given** the five settings of FR-13, **When** `service check-config` and `serve` parse them, **Then** defaults apply, every bound is refused with a message naming the variable, `IAM_EVENTS_TOPIC` equal to `KAFKA_TOPIC` and a lookback below the grace are refused.
- **Given** the parsed settings, **When** the configuration builds the `IamSettings` of story 3.3 (lookback and grace; the 65 536-byte bound is the constant `MAX_IAM_RECORD_BYTES` of D3, not a setting) and the flags `enabled` and `required`, **Then** unit tests assert the built values, so no setting is dead before story 4.2 wires them.
- **Given** `.env`, `docker-compose.yml` and the load-test override, **When** the stack starts, **Then** `.env` holds the five defaults and `iam.events.v1` exists with one partition next to `notifications`; `.env.test` and the TLS test broker `kafka-tls` need neither, because the test suites create topics of their own (D12, D13).
- **Given** rule 5 of `scripts/check-docs.sh` (every variable read by the code, the compose files or the env files has a row in `docs/environment.md`), **When** the five variables are added, **Then** `docs/environment.md` gains their five rows in this story and `make docs-check` passes.

**Tests:** config unit tests for every bound and refusal and for the built `IamSettings`; `make check-requirements` and `make docs-check` pass; the protected Bats tests are unchanged and pass.

**Depends on:** 3.3

**Implementation notes (wave 5):**

- The settings are `IamArgs` in `cli.rs` (flattened into `ServeArgs`; the field `events_topic` is not `topic`, which `KafkaArgs` already uses as a clap argument id) and `IamEventsConfig { enabled, topic, settings: IamSettings, required }` in `config/iam.rs`, built by `Config::from_args` as `Config::iam` and validated while the tail is disabled too.
- **Lookback range (FR-13 amended):** the duration parser refuses units of days, so the upper bound, seven days, is written `168h`, like `HISTORY_TTL`, in FR-13 and in the chart schema of story 4.3; the reason reads `must be a duration from 0s to 168h`.
- **`IamSettings` (acceptance criterion amended):** the 65 536-byte bound is no longer a field (wave 5, review W4 n2), so `IamSettings` is built from the lookback and the grace only; the bound is `MAX_IAM_RECORD_BYTES`.
- Flags accept exactly `true` and `false`. The two rules between variables (`IAM_EVENTS_TOPIC` different from `KAFKA_TOPIC`, `IAM_EVENTS_LOOKBACK` not shorter than `IAM_CLOSE_GRACE`) come last, are skipped when either variable is invalid and name the variable that must change.
- The topic is created by the health check of the `kafka` service of `docker-compose.yml` (which the load-test override inherits, so it needs no change of its own); the health check also asserts one partition for each topic. The test broker `kafka-tls` keeps `notifications` only (FR-14, D12 and D13 amended): the test suites create topics of their own.
- `.env` holds the five defaults (checked by the drift test); `.env.test` needs none. `docs/environment.md` has the five rows. The Helm chart and the KafkaUser are story 4.3.

### Story 4.2: The composition root runs the IAM tail and reports it

As an operator, I want the IAM tail running beside delivery and visible in the status, so that its outage is reported while events keep flowing.

**Acceptance Criteria:**

- **Given** `IAM_EVENTS_ENABLED=true`, **When** a node serves, **Then** `B` is taken once from the `Clock` of the adapters in `application()`, where `Background` is built (not in `serve`, so the e2e world, which assembles nodes with `application()` and `Background::spawn`, has it too), and the node builds the second `KafkaTopic`, runs `TailIamEvents` as a separate supervised task with the hub as `StreamCloser`, and stops it before the hub closes at shutdown.
- **Given** the IAM task fails, panics or the topic is missing, **When** the node runs, **Then** the event tail, the history and the HTTP server keep running and `GET /api/health` stays 204 (NFR-2).
- **Given** the IAM task panics, **When** the supervisor sees it, **Then** it logs and counts the restart in `notification_iam_events_restarts_total`, publishes `state` `down` with the reason `the IAM tail task died`, sets `notification_iam_events_tail_up` to 0, and starts the task again after `KAFKA_RETRY_DELAY` with the same `B` and from the last applied position, without a second boot lookup (D9).
- **Given** `GET /api/events/status` and `eventStreamStatus`, **When** they answer, **Then** `iamEvents` shows the state of D9 (`disabled` when the feature is off), its `closedStreams` is the tail's closures plus the hub's `revoked_at_registration`, and the snapshots are regenerated with an additive change only.
- **Given** the hub's counters `recent_closures_evicted` and `revoked_at_registration`, **When** `/metrics` is rendered, **Then** `crates/service/src/http/metrics.rs` exposes them as the counters `notification_iam_recent_closures_evicted_total` and `notification_iam_registrations_revoked_total`, as it does `notification_replays_capped_total`.
- **Given** `IAM_EVENTS_REQUIRED=true`, **When** the IAM tail is down or stale beyond `EVENT_TAIL_STALE_AFTER`, **Then** `GET /api/health` answers 500 listing `iam_events` with `IAM event stream is not ready`.

**Tests:** bootstrap and background tests with fakes (`B` read from the adapters' fake clock in `application()`, failure isolation, shutdown order; a panicking task restarted under paused time from its last position with the same `B`, its state, `tail_up` and restart count); status DTO and GraphQL tests (`closedStreams` includes the registrations revoked at once); exposition tests of both hub counters; probe tests both ways; contract diff.

**Implementation notes (wave 6):** `IAM_EVENTS_REQUIRED=true` registers the probe only while `IAM_EVENTS_ENABLED=true` (a node that does not read the topic has nothing to wait for). The status member `iamEvents.state` is `disabled` when the feature is off (the tail publishes nothing then); `closedStreams` shows the registrations that a remembered closure ended at once also while it is off. The static alert rule of `deploy/observability` cannot tell a disabled node from a down one because `notification_iam_events_tail_up` is 0 in both; the chart renders the rule only when `iamEvents.enabled` (story 4.3). The shutdown joins the IAM supervisor without a bound before the hub closes, because its stop cuts the round in flight at once.

**Depends on:** 2.3, 3.4, 4.1

**Deviations (wave 6):** the idle log with the broker down gains the entry `IAM tail failed` (`warn`, once, the error chain); the spawned-binary tests in `crates/service/tests/integration/serve.rs` find entries by message, because the two tails are tasks and their fault entries have no fixed order. The shutdown joins the IAM supervisor without a timer: the stop flag cuts the task in flight at its next await (`until_stopped` drops a stuck metadata call or long poll), as for the event tail; `an_iam_tail_stuck_in_a_broker_call_never_delays_the_shutdown` proves it under paused time with a silent probe and with a long poll in flight (the shutdown takes no time).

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

**Deviations (wave 6):** the chart also renders `NotificationIamEventsRestarting` (the note below) next to `NotificationIamEventsDown`, both only with `iamEvents.enabled`; `tests/Load/k8s/capacity/values.yaml` sets `iamEvents.enabled: false` because `iam.events.v1` belongs to the IAM cluster and `deploy/strimzi/kafkatopic.yaml` holds the topic of the events only (**wave 7, review W6 S3:** `ci/smoke-values.yaml` keeps the default `enabled: true`; `scripts/ci/helm-smoke.sh` creates the `KafkaTopic` `iam-events-v1` (topic `iam.events.v1`, one partition, one replica) from `kafkatopic.yaml` by `sed` and asserts `iamEvents.state` `running` on the status route within 30 s, which exercises the new ACL; the capacity run stays disabled, its cost is measured by story 5.3); the chart's `lookback` and `closeGrace` patterns refuse the `ms` unit that the service parses; `every_alert_has_a_severity_and_the_three_annotations` counts nine alerts.

**Implementation notes (review W4, n5):**

- Add a restarts-rate alert, for example `increase(notification_iam_events_restarts_total[10m]) > 2.5`: a poison record that always panics the closer restarts the task for ever and `tail_up` flaps between 1 and 0, so `tail_up == 0 for 5m` may never fire. Story 5.2 names the poison-record case in `docs/operations.md`.

## Epic 5: Proof and documentation

### Story 5.1: End-to-end scenarios

As a reviewer, I want the acceptance criteria proven against real brokers, so that the 2 s bound and the isolation are facts.

**Acceptance Criteria:**

- **Given** a node, an IAM topic of the scenario and streams on SSE, WebSocket and GraphQL with gateway headers for user A session 1 and user B session 2, each carrying `X-IAM-Policy-Version` `n - 1`, and one more SSE stream of session 1 without `X-IAM-Policy-Version`, **When** a transactional producer commits `iam.session.revoked` for session 1 with `policyVersion` `n`, **Then** the three streams of session 1 end by the version rule and the stream without the header by the time rule (WebSocket with 1008), all within 2 s of the commit, and the streams of B receive the next published event (AC1, AC2).
- **Given** the same setup, **When** `iam.user_tokens.cut_off` for A with `policyVersion` `n` is committed, **Then** every stream of A ends within 2 s (those of version `n - 1` by the version rule, the one without the header by the time rule) and B's stay open (AC1, AC2).
- **Given** `iam.global_tokens.cut_off`, **When** committed, **Then** every stream ends.
- **Given** a catch-up stream of #18 opened with `notificationCursor` for user A and a history store with enough notifications that its replay takes several pages, **When** `iam.user_tokens.cut_off` for A is committed in the middle of the replay, **Then** the stream ends with the revoked end without its `CatchUp` signal, and a reconnect with the last cursor it showed resumes without a loss (D10).
- **Given** streams of user A with `X-IAM-Policy-Version` equal to and one below the `policyVersion` of an `iam.user_tokens.cut_off` for A, **When** it is committed, **Then** the stream of the lower version ends within 2 s and the one of the same version stays open and receives the next event (D5).
- **Given** `IAM_CLOSE_GRACE` set to `120s` by the scenario, an instant `t0` taken before the node starts (so `t0 <= B`), a node started with the scenario's IAM topic absent and a stream opened without `X-IAM-Policy-Version`, which the step asserts opened before `t0 + IAM_CLOSE_GRACE - 1 s`, **When** the topic is then created and a revocation of that stream with `occurredAt` and CreateTime `t0 - 1 s` (in `[B - lookback, B)` and within the grace of the stream's opening) is committed, **Then** the IAM tail's first lookup, made for `B`, finds it and the stream ends (D6, FR-2); **Given** the same setup with `occurredAt` and CreateTime `t0 - IAM_CLOSE_GRACE - 5 s` (`t0 - 125 s`), **When** `iamEvents.position` on the status route has passed the record's offset (so the record was applied), **Then** the stream is still open and receives the next event. Only streams registered when the record is applied are reached, which is why the stream is opened before the topic exists; the explicit grace keeps the positive case independent of the 30 s default and of the start-up time of a slow runner.
- **Given** the IAM topic does not exist and the default settings, **When** the node starts, **Then** `GET /api/health` answers 204, it delivers `notifications` events, and `iamEvents.state` is `down` with its reason on the status route (AC3, default reading).
- **Given** the IAM topic does not exist and `IAM_EVENTS_REQUIRED=true`, **When** the node starts, **Then** `GET /api/health` answers 500 listing `iam_events`, while the status route reports the same `down` state (AC3, opt-in reading).

**Tests:** `features/iam_stream_closure.feature` with its steps in `tests/e2e`; each wait bounded by a deadline; the 2 s measured from the producer's commit acknowledgement.

**Deviation (wave 7, catch-up scenarios):** a replay is never several pages: `HISTORY_CAP` is at most 100 and a replay page is 100, so the replay is one page written as one chunk, and the SSE body is lazy (the client polls it). The two catch-up scenarios therefore cut the stream (a) before the client polls its body, which proves the revoked end without the `CatchUp` signal and that no notification of the dropped page is delivered, and (b) in the live phase after the stream showed notifications, followed by a reconnect with the `cursor` member of the last notification it showed (a notification cursor, not the SSE `id`), which resumes without a loss and without a duplicate.

**Addition (wave 8 review, N5):** the five cases that the review listed as unit-only now have a test at the nearest workable level. T09 (role events `iam.user_role.revoked` and `iam.user_role.updated` of a user end that user's streams, a role event of a service ends none, T08), T20 (a record that is not an envelope over a real broker raises `iamEvents.rejectedRecords`, closes nothing, and the tail keeps running and then applies a revocation), T44 (an IAM topic of two partitions reports `iamEvents.state` `down` with the reason `the topic must have exactly one partition, it has 2` while partition 0 is still read and ends the stream it revokes) and T70 (a plain JSON POST of GraphQL with four invalid `X-IAM-*` headers leaves the four `notification_iam_identity_headers_invalid_total` counters at 0, while the same headers on an SSE stream raise each to 1) are scenarios of `features/iam_stream_closure.feature`. T41 (retention gap) is `crates/service/tests/integration/iam_gap.rs`, not an e2e scenario, because a node whose tail is caught up cannot be overtaken by retention (`DeleteRecords` only reaches the high watermark, where the tail already stands): the test drives the rounds of the production `TailIamEvents` on the production `KafkaTopic` readers, seeks to offset 0, deletes the first three records, and asserts one `All` closure without a policy version, the position at the log start and the later records applied.

**Deviation (wave 8, boot scenarios):** the two boot-instant scenarios wait for `iamEvents.state` `running` on the status route after the topic is created and before the record is committed, so the 2 s start from a tail that already reads (the rounds that failed while the topic was missing sleep `KAFKA_RETRY_DELAY` each); the 2 s bound is kept. They prove the time rule for a record dated before the boot and within the grace of the stream, not the lookup instant: with a lookback of 15 min a lookup made for the time of the connection would find the same record, and that the first lookup is made for `B` is proven by the unit test `the_boot_instant_is_read_once_from_the_clock_of_the_adapters_in_application`. The records carry a record key and the `aggregateId` member that follow this repository's test convention (the session id, the user id, or `global`): `research.md` does not state the aggregate id that IAM's relay uses for each type, and the tail ignores record keys, so the key is fidelity only. The clock of the 2 s starts at the commit acknowledgement, before the producer closes.

**Depends on:** 4.2, 4.3

### Story 5.2: Documentation, model and guidance

As an operator and a client developer, I want the documents to describe the new behaviour, so that deployment and reconnect handling are right.

**Acceptance Criteria:**

- **Given** FR-15, **When** the documents are updated, **Then** `docs/streaming-protocol.md` describes the principal headers, the revoked end of each transport, the close code 1008 in its table and among the codes after which a WebSocket client reconnects ("after 1001, 1008 or 1011"), and the resume after it with the last id and, for a catch-up stream, the last cursor, through the gateway that authorizes the new stream; `docs/operations.md` the outage, the panic restarts, the retention gap, the reconnect wave of a global cutoff, a position that stands still behind an open relay transaction for up to IAM's `KAFKA_TRANSACTION_TIMEOUT` (10 s), a lag against the high watermark that overstates the records to read, and the closures of a node as the sum of `notification_iam_streams_closed_total` and `notification_iam_registrations_revoked_total`; `docs/architecture.md` the second tail. (`docs/environment.md` is written by story 4.1 and `docs/deployment.md` by story 4.3.)
- **Given** `workspace.dsl`, **When** the relationship and descriptions of D14 are added, **Then** `make.validate_architecture_model` passes.

**Tests:** `make lint-repo docs-check`; `make.validate_architecture_model`.

**Depends on:** 1.1, 4.2, 4.3

**Deviation recorded from story 3.4 (wave 2):** the seven `notification_iam_*` rows of the metrics table in `docs/operations.md` were added by story 3.4, not by this story, because the test `every_family_the_route_serves_is_in_the_table_of_the_runbook` (`crates/service/src/bootstrap/tests/metrics.rs`) fails for any served family without a row. This story adds only what D11 asks beyond them: the sentence that the closures of a node are `streams_closed_total` plus `registrations_revoked_total`, and that `tail_up` is 0 on a node with the feature disabled.

### Story 5.3: The smoke load run with the IAM tail enabled

As a maintainer, I want evidence that the second tail costs delivery nothing, so that the budgets stay honest.

**Acceptance Criteria:**

- **Given** the load-test stack with `IAM_EVENTS_ENABLED=true` and the topic present, **When** `make.smoke_load_tests` runs, **Then** every scenario keeps its budget and the results are recorded under `tests/Load/results/`; no budget or threshold file changes.

**Tests:** the smoke run itself.

**Result (wave 7):** `make smoke-load-tests` passed (exit 0) on the production image of this branch with the stack's own settings: `IAM_EVENTS_ENABLED=true` (the default) and the topic `iam.events.v1` created by the broker of `docker-compose.yml`. The three scenarios `health`, `history` and `subscriptions` kept their thresholds: `health` `checks` 100.00 % (above 0.99) and `http_req_duration` p(99) 4.68 ms (below 50 ms); `history` `thresholds crossed: none`, 3 489 checks passed, 0 failed; `subscriptions` `checks` 100.00 % (700 of 700), `event_delivery_latency` p(99) 18.84 ms and `http_req_duration` p(99) 17.71 ms (both below 50 ms); the reports are `tests/Load/results/smoke-health.html`, `smoke-history.html` and `smoke-subscriptions.html` (git-ignored). No budget or threshold file changed. **Deviations (sandbox only, nothing committed):** the image build of `make smoke-load-tests` fails in this sandbox because the build container does not trust the proxy CA, so the image was built from a copy of the `Dockerfile` outside the repository that adds the CA bundle (`--build-context`) and passed with `BUILD_IMAGE=0 APP_IMAGE=...`; and the sandbox's hard limit of 20 000 open files refuses the 1 048 576 of `ulimits.nofile`, so the run used a temporary edit of `docker-compose.yml` to 20 000 that was reverted (`git checkout`) after the run. The status of the IAM tail on the run was not read (the smoke scenarios do not read it); the e2e scenarios and `scripts/ci/helm-smoke.sh` assert it.

**Result (wave 8, re-run with the status of the IAM tail read):** `make smoke-load-tests` passed again (exit 0) on the production image of the branch head (same sandbox-only deviations: the image from a copy of the `Dockerfile` outside the repository that adds the CA bundle, `BUILD_IMAGE=0`, and a temporary `nofile` of 20 000 in `docker-compose.yml` reverted with `git checkout`; nothing committed). `health`: `checks` 100.00 % (101 of 101), `http_req_duration` p(99) 4.13 ms; `history`: `thresholds crossed: none`, 3 489 checks passed, 0 failed; `subscriptions`: `checks` 100.00 % (707 of 707), `event_delivery_latency` p(99) 22.82 ms and `http_req_duration` p(99) 20.68 ms (budget 50 ms). `GET /api/events/status` `.iamEvents` was read once a second from outside the stack during the whole run (74 reads, from the first one after the stack was healthy to the last one before it was removed): every read was `{"state":"running","reason":null,"position":"0","endOffset":"0","lag":"0","rejectedRecords":"0","closedStreams":"0"}`, so the IAM tail was running before, during and after the run, on the empty topic `iam.events.v1` (position 0, end offset 0, nothing closed). That is the evidence that the second tail ran and cost the three scenarios nothing: no scenario writes IAM records, so the cost of applying a record is the subject of the benchmark of story 6.1.

**Depends on:** 4.2

## Epic 6: Verification

### Story 6.1: Serialized verify step

As a maintainer, I want the whole verification list run once on the finished branch, so that the pull request is green before review.

**Acceptance Criteria:**

- **Given** every story done, **When** the targets of the verification section of `AGENTS.md` run in order, **Then** each passes or is reported with its reason (Docker-bound targets where no engine runs), and `make validate-helm-chart` runs for the `deploy/` change.
- **Given** the pull-request body, **When** it is written, **Then** it states the reading of AC3 (default: health 204 and the status route, the metric and the alert report; opt-in: health 500) and carries the result of the `#[ignore]` closure benchmark of story 2.2 (closure time and delivery stall for 100 000 and 5 000 subscribers with 1 and 10 types, against the 50 ms target; `tests/e2e/benchmark.rs`, run by hand with `cargo test --locked -p e2e-tests --test benchmark -- --ignored` in the development container).

**Tests:** the verification list.

**Result (wave 8, head of the branch after the review fixes of wave 7, `make -o ensure-deps` against the compose stack of the development environment, strictly serial):**

AC 1, the verification list of `AGENTS.md` in order:

| Target | Result |
| --- | --- |
| `validate-configuration`, `validate-invariants`, `secrets-scan` | pass |
| `lint-repo` | `lint-actions`, `lint-markdown`, `lint-shell`, `lint-docker`, `lint-toml`, `lint-spelling` pass; `lint-yaml` and `lint-prettier` fail only because the sandbox proxy CA is not trusted by the pip and npm containers (environment) |
| `lint-load-tests` | fails the same way (npm in the container does not trust the proxy CA; environment) |
| `validate-architecture-model`, `format-check`, `validate-manifest`, `check-crate-isolation`, `static-analysis`, `complexity`, `architecture`, `check-security`, `unused-dependencies`, `check-requirements`, `check-event-types`, `docs-check` | pass |
| `tests-with-coverage` | pass: lines 100.00 % (15 981 of 15 981), functions 100.00 % (2 683 of 2 683), regions 98.60 % (not gated) |
| `doc-tests` | pass |
| `e2e-tests` | pass: 104 scenarios, 867 steps; the IAM feature alone (`features/iam_stream_closure.feature`): 7 consecutive green runs after the wave 7 fixes; the whole e2e suite: 5 consecutive green runs |
| `integration-tests` | pass: 377 tests |
| `validate-contract-snapshots`, `validate-openapi-spec`, `openapi-diff` | pass |
| `graphql-diff` | fails: the npm container does not trust the proxy CA (environment) |
| `mutation-tests-diff` (base `origin/main`) | pass: 404 mutants, 274 caught, 130 unviable, 0 missed, 0 timeouts (59 min) |
| full mutation of `iam.rs`, `iam_tail.rs` and `iam_tail/**` (`make mutation-tests` with the file filter) | pass: 87 mutants, 64 caught, 23 unviable, 0 missed, 0 timeouts: `iam.rs` 10 caught and 11 unviable, `iam_tail.rs` 44 and 9, `iam_tail/state.rs` 8 and 3, `iam_tail/supervisor.rs` 2 and 0 |
| `build-prod-image` | fails in the sandbox (the build container does not trust the proxy CA); the image was built from a copy of the `Dockerfile` outside the repository with the CA bundle and used for the three targets below |
| `image-scan` | not run: the Trivy image cannot be pulled (Docker Hub answers 429 for the sandbox; environment) |
| `schemathesis-validate` | pass: 634 test cases generated, 634 passed, 18 of 19 operations tested (the WebSocket operation is excluded by the target; `DELETE /api/notifications/{id}` and `PUT /api/notifications/{id}/read` returned 404 for lack of stored data, a warning) |
| `smoke-load-tests` | pass, see story 5.3 |
| `bats` | 460 tests ok; the failures are the Docker-bound tests that build the image or run `graphql-diff` (G20 x2, G21, `make start` and its group, 17 tests not run after `setup_file` failed): environment |
| `validate-helm-chart` (the `deploy/` change) | `helm lint` and the 116 chart unit tests pass; `kubeconform` fails because it cannot download its schemas through the proxy (environment) |

The headers of the principal in Schemathesis: the OpenAPI snapshot declares the four `X-IAM-*` headers as plain strings, so the target generates arbitrary values for them. In addition a probe against the production image of the load-test stack sent, to SSE, WebSocket, GraphQL GET and GraphQL POST (plain and as a stream), 31 header cases each: the three text headers with a valid value, an empty one, 255, 256 and 1 000 characters, non-ASCII text and a blank; `X-IAM-Policy-Version` with 7, 0, empty, `-1`, `abc`, `1.5`, 40 digits and a non-ASCII digit; all four valid and all four invalid. Every status equals the status of the same request without the headers (SSE 200, WebSocket 101, GraphQL 200), no case was a 4xx, and `notification_iam_identity_headers_invalid_total` rose only for the invalid ones (`subject` 24, `session` 24 and `policy_version` 28 over the four routes that read the headers, which add up to the invalid cases listed; the plain JSON POST of GraphQL does not read them). The `subject_kind` count of that run (32, that is 8 invalid cases per route) is one case per route more than the invalid cases listed, so the "valid value" that was sent as `X-IAM-Subject-Kind` was probably not `user` or `service`; this record therefore does not claim that a valid kind was probed on the routes, and the count is not relied on. A valid kind is covered by the unit tests of `crates/notification/event-stream/application/src/http/identity/tests.rs` and by the e2e feature.

AC 2, the pull-request body states:

- **AC3.** The reading by default: with the IAM topic missing, `GET /api/health` answers 204, events are delivered, and the status route reports `iamEvents.state` `down` with its reason, the metric `notification_iam_events_tail_up` 0 and the alert `NotificationIamEventsDown`; with `IAM_EVENTS_REQUIRED=true` (opt-in) `GET /api/health` answers 500 and lists `iam_events`.
- **The closure benchmark of story 2.2** (`scripts/with-env.sh .env .env.test -- cargo test --release --locked -p e2e-tests --test benchmark -- --ignored --nocapture`, wave 8 run, 4 cores, sandbox). Closure total = wait + hold under the mutex + after; the target is 50 ms for a global closure of 100 000 subscribers.

| Subscribers | Types | Closed | Paced | Closure total | Hold under the mutex | Overlap delivery | Fan-out of the others, median | Fell behind |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 100 000 | 1 | 90 000 | yes | 15.49 ms | <= 9.37 ms | 28.14 ms | 14.67 ms | 0 |
| 100 000 | 1 | 100 000 | yes | 33.06 ms | <= 11.45 ms | 11.41 ms | 20.63 ms | 0 |
| 100 000 | 1 | 90 000 | no | 17.00 ms | <= 9.81 ms | 29.87 ms | 7.89 ms | 0 |
| 100 000 | 1 | 100 000 | no | 22.68 ms | <= 6.86 ms | 7.09 ms | 6.88 ms | 0 |
| 100 000 | 10 | 90 000 | yes | 13.04 ms | <= 8.11 ms | 17.36 ms | 16.18 ms | 0 |
| 100 000 | 10 | 100 000 | yes | 111.90 ms | <= 7.36 ms | 7.07 ms | 16.50 ms | 0 |
| 100 000 | 10 | 90 000 | no | 12.96 ms | <= 8.02 ms | 16.01 ms | 7.43 ms | 0 |
| 100 000 | 10 | 100 000 | no | 91.10 ms | <= 8.35 ms | 18.09 ms | 7.71 ms | 0 |
| 5 000 | 1 | 4 500 | yes | 0.43 ms | <= 0.45 ms | 0.52 ms | 0.36 ms | 0 |
| 5 000 | 1 | 5 000 | yes | 0.91 ms | <= 0.92 ms | 0.00 ms | 0.35 ms | 0 |
| 5 000 | 1 | 4 500 | no | 0.41 ms | <= 0.24 ms | 0.75 ms | 0.31 ms | 0 |
| 5 000 | 1 | 5 000 | no | 1.14 ms | <= 2.86 ms | 1.54 ms | 0.38 ms | 0 |
| 5 000 | 10 | 4 500 | yes | 0.80 ms | <= 0.69 ms | 0.96 ms | 0.37 ms | 0 |
| 5 000 | 10 | 5 000 | yes | 3.63 ms | <= 3.06 ms | 0.00 ms | 0.34 ms | 0 |
| 5 000 | 10 | 4 500 | no | 2.47 ms | <= 0.35 ms | 2.35 ms | 0.32 ms | 0 |
| 5 000 | 10 | 5 000 | no | 3.68 ms | <= 0.39 ms | 0.53 ms | 0.40 ms | 0 |

Reading: the work under the mutex (hold) is at most 11.5 ms in every row, and no delivery fell behind. The closure total is under 50 ms in 14 of 16 rows; the two rows over it (100 000 subscribers, 10 types, all closed: 111.9 ms paced and 91.1 ms unpaced) are dominated by the `after` part (104.5 ms and 82.7 ms), what follows the hold, outside the mutex: the wake of the other streams and the drops of the senders of 100 000 closed streams (the delivery of the other streams overlapped by 7.1 ms and 18.1 ms). The benchmark is evidence, not an assertion.

AC 1 and AC 2 are met with these reasons for the environment failures; the failing targets above are the only ones that did not pass, and none of them can pass in this sandbox.

**Depends on:** 5.1, 5.2, 5.3
