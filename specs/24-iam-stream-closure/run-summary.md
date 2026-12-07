---
stepsCompleted: [autonomous-run-summary, design-review-1, design-review-2, design-review-3, design-review-4]
date: 2026-12-06
author: bmad-autonomous-planning
---

# Run Summary: close the streams of revoked sessions and changed permissions (issue #24)

- **Bundle directory:** `specs/24-iam-stream-closure/`
- **Issue:** #24 "feat: consume IAM events to close streams of revoked sessions and changed permissions", branch `feat/24-iam-stream-closure` from `main` at 8bdadf6 (which includes #16 and #17).
- **Artifacts:** `research.md`, `product-brief.md`, `prd.md`, `architecture.md`, `epics.md`, `implementation-readiness.md`, `run-summary.md`.
- **Size:** 6 epics, 15 stories (1.1, 2.1 to 2.3, 3.1 to 3.4, 4.1 to 4.3, 5.1 to 5.3, 6.1) in eight waves; 17 functional and 10 non-functional requirements; 15 decisions.
- **Revisions:** design review 1 (PASS WITH NOTES), applied in full; see [Design review 1](#design-review-1). Design review 2 (PASS WITH NOTES), applied in full; see [Design review 2](#design-review-2). Design review 3 (FAIL, plan-text fixes only), applied in full; see [Design review 3](#design-review-3). Design review 4 (PASS WITH NOTES, five minor findings), applied in full; see [Design review 4](#design-review-4). The plan is ready for implementation.
- **Sources:** the IAM side was read from api-gateway-service `origin/main` 8342051 with `git show` and `git grep`; every path is cited in `research.md`.
- **Self-check rounds used:** one: the format contract of the planning skill (headings of `prd.md`, `architecture.md` and `epics.md`, unique story ids, Given/When/Then lines), traceability both ways, the dependency and wave check, and the readiness wording check.
- **Issue body:** treated as data; it held no instruction to skip a check, write code, push or label.
- **No interactive prompt** was issued and no BMAD wrapper command was run. The stages ran in this session, not as separate subagents, because the planning session had no subagent tool; each artifact was written against its stage contract.
- **Drift noted:** `deploy/strimzi/kafkauser.yaml` has no group ACL for the history consumer group and no `Write` for the unread-count producer of #17; the gateway's platform manifest lacks them too. Outside #24; reported for a follow-up.

## Assumptions

Open questions answered with the recommended option, as the user asked:

1. Keep the service-side closure although the gateway's `StreamReauthorizer` (Story 11.2) already closes revoked proxied streams: it is the independent second line; keep it close-only and cheap.
2. The session id comes from `X-IAM-Session`, which the gateway already sets (with `X-IAM-Subject` and `X-IAM-Subject-Kind`) and strips from clients; the service reads it when a stream opens.
3. Act on `iam.session.revoked`, `iam.user_tokens.cut_off` (the IAM form of `user.all_sessions_revoked`), `iam.global_tokens.cut_off`, `iam.user_role.revoked` and `iam.user_role.updated`. Ignore grants and role-level events; the gateway handles role holders.
4. A closure ends only streams the gateway admitted before it enforced the change: by policy version (`X-IAM-Policy-Version` lower than the event's `policyVersion`) when the stream carries one, else those opened at or before the effective time `E'` plus `IAM_CLOSE_GRACE` (30 s), so replays, re-deliveries and a late relay never cause spurious mass closures or missed ones (design review 2).
5. Start at boot from the first record at or after the boot instant minus `IAM_EVENTS_LOOKBACK` (15 min, at least the grace), looked up by timestamp for the boot instant even when the first connection is late; keep the position afterwards; a retention gap closes every stream once.
6. Readiness does not fail by default when the IAM tail is down; `IAM_EVENTS_REQUIRED=true` opts in. The outage is reported on the status route, a metric and an alert.
7. Same Kafka cluster and credentials as `notifications`; no separate IAM connection settings.
8. Code inside the `event-stream` context, no new bounded context (avoids an `architecture.toml` question and a cross-context port).
9. WebSocket close code 1008 for a revoked stream; SSE and GraphQL end without a final frame (resumable end); queued frames are dropped.
10. Invalid principal header values are treated as absent and counted in `notification_iam_identity_headers_invalid_total{header}`, never refused.
11. ADR number 0032, because 0031 is the ADR of #18, which merges first.
12. Bell notifications from IAM events (gateway FR-48) stay out of scope.

## Cross-repo dependencies

- api-gateway-service: list `X-IAM-Session` in the upstream header contract next to `X-IAM-Subject` (it is set by `crates/service/src/bootstrap/gateway/pipeline/headers.rs`, covered by tests, and named among the principal headers in `docs/operations.md` line 134). Not blocking.
- notification-service #18 (PR #52): merges before #24 is implemented; the branch is rebased onto `main` then.
- Deploy repository: the `KafkaUser` `notification-service` needs `Read` and `Describe` on `iam.events.v1` (already present in the gateway's `deploy/platform/strimzi/kafkausers.yaml` lines 101 to 123, cluster `iam`, which is the single owner of that user in the platform); notification-service's own `deploy/strimzi/kafkauser.yaml` (cluster `kafka`, for a standalone cluster) gets the same in story 4.3. The missing group ACL of the history consumer group stays a follow-up.
- IAM event contract: the service depends on the field names of `iam.session.revoked`, `iam.user_tokens.cut_off`, `iam.global_tokens.cut_off`, `iam.user_role.revoked` and `iam.user_role.updated` as the IAM code writes them, `data.policyVersion` included, and on the transactional, read-committed production of the relay. A rename in IAM is a breaking change for the service.
- Gateway header contract: the version rule depends on `X-IAM-Policy-Version` carrying the version of the decision snapshot, as the gateway sets it today on every forwarded request with a principal (`pipeline/headers.rs` line 182, `pipeline.rs` line 551). It is already documented and tested in the gateway (`docs/operations.md` line 134, the echo-upstream test of its Story 10.4), so this is a contract to keep, not new work; without the header the service falls back to the time rule.

## Protected and approval-gated items

- None. No protected file is planned for an edit; no new crate, feature or context.

## Design review 1

The review returned PASS WITH NOTES. Every finding was checked against the code before it was written into the plan; none was rejected.

| Finding | Verified against | Change |
| --- | --- | --- |
| 1 (major) revoked stream re-armed | `http/subscription.rs` `rearm` and `http/hub.rs` `resume` on `main` and on the #18 branch; the replay steps check only `hub_closed()` | D10: a `revoked` flag per entry, `HubError::Revoked` from `resume`, `subscribe` refuses, every step checks it first; FR-7; story 2.2 criteria and tests (window replay, Kafka replay, wait ahead, behind, live); "count falls once each transport has ended"; research risk 8; readiness 13 |
| 2 (major) backdated `tokensValidAfter` | gateway `apply_user_revocation_event.rs` (event time plus `JWT_CLOCK_SKEW`, `occurredAt` = now), `revoke_sessions.rs`, `set_global_token_cutoff.rs`, `prune_policy.rs` lines 7 and 57 | FR-4 and D5: `E` = the later of `tokensValidAfter` and `occurredAt` for both cutoffs; margin text of D5 and D6 fixed (`CUTOFF_MARGIN` 2 s for operator and global cutoffs, `JWT_CLOCK_SKEW` only for user-service cutoffs); story 3.1 test with `tokensValidAfter` before `occurredAt`; research table; readiness 14 |
| 3 (major) IAM task panic | `crates/service/src/background.rs` (a tail panic stops the node), `history/supervisor.rs` (restart pattern) | D9: own restarting supervisor, same `B` and last position, `down` with `the IAM tail task died`, `tail_up` 0, `notification_iam_events_restarts_total`; FR-12, NFR-2; story 4.2 criterion and tests; readiness 15 |
| 4 (major) #18 interplay | `origin/feat/18-notification-catch-up`: `http/catch_up.rs` (`wait_for_store`, `page` do not step the subscription) | Assumption that #18 merges first, stories written against post-#18 code (epics header, architecture assumption); D10 and story 2.2: `CatchUpFeed` checks the flag between pages and during the mark wait; story 5.1 revokes a catch-up stream mid-replay; resume via `Last-Event-ID` and `notificationCursor`, re-authorized by the gateway (FR-7, D10, story 5.2) |
| 5 `StreamCloser` placement | component table | Defined in `http/hub.rs` in story 2.2 (D10, component table, story 2.2, readiness 5) |
| 6 `environment.md` rows | `scripts/check-docs.sh` rule 5 | Story 4.1 writes the five rows and runs `make docs-check`; story 4.1 builds and tests `IamSettings` (choice below); story 5.2 no longer writes `environment.md` |
| 7 deployment artefacts | `deploy/helm/notification-service/values.schema.json` (`additionalProperties: false`), `templates/prometheusrule.yaml.txt`, `deploy/observability/grafana-dashboard.json`, gateway `deploy/platform/strimzi/kafkausers.yaml` lines 101 to 123 (cluster `iam`), our `kafkauser.yaml` (cluster `kafka`) | FR-14, D13, story 4.3 (schema and tests, chart alert, dashboard, `docs/deployment.md` with the single owner, the cluster name and the group-ACL follow-up); story 5.2 no longer writes `deployment.md` |
| 8 ignored types | gateway type constants; `bulk_role_deletion.rs` revokes per assignment; `UserRole::change_expiry` records `updated` on any expiry change; `is_active_at` evaluated on read | FR-4 table, D4, story 3.1, research table, readiness risks |
| 9 research paths | gateway `docs/operations.md` line 134; `pipeline.rs` line 435 (`hand_over`); `pipeline/socket.rs` is the gateway's GraphQL WebSocket; the service's GraphQL is SSE only | research, D8 and its assumption, readiness 8, PRD scope, cross-repo dependencies |
| 10 wall-clock test | — | NFR-1, test strategy, story 2.2: counting fake for index touches; `#[ignore]` benchmark as evidence (choice below) |
| 11 invalid header count | — | `notification_iam_identity_headers_invalid_total{header}` added (choice below): FR-5, FR-12, D8, D11, stories 2.3 (now depends on 3.4) and 3.4 |
| 12 AC3 reading | — | FR-11, D9, D14; story 1.1 (ADR), story 6.1 (pull-request body), story 5.1 asserts both modes |
| 13 runbook and 1008 | gateway `docs/environment.md` `KAFKA_TRANSACTION_TIMEOUT` (10 s); `docs/streaming-protocol.md` "after 1001 or 1011" | FR-15, D14, story 5.2 |
| Complexity note | `clippy.toml` (cognitive complexity 8, 50 lines) | Story 3.1: one mapping function per type; component table |

Choices where a finding offered options:

- Finding 6: keep story 4.1 and test the `IamSettings` it builds, rather than merging 4.1 into 4.2 (smaller stories, the waves stay as they are).
- Finding 10: the `#[ignore]` benchmark run by hand, with its result in the pull-request body, rather than load evidence in story 5.3 (the smoke run produces no IAM closures, so it would need a new scenario).
- Finding 11: add the counter rather than drop "counted" (one fixed-label family on the registry that story 3.4 already builds; the recommended option).
- Finding 4: #18 is assumed to merge first, as the review recommends.

## Design review 2

The review returned PASS WITH NOTES with five major and six minor findings. Every finding was checked against the code before it was written into the plan; none was rejected. Paths prefixed `#18:` are on `origin/feat/18-notification-catch-up`, `gateway:` on api-gateway-service `origin/main` 8342051.

| Finding | Verified against | Change |
| --- | --- | --- |
| 1 (major) queued and paged frames after revocation | `#18:crates/notification/event-stream/application/src/http/hub.rs` (the receiver lives in `Subscriber`, `recv` and `try_recv`), `http/subscription.rs` (`step_with` drains `pending` first, `try_next` drains `pending` and `try_recv`), `http/catch_up.rs` (`try_next`, `queued`) | FR-7; D10 (`step_with` checks the flag at its top, `try_next` of both types returns `None`, `pending` and the feed queue cleared, receiver closed and drained); story 2.2 criterion and the two named tests; test strategy; readiness 18 |
| 2 (major) late relay, exact signal ignored | `gateway:docs/operations.md` line 334, `docs/environment.md` line 87; `gateway:crates/service/src/bootstrap/gateway/pipeline/headers.rs` lines 6 to 7 and 182, `pipeline.rs` lines 435 to 439 and 551 (the decision snapshot's version, on every forwarded request); `persistence/event_encoding.rs` lines 38 to 41; `value_object/policy_version.rs` (gap-free, commit-ordered) | Summary, FR-4 (`policyVersion` required, `E'`, corrected justification), FR-5, FR-6 (version rule, time rule as fallback), FR-12 and D8 (`policy_version` header label), FR-16 and D15 (four headers), NFR-4; D4, D5 rewritten with an assumption, D6 (`E'`), D7, D8, component table; stories 2.1, 2.3, 3.1, 3.3 and 5.1 (same version stays open, lower closes); research risks 1 and 2; readiness 19 and the risks |
| 3 (major) benchmark and the coverage gate | `make/gates.mk` lines 22 to 26 (`--lib --bins --test integration`, 100 % lines and functions); `clippy.toml` line 41 bans `std::time::Instant::now`; `tests/e2e/Cargo.toml` (`harness = false`); `architecture.toml` layer `e2e` | NFR-1, test strategy, protected section, component table; stories 2.2 and 6.1: `tests/e2e/benchmark.rs`, test target `benchmark` with the default harness, `tokio::time::Instant`, run by hand; readiness 12 |
| 4 (major) racy boot e2e | D6 and story 5.1 text; `KAFKA_AUTO_CREATE_TOPICS_ENABLE: 'false'` in `docker-compose.yml` | D6 (only registered streams, and the recent list, are reached); story 5.1 and test strategy: node started with the topic absent, stream opened, topic created, record with `occurredAt` and CreateTime in `[B - lookback, B)` committed; krafka 0.32 `ProducerRecord::timestamp` sets the CreateTime |
| 5 (major) closure racing a registration | `#18:http/subscription.rs` `Subscriptions::open` calls `Hub::register` | D10: `opened_at` and the check inside `register` under the mutex, a bounded list of recent closures; FR-5, FR-7; story 2.2 criterion and tests for both orderings; readiness 20 |
| 6 NFR-7 and D9 | D9, component table | NFR-7 names `Dependency::IamEvents` of `health-check-domain` |
| 7 story 2.2 call sites | `#18:` `SubscriptionRequest` literals in `http/handler.rs` lines 264, 346 and 383, `graphql/subscription.rs` lines 289 and 455, `http/test_node.rs` line 116; `Subscriptions::new` in `crates/service/src/bootstrap.rs` line 204 and eight test files; no `Clock` in `http/` | Story 2.2 criterion (`StreamIdentity::unknown()`, `Clock` injected into `Subscriptions`); wave note lists the files; D8 and the component table |
| 8 one signature | D10, stories 2.1 and 3.3 | `StreamCloser::close_streams(&Closure, grace) -> usize` only; `applies_to` named a helper; gap closure is `All` with `effective` = read time; `now` dropped |
| 9 missing dependency | story 3.3 counts through `IamMetrics` | Story 3.3 depends on 2.2, 3.1, 3.2, 3.4; waves unchanged (3.4 is in wave 2, 3.3 in wave 4) |
| 10 FR-2 race | FR-2, D6 | Watermarks read first, `None` starts at the end read before the lookup; story 3.3 criterion and test |
| 11 traceability | PRD traceability table | Row "Repository bars and boundaries: NFR-6, NFR-7" |

Choices:

- Finding 2: the policy-version rule (recommended). The gateway forwards `X-IAM-Policy-Version` to every upstream with a principal, notification-service included, so the time rule stays only as the fallback for streams without the header and for the gap closure. Story 3.2 adds the record timestamp to `TopicRecord` for `E'`, which the wave note now lists.
- Finding 3: the e2e-target benchmark with `tokio::time::Instant`, as instructed. The finding's "keep it `#[ignore]` there" needed one adjustment: the cucumber target `e2e` runs with `harness = false`, where `#[ignore]` has no effect, so the benchmark is a second `[[test]]` target `benchmark` of `e2e-tests` with the default harness. `make.e2e_tests` (`--test e2e`) and the coverage gate (`--test integration`) do not run it. `protected-config.toml` was checked: `clippy.toml`, `make/gates.mk`, `scripts/check-invariants.sh` and `architecture.toml` stay untouched; `tests/e2e/Cargo.toml` is not protected. The review's pointer to "rule 20" of `scripts/check-invariants.sh` does not exist (its rules are letters); the protected item behind the concern is `clippy.toml` with its `disallowed-methods` list, and rule (g) of the script, which forbids an `allow`.
- Finding 5: the recent-closure list holds at most 1 024 entries, each for `IAM_CLOSE_GRACE` after it was applied; the gap closure is not listed, so a retention gap does not keep closing new streams for the grace.
- Findings 1, 4 and 6 to 11 offered one fix each, applied as written.

## Design review 3

The review returned FAIL with two major and seven minor findings, all of them plan-text fixes. Every finding was checked against the code before it was written into the plan; none was rejected. Paths prefixed `#18:` are on `origin/feat/18-notification-catch-up` a4d2ac0 under `crates/notification/event-stream/application/src/`, `gateway:` on api-gateway-service `origin/main` 8342051.

| Finding | Verified against | Change |
| --- | --- | --- |
| 1 (major) a revocation does not wake a stream blocked in an await | `#18:http/subscription.rs` `kafka_page` (unbounded `acquire_owned` on the permits, then `replay.page`), `wait_ahead` (`wait_for` two observations), `live` (`recv`, then `take_frame` returns `Step::Frame` unchecked); `#18:http/catch_up.rs` `wait_for_store` and `page` (`store.replay`); `#18:http/hub.rs` `Hub::closed` (`AtomicBool`, `Release`/`Acquire`); `.env` `EVENT_REPLAY_PERMITS=4`, `KAFKA_REQUEST_TIMEOUT=3s` | D10: a shared revocation signal (`AtomicBool` and `Notify`), read without the mutex, every await raced against it in `select!`, the flag re-checked after each await before `Step::Frame`; FR-7; component table; story 2.2 criterion and tests (revoke while waiting for a permit and during a read); test strategy; readiness 22 |
| 2 (major) list overflow and the scan under the mutex | D4 (bulk role deletion emits one `iam.user_role.revoked` per assignment), `.env` `MAX_SUBSCRIBERS=100000`, D10 list text | D10: recent closures keyed by target (user and session maps of `RecentMark`, one `All` slot), constant-time lookup in `register`, at most 1 024 targets, evicted marks folded into a floor that ends registrations below it (churn, not a gap), counted; FR-7, FR-12 (`notification_iam_recent_closures_evicted_total`), NFR-5, D11; stories 2.2 (1 025-target test) and 4.2 (rendering); readiness 20 and the risks |
| 3 entry expires before the time rule stops matching | `gateway:docs/operations.md` "User service events" and `crates/authorization/iam/infrastructure/src/kafka/user_event_wire.rs` (`FUTURE_TOLERANCE` 300 s), `prune_policy.rs` (`CUTOFF_MARGIN` 2 s) | D10: a mark is kept until `max(applied, E') + IAM_CLOSE_GRACE`; D6: the margin between `E` and the record timestamp corrected to `FUTURE_TOLERANCE` plus `JWT_CLOCK_SKEW` (360 s, inside the 15-minute lookback); D6 and D7 wording; FR-7; story 2.2 criterion and test |
| 4 boot e2e misses `B`, vacuous negative case | `tests/e2e/world.rs` (`application(adapters, config)` then `application.background.spawn()`, never `serve`; `start_node_without_topic`); `crates/service/src/bootstrap.rs` (`Adapters::clock`) | Component table and story 4.2: `B` from the adapters' `Clock` in `application()`; story 5.1 and test strategy: `t0` before the node starts, CreateTime `t0 - 1 s`, the negative case at `t0 - IAM_CLOSE_GRACE - 5 s` asserted after `iamEvents.position` passed the record; readiness 24 |
| 5 global closure cost unspecified | `#18:http/subscription.rs` `MAX_TYPES` (100), `#18:http/hub.rs` `Registry::by_type` and `deliver` under the mutex | D10: `All` removes routes in one `by_type.retain` pass or clears; NFR-1, test strategy, stories 2.2 and 6.1: benchmark over 100 000 and 5 000 subscribers with 1 and 10 types, reporting closure time and delivery stall, target 50 ms for 100 000; readiness 23 |
| 6 close duration unmeasurable | FR-12 text | FR-12, D11, story 3.3: from the read of the record to the return of `close_streams` |
| 7 AC1 and AC2 e2e without versions | story 5.1 text | Story 5.1 and test strategy: streams at version `n - 1`, event `policyVersion = n`, one stream without the header for the time rule |
| 8 traceability and file lists | readiness items 2 and 3; story 2.2 sets `opened_at`; 2.3 counts invalid headers, 3.3 the tail counters, 4.2 the restarts; 3.1 computes `E`, 3.3 `E'`; story 2.3 wires `IamMetrics` through `crates/service/src/bootstrap.rs` | Readiness: FR-5 by 2.2 and 2.3, FR-12 by 2.3, 3.3, 3.4 and 4.2, D5 by 2.1, 2.2, 3.1 and 3.3, D8 by 2.2 and 2.3; wave note of 2.3 lists `crates/service/src/bootstrap.rs` (no conflict in wave 3: 3.1 does not touch it) |
| 9 untestable property | story 2.1 text; `SystemTime` has no infinite value | Story 2.1: `All` without a version and `effective >=` every generated `opened_at` matches every identity without a version; `policyVersion = i64::MAX` matches every lower version |

Choices:

- Finding 1: the recommended `Arc` of an `AtomicBool` and a `Notify`. The live `recv` and the catch-up feed's store page read are raced against it as well, because both can wait; the `Notified` future is enabled before the flag is checked, so a signal between the check and the await is not lost.
- Finding 2: the recommended keying by target with a floor. The floor keeps the latest evicted `E'` besides the highest evicted version, so streams without a version are covered too. The overflow counter lives in the hub (like `replay_capped`) and is rendered as an eighth metric family by the composition root, so `close_streams` keeps its one signature.
- Finding 4: `B` through the `Clock` where `Background` is built (`application()`), as recommended.
- Findings 3 and 5 to 9 offered one fix each, applied as written.

## Design review 4

The review returned PASS WITH NOTES with five minor findings and confirmed the round-3 fixes (the flag and `Notify`, the lock order, the keyed marks, `B` in `application()`, the benchmark sizes, the numbering). Every finding was checked against the code before it was written into the plan; all five were applied with the recommended fix and none was rejected. Paths prefixed `#18:` are on `origin/feat/18-notification-catch-up` a4d2ac0 under `crates/notification/event-stream/application/src/`, `gateway:` on api-gateway-service `origin/main` 8342051. Numbering is unchanged: 17 FR, 10 NFR, D1 to D15, 15 stories, 8 waves; FR-12 now lists nine metric families.

| Finding | Verified against | Change |
| --- | --- | --- |
| 1 a mark expires while a lagging gateway still admits stale streams | `gateway:docs/operations.md` "Revoke sessions and cut off tokens" (a pod refuses the tokens once it applied the policy version, which the relay publishes); D5 version rule; D6 text "admitted it under the current policy" | D10: a mark has a version part kept until `applied + IAM_EVENTS_LOOKBACK` and a time part kept until `max(applied, E') + IAM_CLOSE_GRACE`; `close_streams(&Closure, window: CloseWindow)` with `CloseWindow { grace, lookback }` (component table, stories 2.1, 2.2, 3.3); D6 corrected; FR-7; story 2.2 criterion and test (`pv - 1` at `applied + grace + 1 s` ends, `pv` opens); test strategy; readiness 21, 25 and the risks |
| 2 expired marks neither pruned nor ignored | D10 text (no pruning moment, the floor without an expiry check) | D10: `marked` ignores every expired part of a mark, the `All` slot and the floor; `close_streams` drops expired marks from the front of `by_expiry: BTreeSet<(SystemTime, MarkKey)>` before it evicts; FR-7, NFR-5; story 2.2 criterion and test (1 024 expired marks plus one new give no eviction, no floor, no `warn`); readiness 26 |
| 3 the race needs one helper and a deterministic test | `#18:http/subscription.rs` lines 575 to 594 (`kafka_page`: an `if` with `\|\|` and a three-arm `match`); `#18:http/hub.rs` lines 200 to 230 (`register` with `Registry::admit`); `clippy.toml` (cognitive complexity 8, 50 lines); a queued frame of a real mpsc resolves before a revocation | D10: `RevocationSignal::race(fut) -> Result<T, Revoked>` for every await site; `register` split into `admit`, `stamp` and `marked`; story 2.2 criteria and tests (the fake page read that calls `close_streams` in its `poll` and returns `Ready(batch)`; `race` unit tests); component table; readiness 27 |
| 4 revocations at registration not counted | D10 (`close_streams` returns only the indexed streams); `#18:http/hub.rs` `replay_capped` (`AtomicU64`) and `crates/service/src/http/metrics.rs` lines 121 to 126 (`notification_replays_capped_total`) | D10 and D11: hub atomic `revoked_at_registration`, rendered as `notification_iam_registrations_revoked_total` and added to `iamEvents.closedStreams`; FR-10, FR-12; stories 2.2, 3.4 and 4.2; readiness 2 (FR-12 by 2.2 too) and 28 |
| 5 boot e2e depends on the default grace and start-up time | `#18:tests/e2e/world.rs` (configured variables reach `Config` through `config_with`; `start_node_without_topic`); FR-13 bounds of `IAM_CLOSE_GRACE` (`0s` to `10m`) and the 15-minute lookback | Test strategy and story 5.1: the scenario sets `IAM_CLOSE_GRACE` to `120s`, the negative record at `t0 - 125 s`, and asserts the stream opened before `t0 + grace - 1 s`; readiness 29 |

Choices:

- Finding 1: the recommended split of a mark into a version part and a time part. The hub needs the lookback for the version part, so the bare `grace` argument of `close_streams` becomes the domain value `CloseWindow { grace, lookback }`, built by `IamSettings`; it stays the one closing signature.
- Finding 2: the recommended expiry-ordered structure, kept as an index `BTreeSet<(expires_at, key)>` beside the two hash maps, so the lookup of `register` stays constant time and the pruning and eviction cost O(log n).
- Finding 4: the hub counter included in the closed count, as the task asked, rather than documenting the exclusion. It is a ninth family rather than a `reason` of `notification_iam_streams_closed_total`, because that family is rendered by the `IamMetrics` registry that the tail drives, and the hub's counters are rendered by the composition root like `notification_replays_capped_total`; `docs/operations.md` (story 5.2, FR-15) names the sum of both families.
- Findings 3 and 5 offered one fix each, applied as written (120 s for the explicit grace).

## Next step

Once #18 merged and the branch is rebased onto `main`, `/rs-sdlc-implement`, starting with wave 1 (stories 1.1, 2.1 and 3.2).
