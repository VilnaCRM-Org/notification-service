---
stepsCompleted: [autonomous-run-summary, design-review-1]
date: 2026-12-06
author: bmad-autonomous-planning
---

# Run Summary: close the streams of revoked sessions and changed permissions (issue #24)

- **Bundle directory:** `specs/24-iam-stream-closure/`
- **Issue:** #24 "feat: consume IAM events to close streams of revoked sessions and changed permissions", branch `feat/24-iam-stream-closure` from `main` at 8bdadf6 (which includes #16 and #17).
- **Artifacts:** `research.md`, `product-brief.md`, `prd.md`, `architecture.md`, `epics.md`, `implementation-readiness.md`, `run-summary.md`.
- **Size:** 6 epics, 15 stories (1.1, 2.1 to 2.3, 3.1 to 3.4, 4.1 to 4.3, 5.1 to 5.3, 6.1) in eight waves; 17 functional and 10 non-functional requirements; 15 decisions.
- **Revisions:** design review 1 (PASS WITH NOTES), applied in full; see [Design review 1](#design-review-1).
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
4. A closure ends only streams opened at or before the effective time plus `IAM_CLOSE_GRACE` (30 s), so replays and re-deliveries never cause spurious mass closures.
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
- IAM event contract: the service depends on the field names of `iam.session.revoked`, `iam.user_tokens.cut_off`, `iam.global_tokens.cut_off`, `iam.user_role.revoked` and `iam.user_role.updated` as the IAM code writes them, and on the transactional, read-committed production of the relay. A rename in IAM is a breaking change for the service.

## Protected and approval-gated items

- None. No protected file is planned for an edit; no new crate, feature or context.

## Design review 1

The review returned PASS WITH NOTES. Every finding was checked against the code before it was written into the plan; none was rejected.

| Finding | Verified against | Change |
| --- | --- | --- |
| 1 (major) revoked stream re-armed | `http/subscription.rs` `rearm` and `http/hub.rs` `resume` on `main` and on the #18 branch; the replay steps check only `hub_closed()` | D10: a `revoked` flag per entry, `HubError::Revoked` from `resume`, `subscribe` refuses, every step checks it first; FR-7; story 2.2 criteria and tests (window replay, Kafka replay, wait ahead, behind, live); "count falls once each transport has ended"; research risk 8; readiness 13 |
| 2 (major) backdated `tokensValidAfter` | gateway `apply_user_revocation_event.rs` (event time plus `JWT_CLOCK_SKEW`, `occurredAt` = now), `revoke_sessions.rs`, `set_global_token_cutoff.rs`, `prune_policy.rs` lines 7 and 57 | FR-4 and D5: `E` = the later of `tokensValidAfter` and `occurredAt` for both cutoffs; margin text of D5 and D6 fixed (`CUTOFF_MARGIN` 2 s for operator and global cutoffs, `JWT_CLOCK_SKEW` only for user-service cutoffs); story 3.1 test with `tokensValidAfter` before `occurredAt`; research table; readiness 14 |
| 3 (major) IAM task panic | `crates/service/src/background.rs` (a tail panic stops the node), `history/supervisor.rs` (restart pattern) | D9: own restarting supervisor, same `B` and last position, `down` with `the IAM tail failed`, `tail_up` 0, `notification_iam_events_restarts_total`; FR-12, NFR-2; story 4.2 criterion and tests; readiness 15 |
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

## Next step

Once #18 merged and the branch is rebased onto `main`, `/rs-sdlc-implement`, starting with wave 1 (stories 1.1, 2.1 and 3.2).
