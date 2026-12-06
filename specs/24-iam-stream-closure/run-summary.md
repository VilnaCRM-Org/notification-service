---
stepsCompleted: [autonomous-run-summary]
date: 2026-12-06
author: bmad-autonomous-planning
---

# Run Summary: close the streams of revoked sessions and changed permissions (issue #24)

- **Bundle directory:** `specs/24-iam-stream-closure/`
- **Issue:** #24 "feat: consume IAM events to close streams of revoked sessions and changed permissions", branch `feat/24-iam-stream-closure` from `main` at 8bdadf6 (which includes #16 and #17).
- **Artifacts:** `research.md`, `product-brief.md`, `prd.md`, `architecture.md`, `epics.md`, `implementation-readiness.md`, `run-summary.md`.
- **Size:** 6 epics, 15 stories (1.1, 2.1 to 2.3, 3.1 to 3.4, 4.1 to 4.3, 5.1 to 5.3, 6.1) in eight waves; 17 functional and 10 non-functional requirements; 15 decisions.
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
10. Invalid principal header values are treated as absent and counted, never refused.
11. ADR number 0032, because 0031 is held by the open #18 branch.
12. Bell notifications from IAM events (gateway FR-48) stay out of scope.

## Cross-repo dependencies

- api-gateway-service: document `X-IAM-Session` as a stable upstream header (it is set by `crates/service/src/bootstrap/gateway/pipeline/headers.rs` today and only covered by tests). Not blocking.
- Deploy repository: the `KafkaUser` `notification-service` needs `Read` and `Describe` on `iam.events.v1` (already present in the gateway's `deploy/platform/strimzi/kafkausers.yaml`); notification-service's own `deploy/strimzi/kafkauser.yaml` gets the same in story 4.3.
- IAM event contract: the service depends on the field names of `iam.session.revoked`, `iam.user_tokens.cut_off`, `iam.global_tokens.cut_off`, `iam.user_role.revoked` and `iam.user_role.updated` as the IAM code writes them, and on the transactional, read-committed production of the relay. A rename in IAM is a breaking change for the service.

## Protected and approval-gated items

- None. No protected file is planned for an edit; no new crate, feature or context.

## Next step

`/rs-sdlc-implement`, starting with wave 1 (stories 1.1, 2.1 and 3.2).
