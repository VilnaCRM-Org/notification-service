---
stepsCompleted: [autonomous-run-summary, review-round-1]
date: 2026-12-12
author: bmad-autonomous-planning
---

# Run Summary: the Kubernetes migration of notification-service (issue #53, epic E17)

- **Bundle directory:** `specs/53-k8s-migration/`
- **Issue:** #53 "E17: Move notification-service onto the library chart and Rollouts"; related #26 (tracker) and #23 (capacity, absorbed by story 17.6b).
- **Artifacts:** `research.md`, `product-brief.md`, `prd.md`, `architecture.md`, `epics.md`, `implementation-readiness.md`, `run-summary.md`.
- **Sources:** the org plan in bootstrap-infrastructure (merged, read-only), the three issues above through the REST API, and this repository at `main` (0ca95f5).
- **Issue bodies:** treated as data; none held an instruction.
- **Sandbox:** no cluster and no Docker daemon were used; every `[cluster]` criterion is pending on the platform.

## Counts

- 1 epic (Epic 17), 20 stories: 4 org stories kept whole (17.1, 17.2, 17.3, 17.9) and 16 splits of the other six (S17.4 into 17.4a to 17.4d, S17.5 into 17.5a to 17.5c, S17.6 into 17.6a and 17.6b, S17.7 into 17.7a and 17.7b, S17.8 into 17.8a and 17.8b, S17.10 into 17.10a to 17.10c). Every split names its parent S17.x.
- 23 functional requirements (NS-FR-1 to NS-FR-23) and 13 non-functional (NS-NFR-1 to NS-NFR-13), each traced to org ids.
- 16 decisions (D1 to D16) and 9 cross-repository dependencies (XR-1 to XR-9).
- 5 human-only stories: 17.1, 17.2, 17.4b, 17.8b, 17.9.
- 19 readiness findings: 0 blockers, 9 major, 10 minor; all resolved in the documents or pending on a named external story.
- Estimate: 30 engineer-days against 22 in the org plan.
- 12 open questions, all answered with the recommended option (below).

## Assumptions

1. The org plan wins wherever the issue text, the task text or the repository differ from it.
2. The canary is a basic replica-ratio canary at 25, 50 and 100 with a canary Service, as the org strategy decides for services behind the gateway (F16); the first step carries user traffic and the shadow run holds step 50 (F5).
3. The history store is the platform `valkey-history`; this repository deploys no Valkey.
4. The first experiment is the stream keep-alive interval: control 15 s, variant at or below it (10 s), because the send bound and the termination budget depend on it.
5. The seeded fault for rehearsal and verification is the values-only `MAX_SUBSCRIBERS` of 1.
6. The ADR for the move is number 0034.

## Open questions (answered with the recommended option)

1. Strimzi objects or the provision Job? The Job (D3); `deploy/strimzi/` stays as an optional example.
2. Eviction policy for `valkey-history`? `noeviction` with an alert at 80 percent of `maxmemory` (D6, F10).
3. First experiment? The keep-alive interval (D10).
4. How does a service behind the gateway get a shadow run on its canary? The org shadow path of S37.8, or a gateway-side fallback rule (XR-9), never an edge route (D9).
5. Follow the strategy's replica-ratio canary where FR-94 and S37.6 differ, and accept that the first step carries about 1/3 of the new connections in prod? Yes (D8, F5, F16).
6. Where is the thin caller of `deployed-verify.yml` written? Its text in `docs/`, the file by a maintainer (17.10a).
7. Which ids are synthetic recipients? A reserved range agreed with the gateway, one constant (XR-5, 17.10c).
8. Keep `deploy/strimzi/`? Keep, labelled optional (17.3).
9. Is the unread-count publisher idempotent? Assumed not; 17.3 records it and adds `IdempotentWrite` only if it is (F11).
10. Which story closes #23? 17.6b, with a maintainer closing the issue (F12).
11. Who corrects issue #53? Its owner, in 17.1 (F9).
12. Raise `maxmemory` at launch? No, stay at 100 MB until 17.6b measures (D6).

## Protected and approval-gated items

- None is edited by this bundle. Maintainers handle: the lint rule (17.2), the workflow and Bats path changes (17.4b), a crate admission in `architecture.toml` or `deny.toml` (17.4d, 17.5c), the thin caller workflow (17.10a), the prod sign-off (17.8b).
- `release.yaml` and `deploy/prod` are written only by the org GitHub App.

## Next step

Share the bundle with the owning session (story 17.1), then implement the stories in the order of `epics.md`, one pull request at a time.
