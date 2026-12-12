---
stepsCompleted: [autonomous-implementation-readiness, review-round-1]
inputDocuments:
  - specs/53-k8s-migration/research.md
  - specs/53-k8s-migration/product-brief.md
  - specs/53-k8s-migration/prd.md
  - specs/53-k8s-migration/architecture.md
  - specs/53-k8s-migration/epics.md
date: 2026-12-12
author: bmad-autonomous-planning (implementation-readiness stage, plan iteration 1)
---

# Implementation Readiness: the Kubernetes migration of notification-service (issue #53, epic E17)

Verdict: ready to implement, conditional on the handshake of story 17.1 and on the platform stories named in `Depends on`.
The render, unit and document layers (17.2, 17.3, 17.4a, 17.4d, 17.5a to 17.5c, 17.10b, 17.10c as far as unit tests go) are ready and each of their criteria is checkable on GitHub CI without a cluster.
The criteria marked `[cluster]` wait for the platform stories of bootstrap-infrastructure and for the gateway; they stay pending and are never faked.
The plan follows the org architecture decision (migration strategy line 271) of a replica-ratio canary behind the gateway; where the issue text or the repository differs from the org plan, the org plan wins and the finding says so. F16, the inconsistency between that decision and FR-94 and S37.6, is open for the plan owner.

## Cross-check findings

Severity: Blocker (cannot start), Major (changes scope, order or ownership), Minor (wording, record or hygiene). There are no blockers; all nine majors are resolved in the documents or recorded as pending on a named external story.

1. **F1, Major. Strimzi against the platform Kafka.** The task text and the repository speak of Strimzi; the org plan (ADR-6) runs plain Kafka and provisions with the `kafka-provision` Job. Resolved: D3 and story 17.3 declare topic, user and ACLs in values; `deploy/strimzi/` becomes an optional example; the #19 connection settings are unchanged.
2. **F2, Major. Missing Kafka grants.** `deploy/strimzi/kafkauser.yaml` has no Write on `notifications` and no Read on the group `notification-history`, but ADR 0030 needs both. Resolved in 17.3 with the exact list of S17.3.
3. **F3, Major. The service cannot trust a private Valkey CA.** `rediss://` verifies against the public roots only, while the platform issues Valkey certificates from its own CA and S36.42 requires TLS and AUTH. Not in the org story list. Resolved: D5 and story 17.4d add `VALKEY_TLS_CA_FILE`; a crate admission, if needed, goes to a maintainer under the label.
4. **F4, Major. One-shard Valkey against the documents.** `docs/operations.md` asks for three masters or more; the platform runs one shard with a replica and a scripted promotion. Resolved: D7, 17.4c, 17.4d (client tested against one shard) and the promotion drill in 17.9.
5. **F5, Major. The first canary step carries user traffic.** On two prod replicas the replica-ratio canary runs one canary pod next to two stable pods at step 25 (about 1/3 of the pods) and one next to one at step 50 (1/2), behind the one Service the gateway uses, so the canary pod receives its share of new connections as soon as it is ready.
   No valid replica-ratio configuration keeps a ready pod off that Service. The shadow analysis therefore holds step 50, not step 25; the pre-user guarantee rests on the same digest having passed the shadow run in test (D8, D9, 17.5b).
6. **F6, Major. The shadow path for a service behind the gateway depends on platform work.** The canary-Service routing and token validation for services behind the gateway are S37.5 to S37.8 and gateway stories. Pending on XR-4, XR-5 and XR-9 (the gateway-side fallback); the schema test forces the plugin feature or the fallback, so the step cannot be lost silently (17.5b).
7. **F7, Major. The estimate grows from 22 to 30 engineer-days.** The additions are 17.4c (1), 17.4d (1.5), 17.5b (1.5), 17.5c (3, including the per-connection keep-alive code) and 17.10c (1.5), less 0.5 saved in 17.4a and 17.4b. Each follows an org requirement (FR-34, FR-92, FR-94, FR-43, FR-102). To be reflected in the org schedule by its owner.
8. **F8, Major. Workflow and protected-test edits.** The chart move touches `publish.yml`, `helm.yml` and `tests/CLI/bats/make_helm_chart.bats`, and the thin caller of `deployed-verify.yml` is a workflow. No agent edits these. Resolved: story 17.4b is human-only, 17.10a gives the caller text in `docs/`.
9. **F9, Minor. Issue #53 is stale.** It omits S17.10, states replication factor 1 only and lacks E36 in the dependencies. Corrected by its owner in 17.1 (third criterion).
10. **F10, Minor. Eviction policy is unspecified in the org plan.** D6 recommends `noeviction` with an alert at 80 percent; the platform owner (XR-2) confirms.
11. **F11, Minor. `IdempotentWrite`.** The org plan says "if used". Story 17.3 records whether the unread-count publisher is idempotent.
12. **F12, Minor. Issue #23 is partly done.** The shutdown defaults (60 s budget in the chart), the partition guard and the multi-partition ADR (0029) exist; only the target-platform baseline remains (17.6b).
13. **F13, Minor. The synthetic range.** The org plan names synthetic tenants but no id range for a notification recipient. 17.10c and XR-5 fix one constant with the gateway.
14. **F14, Minor. S17.9 lives in bootstrap-infrastructure.** It is kept as a pointer story with this repository's evidence (the seeded bad revision) and is human-only.
15. **F15, Minor. An ADR is needed.** The move supersedes parts of ADR 0028 (chart path and template names). Story 17.4a writes ADR 0034 and the row of the ADR list.

16. **F16, Major. The org plan is inconsistent on the canary.** FR-94 and S37.6 prescribe a `trafficRouting` block with `setCanaryScale`, a managed header route, `matchTrafficWeight` and steps 5, 25, 50, 100; the migration strategy decides a replica-ratio canary for services behind the gateway and the Gateway API plugin only for edge-routed sites (line 271, repeated at lines 779 and 1246;
org research line 192), and S17.5 and FR-56 say 25, 50, 100 by replica ratio. notification-service has no HTTPRoute on its hop, so the plugin cannot shift user traffic to it.
    The bundle follows the strategy (D8, 17.5a, 17.5b). Open for the org plan owner, who must amend FR-94 and S37.6 or the strategy.
    The text of S17.5 should be corrected in the org plan by its owner.
17. **F17, Minor. Story 17.8b is human-only.** This changes the scope of org S17.8 (which has no human-only mark), following the owner's decision that prod promotion and sign-offs are human-only. The ref itself is still moved only by the org GitHub App.
18. **F18, Minor. The experiment is bound by the shutdown budget.** `STREAM_KEEP_ALIVE` is also the stalled-send bound and must stay below `SHUTDOWN_GRACE_PERIOD`, so every variant is at or below the control (D10, 17.5c); a per-connection keep-alive is new code, which F7 counts.
19. **F19, Minor. The Valkey port.** The org network rules list 16379 beside 6379 for `valkey-history`; 16379 is the cluster bus. The service opens only 6379 (D4, 17.4c), which is tighter and contradicts nothing.

## Checks made on the bundle

- **Heading contract.** `prd.md` has `## Executive Summary`, `## Functional Requirements`, `## Non-Functional Requirements` and `## Product Scope`; `architecture.md` has `## Tech Stack` with the Rust toolchain and crates only; `epics.md` has one `## Epic 17` and `### Story` headings with unique ids.
- **Org coverage.** S17.1 to S17.10 each map to a story of the same number; every split names its parent; no org story is dropped and none is renumbered.
- **Requirement coverage.** Every `NS-FR` and `NS-NFR` appears in at least one story (traceability table of `prd.md`); every org id the task names (FR-25, FR-43, FR-56, NFR-5, NFR-21) and the ones the org epic adds (FR-81, FR-92) is traced.
- **Acceptance criteria.** Every criterion is a Given, When, Then line; no story has more than 9.
- **Owner decisions.** No AWS (NS-FR-21), no service-side rate limiting and gateway authorization (NS-FR-22, D12), history in Valkey Cluster with `{owner}` tags, the cluster-async client and no locks (D4 to D7, ADR 0030 unchanged), release safety (NS-FR-10, NS-FR-11, NS-FR-12), SSE specifics (NS-FR-15, NS-FR-16, D11).
- **Human-only steps.** 17.1, 17.2, 17.4b, 17.8b and 17.9 are marked; no story edits protected configuration, `CODEOWNERS`, workflows, linter configuration, `AGENTS.md`, `CLAUDE.md` or `.claude/**`.
- **Dependencies.** Every story depends only on earlier stories of the order paragraph or on named org stories; the graph has no cycle.
- **Budget.** No new paid component; `valkey-history` fits the memory table and a raise of `maxmemory` stays inside the 72 GB of the three fixed-price nodes (D6, D15).

## Open risks after this review

- The shadow path (F6) and the Valkey TLS stories of the platform (S36.42) are the longest external chains; the `[cluster]` criteria of 17.4c, 17.5b and 17.7a wait on them.
- The measurement of 17.6b may show that 100 MB of `maxmemory` is too small; the lever is a platform values change, recorded in the story.
- On two replicas the canary is 1/3 and then 1/2 of the pods, and the first step reaches users before the shadow run ends in prod; the plan accepts this and relies on the test shadow run of the same digest.
