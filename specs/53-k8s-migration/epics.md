---
stepsCompleted: [validate-prerequisites, design-epics, create-stories, final-validation]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/53
  - specs/53-k8s-migration/research.md
  - specs/53-k8s-migration/product-brief.md
  - specs/53-k8s-migration/prd.md
  - specs/53-k8s-migration/architecture.md
workflowType: epics-and-stories
project_name: notification-service Kubernetes migration
date: 2026-12-12
author: bmad-autonomous-planning (create-epics-stories stage, plan iteration 2)
---

# notification-service Kubernetes migration (issue #53, epic E17) - Epic Breakdown

## Overview

This document is the complete epic and story breakdown for the Kubernetes migration of notification-service. It decomposes the requirements of `prd.md` and the decisions of `architecture.md` into 20 stories of one epic, the repository share of the org epic E17.
`NS-FR-<n>` and `NS-NFR-<n>` are the requirements of the PRD; `D<n>` and `XR-<n>` are the decisions and the cross-repository dependencies of the architecture; `S<n>.<m>` is a story of the org plan in bootstrap-infrastructure; `F<n>` is a finding of `implementation-readiness.md`.
There is no user interface in this work, so the template section for UX requirements records that there is none.

**Story ids.** The tool that reads this file takes only `### Story N.M: Title` with plain digits, so the draft ids with a letter (17.4a, 17.4b and so on) are renumbered to 17.1 to 17.20, first in their draft order and then so that every story depends only on lower ids. The title of each story keeps its org origin, and the first line of each story names the org story.
Every other file of the bundle uses the new ids. A bare `17.<n>` in a file outside this one is a new id; an org story is always written `S17.<n>`.

| Old id | New id | Org story      | Title                                          |
| ------ | ------ | -------------- | ---------------------------------------------- |
| 17.1   | 17.1   | S17.1          | Coordination with the owning session           |
| 17.2   | 17.2   | S17.2          | Protected lint-rule change for chart templates |
| 17.3   | 17.3   | S17.3          | Topic `notifications` and the Kafka user       |
| 17.4a  | 17.4   | S17.4, part a  | Chart on `vilna-service`                       |
| 17.4b  | 17.5   | S17.4, part b  | Path moves in workflows and protected tests    |
| 17.4c  | 17.6   | S17.4, part c  | Valkey history wiring                          |
| 17.4d  | 17.7   | S17.4, part d  | Valkey CA trust and one-shard compatibility    |
| 17.5a  | 17.8   | S17.5, part a  | Canary Rollout                                 |
| 17.10a | 17.9   | S17.10, part a | Verification suite, thin caller and smoke Job  |
| 17.5b  | 17.10  | S17.5, part b  | Shadow end-to-end step and automatic rollback  |
| 17.5c  | 17.11  | S17.5, part c  | Flags, kill switch and the first experiment    |
| 17.6a  | 17.12  | S17.6, part a  | Rolling restart under load                     |
| 17.6b  | 17.13  | S17.6, part b  | Capacity measurement and the p95 budget        |
| 17.7a  | 17.14  | S17.7, part a  | SSE idle timeout through the tunnel            |
| 17.7b  | 17.15  | S17.7, part b  | Reconnect, catch-up and the drain              |
| 17.8a  | 17.16  | S17.8, part a  | Route registration                             |
| 17.10b | 17.17  | S17.10, part b | Dashboard and alert rules with runbook links   |
| 17.10c | 17.18  | S17.10, part c | Synthetic recipients and the write guard       |
| 17.8b  | 17.19  | S17.8, part b  | Prod promotion by ref and sign-off             |
| 17.9   | 17.20  | S17.9          | P2 rehearsal on real prod                      |

**Estimate.** The total is 30 engineer-days against 22 in the org plan. The difference of 8 days is recorded in `product-brief.md` (R7) and `implementation-readiness.md` (F7): the Valkey wiring (17.6), the Valkey CA trust (17.7), the shadow step (17.10), the flags and the per-connection keep-alive (17.11) and the synthetic recipients (17.18),
each derived from an org requirement (FR-34, FR-92, FR-94, FR-43, FR-102), less 0.5 day saved in 17.4 and 17.5. No estimate changed in this stage.

**How the stories run.** A story is ready when the stories of its `Depends on` line are done and the handshake of 17.1 is recorded. Pull requests are finished one at a time. Each story is committed on its own through the hooks as `type(#53): story 17.n title`.

**Rules for every story.**

- Every story carries its own tests: both sides of every bound, every error branch asserted, paused time wherever a timer is involved; no story leaves a stub behind.
- Every story updates the documents, `workspace.dsl` and the ADR list in the same commit as the change they describe (NS-FR-23), and every gate of `AGENTS.md` stays green with no `#[allow]` and no lowered bar (NS-NFR-10). These two requirements hold for all 20 stories; the `Covers` line names them where a story carries the main work.
- No `#[allow]`, coverage or mutation exclusion, lowered bar or protected edit. A story that needs a protected file, a workflow, `CODEOWNERS`, `AGENTS.md`, `CLAUDE.md` or `.claude/**` stops with an escalation that names the file and line and says it needs the label `approved-config-change` or a maintainer. The stories marked human-only are done by a maintainer.
- A story that changes a contract regenerates the snapshots and `workspace.dsl` in the same commit; a story that adds a make target adds its row to `docs/make-targets-service.md`.
- A story never logs, reports or uploads a token, a key, a SCRAM password, a Valkey URL, a user id outside its scenario or message data (NS-NFR-7).
- A criterion that needs the cluster ends with `[cluster]`; every other criterion is proved by render, unit tests, a linter or a document check on GitHub CI. A criterion that needs an amendment of the org library chart that has not shipped ends with `[pending XR-10]` or `[pending XR-11]`.
  A dependency that is not done leaves its criterion pending, never faked.

**Order.** The stories run in this order, and each `Depends on` line points to a story earlier in it (or to an org story or an XR dependency outside this file):
17.1, 17.2, 17.3, 17.7, 17.4, 17.6, 17.5, 17.8, 17.9, 17.10, 17.11, 17.12, 17.13, 17.14, 17.15, 17.16, 17.17, 17.18, 17.19, 17.20.
The Valkey CA story 17.7 is prepared in parallel with 17.2 and merged one pull request at a time; 17.3 starts the new chart (the skeleton that its Kafka values and Helm tests render through) after the maintainer rule of 17.2; 17.4 completes the thin chart and keeps the old one; the maintainer step 17.5 updates the workflow and Bats references and removes the old chart.
Story ids follow the dependency order: every `Depends on` line points to a lower id (17.9, the verification suite, comes before the shadow, promotion and guard stories that need it).

## Requirements Inventory

### Functional Requirements

NS-FR-1: The service owner starts a change only after a recorded handshake with the session that owns notification-service pull requests (#35 and #36 kept). Human-only.
NS-FR-2: A maintainer adds one ignore rule for `deploy/chart/templates/**` to the protected linter configuration under the label `approved-config-change`. Human-only.
NS-FR-3: The chart declares the topic `notifications` and the SCRAM user `notification-service` with exactly four grants; the provision Job applies them idempotently; the foreign ACL on `iam.events.v1` is listed in `platform/kafka-grants.yaml`.
NS-FR-4: The service uses the platform `valkey-history` store: URLs Secret, egress to port 6379 only, CA mount, `maxmemory` 100 MB; no Valkey is deployed here.
NS-FR-5: `VALKEY_TLS_CA_FILE` trusts a private Valkey CA; a rotated CA takes effect without a manual restart; the service works against a one-shard cluster and delivers while Valkey is down.
NS-FR-6: The Valkey ACL user runs only on `nh:*`; `FLUSH*`, `KEYS` and `SCAN` are denied; memory is sized from a measurement with `noeviction` and an alert at 80 percent of `maxmemory`.
NS-FR-7: A thin chart in `deploy/chart/` on `vilna-service` with `Chart.lock`, schema, three values files, `release.yaml` placeholder, `*.yaml` templates, a Tilt fragment and helm-unittest tests.
NS-FR-8: Every reference to the old chart path moves to the new chart; the publish workflow calls the org reusable workflow; the old chart is removed by a maintainer. Human-only.
NS-FR-9: A canary Rollout with the frozen settings: steps 25, 50 and 100 by replica ratio, `canaryService` only, `maxSurge` 1, `maxUnavailable` 0, `minReadySeconds` 30, analysis and a 90 s pause after steps 25 and 50, a 60 s termination budget, 2 prod replicas and 1 in test.
NS-FR-10: A shadow end-to-end step on every revision's canary pod holds step 50 through an analysis step; a failure aborts the Rollout, sets `deploy/*` to failure and opens an issue.
NS-FR-11: OpenFeature flags with a safe code default: a kill switch for the history surface and the keep-alive experiment (control 15 s, variant 10 s); a kill takes effect within 2 minutes.
NS-FR-12: QA hooks: suites and smoke declared for `deployed-verify.yml`, synthetic recipients, and a write guard that refuses a QA-marked write to a real recipient, with a client-supplied marker stripped by the gateway.
NS-FR-13: A rolling restart under steady load loses no event and no accepted request.
NS-FR-14: Capacity is measured on the test namespace; sizing, the HPA and an absolute p95 budget derive from it; issue #23 is absorbed.
NS-FR-15: An SSE stream stays open through the tunnel, the edge and the gateway across 2 heartbeats; the heartbeat is below 100 s.
NS-FR-16: An SSE client resumes without loss of a stored notification after a drain, with `Last-Event-ID` or `notificationCursor` (the cursor covers the stored types; unread-count updates need `Last-Event-ID`).
NS-FR-17: The route Job registers `deploy/routes/notification-service.json` as the last canary step and, on the first install, as a post-sync hook; the gateway authorizes subscriptions with IAM.
NS-FR-18: Prod is reached only by git: org e2e green on the source SHA, `release.yaml` and `deploy/prod` written only by the org GitHub App, a maintainer signs off. Human-only.
NS-FR-19: The P2 rehearsal on real prod exercises abort, reset, block and hold with a deliberately bad revision. Human-only.
NS-FR-20: A post-deploy verification Job, a dashboard, alert rules and runbook links exist; a fault seeded in test turns `deploy/verify` into a failure.
NS-FR-21: No AWS SDK, credential, endpoint, region variable or resource appears in the chart, workflows or documents; a CI search returns 0 matches.
NS-FR-22: No rate limiting and no subscription authorization in the service or the chart; the NetworkPolicy admits only the gateway and the scraper; the service filters by event type, `userId` and `projectId`, replay included.
NS-FR-23: Documents, `workspace.dsl`, the make-target documents and the ADR list change in the same commit as each change; a new ADR records the move onto the platform.
NS-FR-24: The shadow step runs for a service with no edge route through the S37.8 guard, or the gateway-side rule of XR-9; no edge route to the canary pod exists.
NS-FR-25: The chart schema rejects an invalid keep-alive experiment: a variant above the control, a variant not below `SHUTDOWN_GRACE_PERIOD`, and a heartbeat of 100 s or more.
NS-FR-26: The org conflicts and the amendments asked of the org plan (C1 and F16, C2, C3) are recorded for the platform team; the bundle follows the strategy until the owner amends the plan.

### NonFunctional Requirements

NS-NFR-1: Zero-downtime releases: error ratio below max(0.5 percent, 2 times the baseline), `maxUnavailable` 0, 0 accepted requests lost.
NS-NFR-2: Performance budget: an absolute p95 budget stored in alert rules; until then 1.5 times the baseline over 10 minutes.
NS-NFR-3: Cost and memory: 0 new paid components; the footprint within the org memory table or the figures of the capacity run, inside the $125 monthly cap including VAT.
NS-NFR-4: Isolation: Kafka denies by default and grants by ACL, Valkey has one ACL user and one prefix, the NetworkPolicy is default-deny; each denial is tested.
NS-NFR-5: Governance: 0 agent edits of protected configuration, workflows, `CODEOWNERS` or agent guidance; only the org GitHub App writes `release.yaml` and `deploy/prod`; every human-only step has a record.
NS-NFR-6: Latency of change: a canary abort takes 30 s or less from the analysis run reaching `Failed` to an aborted Rollout with the canary pods out of the Service endpoints; a `deploy/prod` reset in under 3 minutes; a flag kill in under 2 minutes.
NS-NFR-7: Token hygiene: 0 occurrences of a shadow, synthetic or variant token in any log, metric label, trace, manifest, HAR file or issue.
NS-NFR-8: Availability: 99.5 percent monthly on prod; during a Valkey outage or promotion only history routes degrade (503) and readiness stays green.
NS-NFR-9: Workload hardening: non-root, read-only root filesystem, Pod Security `restricted`, resource requests, signed image pinned by digest.
NS-NFR-10: Quality gates: every gate of `AGENTS.md` green, thresholds equal or tighter, 0 `#[allow]` added.
NS-NFR-11: GitHub-first evidence: every check that needs no cluster runs on GitHub CI; only the smoke Job and the k6 Job need the cluster.
NS-NFR-12: Open source and Rust or Go only: new components carry an OSI licence; the flag client is a Rust crate; Valkey is the one accepted exception.
NS-NFR-13: Portability: the chart installs on a conformant cluster in CI with 0 cloud-specific pieces outside values switches.
NS-NFR-14: Valkey memory headroom: `noeviction` and an alert at 80 percent of `maxmemory`.
NS-NFR-15: Drain budget: preStop 10 s + shutdown grace 30 s + keep-alive 15 s + margin 5 s is 60 s; the chart refuses a smaller budget or a variant above the control.

### Additional Requirements

These come from `architecture.md` and bind the stories beyond the PRD.

- **Starter foundation (D2).** The thin chart is built on the org library chart `vilna-service`, pinned by `Chart.lock`. Initialization is part of 17.3: add the dependency, commit `Chart.lock` and extend `make validate-helm-chart` to `deploy/chart/`. No library template is copied; a missing values hook is a request under XR-1, or one named `templates/<kind>.yaml` extra.
- **Constraints (a) to (f) of the architecture.** Commit and PR titles are `type(#53): subject` and hooks are never bypassed; no story starts before 17.1; stack-free checks run on GitHub CI first; no story edits a protected file; a story that adds a make target adds its row, a story that changes a contract regenerates the snapshots; the owner decisions hold everywhere.
- **Website first (WF-1, PA9).** Pending in bootstrap-infrastructure #777; no story assumes the website proved a platform part; each dependency is an XR line.
- **Owner decisions.** No AWS (D16). No service-side rate limiting and no subscription authorization in the service (D12). History in Valkey Cluster with Kafka as the source of truth: 1-day TTL, 10 to 100 entries per owner, `{owner}` hash tags, cluster-async client, no locks (D4 to D7). Budget cap $125 a month including VAT, no new node (D15).
- **Frozen canary shape (D8).** `setWeight` 25, `analysis`, `pause` 90 s, `setWeight` 50, `analysis`, `pause` 90 s, `setWeight` 100; `canaryService: notification-service-canary`; `maxSurge` 1; `maxUnavailable` 0; `minReadySeconds` 30; no `stableService`, `trafficRouting`, `setCanaryScale`, `setHeaderRoute`, `matchTrafficWeight` or `scaleDownDelaySeconds`.
  Prod with 2 replicas: step 25 is 1 canary and 2 stable pods (1/3), step 50 is 1 and 1 (1/2), step 100 is 2 canary pods. Test with 1 replica is 1 canary and 1 stable at steps 25 and 50. The shares are by pod count and by new connection, not by request weight.
- **Shadow path (D9, D17).** Through the S37.8 gateway guard to `canaryService`, with a gateway-side rule (XR-9) when the guard lacks a feature, and never an edge route. `rollout.shadow.mode: gateway-guard` (proposed name) is the third chart mode, asked of the org plan as XR-10; no local copy of the Rollout template is made.
- **Topic exemption (D18).** `kafka.topics[0].name: notifications` with `exempt: true`, honoured only for a pair listed under `ownedTopicExemptions` (proposed name) in `platform/kafka-grants.yaml` (XR-11); the ACL on the topic uses the literal pattern, never a prefix or wildcard.
- **Termination and keep-alive (D10, D11).** Budget 10 + 30 + 15 + 5 = 60 s; the keep-alive variant (10 s) is at or below the control (15 s) and below `SHUTDOWN_GRACE_PERIOD`; the Cloudflare read timeout is taken as 100 s (C5); the flag variant is named `short` and may be renamed in 17.11.
- **Sizing (D15).** Prod 2 replicas, requests 100m and 64 Mi, limits 1 CPU and 256 Mi (tightened by 17.13), about 0.20 GB; test 1 replica; `valkey-history` about 0.15 GB per instance with `maxmemory` 100 MB and the policy `noeviction`.
- **Isolation (D19).** UID 65532, read-only root filesystem, all capabilities dropped, `RuntimeDefault` seccomp, Pod Security `restricted`, default-deny NetworkPolicy in both directions with named exceptions, SealedSecrets under `deploy/chart/sealed/{test,prod}/`.
- **Protected and approval-gated changes (D22).** `.yamllint.yml` and `.prettierignore` (17.2); `architecture.toml` and `deny.toml` for a crate or feature (17.7, 17.11); workflows (17.5, 17.9); `tests/CLI/bats/make_helm_chart.bats` (17.5); `release.yaml` and `deploy/prod` only by the org GitHub App (17.19).
  Each ends in the four-line escalation block: file, line or rule, reason, the label sentence.
- **Cross-repository dependencies.** XR-1 to XR-11 of the architecture; the map of the stories that carry each is below. A dependency that is not done leaves the dependent criterion pending.

### UX Design Requirements

None. The work changes no user interface; the only API change is the 403 problem of the synthetic guard (17.18), documented in the OpenAPI and GraphQL snapshots.

### FR Coverage Map

Every functional requirement is covered by at least one story. The map is generated from the `Covers` lines of the stories and checked by script.

| Requirement | Stories           |
| ----------- | ----------------- |
| NS-FR-1     | 17.1              |
| NS-FR-2     | 17.2              |
| NS-FR-3     | 17.3              |
| NS-FR-4     | 17.6              |
| NS-FR-5     | 17.7              |
| NS-FR-6     | 17.6, 17.13       |
| NS-FR-7     | 17.4              |
| NS-FR-8     | 17.5              |
| NS-FR-9     | 17.8              |
| NS-FR-10    | 17.10             |
| NS-FR-11    | 17.11             |
| NS-FR-12    | 17.9, 17.18       |
| NS-FR-13    | 17.12             |
| NS-FR-14    | 17.13             |
| NS-FR-15    | 17.14             |
| NS-FR-16    | 17.15             |
| NS-FR-17    | 17.16             |
| NS-FR-18    | 17.19             |
| NS-FR-19    | 17.20             |
| NS-FR-20    | 17.9, 17.17       |
| NS-FR-21    | 17.4              |
| NS-FR-22    | 17.4, 17.16       |
| NS-FR-23    | 17.4              |
| NS-FR-24    | 17.10             |
| NS-FR-25    | 17.11, 17.14      |
| NS-FR-26    | 17.1, 17.3, 17.10 |

**NonFunctional requirements.**

| Requirement | Stories                   |
| ----------- | ------------------------- |
| NS-NFR-1    | 17.8, 17.12, 17.15        |
| NS-NFR-2    | 17.13                     |
| NS-NFR-3    | 17.6, 17.13               |
| NS-NFR-4    | 17.3, 17.4, 17.6          |
| NS-NFR-5    | 17.1, 17.2, 17.5, 17.19   |
| NS-NFR-6    | 17.8, 17.10, 17.11, 17.20 |
| NS-NFR-7    | 17.9, 17.10, 17.18        |
| NS-NFR-8    | 17.7, 17.12               |
| NS-NFR-9    | 17.4                      |
| NS-NFR-10   | 17.4, 17.7, 17.11, 17.18  |
| NS-NFR-11   | 17.4, 17.9                |
| NS-NFR-12   | 17.7, 17.11               |
| NS-NFR-13   | 17.4                      |
| NS-NFR-14   | 17.6, 17.13, 17.17        |
| NS-NFR-15   | 17.8, 17.11, 17.15        |

**Decisions.** Every decision D1 to D24 is carried by at least one story.

| Decision | Stories                          |
| -------- | -------------------------------- |
| D1       | 17.1                             |
| D2       | 17.2, 17.3, 17.4, 17.5           |
| D3       | 17.3                             |
| D4       | 17.6                             |
| D5       | 17.7                             |
| D6       | 17.6, 17.13                      |
| D7       | 17.6, 17.7, 17.20                |
| D8       | 17.8, 17.10                      |
| D9       | 17.10                            |
| D10      | 17.11                            |
| D11      | 17.8, 17.11, 17.12, 17.14, 17.15 |
| D12      | 17.16, 17.18                     |
| D13      | 17.5, 17.19, 17.20               |
| D14      | 17.9, 17.18                      |
| D15      | 17.4, 17.8, 17.13                |
| D16      | 17.4                             |
| D17      | 17.4, 17.8, 17.10                |
| D18      | 17.3                             |
| D19      | 17.4, 17.6, 17.16, 17.18         |
| D20      | 17.6, 17.9, 17.13, 17.17         |
| D21      | 17.12, 17.13, 17.14, 17.15       |
| D22      | 17.1, 17.2, 17.5, 17.19          |
| D23      | 17.4, 17.11                      |
| D24      | 17.4, 17.5, 17.9                 |

**Cross-repository dependencies.**

| Dependency | Needed from                                                                                                       | Stories                                                   |
| ---------- | ----------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------- |
| XR-1       | bootstrap-infrastructure S7.1 to S7.12, S8.9                                                                      | 17.3, 17.4, 17.5, 17.8, 17.12, 17.13, 17.15, 17.16, 17.20 |
| XR-2       | bootstrap-infrastructure S5.1, S5.5, S36.42                                                                       | 17.6, 17.7, 17.13, 17.20                                  |
| XR-3       | bootstrap-infrastructure S7.6, S27.4                                                                              | 17.3                                                      |
| XR-4       | bootstrap-infrastructure S37.1, S37.3, S37.5, S37.8                                                               | 17.9, 17.10                                               |
| XR-5       | api-gateway-service S16.7, S16.14, S37.17 (and the marker strip rule)                                             | 17.1, 17.16, 17.18, 17.20                                 |
| XR-6       | bootstrap-infrastructure S36.2, S36.19, S37.3                                                                     | 17.9, 17.17                                               |
| XR-7       | bootstrap-infrastructure S3.1, S26.2                                                                              | 17.14                                                     |
| XR-8       | this repository, issue #25                                                                                        | 17.19                                                     |
| XR-9       | api-gateway-service (a story to open with its session)                                                            | 17.1, 17.10                                               |
| XR-10      | bootstrap-infrastructure S7.2, S37.6, S37.7 (an amendment: the third chart mode, C2)                              | 17.1, 17.4, 17.8, 17.10                                   |
| XR-11      | bootstrap-infrastructure S7.6, S27.4 and the grants file (an amendment: the `notifications` prefix exemption, C3) | 17.1, 17.3                                                |

## Epic List

- **Epic 17: Move notification-service onto the library chart and Rollouts** (20 stories, 30 engineer-days).
  Delivers the thin chart and the Kafka and Valkey declarations, the canary Rollout with the shadow end-to-end step and the flags, proof of restarts, capacity and SSE through the tunnel, route registration, promotion by git, the rehearsal on prod, and the verification, dashboard and synthetic-recipient guard.

## Epic 17: Move notification-service onto the library chart and Rollouts

**Goal:** Move the pilot service onto `vilna-service`, declare its topic, Kafka user and Valkey history store, convert it to a canary Rollout with a shadow end-to-end step, prove zero-downtime restarts and capacity, keep SSE alive through the tunnel, and promote it by git.

### Story 17.1: Coordination with the owning session (org S17.1)

**Org story:** S17.1 · **Repository:** notification-service · **Estimate:** 1 day · **Human-only:** yes (coordination with the owning session and the owner's go-ahead)

As a product owner, I want a recorded handshake with the session that owns notification-service pull requests, so that no change collides with that session's work.

**Acceptance Criteria:**

- **Given** this bundle, **When** it is shared with the owning session, **Then** the session acknowledges in writing which pull requests it keeps (#35 and #36) and which work it hands over (the stories 17.2 to 17.20)
- **Given** no acknowledgement, **When** a pull request for a story of this bundle is about to open, **Then** it is not opened
- **Given** issue #53, **When** the handshake is recorded, **Then** the issue body is corrected by its owner to the org text (S17.10 added, the prod replication factor 3 and min ISR 2, the dependency on E36) and #23 and #26 are linked as absorbed
- **Given** the conflicts C1 (F16), C2 and C3 of the bundle, **When** the handshake is recorded, **Then** the amendments (FR-94 and S37.6 for a service behind the gateway, the third chart mode of XR-10, the topic exemption of XR-11) the gateway rule XR-9 and the marker rule of XR-5 (strip a client-supplied marker, then add it for a valid QA token) are sent to their owners as written requests

**Tasks:**

- T17.1.1 Share `specs/53-k8s-migration/` with the owning session and ask for the list of pull requests it keeps and hands over.
- T17.1.2 Record the acknowledgement in issue #53 and point each later story to it.
- T17.1.3 Ask the issue owner to correct the body of #53 and link #23 and #26 as absorbed.
- T17.1.4 Send the amendment list (C1, C2, C3) and the XR-9 request to the org plan owner and the gateway session.

**Verification:** a recorded message exchange; no make target.

**Depends on:** none

**XR links:** XR-5, XR-9, XR-10, XR-11 (opened here as requests)

**Covers:** NS-FR-1, NS-FR-26, NS-NFR-5

**Decisions:** D1, D22

**Traces:** FR-56, NFR-17 (org); goals M1, M2

### Story 17.2: Protected lint-rule change for chart templates (org S17.2)

**Org story:** S17.2 · **Repository:** notification-service · **Estimate:** 1 day · **Human-only:** yes (protected configuration that only a maintainer edits)

As a maintainer, I want one ignore rule for `deploy/chart/templates/**` in the protected linter configuration (`.yamllint.yml` and `.prettierignore`), so that templates can be named `*.yaml`.

**Acceptance Criteria:**

- **Given** the rule pull request, **When** a maintainer adds the label `approved-config-change`, **Then** it merges and `make lint-repo` passes on a template that holds Go-template text
- **Given** an agent that is asked to edit the protected configuration, **When** it is attempted, **Then** it is escalated to a maintainer and not edited
- **Given** the rule, **When** it is read, **Then** it names only `deploy/chart/templates/**` and no other path

**Tasks:**

- T17.2.1 Prepare the escalation block with the two files, the rule and the reason.
- T17.2.2 A maintainer adds the ignore rule to `.yamllint.yml` and `.prettierignore` and the label to the pull request.
- T17.2.3 Check `make lint-repo` and `make validate-invariants` on a sample template with Go-template text.

**Verification:** `make lint-repo` and `make validate-invariants` on the pull request; the label on the pull request.

**Depends on:** 17.1

**XR links:** none

**Covers:** NS-FR-2, NS-NFR-5

**Decisions:** D2, D22

**Traces:** FR-43, NFR-17 (org); goals M1

### Story 17.3: Topic `notifications` and the Kafka user (org S17.3)

**Org story:** S17.3 · **Repository:** notification-service · **Estimate:** 2 days · **Human-only:** no

As a service developer, I want the topic `notifications` and the SCRAM user declared in the chart values with exactly the grants ADR 0030 needs, so that the service has the access it needs and no more.

**Acceptance Criteria:**

- **Given** the chart skeleton under `deploy/chart/` (the pinned dependency on `vilna-service`, `Chart.lock`, `templates/all.yaml` with the one include, `values.yaml`, `values.schema.json` and the three values files), **When** `helm template` and `helm unittest` run for test and prod, **Then** they render and `make validate-helm-chart` covers the new directory
- **Given** the values for prod, **When** rendered, **Then** the topic has 1 partition, replication factor 3, min ISR 2 and 7 days of retention, and the test values have replication factor 1
- **Given** the declared user, **When** rendered, **Then** its ACLs are exactly Read and Describe on `iam.events.v1`, Read on the group `notification-history` and Read, Write and Describe on `notifications` with the literal pattern, and no wildcard or prefixed pattern
- **Given** the grants fixture, **When** the ACL on `iam.events.v1` is rendered, **Then** it passes only because the entry for consumer `notification-service` exists in `platform/kafka-grants.yaml`
- **Given** a declaration of a Write on a foreign topic, **When** rendered, **Then** it fails
- **Given** `kafka.topics[0]` with `exempt: true`, **When** rendered, **Then** the exemption is honoured only for the pair (`notification-service`, `notifications`) listed under `ownedTopicExemptions`, and a declaration with no listed pair fails [pending XR-11]
- **Given** the kind run of the provision Job, **When** it runs twice and the listed pair, another service declaring `notifications`, a topic `notifications-2` and a write to a topic of another prefix are tried,
  **Then** the second run changes nothing and deletes nothing, the listed pair is accepted, the other three are rejected or denied [cluster] [pending XR-11]
- **Given** the unread-count publisher, **When** the story ends, **Then** the record says whether it is idempotent and `IdempotentWrite` is declared only if it is
- **Given** `deploy/strimzi/`, **When** the story ends, **Then** its README says it is an optional example and not the platform path, `docs/deployment.md` says the same, and the answer on the exemption is recorded for the platform team

**Tasks:**

- T17.3.1 Add the chart skeleton `deploy/chart/` (`Chart.yaml`, the pinned dependency on `vilna-service`, `Chart.lock`, `templates/all.yaml` with the one include, `values.yaml`, `values.schema.json`, the three values files) and extend `make validate-helm-chart` to the new directory.
- T17.3.2 Declare `kafka.topics`, `kafka.users` and `kafka.acls` in `deploy/chart/values.yaml`, with the prod and test values.
- T17.3.3 Add the grants fixture and the helm-unittest cases for the ACL list, the foreign write and the exemption.
- T17.3.4 Run the provision Job twice in kind and test the four exemption and prefix cases.
- T17.3.5 Record the idempotence of the publisher; add the README line to `deploy/strimzi/` and the paragraph to `docs/deployment.md`.

**Verification:** `make validate-helm-chart`, `make docs-check`, `make lint-repo`; kind run of the provision Job twice.

**Depends on:** 17.2, S7.11, S7.6, S27.4, XR-11

**XR links:** XR-1, XR-3, XR-11

**Covers:** NS-FR-3, NS-FR-26, NS-NFR-4

**Decisions:** D2, D3, D18

**Traces:** FR-56, FR-31, NFR-15 (org); goals M1

### Story 17.4: Chart on `vilna-service` (org S17.4, part a)

**Org story:** S17.4 (part a) · **Repository:** notification-service · **Estimate:** 2 days · **Human-only:** no

As a service developer, I want the chart moved to `deploy/chart/` as a thin chart on the library chart with the three values files, `release.yaml` and a Tilt fragment, so that the pilot proves the library chart.

**Acceptance Criteria:**

- **Given** the chart, **When** `helm template` runs for test and prod, **Then** it renders and passes the admission fixtures (digest-pinned image, non-root, read-only root filesystem, resource requests) and installs on a kind cluster with no cloud-specific piece outside values switches
- **Given** `deploy/chart/templates/`, **When** CI runs, **Then** it fails if a `*.yaml.txt` file remains or a template is thick (more than the include and declared extras), and `release.yaml` is the placeholder the org App rewrites, with no agent step writing it
- **Given** the old `deploy/helm/notification-service`, **When** the story ends, **Then** it is still there and unchanged, so the workflows and the protected Bats file that name it stay green, and every invariant of its tests (probes, preStop, grace budget, PDB, NetworkPolicy to the gateway only) is a test of the new chart
- **Given** the rendered manifests, **When** searched, **Then** no name starts with `AWS_` and no rate-limit setting exists, and the NetworkPolicy admits only the gateway pods and the metrics scraper
- **Given** `values-prod.yaml` and `values-test.yaml`, **When** rendered, **Then** prod has 2 replicas, requests 100m and 64 Mi, limits 1 CPU and 256 Mi, a PDB, hostname spread and the 60 s termination budget, and test has 1 replica
- **Given** a `lifecycle.streamKeepAliveSeconds` of 100 or more, **When** the schema runs, **Then** it fails
- **Given** `values.yaml`, **When** rendered, **Then** `rollout.shadow.mode` is `gateway-guard` for test and prod and the schema rejects the mode without a `canaryService`, with a `trafficRouting`, or without the references to the S37.1 capability record and the S37.8 gateway rule record [pending XR-10]
- **Given** `make docs-check`, **When** it runs, **Then** every path cited in the documents exists
- **Given** the move, **When** it is documented, **Then** ADR 0034 records it, states which parts of ADR 0028 it supersedes, and the row of the ADR list is added

**Tasks:**

- T17.4.1 Complete the thin chart on the skeleton of 17.3: the declared extras in `templates/all.yaml`, the schema rules and the three values files.
- T17.4.2 Port the invariants of the old chart tests to helm-unittest in `deploy/chart/tests/`, including the no-`AWS_` and no-thick-template assertions.
- T17.4.3 Add `release.yaml`, `deploy/Tiltfile`, `values-local.yaml` and the SealedSecret layout under `sealed/{test,prod}/`.
- T17.4.4 Write ADR 0034 and its row in `docs/adr/README.md`; update `docs/deployment.md`, `docs/make-targets-service.md` and `workspace.dsl`.

**Verification:** `make validate-helm-chart`, `make lint-repo`, `make docs-check`, `make validate-architecture-model`.

**Depends on:** 17.3, S7.11, S12.4, XR-10 (for the criterion marked pending only)

**XR links:** XR-1, XR-10

**Covers:** NS-FR-7, NS-FR-21, NS-FR-22, NS-FR-23, NS-NFR-4, NS-NFR-9, NS-NFR-10, NS-NFR-11, NS-NFR-13

**Decisions:** D2, D15, D16, D17, D19, D23, D24

**Traces:** FR-56, FR-43, FR-41, FR-45 (org); goals M1, M8

### Story 17.5: Path moves in workflows and protected tests (org S17.4, part b)

**Org story:** S17.4 (part b) · **Repository:** notification-service · **Estimate:** 0.5 day · **Human-only:** yes (workflows and `tests/CLI/bats/` are never edited by an agent)

As a maintainer, I want the workflows and protected Bats files to name the new chart path, the old chart removed and the publish workflow to call the org reusable one, so that the image and the chart are signed and pinned by digest from the new layout.

**Acceptance Criteria:**

- **Given** `.github/workflows/helm.yml` (line 45), `.github/workflows/publish.yml` (line 147) and `tests/CLI/bats/make_helm_chart.bats` (line 19), **When** the maintainer's pull request merges, **Then** none of them names `deploy/helm/notification-service` and `make validate-helm-chart` passes in CI
- **Given** the same pull request, **When** it merges, **Then** `deploy/helm/notification-service` no longer exists, only `deploy/chart/` remains, and no active build, deployment or current-document reference cites the old path (a search of the workflows, `Makefile`, `tests/`, `deploy/` and `docs/*.md` finds none; this bundle, `docs/adr/0028-*` and other historical ADRs are excluded)
- **Given** the publish job, **When** it runs on a release, **Then** it calls the org reusable workflow and the image and chart verify by digest with the approved identity [cluster]
- **Given** an agent session, **When** it finds a workflow line that needs a change, **Then** it escalates the line to the maintainer and does not edit it
- **Given** the label rule, **When** the pull request touches protected files, **Then** it carries `approved-config-change`

**Tasks:**

- T17.5.1 Prepare the escalation block with the three files, the three lines and the reason.
- T17.5.2 A maintainer updates the two workflows and the Bats file and removes the old chart directory.
- T17.5.3 Search the build, deployment and current-document files (not the bundle or the historical ADRs) for the old path and fix the remaining references.
- T17.5.4 Check the publish run on a release for the digest and signature evidence.

**Verification:** `make validate-helm-chart`, `make bats`, `make validate-invariants` on the maintainer's pull request.

**Depends on:** 17.4, 17.1

**XR links:** XR-1

**Covers:** NS-FR-8, NS-NFR-5

**Decisions:** D2, D13, D22, D24

**Traces:** FR-56, FR-45 (org); goals M1

### Story 17.6: Valkey history wiring (org S17.4, part c)

**Org story:** S17.4 (part c) · **Repository:** notification-service · **Estimate:** 1 day · **Human-only:** no

As a service developer, I want the chart to connect the service to the platform `valkey-history` with its own ACL user and TLS, so that the history works on the platform and touches nothing else.

**Acceptance Criteria:**

- **Given** `history.enabled`, **When** rendered, **Then** `VALKEY_URLS` comes from a sealed Secret by `secretKeyRef`, never from a value or the ConfigMap, and the CA is mounted as a directory
- **Given** the NetworkPolicy, **When** rendered, **Then** egress to the Valkey namespace is open on the client port 6379 for the primary and the replica pods only, and port 16379 (the cluster bus between Valkey nodes) is not opened
- **Given** the platform ACL test (S27.4 style), **When** the service user touches a key outside `nh:*`, runs `FLUSHALL`, `KEYS` or `SCAN`, **Then** each command is denied [cluster]
- **Given** the service user, **When** it runs the ingest, read, mark, delete and prune scripts, discovers the cluster topology and pings, **Then** each succeeds [cluster]
- **Given** `valkey-history` in prod, **When** the primary pod is stopped, **Then** delivery and readiness continue, history routes answer 503, and after the scripted promotion the history consumer resumes without loss [cluster]
- **Given** the Valkey memory metric, **When** it passes 80 percent of `maxmemory`, **Then** an alert fires (rule test), or the story records the pointer to the platform rule if XR-2 shows that the add-on already ships it
- **Given** the sizing, **When** the story ends, **Then** `docs/operations.md` states `maxmemory` 100 MB, the policy `noeviction`, the alert at 80 percent and the one-shard topology with a replica

**Tasks:**

- T17.6.1 Add the `history` values, the `notification-service-valkey` SealedSecret reference and the CA directory mount.
- T17.6.2 Add the egress rule on 6379 and a helm-unittest case that 16379 is absent.
- T17.6.3 Add the 80 percent alert and its rule test in `deploy/observability/`, or the pointer record.
- T17.6.4 Run the ACL and the script checks against the platform Valkey fixture in kind; update `docs/operations.md`.

**Verification:** `make validate-helm-chart`, `make validate-alerts`, `make docs-check`; kind run against the platform Valkey fixture.

**Depends on:** 17.4, S5.1, S36.42, XR-2

**XR links:** XR-2

**Covers:** NS-FR-4, NS-FR-6, NS-NFR-3, NS-NFR-4, NS-NFR-14

**Decisions:** D4, D6, D7, D19, D20

**Traces:** FR-34, FR-92, NFR-15, NFR-19 (org); goals M6

### Story 17.7: Valkey CA trust and one-shard compatibility (org S17.4, part d)

**Org story:** S17.4 (part d) · **Repository:** notification-service · **Estimate:** 1.5 days · **Human-only:** no (a new crate feature, if the spike needs one, is escalated under the label)

As a service developer, I want `VALKEY_TLS_CA_FILE` and a tested one-shard topology, so that the service verifies a private Valkey CA and works against the platform store.

**Acceptance Criteria:**

- **Given** `rediss://` seeds and `VALKEY_TLS_CA_FILE` naming a PEM file, **When** the service connects, **Then** it verifies the server against that file and not against the public roots
- **Given** the variable with `redis://` seeds or an unreadable or empty file, **When** the service starts, **Then** it exits with status 2 and an `invalid configuration` line that never prints the path content or a URL
- **Given** the file is replaced, **When** the next connection opens or the client is rebuilt after the change is detected, **Then** the new CA is used without a restart (the spike decides which of the two, as the cluster client takes its certificates at `build()`), else a platform reloader restarts the pods on a CA Secret change, never a values annotation or a manual step
- **Given** a test cluster with one primary and one replica, **When** the history scripts and the consumer run, **Then** every owner key lands on the one shard and no `CROSSSLOT` or `MOVED` error occurs
- **Given** the primary is stopped, **When** a history operation runs, **Then** it answers the 503 problem within `VALKEY_COMMAND_TIMEOUT`, delivery continues and `GET /api/health` stays 200
- **Given** the redis crate, **When** a feature or dependency is needed, **Then** the story stops with an escalation for `architecture.toml` or `deny.toml` under the label and builds on the maintainer's change
- **Given** the change, **When** documents are read, **Then** `docs/environment.md`, `docs/operations.md` and `workspace.dsl` describe it and `make docs-check` passes

**Tasks:**

- T17.7.1 Spike: re-read at every new connection or rebuild on change, against `ClusterClientBuilder::certs`; record the decision and, if neither is sound, ask the platform owner (XR-2) for a Secret-change reloader on the Rollout; a story that finds neither stops with an escalation.
- T17.7.2 Add `VALKEY_TLS_CA_FILE` to `crates/service/src/config/valkey.rs` and the custom root to `link.rs`, with the validation and the exit status 2.
- T17.7.3 Add unit tests with paused time for both sides of each bound and the error branches; add the one-shard integration test with a replica.
- T17.7.4 Escalate the crate feature, if needed; update `docs/environment.md`, `docs/operations.md` (the one-shard topology) and `workspace.dsl`.

**Verification:** `make unit-tests`, `make integration-tests`, `make architecture`, `make tests-with-coverage`, `make mutation-tests-diff`, `make docs-check`, `make validate-architecture-model`.

**Depends on:** 17.1, S36.42, XR-2

**XR links:** XR-2

**Covers:** NS-FR-5, NS-NFR-8, NS-NFR-10, NS-NFR-12

**Decisions:** D5, D7

**Traces:** FR-92, FR-34 (org); goals M6

### Story 17.8: Canary Rollout (org S17.5, part a)

**Org story:** S17.5 (part a) · **Repository:** notification-service · **Estimate:** 3 days · **Human-only:** no

As an SRE, I want the Deployment converted to a Rollout with a replica-ratio canary at 25, 50 and 100, analysis between steps, slow scale-down (by `minReadySeconds` and pauses) and a 60 second preStop and grace budget, so that releases are safe and reversible.

Org S17.5, FR-56 and the strategy (line 271) decide a replica-ratio canary behind the gateway; FR-94 and S37.6 prescribe `trafficRouting` with 5, 25, 50 and 100, which cannot reach a service behind the gateway. This story follows the strategy (D8, finding F16).

**Acceptance Criteria:**

- **Given** the prod values, **When** rendered, **Then** the Rollout has `setWeight` 25, 50 and 100 with an `analysis` step after the first two, a `pause` of 90 s after steps 25 and 50, `maxSurge` 1, `maxUnavailable` 0, `minReadySeconds` 30, a `canaryService` and no `stableService`,
  and no `trafficRouting`, `setCanaryScale`, `setHeaderRoute`, `matchTrafficWeight` or `scaleDownDelaySeconds` [pending XR-10]
- **Given** the rendered Services, **When** checked, **Then** the Service that the route file targets is neither the canary Service nor a stable Service, is not managed by Argo, and selects the pods of both ReplicaSets
- **Given** the termination values, **When** rendered, **Then** the grace period is preStop plus shutdown grace plus keep-alive plus margin (60 s) and the schema fails if it is not larger than the first three
- **Given** prod with 2 replicas, **When** the steps 25, 50 and 100 run, **Then** the canary has 1, 1 and 2 pods next to 2, 1 and 0 stable pods (1/3 at step 25 and 1/2 at step 50, by pod count and by new connection),
  test with 1 replica runs 1 canary beside 1 stable at both steps, and `docs/deployment.md` records these shares and that the pod count rounds up
- **Given** a good revision, **When** promoted in test, **Then** all steps pass [cluster]
- **Given** a bad revision (error ratio above the rollback trigger), **When** analysed, **Then** the analysis run reaches `Failed` and the Rollout is aborted with the canary pods out of the Service endpoints within 30 s of that moment, and the stable ReplicaSet keeps serving [cluster]
- **Given** no data or too little traffic, **When** analysed, **Then** the run is inconclusive, pauses and never promotes [cluster]
- **Given** the HPA, **When** rendered, **Then** it targets the Rollout and its bounds keep `maxSurge` and the PDB valid
- **Given** XR-10 has not shipped, **When** the story is worked, **Then** no local `templates/rollout.yaml` exists and the render criteria stay pending

**Tasks:**

- T17.8.1 Set the Rollout values (steps, pauses, `canaryService`, `maxSurge`, `maxUnavailable`, `minReadySeconds`) and confirm the fields against the pinned Rollouts version.
- T17.8.2 Add the helm-unittest cases: forbidden fields absent, Service selection, termination arithmetic, HPA target.
- T17.8.3 Compute and test the pod shares for 2 replicas and for 1 replica; record them in `docs/deployment.md`.
- T17.8.4 Run a good and a bad revision in kind; measure the time from analysis `Failed` to an aborted Rollout with the canary pods out of the endpoints.

**Verification:** `make validate-helm-chart`, `make docs-check`; kind run with a good and a bad revision.

**Depends on:** 17.4, S8.9, XR-10 (for the criteria marked pending)

**XR links:** XR-1, XR-10

**Covers:** NS-FR-9, NS-NFR-1, NS-NFR-6, NS-NFR-15

**Decisions:** D8, D11, D15, D17

**Traces:** FR-56, FR-43, FR-48, NFR-5 (org); goals M2, M3

### Story 17.9: Verification suite, thin caller and smoke Job (org S17.10, part a)

**Org story:** S17.10 (part a) · **Repository:** notification-service · **Estimate:** 1.5 days · **Human-only:** no (the workflow file itself is written by a maintainer)

As a release manager, I want the smoke suite declared for `deployed-verify.yml` with a minimal in-cluster smoke Job, so that the service meets the CD test gates.

**Acceptance Criteria:**

- **Given** the handshake of 17.1, **When** the story starts, **Then** the owning session has accepted the change
- **Given** the repository's e2e scenarios, **When** tagged, **Then** the read-only ones carry `@prod-safe` and profile `prod` runs only those
- **Given** the suite declaration, **When** read, **Then** it lists the API e2e, Schemathesis and k6 smoke suites and the thin caller text (pinned by SHA, correlation id in `run-name`, environment `deployed-verify`) is given in `docs/` for the maintainer to add under `.github/workflows/`
- **Given** the smoke Job, **When** it runs in test, **Then** it checks `/ping`, `GET /api/health` and two concurrent streams to the same pod with a keep-alive each, and a seeded fault (`MAX_SUBSCRIBERS` of 1, which rejects the second stream of a pod and never the first) makes it fail [cluster]
- **Given** a seeded fault in test, **When** the dispatched verification runs, **Then** `deploy/verify` is failure [cluster]
- **Given** the suite, **When** it runs, **Then** it sends the shadow header only to the hosts of the service under test and no token appears in its output

**Tasks:**

- T17.9.1 Tag the read-only e2e scenarios `@prod-safe` and add the `prod` profile.
- T17.9.2 Declare the suites (API e2e, Schemathesis, k6 smoke) and write the thin caller text in `docs/deployment.md`; escalate the workflow file to a maintainer.
- T17.9.3 Add the smoke Job values and the seeded-fault case; the Job opens two concurrent streams on one pod (test runs one replica), because the first stream is always admitted.
- T17.9.4 Add the host guard for the shadow header and the secret scan of the output.

**Verification:** `make schemathesis-validate`, `make smoke-load-tests`, `make docs-check`, `make e2e-org-check`; dispatched verification run.

**Depends on:** 17.1, 17.4, S36.2, S37.3, XR-6

**XR links:** XR-4, XR-6

**Covers:** NS-FR-12, NS-FR-20, NS-NFR-7, NS-NFR-11

**Decisions:** D14, D20, D24

**Traces:** FR-81, FR-92, FR-93 (org); goals M2

### Story 17.10: Shadow end-to-end step and automatic rollback (org S17.5, part b)

**Org story:** S17.5 (part b) · **Repository:** notification-service · **Estimate:** 1.5 days · **Human-only:** no

As a release manager, I want every revision to run the shadow end-to-end suite on its canary pod through the canary Service, with the first step held until it passes, so that a bad revision is aborted within 30 seconds of a failed analysis and rolls back by itself.

**Acceptance Criteria:**

- **Given** the values, **When** rendered, **Then** step one is `setWeight` 25 followed by an `analysis` step that holds the Rollout until the shadow analysis (the suites of `deployed-verify.yml` through the public edge with the shadow token, reaching the canary pod through the `canaryService` that the gateway guard of S37.8 targets) and the metric analyses pass,
  and the schema fails if that analysis step is missing [pending XR-10]
- **Given** the first step and the first revision of a new Rollout (Argo skips all steps without a stable ReplicaSet), **When** documented, **Then** `docs/deployment.md` states the 1/3 share, that the first revision is covered by the dispatched `deploy/verify` run through the guard to the `canaryService`, and that promotion needs the `deploy/test`, `deploy/verify` and e2e statuses of the digest
- **Given** the capability check of S37.1, **When** the guard of S37.8 lacks a feature, **Then** the values select the gateway-side fallback rule of XR-9 (never an edge route to the pod) and the schema fails if neither is selected
- **Given** a shadow run that fails, **When** the analysis run reaches `Failed`, **Then** the Rollout is aborted with the canary pods out of the Service endpoints within 30 s, the stable ReplicaSet keeps serving, step 50 never starts, `deploy/test` is failure and an issue is opened [cluster]
- **Given** the same failure in prod, **When** it happens, **Then** the FR-47 path runs: abort, reset of `deploy/prod` in under 3 minutes, `deploy/prod` failure on the source SHA and a `hold-prod` issue [cluster]
- **Given** the shadow suite in prod, **When** it runs, **Then** it uses profile `prod`: only specs tagged `@prod-safe` and synthetic recipients [cluster]
- **Given** the service logs, metrics and traces, **When** searched after a shadow run, **Then** no shadow token appears
- **Given** the health route, **When** called, **Then** it reports the image digest that `deployed-verify.yml` checks
- **Given** the conflicts C1 (F16) and C2, **When** the story ends, **Then** `docs/deployment.md` records that the Rollout follows the strategy over FR-94 and S37.6 and names the amendments asked of the org plan

**Tasks:**

- T17.10.1 Set the shadow values (`rollout.shadow.mode`, the capability record and gateway rule references, the `github-verify` analysis after step 25).
- T17.10.2 Add the schema and helm-unittest cases: analysis step missing, neither guard nor fallback selected, edge route present.
- T17.10.3 Run the shadow analysis with a seeded failing suite in kind and record the abort time; add the secret scan of the suite output.
- T17.10.4 Document the 1/3 exposure, the first-revision shadow run, the promotion gate and the amendments in `docs/deployment.md`.

**Verification:** `make validate-helm-chart`, `make unit-tests`, `make docs-check`; kind run with a seeded failing shadow suite.

**Depends on:** 17.8, 17.9, S37.1, S37.5, S37.8, XR-9, XR-10

**XR links:** XR-4, XR-9, XR-10

**Covers:** NS-FR-10, NS-FR-24, NS-FR-26, NS-NFR-6, NS-NFR-7

**Decisions:** D8, D9, D17

**Traces:** FR-93, FR-94, FR-47, FR-81 (org); goals M2

### Story 17.11: Flags, kill switch and the first experiment (org S17.5, part c)

**Org story:** S17.5 (part c) · **Repository:** notification-service · **Estimate:** 3 days · **Human-only:** no (a new crate in `architecture.toml` or `deny.toml` is escalated to a maintainer under the label)

As a release manager, I want new behaviour behind an OpenFeature flag with a kill switch and one experiment, so that a bad change or experiment is switched off in two minutes without a rollout.

**Acceptance Criteria:**

- **Given** the flag client, **When** the relay is down or slow, **Then** the code default (the safe state) is served within the call bound and delivery is unaffected
- **Given** `notification-history-enabled` off, **When** a history route is called, **Then** it answers the existing 503 problem and the history consumer pauses without committing
- **Given** the flag is on again, **When** the relay serves it, **Then** the history routes answer and the consumer resumes from its committed offset
- **Given** `deploy/flags/test.yaml` and `prod.yaml`, **When** `flags-lint` runs, **Then** both pass, the experiment flag carries an `experiment` block with a maximum duration, and a variant above the control or not below `SHUTDOWN_GRACE_PERIOD` is rejected
- **Given** the chart schema, **When** the termination budget is rendered, **Then** a test proves that the grace period covers preStop plus shutdown grace plus the largest allowed variant plus the margin
- **Given** `notification-stream-keepalive`, **When** a connection opens, **Then** the comment or ping interval is the control (15 s) or the variant (10 s, named `short`) by the hashed targeting key, and the send bound and the write deadline stay at the process value of `STREAM_KEEP_ALIVE`
- **Given** a kill dispatched for the experiment, **When** the relay polls, **Then** the flag serves the control within 2 minutes [cluster]
- **Given** the flag evaluation, **When** logs and metrics are read, **Then** the targeting key appears only hashed
- **Given** the NetworkPolicy, **When** rendered, **Then** egress to the `flags` namespace is open on port 1031 only

**Tasks:**

- T17.11.1 Spike and pin the OpenFeature client crate with an OFREP provider; check its licence; escalate the admission in `architecture.toml` and `deny.toml` under the label.
- T17.11.2 Add the ports (`HistorySwitch`, `KeepAlivePolicy`) in the application layers and the `OfrepFlags` adapter in `crates/shared/infrastructure`; wire them in `crates/service`.
- T17.11.3 Implement the per-connection keep-alive with paused-time tests of both bounds; keep the send bound at the process value.
- T17.11.4 Write `deploy/flags/{test,prod}.yaml`, the `flags-lint` cases, the schema case for the variant bound and the egress rule on 1031; update `docs/environment.md` and `workspace.dsl` (the relay as an external system).

**Verification:** `make unit-tests`, `make architecture`, `make tests-with-coverage`, `make mutation-tests-diff`, `make validate-helm-chart`, `make docs-check`, `make validate-architecture-model`.

**Depends on:** 17.4, S37.10, S37.13

**Estimate note:** the estimate is 3 days, one more than the first plan, because a keep-alive chosen per connection is new code in the stream handlers with paused-time tests of both bounds; today `STREAM_KEEP_ALIVE` is one process-wide value.

**XR links:** none (the flag relay S37.10 and S37.13 is on the Depends on line)

**Covers:** NS-FR-11, NS-FR-25, NS-NFR-6, NS-NFR-10, NS-NFR-12, NS-NFR-15

**Decisions:** D10, D11, D23

**Traces:** FR-43, FR-97, FR-98, NFR-36 (org); goals M7

### Story 17.12: Rolling restart under load (org S17.6, part a)

**Org story:** S17.6 (part a) · **Repository:** notification-service · **Estimate:** 1.5 days · **Human-only:** no

As an SRE, I want the rolling-restart-under-load test for this service, so that no event is lost across a release.

**Acceptance Criteria:**

- **Given** the platform harness (S7.12) and steady load of a publisher, REST clients and SSE clients through the gateway, **When** a rolling restart runs, **Then** no accepted request and no event is lost and every client receives each event once [cluster]
- **Given** the run, **When** it ends, **Then** the error ratio stayed below max(0.5 percent, 2 times the baseline) [cluster]
- **Given** each pod, **When** it is terminated, **Then** it exits with status 0 [cluster]
- **Given** a build with `maxUnavailable` above 0, **When** the harness runs, **Then** it fails [cluster]
- **Given** a Valkey replica failover during the restart, **When** it happens, **Then** delivery continues and history routes recover [cluster]
- **Given** the k6 scenario, **When** `make lint-load-tests` runs, **Then** it passes and the scenario is listed in `docs/load-testing.md`

**Tasks:**

- T17.12.1 Add the scenario parameters under `tests/Load/k8s/` for publisher, REST and SSE clients with cursor reconnect and client-side deduplication.
- T17.12.2 Add the pass conditions: 0 lost events, the error-ratio bound, exit status 0, and the failing build with `maxUnavailable` above 0.
- T17.12.3 Add the Valkey failover step; list the scenario in `docs/load-testing.md`.
- T17.12.4 Run the harness on the test namespace and store the report.

**Verification:** `make lint-load-tests`, `make smoke-load-tests`, `make k8s-load-tests` on the test namespace; the recorded report.

**Depends on:** 17.8, S7.12

**XR links:** XR-1

**Covers:** NS-FR-13, NS-NFR-1, NS-NFR-8

**Decisions:** D21, D11

**Traces:** NFR-5, FR-43, FR-56 (org); goals M3

### Story 17.13: Capacity measurement and the p95 budget (org S17.6, part b)

**Org story:** S17.6 (part b) · **Repository:** notification-service · **Estimate:** 1.5 days · **Human-only:** no

As an SRE, I want a capacity measurement on the test namespace under its quota, so that sizing, the HPA, the Valkey memory and the p95 budget come from data (issue #23).

**Acceptance Criteria:**

- **Given** the test quota, **When** the average, stress and spike profiles run as the k6 Job against a saturating profile, **Then** subscribers per pod, memory per connection, CPU and the event-rate ceiling are recorded in `docs/load-testing.md` as a measurement, not a lower bound
- **Given** the measurement, **When** applied, **Then** `MAX_SUBSCRIBERS`, requests, limits and the HPA bounds of the values files derive from it with the rule of `docs/operations.md`, starting from the requests 100m and 64 Mi and limits 1 CPU and 256 Mi of D15
- **Given** the history load, **When** the run ends, **Then** bytes per notification and per owner are recorded and `maxmemory` 100 MB is confirmed or a new value is proposed to the platform within the memory budget
- **Given** the measured p95, **When** the rule is stored, **Then** `prometheusrule.yaml` holds an absolute p95 budget and its rule test passes
- **Given** the Valkey memory, **When** it passes 80 percent of `maxmemory`, **Then** an alert fires (rule test)
- **Given** the sizing, **When** the story ends, **Then** the footprint is inside the org memory table or the recorded figures and the total stays inside the $125 monthly cap including VAT
- **Given** issue #23, **When** the story ends, **Then** its acceptance criteria are each met or moved with a reason, and a maintainer closes the issue

**Tasks:**

- T17.13.1 Run the three k6 profiles as a Job on the test namespace and record the saturation point.
- T17.13.2 Derive `MAX_SUBSCRIBERS`, requests, limits and the HPA bounds; update the values files.
- T17.13.3 Measure bytes per notification and per owner; confirm or propose `maxmemory`.
- T17.13.4 Store the absolute p95 alert and the 80 percent alert with rule tests; update `docs/load-testing.md` and `docs/operations.md`.

**Verification:** `make validate-alerts`, `make validate-helm-chart`, `make docs-check`, `make k8s-load-tests`; the stored baseline.

**Depends on:** 17.12, 17.6, 17.7, S7.12

**XR links:** XR-1, XR-2

**Covers:** NS-FR-14, NS-FR-6, NS-NFR-2, NS-NFR-3, NS-NFR-14

**Decisions:** D6, D15, D20, D21

**Traces:** NFR-21, FR-56, NFR-19 (org); goals M5, M6, M8

### Story 17.14: SSE idle timeout through the tunnel (org S17.7, part a)

**Org story:** S17.7 (part a) · **Repository:** notification-service · **Estimate:** 1 day · **Human-only:** no

As a service developer, I want proof that an SSE stream survives the idle timeouts of the whole path, so that no tunnel, edge or gateway setting closes a quiet stream.

**Acceptance Criteria:**

- **Given** the heartbeat of 15 s, **When** the timeouts of Cloudflare (100 s), `cloudflared`, the edge and the gateway are read, **Then** each is longer than the heartbeat and the values are recorded in `docs/operations.md`
- **Given** a client behind the tunnel, **When** two heartbeats pass with no event, **Then** it stays connected [cluster]
- **Given** a quiet stream, **When** it runs for 5 minutes through `api.<domain>` in test, **Then** it receives its keep-alives on time and is not closed [cluster]
- **Given** the response headers at the client, **When** read, **Then** the content type, `cache-control: no-cache` and no buffering hold [cluster]
- **Given** the experiment variant of 10 s, **When** it runs through the same path, **Then** the stream stays open [cluster]
- **Given** a chart value of 100 s or more, **When** the schema runs, **Then** it fails

**Tasks:**

- T17.14.1 Read and record the timeouts of Cloudflare, `cloudflared`, the edge and the gateway; mark the `cloudflared` setting as unconfirmed until the run.
- T17.14.2 Add the k6 or Playwright SSE client that holds a quiet stream for 5 minutes and checks the headers.
- T17.14.3 Run the same client with the 10 s variant.
- T17.14.4 Add the schema case for 100 s; update `docs/operations.md`.

**Verification:** `make validate-helm-chart`, `make docs-check`; Playwright or k6 SSE test on test.

**Depends on:** 17.8, S3.1, S26.2

**XR links:** XR-7

**Covers:** NS-FR-15, NS-FR-25

**Decisions:** D11, D21

**Traces:** FR-25 (org); goals M4

### Story 17.15: Reconnect, catch-up and the drain (org S17.7, part b)

**Org story:** S17.7 (part b) · **Repository:** notification-service · **Estimate:** 1 day · **Human-only:** no

As a service developer, I want streams to resume without loss after a drain or a canary step, so that a release is invisible to a subscriber.

**Acceptance Criteria:**

- **Given** a canary step that removes a pod, **When** its streams end, **Then** the client reconnects to another pod with `Last-Event-ID` and receives the missed events once and in order [cluster]
- **Given** a GraphQL or WebSocket client, **When** the same happens, **Then** it resumes with `notificationCursor` [cluster]
- **Given** a pod in drain, **When** it is dropped from the endpoints during the preStop sleep, **Then** the gateway sends no new stream to it, and after SIGTERM the listener refuses new connections within about 10 milliseconds and its streams end within 2 seconds [cluster]
- **Given** a `notificationCursor` client away for longer than the replay window, **When** it reconnects, **Then** every stored notification after the cursor is replayed whatever the `Last-Event-ID`, and on `behind` it keeps the cursor of the signal and reconnects with that cursor after a growing delay until a `live` signal arrives (`docs/streaming-protocol.md`, catch-up rule 4) [cluster]
- **Given** a cursor that the history no longer knows (the signal `reset` or the 409 `/problems/cursor-unknown`), **When** the client reconnects, **Then** it lists from scratch and opens a new stream with the new cursor; the test claims no more than stored types, because events the history does not keep are not replayed beyond the window [cluster]
- **Given** the spaced scale-down (`maxUnavailable` 0, `minReadySeconds` 30, 90 s pauses), **When** the old ReplicaSet is scaled down, **Then** no pod stops before its endpoint is gone
- **Given** the harness, **When** it runs, **Then** it uses only the registered event types and no real user id

**Tasks:**

- T17.15.1 Add the drain scenario: a canary step removes a pod while SSE, WebSocket and GraphQL clients are connected.
- T17.15.2 Assert the resume with `Last-Event-ID` and `notificationCursor`, order and exactly-once receipt.
- T17.15.3 Assert that a connection attempt after SIGTERM is refused and that the streams end within 2 s.
- T17.15.4 Add the replay-window gap cases (`behind` then a retry with the kept cursor until `live`, `reset` then a list from scratch; the fill is the existing catch-up of #18, no service code is added) and the check that scale-down follows the endpoint removal.

**Verification:** `make e2e-org-check`, `make lint-load-tests`; Playwright or k6 SSE test on test.

**Depends on:** 17.14, 17.12

**XR links:** XR-1

**Covers:** NS-FR-16, NS-NFR-1, NS-NFR-15

**Decisions:** D11, D21

**Traces:** FR-25, FR-43, NFR-5 (org); goals M4

### Story 17.16: Route registration (org S17.8, part a)

**Org story:** S17.8 (part a) · **Repository:** notification-service · **Estimate:** 1 day · **Human-only:** no

As a release manager, I want the route file registered by the route Job, so that the CRM subscribes through `api.<domain>` and the gateway alone authorizes it.

**Acceptance Criteria:**

- **Given** `deploy/routes/notification-service.json`, **When** validated, **Then** it lists the stream, WebSocket, GraphQL and history routes with the rights IAM requires, and schema validation passes
- **Given** a promoted revision, **When** the route Job runs (as the last canary step, and as a post-sync hook that covers the first revision of a new Rollout, where Argo Rollouts runs no step), **Then** the routes register on the first install and on every later revision, a repeat is a no-op and a ServiceAccount not on the allowed list is denied [cluster]
- **Given** the registered routes, **When** the CRM subscribes through `api.<domain>`, **Then** a user with the right gets events for their own user id and a user without it is refused by the gateway [cluster]
- **Given** the service code and chart, **When** searched, **Then** no authorization or rate-limit logic exists for subscriptions; the service filters by event type, `userId` and `projectId`, replay included
- **Given** the NetworkPolicy, **When** rendered, **Then** only the gateway namespace and the scraper can reach the pod

**Tasks:**

- T17.16.1 Write the route file for `GET /api/events/stream`, `GET /api/events/ws`, `POST /api/graphql` and the history routes, with the IAM rights.
- T17.16.2 Add the schema validation and the values that make the route Job the last canary step and a post-sync hook for the first revision.
- T17.16.3 Add the search check for authorization and rate-limit code and the NetworkPolicy ingress test.
- T17.16.4 Run the route Job twice in kind, on a first install and on a second revision, and with a denied ServiceAccount; update `docs/deployment.md`.

**Verification:** `make validate-helm-chart`, `make docs-check`, `make e2e-org-check`; kind run of the route Job.

**Depends on:** 17.13, S16.7, S7.7, XR-5

**XR links:** XR-1, XR-5

**Covers:** NS-FR-17, NS-FR-22

**Decisions:** D12, D19

**Traces:** FR-56, FR-49 (org); goals M1, M4

### Story 17.17: Dashboard and alert rules with runbook links (org S17.10, part b)

**Org story:** S17.10 (part b) · **Repository:** notification-service · **Estimate:** 0.5 day · **Human-only:** no

As an SRE, I want a dashboard and alert rules with runbook links, so that an operator sees the pilot's health at a glance.

**Acceptance Criteria:**

- **Given** the library chart values, **When** rendered, **Then** the dashboard values and the `PrometheusRule` exist and every alert has a runbook link to a section of `docs/operations.md`
- **Given** the alert rules, **When** `make validate-alerts` runs, **Then** every rule test passes, including the Valkey memory, the p95 budget and the IAM tail alerts
- **Given** the dashboard, **When** read, **Then** it shows subscribers, fan-out latency, restarts, the history store state and the synthetic series
- **Given** a stale tail, **When** the alert fires, **Then** the platform alert-bridge opens an issue with the query result (platform behaviour, asserted in the rule test)

**Tasks:**

- T17.17.1 Add the dashboard values and `deploy/observability/grafana-dashboard.json`.
- T17.17.2 Add the runbook sections to `docs/operations.md` and link each alert to one.
- T17.17.3 Complete the rule tests in `deploy/observability/tests/alerts.test.yaml`.

**Verification:** `make validate-alerts`, `make validate-helm-chart`, `make docs-check`.

**Depends on:** 17.4, S36.19, XR-6

**XR links:** XR-6

**Covers:** NS-FR-20, NS-NFR-14

**Decisions:** D20

**Traces:** FR-92, FR-81 (org); goals M2

### Story 17.18: Synthetic recipients and the write guard (org S17.10, part c)

**Org story:** S17.10 (part c) · **Repository:** notification-service · **Estimate:** 1.5 days · **Human-only:** no

As a security owner, I want synthetic recipients marked and a guard that refuses QA-marked writes to real recipients, so that QA agents cannot change real data.

**Acceptance Criteria:**

- **Given** a request carrying the synthetic marker from the gateway and a synthetic owner, **When** it marks read, marks all or deletes, **Then** it succeeds
- **Given** the marker and a non-synthetic owner, **When** the same mutation is sent, **Then** it answers a 403 problem and changes nothing
- **Given** a request without the marker, **When** it mutates a synthetic or real owner, **Then** behaviour is unchanged
- **Given** the marker header from a client that did not pass the gateway, **When** the pod is reached only by the gateway, **Then** the NetworkPolicy makes that impossible and the trust rule of ADR 0025 holds
- **Given** the OpenAPI and GraphQL snapshots, **When** regenerated, **Then** the 403 problem is documented and `make validate-contract-snapshots` passes
- **Given** the prod run of the refusal test, **When** it runs, **Then** it sends only a delete of a non-existent id on a non-synthetic owner and any result other than 403 fails it [cluster]
- **Given** a client request that carries its own marker header, **When** it passes the gateway without a valid QA token, **Then** the gateway has removed the header before the pod, and with a valid QA token it has replaced it by its own, so a client-supplied marker never reaches the guard [cluster]
- **Given** the synthetic range, **When** agreed with the gateway (XR-5), **Then** the constant lives in one place and is documented, and no token or real user id appears in logs or metric labels

**Tasks:**

- T17.18.1 Add the marker header name and the synthetic range constant in one place; agree the range with the gateway (XR-5).
- T17.18.2 Add the guard in the history application layer for mark-read, mark-all and delete, with unit tests for both sides of each rule.
- T17.18.3 Regenerate the OpenAPI and GraphQL snapshots with the 403 problem; update `docs/environment.md` and the API documents.
- T17.18.4 Add the prod-safe refusal test that deletes a non-existent id on a non-synthetic owner, and the test through the gateway that a client-supplied marker does not pass (the strip rule is the gateway's, XR-5).

**Verification:** `make unit-tests`, `make integration-tests`, `make tests-with-coverage`, `make mutation-tests-diff`, `make validate-contract-snapshots`, `make openapi-diff`, `make graphql-diff`, `make docs-check`.

**Depends on:** 17.9, S37.17, XR-5

**XR links:** XR-5

**Covers:** NS-FR-12, NS-NFR-7, NS-NFR-10

**Decisions:** D12, D14, D19

**Traces:** FR-102, FR-99 (org); goals M2, M7

### Story 17.19: Prod promotion by ref and sign-off (org S17.8, part b)

**Org story:** S17.8 (part b) · **Repository:** notification-service · **Estimate:** 1 day · **Human-only:** yes (the maintainer's sign-off; the ref is moved by the org GitHub App only)

As a release manager, I want the pilot to reach prod through git after the org e2e suite is green, so that nothing reaches prod by hand.

**Acceptance Criteria:**

- **Given** the org e2e suite of #25, **When** it is green on test for the source SHA of the release, **Then** `deploy/test-e2e` is success for that SHA [cluster]
- **Given** a failed e2e or `deploy/verify`, **When** promotion runs, **Then** nothing is promoted [cluster]
- **Given** a soaked release, **When** `promote.yml` runs, **Then** the org GitHub App fast-forwards `deploy/prod` and tags it, and no agent writes `release.yaml` or the ref [cluster]
- **Given** the promotion record, **When** a maintainer reviews it, **Then** the sign-off is recorded in issue #53 with the digest, source SHA, e2e run and soak time [cluster]
- **Given** an open `hold-prod` issue, **When** promotion runs, **Then** it does not promote

**Tasks:**

- T17.19.1 Check that `deploy/test`, `deploy/verify` and `deploy/test-e2e` are required for the source SHA.
- T17.19.2 Run a promotion with a failed gate and with an open `hold-prod` issue and record that nothing moves.
- T17.19.3 Run the promotion of a soaked release by the App and record the digest, SHA, e2e run and soak time.
- T17.19.4 A maintainer reviews the record and signs off in issue #53.

**Verification:** the promotion record; `make e2e-org-check`; a maintainer's review.

**Depends on:** 17.16, 17.9, 17.17, 17.18, S8.5, S16.9, XR-8

**XR links:** XR-8

**Covers:** NS-FR-18, NS-NFR-5

**Decisions:** D13, D22

**Traces:** FR-56, FR-45, FR-47, NFR-17 (org); goals M1

### Story 17.20: P2 rehearsal on real prod: abort, reset, block, hold (org S17.9)

**Org story:** S17.9 · **Repository:** bootstrap-infrastructure (this repository supplies the bad revision and the evidence) · **Estimate:** 3 days · **Human-only:** yes (a human closes the `hold-prod` issue)

As an SRE, I want abort, reset, block and hold exercised on real prod with this pilot and the App moving the ref, so that the release mechanics are proven before a user exists.

**Acceptance Criteria:**

- **Given** a deliberately bad revision made by a values-only seeded fault (`MAX_SUBSCRIBERS` of 1), **When** promoted to prod, **Then** the shadow or canary analysis (whose suite holds two concurrent streams on the canary pod) fails, prod aborts within 30 s of the analysis run reaching `Failed`, the ref resets in under 3 minutes and the next scheduled run does not re-promote it [cluster]
- **Given** the previous tag missing, **When** a manual rollback is dispatched, **Then** it fails clearly and `deploy/prod` is unchanged [cluster]
- **Given** the failed commit, **When** the hold issue is closed by a human, **Then** that commit and every earlier one stay excluded and a newer release promotes [cluster]
- **Given** `valkey-history` in prod, **When** its primary is stopped and promoted by script, **Then** delivery continues, history routes recover and the loss of read and delete marks is recorded as accepted [cluster]
- **Given** the rehearsal, **When** it ends, **Then** the times of abort, reset and flag kill are recorded [cluster]

**Tasks:**

- T17.20.1 Supply the values-only bad revision (`MAX_SUBSCRIBERS` of 1) and the evidence checklist to the rehearsal in bootstrap-infrastructure.
- T17.20.2 Run abort, reset, block and hold on prod with the App moving the ref; record each time.
- T17.20.3 Repeat the Valkey primary loss drill of S5.5 with the real service.
- T17.20.4 A human closes the `hold-prod` issue and the record is attached to issue #53.

**Verification:** recorded rehearsal on prod (belongs to E8, run with the E16 and E17 pilots).

**Depends on:** 17.13, 17.10, 17.11, S8.8, S16.9, S16.14

**XR links:** XR-1, XR-2, XR-5

**Covers:** NS-FR-19, NS-NFR-6

**Decisions:** D7, D13

**Traces:** FR-47, NFR-1, NFR-20, NFR-17 (org); goals M2
