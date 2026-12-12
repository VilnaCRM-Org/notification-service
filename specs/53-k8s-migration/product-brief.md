---
stepsCompleted: [1, 2, 3, 4, 5, 6]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/53
  - https://github.com/VilnaCRM-Org/notification-service/issues/26
  - https://github.com/VilnaCRM-Org/notification-service/issues/23
  - specs/53-k8s-migration/research.md
  - specs/issue-307-k8s-native-platform/ (VilnaCRM-Org/bootstrap-infrastructure: epics.md, prd.md, architecture.md, migration-strategy.md)
date: 2026-12-12
author: bmad-autonomous-planning (product-brief stage, plan iteration 2)
user_name: product owner
---

# Product Brief: the Kubernetes migration of notification-service (issue #53, epic E17)

## Executive Summary

notification-service moves from its own Helm chart to the org library chart with an Argo Rollouts replica-ratio canary on the Contabo k3s cluster, in the test and prod namespaces. It is the stateful pilot of the platform: Kafka, the `valkey-history` cluster and long-lived SSE streams all have to survive a rollout.
The move adds no node and stays inside the platform budget of $125 a month including VAT.

## Core Vision

### Vision

notification-service runs on the org Kubernetes platform as a thin chart on the `vilna-service` library chart.
A release is a canary with a shadow end-to-end run, metric analysis and automatic rollback, and it reaches prod by a git ref and by nothing else.
Subscribers keep their streams across a release or resume from `Last-Event-ID`, and the whole service fits the $125 a month cap of the platform.

### Problem

The service is ready for the move in its runtime behaviour and not in its packaging (research.md, executive summary).
It drains gracefully, exposes probes and metrics, speaks SCRAM over TLS to Kafka and has a Valkey Cluster client for the history.
Its chart is standalone, its templates end in `.yaml.txt`, and its Kafka objects are Strimzi manifests that the platform does not run.
Its Kafka user lacks Write on `notifications` and Read on the group `notification-history` (gap G3).
Its Valkey client trusts public roots only, so it cannot reach the platform store.
It has no Rollout, no flag client, no route file and no verification suite.
No test proves that a long-lived stream survives a canary step or the Cloudflare Tunnel.

### Why now and why this service

Epic E17 is the stateful pilot of the platform: a long-lived connection, a Kafka consumer group, a Valkey store and a canary that must not drop streams.
The org plan puts the website first on the new cluster (decision WF-1, planning assumption PA9, milestone M-WEB; an amendment pending in bootstrap-infrastructure issue #777 and not yet on main), so notification-service is not the first service.
It follows the website on a chart and a promotion path that the website has already proven, and it proves the parts that a static site cannot: Kafka, Valkey, SSE and the prod rehearsal of story S17.9.
The scope of this bundle is the gap between the repository and E17, nothing wider.

### Why the current chart falls short

The standalone chart cannot render through the platform admission fixtures, declares Kafka with an operator the platform does not run, and has no Rollout, no analysis and no route registration.
Its templates cannot be linted as YAML, and the Valkey and Kafka grants differ from what ADR 0030 needs.
A copy of the website chart would not help, because the website has no Kafka, no Valkey and no long-lived connection.

### Key differentiators

- A stateful pilot: a Kafka consumer group and a producer of the unread count, a Valkey Cluster store and long-lived SSE streams.
- A canary that must not drop streams, so drain order, heartbeat and `Last-Event-ID` resume are part of the release proof.
- A service reached only through the gateway, so the shadow path and the canary shape differ from the edge-routed sites.

## Target users and stakeholders

Primary users are the service owners and developers and the SRE and release managers.
Secondary users are the platform team, the maintainers, the API gateway and IAM, the QA agents and the end users of the streams.

### User journey

1. A service owner records the handshake with the owning session (17.1), and a maintainer applies the protected changes.
2. The owner moves the service onto the thin chart and declares the topic, user and grants (17.3, 17.4 to 17.7).
3. A release starts a canary; the shadow end-to-end run and the analysis decide each step, and a failure aborts by itself (17.8, 17.10 and 17.11).
4. After the test run is green, the release manager promotes by ref and a maintainer signs off prod (17.16 and 17.19).
5. The SRE rehearses abort, reset and hold on prod before any user exists (17.20).

| Group                                                                        | What it needs                                                                                                                     | How this plan serves it                                                                                                                   |
| ---------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| Platform team (bootstrap-infrastructure, library chart, gateway)             | A real stateful service that exercises admission, promotion, abort, rollback and the shadow path before any user exists           | The pilot runs the rehearsal S17.9 and reports every conflict with the org plan (C1 to C8)                                                |
| Service owners and developers (this repository and the owning session)       | One thin chart, three values files, a declared Kafka topic and user, and no hand-made manifest; no collision between two sessions | Story 17.1 handshake first; one pull request at a time; the Kafka declaration and the Valkey wiring live in the chart values              |
| SRE and release managers                                                     | A canary that aborts by itself, a restart that loses no event, a measured capacity and a stored p95 budget                        | Stories 17.8 to 17.15, 17.17 and 17.18: analysis, a rolling-restart test, a capacity run on the test namespace, a dashboard               |
| Maintainers                                                                  | A short list of protected-configuration changes that only they apply                                                              | Stories 17.2 and 17.5 and the flag crate admission are escalated under the label `approved-config-change`; no agent edits protected files |
| API gateway and IAM                                                          | Streams that survive a release, subscriptions authorized at the gateway, a shadow path that goes through the gateway              | The service filters by event type, user id and project id; the shadow run uses the S37.8 gateway guard with no edge route                 |
| QA agents                                                                    | A shadow route, a kill switch and a way to open findings, with no write access to real data                                       | Hooks only: a synthetic-recipient guard, a flag kill, a marker the service honours and an issue opened on a failed shadow run (17.10)     |
| End users of SSE notifications (the CRM and API consumers of `api.<domain>`) | A stream that stays open, a resume from the last event after a drop, and no lost event during a deploy                            | Drain order, a heartbeat well below the edge timeout and catch-up from Valkey and Kafka (stories 17.12 to 17.15)                          |

## Goals and success metrics

### Goals

1. The service runs from a thin chart on `vilna-service` in test and prod and is promoted by git only.
2. Its topic, SCRAM user, grants and Valkey history access are declared and isolated by prefix and by ACL user.
3. A release is a replica-ratio canary at 25, 50 and 100 with a shadow end-to-end run on a canary pod, metric analysis and automatic rollback.
4. A rolling restart under load loses no event, and a client resumes from its cursor.
5. Capacity is measured on the test namespace and stored as an absolute p95 budget alert.
6. New behaviour sits behind a flag with a code default of off and a kill switch, and a bad experiment can be killed within 2 minutes.
7. All of it runs inside the platform budget of $125 a month including VAT, with no AWS resource.

### Success metrics

| Id  | Metric               | Target                                                                                                      | Evidence                                                                   |
| --- | -------------------- | ----------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------- |
| M1  | Route to prod        | The pilot reaches prod through `release.yaml` and the ref `deploy/prod` only                                | Promotion record (17.19)                                                   |
| M2  | Abort and reset      | A seeded bad revision aborts in test and in the prod rehearsal, and the ref resets in under 3 minutes       | Rehearsal record (17.20); kind or test run (17.8, 17.10)                   |
| M3  | Restart under load   | Zero lost events; an error ratio below the larger of 0.5 percent and twice the baseline                     | k6 run (17.12)                                                             |
| M4  | SSE through the edge | A stream stays open across two heartbeats through the tunnel and resumes from `Last-Event-ID` after a drain | SSE test (17.14, 17.15)                                                    |
| M5  | Capacity             | The limit is recorded on the test namespace and an absolute p95 alert exists                                | Stored measurement (17.13, issue #23)                                      |
| M6  | Valkey memory        | An alert at 80 percent of `maxmemory`, with `noeviction`, and a measured history size per active owner      | Rule and measurement (17.6, 17.13)                                         |
| M7  | Kill switch          | A flag kill takes effect within 2 minutes                                                                   | Dispatch drill (17.11)                                                     |
| M8  | Cost                 | No new node and no line outside the platform ledger; the total stays at or below $125 a month including VAT | Sizing under the test namespace quota (17.13) and the platform cost report |

## MVP scope

### In scope

- **Handshake and protected changes:** the recorded handshake with the owning session (17.1), the ignore rule for chart templates (17.2) and the path moves in workflows and protected tests (17.5), all by a maintainer.
- **Kafka declaration:** topic `notifications` (1 partition; RF 3 and min ISR 2 in prod, RF 1 in test), the SCRAM user, Read, Write and Describe on the topic, Read on the group `notification-history`, Read and Describe on `iam.events.v1`; the provision Job runs twice with no change (17.3).
- **Thin chart:** a chart on `vilna-service` with `values-local`, `values-test` and `values-prod`, `release.yaml`, a Tilt fragment and templates named `*.yaml` (17.4).
- **Valkey:** wiring to the platform `valkey-history` (prefix `nh:`, ACL user, TLS, AUTH), `VALKEY_TLS_CA_FILE`, the one-shard topology and the rotation spike (17.6, 17.7).
- **Rollout:** a basic canary at 25, 50 and 100 with analysis and a 90 s pause after steps 25 and 50, `maxSurge` 1, `maxUnavailable` 0 and `minReadySeconds` 30, with a `canaryService` and no `stableService` (17.8).
- **Shadow and flags:** the shadow end-to-end step through the S37.8 gateway guard with automatic rollback (17.10); a flag port, a kill switch and the first experiment, the stream keep-alive interval of 10 s against the 15 s control (17.11).
- **Proof under load:** the rolling-restart test, the capacity measurement and the p95 budget (17.12, 17.13); the SSE test through the tunnel, reconnect, catch-up and the drain (17.14, 17.15).
- **Delivery:** route registration and prod promotion by ref with the maintainer sign-off (17.16, 17.19), the prod rehearsal (17.20), the verification suite and smoke Job, the dashboard, the alert rules and runbook links, and the synthetic-recipient guard (17.9, 17.17 and 17.18).

### Out of scope

- Production code beyond what the stories name: the Valkey CA file, the flag port and the synthetic-recipient guard.
- Service-side rate limiting and subscription authorization; both belong to the API gateway with IAM.
- A PostgreSQL store, a second partition, a change of the event contract, or any AWS resource.
- An edge route or an edge header route to the canary, and any Strimzi operator on the platform; `deploy/strimzi/` stays an optional example.
- Editing protected configuration, workflows, `CODEOWNERS`, `AGENTS.md`, `CLAUDE.md` or `.claude/**`; a maintainer does that.
- The logic of the QA agents, and the work of the notification-service pull requests that the other session owns (#35, #36).
- Deleting the old chart before the maintainer step 17.5.

### MVP exit

The MVP is done when M1 to M8 are met on the test namespace and in the prod rehearsal, and the service is promoted to prod with zero users, as the org plan phase P2 requires.
Everything about real traffic after that is the platform's next phase.

### Future vision

- Real traffic follows in the next platform phase, after the website and the other services.
- The org plan is amended for FR-94 and S37.6 and for the third chart mode, so the gateway-guard shadow path becomes a platform feature.
- A multi-shard Valkey is considered if the capacity measurement of 17.13 asks for it.

## Constraints

- **Budget:** a hard cap of $125 a month for the whole platform including VAT; the service adds no node and no paid service, and the `valkey-history` store is about 100 MB inside the shared nodes.
- **Hosting:** Contabo, three Cloud VPS 8 running HA k3s with test and prod as namespaces, plus a rehearsal node. There is no AWS at all.
- **Edge:** Cloudflare Free with Tunnel and R2. The read timeout on Free is taken as 100 s (the official page says 125 s), so the schema rejects a keep-alive of 100 s or more.
- **Delivery:** Pulumi in Python with Pulumi Cloud Free state, Argo CD and Argo Rollouts; as much as possible runs on GitHub CI.
- **Canary shape:** the service is reached only through the gateway, so it uses a basic replica-ratio canary; the Gateway API plugin and `setCanaryScale`, `setHeaderRoute` and `scaleDownDelaySeconds` do not apply. The org plan conflicts with itself here (C1, F16), and the bundle follows the strategy.
- **Org plan:** it is authoritative; this bundle plans the gap and asks for amendments instead of contradicting a requirement.
- **Sessions and CI:** the other session owns the feature pull requests (#35, #36), so no story starts before the handshake of 17.1; pull requests are finished one at a time so that CI is not flooded.
- **Protected files:** gates are tighten-only, and a protected file changes only by a maintainer under the label `approved-config-change`.
- **Human-only steps:** coordination with the owning session, protected configuration changes and the prod promotion sign-off.

## Risks and dependencies on the org plan

### Dependencies

| Dependency                                                                         | Org reference                                  | Effect on this plan                                                                                                                                                                                       |
| ---------------------------------------------------------------------------------- | ---------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Library chart `vilna-service`, admission fixtures, Rollouts and analysis templates | E7 (S7.2, S7.4, S7.11)                         | 17.4 to 17.8, 17.10 and 17.11 cannot render or pass admission without them                                                                                                                                |
| Kafka plain StatefulSet and the `kafka-provision` Job                              | E7 (S7.6), ADR-6                               | 17.3 declares topic, user and ACLs for the Job; the Job runs on the test namespace first                                                                                                                  |
| `valkey-history` add-on                                                            | E5 (S5.1, S5.5), S36.42                        | 17.6 and 17.7 need its CA, ACL user and one-shard topology                                                                                                                                                |
| Shadow canary, token guard and flags                                               | E37 (S37.1 to S37.8, S37.10, S37.13)           | 17.10 and 17.11 depend on the gateway guard of S37.8 and the flag relay                                                                                                                                   |
| Gateway on Kubernetes and its route registration                                   | E16, S16.7, S16.14                             | 17.9 and 17.16 to 17.19 need the gateway to subscribe through `api.<domain>`                                                                                                                              |
| Website first                                                                      | PA9, WF-1, M-WEB, ADR-51 (pending, issue #777) | Until #777 merges this is an assumption; the chart and promotion path are proven by the website before this pilot; this pilot is not first and must not be planned as the first user of any platform part |
| Handshake and protected rule                                                       | S17.1, S17.2                                   | Nothing starts before 17.1 is recorded; 17.2 is a maintainer step                                                                                                                                         |

### Risks

The full table is in research.md, R1 to R11. The ones that shape the scope are these.

- **R1** Two sessions touch the repository: the handshake comes first and the other session's pull requests are not touched.
- **R2 and C8** Strimzi objects against a platform without an operator: the Job is the path and the issue text is corrected in 17.1.
- **R3 and R6** A one-shard Valkey has no election and a small `maxmemory`: history answers 503 while it is down and delivery is unaffected; `noeviction` with an alert and a measurement.
- **R4 and C1 to C4** The org plan conflicts with itself on the canary, the shadow chart modes and the topic prefix; the bundle follows the strategy and asks for three amendments.
- **R5 and R10** Long-lived streams outlive a step and the first step already carries user connections: reconnect with `Last-Event-ID`, a test-run gate and an analysis step that holds step 50.
- **R8, R9 and R11** The Valkey CA rotation, the flag crate admission and the ACL command set: one spike (17.7), one maintainer admission and a kill-switch default of off.
- **R7** The estimate grows from 22 to 30 engineer-days; the 10 org stories become 20 here, and the added 8.5 days are 17.6, 17.7, 17.10, 17.11 and 17.18, less 0.5 day saved in 17.4 and 17.5 (F7).

## Open questions answered with the recommended option

1. Strimzi objects or the provision Job? The Job; `deploy/strimzi/` stays optional.
2. Eviction policy for `valkey-history`? `noeviction` with an alert at 80 percent of `maxmemory`, because an evicted tombstone would bring a deleted notification back.
3. First experiment? The stream keep-alive interval, 10 s against 15 s, guarded by an upper bound.
4. Shadow path for a service behind the gateway? The S37.8 guard feature, with a gateway-side fallback (XR-9) and no edge route.
5. Follow the strategy where FR-94 differs? Yes (C1); the owner is asked to amend FR-94 and S37.6.
6. Does the Valkey CA need code? Yes, `VALKEY_TLS_CA_FILE`; rotation by rebuild or restart is decided by the spike in 17.7.
7. Is this service the first on the platform? No, if the pending org amendment of bootstrap-infrastructure issue #777 (PA9, WF-1) merges: the website goes first, and this plan assumes the library chart and promotion path are proven by it.
8. Which Cloudflare timeout bounds the heartbeat? 100 s, the smaller figure, until the edge check of 17.14 shows otherwise.
9. Does the service rate-limit or authorize subscriptions? No; the gateway with IAM does both.
10. Who closes protected-file changes? A maintainer with the label `approved-config-change`; an agent escalates and never edits.
