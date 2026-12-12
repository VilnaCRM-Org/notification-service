---
stepsCompleted: [autonomous-create-prd, review-round-1]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/53
  - specs/53-k8s-migration/research.md
  - specs/53-k8s-migration/product-brief.md
date: 2026-12-12
author: bmad-autonomous-planning (create-prd stage, plan iteration 1)
---

# PRD: the Kubernetes migration of notification-service (issue #53, epic E17)

## Executive Summary

notification-service is the first service to move onto the org Kubernetes platform: one HA k3s cluster on three Contabo nodes, test and prod as namespaces, Cloudflare Free with a Tunnel in front, Argo CD with Rollouts, and a $125 monthly cap including VAT.
This PRD turns the repository share of epic E17 into requirements: a thin chart on `vilna-service`, the Kafka topic and user, the Valkey history store, a canary Rollout with a shadow end-to-end run and automatic rollback, flags with a kill switch, zero-downtime restarts, measured capacity, SSE through the tunnel, route registration and promotion by git.
The owner decisions bind every line: no AWS, no service-side rate limiting, subscription authorization by the gateway, the history in Valkey Cluster, release safety on GitHub CI first.
Requirement keys are `NS-FR-<n>` and `NS-NFR-<n>`; each traces to the org ids (`FR-<n>`, `NFR-<n>`) of the org PRD. `D<n>` are the decisions of `architecture.md`; `XR-<n>` are its cross-repository dependencies.

## Functional Requirements

**Coordination and governance:**

- **NS-FR-1.** No change to this repository for epic E17 starts before a recorded handshake with the session that owns notification-service pull requests: it names the pull requests it keeps (#35, #36) and those it hands over. Without the acknowledgement no pull request opens. Human-only. Org: FR-56, NFR-17.
- **NS-FR-2.** One ignore rule for `deploy/chart/templates/**` is added to the protected linter configuration (`.yamllint.yml` and `.prettierignore`) by a maintainer under the label `approved-config-change`.
  No agent edits protected configuration, workflows, `CODEOWNERS`, `AGENTS.md`, `CLAUDE.md` or `.claude/**`; a change that needs one is escalated with the line and the reason. Human-only. Org: FR-43, NFR-17.

**Kafka and Valkey:**

- **NS-FR-3.** The chart declares the topic `notifications` (1 partition; replication factor 3 and min ISR 2 in prod, factor 1 in test; retention not shorter than the longest accepted catch-up) and the SCRAM user `notification-service` with exactly: Read and Describe on `iam.events.v1`, Read on the group `notification-history`, Read, Write and Describe on `notifications`.
  The provision Job is idempotent, never deletes, and a write outside the service prefix is denied. The foreign ACL on `iam.events.v1` is listed in `platform/kafka-grants.yaml`. Org: FR-56, FR-31, NFR-15.
- **NS-FR-4.** The history store is the platform `valkey-history` (1-shard cluster mode, key prefix `nh:`, one ACL user, TLS and AUTH, a replica in prod, `maxmemory` about 100 MB), owned by the platform add-on `valkey` of bootstrap-infrastructure (S5.1, S36.42). The chart wires the URLs Secret, the egress rule and the CA mount; no Valkey is deployed by this repository. Org: FR-34, FR-92, NFR-15.
- **NS-FR-5.** The service trusts a private CA for Valkey TLS through a CA file that takes effect without a restart (re-read at every new connection like the Kafka CA of ADR 0026, or by rebuilding the client when the file changes; the spike decides), works against a one-shard cluster with a replica, and keeps delivering events while Valkey is down or being promoted. Org: FR-92, FR-34.
- **NS-FR-6.** The Valkey ACL user `notification-service` is limited to the keys `nh:*`, scripting, cluster topology discovery and `PING`; `FLUSH*`, `KEYS` and `SCAN` are denied, and a touch of another prefix is denied. Memory is sized from a measurement: `maxmemory`, the eviction policy `noeviction` and an alert at 80 percent. Org: FR-34, NFR-15, NFR-19.

**Chart, Rollout and release safety:**

- **NS-FR-7.** The chart is a thin chart in `deploy/chart/` that depends on `vilna-service` (pinned, `Chart.lock`), with `values.yaml`, `values.schema.json`, `values-local.yaml`, `values-test.yaml`, `values-prod.yaml`, a `release.yaml` placeholder, templates named `*.yaml`, a Tilt fragment and helm-unittest tests.
  `*.yaml.txt` templates no longer exist, and a CI check fails when one returns. Org: FR-56, FR-43, FR-41, FR-45.
- **NS-FR-8.** Every reference to the old chart path (workflows, make targets, scripts, protected Bats files, documents) is updated, and the publish workflow calls the org reusable workflow so that image and chart are signed and pinned by digest. The workflow and Bats edits are done by a maintainer. Human-only. Org: FR-56, FR-45.
- **NS-FR-9.** The Deployment becomes a canary Rollout: steps 25, 50 and 100 by replica ratio (no `trafficRouting`, as the org strategy decides for services behind the gateway), a `canaryService` only (the routed Service of the chart selects both ReplicaSets), `maxSurge: 1`, `maxUnavailable: 0`, `minReadySeconds: 30`, analysis between steps (`error-rate`, `latency-p95`,
  `restarts`), slow scale-down,
  and a termination budget of 60 seconds (preStop 10 s, shutdown grace 30 s, keep-alive 15 s, margin 5 s).
  Prod runs 2 replicas, test 1, with a PDB and hostname spread. Org: FR-56, FR-43, FR-48, NFR-5.
- **NS-FR-10.** Every revision runs a shadow end-to-end step on its canary pod through the canary Service: the GitHub suites of `deployed-verify.yml` through the public edge with the shadow token, held by an analysis step before step 50.
  The first step already carries about 1/3 of the new connections in prod, so promotion to prod needs the same digest to have passed the shadow run in test. A failed shadow run aborts the Rollout, the stable revision keeps serving, `deploy/*` is set to failure and an issue opens.
  In prod only specs tagged `@prod-safe` and synthetic recipients are used. Org: FR-93, FR-94, FR-47, FR-81.
- **NS-FR-11.** New behaviour sits behind an OpenFeature flag whose code default is the safe state. The flag definitions live in `deploy/flags/{test,prod}.yaml` for GO Feature Flag; changes go only by pull request.
  Two flags exist: a kill switch for the history surface, and the first experiment (the stream keep-alive interval, control 15 s and a variant at or below it, for example 10 s, because `STREAM_KEEP_ALIVE` is also the stalled-send bound and the termination budget depends on it) with an `experiment` block.
  A kill puts the flag into the control shape within 2 minutes. Org: FR-43, FR-97, FR-98, NFR-36.
- **NS-FR-12.** The service provides the QA hooks the platform needs: it declares its suites and smoke for `deployed-verify.yml` with the thin caller (correlation id in `run-name`, pinned by SHA), marks synthetic recipients, and refuses a write that carries the synthetic marker for a non-synthetic recipient. Findings open through `qa-finding.yml`, not through service code.
  Org: FR-99, FR-101, FR-102, FR-81.

**Restart, capacity and streams:**

- **NS-FR-13.** A rolling restart under steady load loses no event and no accepted request: the k6 harness of the platform (S7.12) runs publisher, REST and SSE clients through the gateway; clients reconnect with their cursor and receive each event once. Org: NFR-5, FR-43, FR-56.
- **NS-FR-14.** Capacity is measured on the test namespace under its quota: subscribers per pod, memory per connection, event-rate ceiling, Valkey memory per owner; `MAX_SUBSCRIBERS`, requests and limits and the HPA derive from it; an absolute p95 budget is stored in the `PrometheusRule` with a rule test. Issue #23 is absorbed and closed by this story. Org: NFR-21, FR-56, NFR-19.
- **NS-FR-15.** An SSE stream stays open through the Cloudflare Tunnel, the edge and the gateway: the heartbeat (15 s) is below the Cloudflare read timeout (100 s) and below every idle timeout on the path, and the chart test fails for a heartbeat of 100 s or more. A client stays connected across two heartbeats. Org: FR-25.
- **NS-FR-16.** When a pod drains (preStop, SIGTERM, a canary step), its streams end with the documented close; the client reconnects to another pod with `Last-Event-ID` or its `notificationCursor` and resumes without loss inside the replay window (issue #18);
  the gateway sends no new stream to a pod once it has dropped the pod from its endpoints during the preStop sleep, and after SIGTERM the listener refuses new connections within about 10 milliseconds.
  Org: FR-25, FR-43, NFR-5.

**Route, promotion and rehearsal:**

- **NS-FR-17.** The route set `deploy/routes/notification-service.json` is applied by the platform route Job as the last canary step; the gateway authorizes subscriptions with IAM, the service does not. The CRM can subscribe through `api.<domain>`. Org: FR-56, FR-49.
- **NS-FR-18.** The service reaches prod only by git: the org e2e suite (#25) is green on test for the source SHA, `release.yaml` is written only by the org GitHub App, `deploy/prod` moves only by the App, and a maintainer signs off the promotion record. Human-only for the sign-off. Org: FR-56, FR-45, FR-47, NFR-17.
- **NS-FR-19.** The P2 rehearsal on real prod exercises abort, reset, block and hold with a deliberately bad revision of this service and records the times (abort in seconds, reset under 3 minutes, no re-promotion). Human-only, in bootstrap-infrastructure. Org: FR-47, NFR-1, NFR-20, NFR-17.
- **NS-FR-20.** A post-deploy verification Job and a dashboard with alert rules and runbook links exist; a seeded fault in test makes `deploy/verify` a failure. Org: FR-81, FR-92.

**Boundaries:**

- **NS-FR-21.** No AWS: no AWS SDK, credential, endpoint, region variable or resource in the chart, the workflows or the documents of this service. Org: NFR-45, NFR-24.
- **NS-FR-22.** No rate limiting and no subscription authorization in the service or the chart. The NetworkPolicy admits only the gateway (and the metrics scraper); the service filters by event type, `userId` and `projectId`, replay included. Org: FR-29, NFR-13, FR-56.
- **NS-FR-23.** `docs/deployment.md`, `docs/operations.md`, `docs/environment.md`, `docs/load-testing.md`, `workspace.dsl`, the make-target documents and the ADR list follow each change in the same commit; a new ADR records the move onto the platform. Org: NFR-28.

## Non-Functional Requirements

- **NS-NFR-1.** Zero-downtime releases: the error ratio during a rollout stays below max(0.5 percent, 2 times the baseline), `maxUnavailable` is 0, and no accepted request is lost. Org: NFR-5.
- **NS-NFR-2.** Performance: an absolute p95 budget derived from the measurement is stored in alert rules; until then only relative triggers (1.5 times baseline over 10 minutes) apply. Org: NFR-21, NFR-18.
- **NS-NFR-3.** Cost and memory: no new paid component; the service and its history store fit the org memory table (prod 2 replicas about 0.20 GB, each `valkey-history` instance about 0.15 GB with `maxmemory` 100 MB) and the $125 monthly cap including VAT. Org: NFR-23, NFR-19, NFR-42.
- **NS-NFR-4.** Isolation: Kafka denies by default with prefix ACLs; Valkey has one ACL user and one prefix; the NetworkPolicy is default-deny with named exceptions. Org: NFR-15, NFR-13.
- **NS-NFR-5.** Governance: protected configuration, workflows, `CODEOWNERS` and agent guidance are never edited by an agent; only the org GitHub App writes `release.yaml` and `deploy/prod`; every human-only step is recorded. Org: NFR-17.
- **NS-NFR-6.** Latency of change: a canary abort takes seconds, a `deploy/prod` reset under 3 minutes, a flag kill by dispatch under 2 minutes. Org: NFR-20, NFR-36.
- **NS-NFR-7.** Token hygiene: a shadow, synthetic or variant token appears in no log, metric label, trace, manifest, HAR file or issue produced by this service or its suites. Org: NFR-37.
- **NS-NFR-8.** Availability: the prod API keeps the 99.5 percent monthly target; a Valkey outage or promotion degrades history routes only, never delivery or readiness. Org: NFR-1, FR-34.
- **NS-NFR-9.** Workload hardening: non-root, read-only root filesystem, Pod Security `restricted`, resource requests, digest-pinned signed image. Org: NFR-14, NFR-11.
- **NS-NFR-10.** Quality gates: every gate of `AGENTS.md` stays green; thresholds only tighten; no `#[allow]`; no lowered bar. Org: NFR-29.
- **NS-NFR-11.** GitHub-first evidence: every check that does not need the cluster runs on GitHub CI (render, unit tests, schema, lint, stack-free harness checks); cluster runs are the in-cluster smoke and the k6 Job. Org: FR-81, FR-93.
- **NS-NFR-12.** Open source and Rust or Go only: every new component is OSI-licensed; the flag client is a Rust crate; Valkey is the accepted C exception. Org: NFR-31, NFR-32.
- **NS-NFR-13.** Portability: the chart installs on any conformant Kubernetes with kind or k3d in CI; every cloud-specific piece is a values switch. Org: NFR-24.

## Product Scope

In scope: the thin chart and its values, the Kafka and Valkey declarations, the Rollout and shadow step, the flags, the measurements, the SSE edge contract, the route file, the verification suite and dashboard, the documents and the stories that hand protected edits to a maintainer.
Out of scope: the platform add-ons themselves (Valkey, Kafka, Argo CD, the edge, the flag relay), the gateway's authorization and rate limits, the QA agents' logic, the producers, and any second partition.
Owned elsewhere and used here: the library chart (S7.x), provisioning (S7.6, S27.4), Valkey (S5.1, S36.42), analysis (S8.9), the route Job (S7.7, S16.7), shadow canary (S37.x), deployed verification (S36.x, S37.3).

## Traceability

| NS id | Org ids | Stories |
| --- | --- | --- |
| NS-FR-1 | FR-56, NFR-17 | 17.1 |
| NS-FR-2 | FR-43, NFR-17 | 17.2 |
| NS-FR-3 | FR-56, FR-31, NFR-15 | 17.3 |
| NS-FR-4 | FR-34, FR-92, NFR-15 | 17.4c |
| NS-FR-5 | FR-92, FR-34 | 17.4d |
| NS-FR-6 | FR-34, NFR-15, NFR-19 | 17.4c, 17.6b |
| NS-FR-7 | FR-56, FR-43, FR-41, FR-45 | 17.4a |
| NS-FR-8 | FR-56, FR-45 | 17.4b |
| NS-FR-9 | FR-56, FR-43, FR-48, NFR-5 | 17.5a |
| NS-FR-10 | FR-93, FR-94, FR-47, FR-81 | 17.5b |
| NS-FR-11 | FR-43, FR-97, FR-98, NFR-36 | 17.5c |
| NS-FR-12 | FR-99, FR-101, FR-102, FR-81 | 17.10a, 17.10c |
| NS-FR-13 | NFR-5, FR-43, FR-56 | 17.6a |
| NS-FR-14 | NFR-21, FR-56, NFR-19 | 17.6b |
| NS-FR-15 | FR-25 | 17.7a |
| NS-FR-16 | FR-25, FR-43, NFR-5 | 17.7b |
| NS-FR-17 | FR-56, FR-49 | 17.8a |
| NS-FR-18 | FR-56, FR-45, FR-47, NFR-17 | 17.8b |
| NS-FR-19 | FR-47, NFR-1, NFR-20, NFR-17 | 17.9 |
| NS-FR-20 | FR-81, FR-92 | 17.10a, 17.10b |
| NS-FR-21 | NFR-45, NFR-24 | 17.4a, 17.4c |
| NS-FR-22 | FR-29, NFR-13, FR-56 | 17.4a, 17.8a |
| NS-FR-23 | NFR-28 | every story |
| NS-NFR-1 | NFR-5 | 17.5a, 17.6a |
| NS-NFR-2 | NFR-21, NFR-18 | 17.6b |
| NS-NFR-3 | NFR-23, NFR-19, NFR-42 | 17.4c, 17.6b |
| NS-NFR-4 | NFR-15, NFR-13 | 17.3, 17.4a, 17.4c |
| NS-NFR-5 | NFR-17 | 17.1, 17.2, 17.4b, 17.8b |
| NS-NFR-6 | NFR-20, NFR-36 | 17.5b, 17.5c, 17.9 |
| NS-NFR-7 | NFR-37 | 17.10a, 17.10c |
| NS-NFR-8 | NFR-1, FR-34 | 17.4d, 17.6a |
| NS-NFR-9 | NFR-14, NFR-11 | 17.4a |
| NS-NFR-10 | NFR-29 | every story |
| NS-NFR-11 | FR-81, FR-93 | 17.4a, 17.10a |
| NS-NFR-12 | NFR-31, NFR-32 | 17.4d, 17.5c |
| NS-NFR-13 | NFR-24 | 17.4a |
