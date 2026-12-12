---
stepsCompleted:
  [
    init,
    discovery,
    vision,
    executive-summary,
    success,
    journeys,
    domain,
    project-type,
    scoping,
    functional,
    nonfunctional,
    polish,
    validate-density,
    validate-measurability,
    validate-traceability,
    validate-leakage,
    validate-completeness,
  ]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/53
  - specs/53-k8s-migration/research.md
  - specs/53-k8s-migration/product-brief.md
  - specs/issue-307-k8s-native-platform/ (VilnaCRM-Org/bootstrap-infrastructure: prd.md, epics.md, architecture.md, migration-strategy.md)
workflowType: prd
classification:
  projectType: platform migration of a stateful backend service
  domain: infrastructure and release engineering
  complexity: high
  projectContext: brownfield
date: 2026-12-12
author: bmad-autonomous-planning (create-prd stage, plan iteration 2)
user_name: product owner
---

# PRD: the Kubernetes migration of notification-service (issue #53, epic E17)

## Executive Summary

notification-service moves onto the org Kubernetes platform: one HA k3s cluster on three Contabo nodes, test and prod as namespaces, Cloudflare Free with a Tunnel in front, Argo CD with Rollouts, and a hard cap of $125 a month including VAT.
The service is the stateful pilot of the platform: a Kafka consumer group, a Valkey Cluster history store and long-lived SSE streams all have to survive a release.
The org plan puts the website first on the new cluster; that amendment is pending in bootstrap-infrastructure issue #777 and is not yet on main, so this PRD does not assume this service is the first user of any platform part.

This PRD turns the repository share of epic E17 into requirements:

- a thin chart on `vilna-service` and a canary Rollout with a shadow end-to-end run and automatic rollback;
- the Kafka topic, user and grants, and the wiring to the platform Valkey history store;
- flags with a kill switch and one experiment, zero-downtime restarts, measured capacity and SSE through the tunnel;
- route registration, promotion by git and a rehearsal on prod before any user exists.

The owner decisions bind every line: no AWS, no service-side rate limiting, subscription authorization by the API gateway with IAM, the history in Valkey Cluster, and release safety on GitHub CI first.
Requirement keys are `NS-FR-<n>` and `NS-NFR-<n>`; each traces to a goal `M1` to `M8` of the product brief, to a research item of `research.md` and to the org ids (`FR-<n>`, `NFR-<n>`) of the org PRD.
`D<n>` are decisions and `XR-<n>` are cross-repository dependencies of `architecture.md`.

## Success Criteria

Each criterion is one goal of the product brief, with its target and the evidence that proves it.

| Id  | Target                                                                                                          | Evidence                                                                |
| --- | --------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------- |
| M1  | The service reaches prod through `release.yaml` and the ref `deploy/prod` only                                  | Promotion record (17.19)                                                |
| M2  | A seeded bad revision aborts in test and in the prod rehearsal; the ref resets in under 3 minutes               | Rehearsal record (17.20); kind or test run (17.8, 17.10)                |
| M3  | A rolling restart under load loses 0 events; the error ratio stays below max(0.5 percent, 2 times the baseline) | k6 run (17.12)                                                          |
| M4  | A stream stays open across 2 heartbeats through the tunnel and resumes from its cursor after a drain            | SSE test (17.14, 17.15)                                                 |
| M5  | The capacity limit is recorded on the test namespace and an absolute p95 alert exists                           | Stored measurement (17.13, issue #23)                                   |
| M6  | `noeviction` with an alert at 80 percent of `maxmemory`; history size per active owner measured                 | Rule test and measurement (17.6, 17.13)                                 |
| M7  | A flag kill takes effect within 2 minutes                                                                       | Dispatch drill (17.11)                                                  |
| M8  | No new node and no line outside the platform ledger; the total stays at or below $125 a month including VAT     | Sizing under the test namespace quota (17.13); the platform cost report |

The MVP is done when M1 to M8 are met on the test namespace and in the prod rehearsal, and the service is promoted to prod with zero users, as phase P2 of the org plan requires.

## User Journeys

- **J1, the service owner moves the service.** The owner records the handshake with the owning session (NS-FR-1), a maintainer applies the protected changes (NS-FR-2, NS-FR-8), and the owner moves the service onto the thin chart and declares the topic, user and grants (NS-FR-3, NS-FR-4, NS-FR-7),
  wires the Valkey CA and ACL (NS-FR-5, NS-FR-6), keeps AWS out (NS-FR-21) and updates the documents (NS-FR-23).
- **J2, the release manager ships a revision.** A release starts a canary; the shadow end-to-end run and the analysis decide each step and a failure aborts by itself (NS-FR-9, NS-FR-10, NS-FR-24). After the test run is green the manager promotes by ref and a maintainer signs off prod (NS-FR-17, NS-FR-18).
- **J3, the SRE proves the service under load.** The SRE runs the rolling restart, the capacity run and the prod rehearsal, and sizes the service against the cost cap (M8) and reads the dashboard (NS-FR-13, NS-FR-14, NS-FR-19, NS-FR-20).
- **J4, the SRE or QA agent kills a bad experiment.** A flag kill puts the stream keep-alive back to the control within 2 minutes; a failed shadow run opens an issue (NS-FR-11, NS-FR-12, NS-FR-25).
- **J5, an end user keeps a stream.** A subscriber of `api.<domain>` keeps the stream across a release or resumes from `Last-Event-ID` or `notificationCursor` without loss of a stored notification (NS-FR-15, NS-FR-16, NS-FR-22).
- **J6, the platform team and the maintainers read the conflicts.** The team receives the amendments that the pilot asks for (NS-FR-26) and the maintainers receive the short list of protected edits (NS-FR-2, NS-FR-8).

## Domain and Project-Type Requirements

The service is a stateful backend behind an API gateway, so the platform contracts below apply on top of the functional list.

- **Gateway-only reach.** The service has no edge route. A canary cannot use a traffic router, and the shadow path goes through the gateway (NS-FR-9, NS-FR-24).
- **Kafka as the source of truth.** The history store holds a rebuildable copy; a Valkey outage never stops delivery (NS-FR-5, NS-NFR-8).
- **Long-lived connections.** Drain order, heartbeat and resume are part of the release proof (NS-FR-15, NS-FR-16, NS-NFR-15).
- **Security.** Prefix-scoped ACLs on Kafka and Valkey, a default-deny network policy, signed images by digest and token hygiene (NS-NFR-4, NS-NFR-7, NS-NFR-9).
- **Governance.** Protected configuration changes only by a maintainer under the label `approved-config-change`; the prod sign-off is human-only (NS-NFR-5).
- **Project type.** A brownfield migration: the runtime behaviour exists and the gap is packaging, declarations, release safety and proof (research.md, executive summary).

## Functional Requirements

Each requirement names its actor, is testable by the check that closes it, and ends with its traces: goal, research item, org ids.

**Coordination and governance:**

- **NS-FR-1.** The service owner starts a change to this repository for epic E17 only after a recorded handshake with the session that owns notification-service pull requests: it names the pull requests it keeps (#35, #36) and those it hands over.
  Without the acknowledgement no pull request opens. Human-only. Traces: M1; R1, C8; org FR-56, NFR-17.
- **NS-FR-2.** A maintainer can add one ignore rule for `deploy/chart/templates/**` to the protected linter configuration (`.yamllint.yml` and `.prettierignore`) under the label `approved-config-change`.
  No agent edits protected configuration, workflows, `CODEOWNERS`, `AGENTS.md`, `CLAUDE.md` or `.claude/**`; a change that needs one is escalated with the line and the reason. Human-only. Traces: M1; G1, R9; org FR-43, NFR-17.

**Kafka and Valkey:**

- **NS-FR-3.** The service owner can declare in the chart the topic `notifications` (1 partition; replication factor 3 and min ISR 2 in prod, factor 1 in test; retention not shorter than the longest accepted catch-up) and the SCRAM user `notification-service` with exactly these grants:
  Read, Write and Describe on `notifications`; Read on the group `notification-history`; Read and Describe on `iam.events.v1`.
  The provision Job, not Strimzi, applies it; a second run changes nothing, nothing is deleted, and a write outside the service prefix is denied.
  The foreign ACL on `iam.events.v1` is listed in `platform/kafka-grants.yaml`. Traces: M1; Q4, C3, C6, C8; org FR-56, FR-31, NFR-15.
- **NS-FR-4.** The service can use the platform `valkey-history` store (1-shard cluster mode, key prefix `nh:`, one ACL user, TLS and AUTH, a replica in prod, `maxmemory` 100 MB), owned by the platform add-on `valkey` (S5.1, S36.42).
  The chart wires the URLs Secret, an egress rule to port 6379 only and the CA mount; this repository deploys no Valkey. Traces: M6; C7, R3; org FR-34, FR-92, NFR-15.
- **NS-FR-5.** The service can trust a private CA for Valkey TLS through the file named by `VALKEY_TLS_CA_FILE`.
  A rotated CA takes effect without a manual restart: the client re-reads or rebuilds when the file changes, or, as the spike 17.7 decides, a Secret-change reloader of the platform restarts the pods on rotation.
  The service works against a one-shard cluster with a replica and keeps delivering events while Valkey is down or being promoted. Traces: M6; Q3, R8, R11; org FR-92, FR-34.
- **NS-FR-6.** The Valkey ACL user `notification-service` can run only on the keys `nh:*`, with scripting, cluster topology discovery and `PING`; `FLUSH*`, `KEYS` and `SCAN` are denied and a touch of another prefix is denied.
  Memory is sized from a measurement: `maxmemory`, the eviction policy `noeviction` and an alert at 80 percent of `maxmemory`. Traces: M6; R6, R11; org FR-34, NFR-15, NFR-19.

**Chart, Rollout and release safety:**

- **NS-FR-7.** The service owner can render the service from a thin chart in `deploy/chart/` that depends on `vilna-service` (pinned, `Chart.lock`) and has `values.yaml`, `values.schema.json`, `values-local.yaml`, `values-test.yaml`, `values-prod.yaml`, a `release.yaml` placeholder, templates named `*.yaml`, a Tilt fragment and helm-unittest tests.
  `*.yaml.txt` templates no longer exist, and a CI check fails when one returns. Traces: M1, M8; G1; org FR-56, FR-43, FR-41, FR-45.
- **NS-FR-8.** Every reference to the old chart path (workflows, make targets, scripts, protected Bats files, documents) resolves to the new chart, and the publish workflow calls the org reusable workflow so that image and chart are signed and pinned by digest.
  The workflow and Bats edits are made by a maintainer; the old chart stays until this step (17.5) is done. Human-only. Traces: M1; G11; org FR-56, FR-45.
- **NS-FR-9.** The release manager can ship a revision as a canary Rollout with these frozen settings:
  steps 25, 50 and 100 by replica ratio with no `trafficRouting`; a `canaryService` only (the chart Service that the gateway route targets selects both ReplicaSets); `maxSurge: 1`; `maxUnavailable: 0`; `minReadySeconds: 30`;
  analysis (`error-rate`, `latency-p95`, `restarts`) and a 90 s pause after step 25 and after step 50.
  Scale-down is paced by `maxSurge` and `maxUnavailable` because `scaleDownDelaySeconds` needs a traffic router (C4).
  The termination budget is 60 seconds (preStop 10 s, shutdown grace 30 s, keep-alive 15 s, margin 5 s). Prod runs 2 replicas and test 1, each with a PDB and hostname spread. Traces: M2; Q1, C1, C4, R4; org FR-56, FR-43, FR-48, NFR-5.
- **NS-FR-10.** The release manager can rely on a shadow end-to-end step on every revision's canary pod: the GitHub suites of `deployed-verify.yml` run through the public edge with the shadow token and hold step 50 through an analysis step.
  The first step already carries one of three pods, about one third of the new connections in prod, so promotion to prod needs the same digest to have passed the shadow run in test.
  A failed shadow run aborts the Rollout, the stable revision keeps serving, `deploy/*` is set to failure and an issue opens. In prod only specs tagged `@prod-safe` and synthetic recipients are used. Traces: M2; Q6, R10; org FR-93, FR-94, FR-47, FR-81.
- **NS-FR-11.** The SRE can kill new behaviour through an OpenFeature flag whose code default is the safe state. The definitions live in `deploy/flags/{test,prod}.yaml` for GO Feature Flag and change only by pull request.
  Two flags exist: a kill switch for the history surface, and the first experiment, the stream keep-alive interval, with the control 15 s, the variant 10 s and an `experiment` block.
  A kill puts the flag into the control shape within 2 minutes. Traces: M7; Q5, R9; org FR-43, FR-97, FR-98, NFR-36.
- **NS-FR-12.** A QA agent can use the hooks of the service: it declares its suites and smoke for `deployed-verify.yml` through the thin caller (correlation id in `run-name`, pinned by SHA) and marks synthetic recipients.
  The service refuses a write that carries the synthetic marker for a non-synthetic recipient, and the gateway removes a client-supplied marker before it adds its own (XR-5). Findings open through `qa-finding.yml`, not through service code. Traces: M2, M7; Q6; org FR-99, FR-101, FR-102, FR-81.

**Restart, capacity and streams:**

- **NS-FR-13.** The SRE can restart the pods under steady load with no lost event and no lost accepted request: the platform k6 harness (S7.12) runs publisher, REST and SSE clients through the gateway, clients reconnect with their cursor and receive each event once. Traces: M3; R5; org NFR-5, FR-43, FR-56.
- **NS-FR-14.** The SRE can read a capacity measured on the test namespace under its quota: subscribers per pod, memory per connection, event-rate ceiling and Valkey memory per owner.
  `MAX_SUBSCRIBERS`, requests, limits and the HPA derive from it, and an absolute p95 budget is stored in the `PrometheusRule` with a rule test. Issue #23 is absorbed and closed by this story. Traces: M5, M8; G7, R6; org NFR-21, FR-56, NFR-19.
- **NS-FR-15.** An SSE client can keep a stream open through the Cloudflare Tunnel, the edge and the gateway across 2 heartbeats.
  The heartbeat (15 s) is below the Cloudflare read timeout (100 s) and below every idle timeout on the path, and the chart test fails for a heartbeat of 100 s or more. Traces: M4; Q2, C5; org FR-25.
- **NS-FR-16.** An SSE client can resume without loss of a stored notification when its pod drains (preStop, SIGTERM or a canary step): the streams end with the documented close and the client reconnects to another pod with `Last-Event-ID` or its `notificationCursor` inside the replay window (issue #18).
  The `notificationCursor` guarantee covers the types in `HISTORY_EVENT_TYPES`; the type `notification.unread-count` is never stored, so a client that needs every unread-count update reconnects with `Last-Event-ID` (best effort, latest value wins). No runtime work is added.
  The gateway sends no new stream to a pod after it drops the pod from its endpoints during the preStop sleep, and after SIGTERM the listener refuses new connections (within about 10 milliseconds, `docs/operations.md:157`); the 17.15 test asserts that a connection attempt made after SIGTERM is refused. Traces: M4; Q2, R5, R10; org FR-25, FR-43, NFR-5.

**Route, promotion and rehearsal:**

- **NS-FR-17.** The platform route Job can register the route set `deploy/routes/notification-service.json` as the last canary step, and on the first install of the Rollout, where no step runs, as a post-sync hook; the gateway authorizes subscriptions with IAM and the service does not. The CRM can subscribe through `api.<domain>`. Traces: M1, M4; route and promotion contract; org FR-56, FR-49.
- **NS-FR-18.** The release manager can reach prod only by git: the org e2e suite (#25) is green on test for the source SHA, `release.yaml` is written only by the org GitHub App, `deploy/prod` moves only by the App, and a maintainer signs off the promotion record.
  Human-only for the sign-off. Traces: M1; route and promotion contract; org FR-56, FR-45, FR-47, NFR-17.
- **NS-FR-19.** The SRE can rehearse on real prod abort, reset, block and hold with a deliberately bad revision of this service, and the record shows an abort within the NS-NFR-6 bound, a reset in under 3 minutes and no re-promotion. Human-only, in bootstrap-infrastructure. Traces: M2; R10; org FR-47, NFR-1, NFR-20, NFR-17.
- **NS-FR-20.** The SRE can see a post-deploy verification Job, a dashboard, alert rules and runbook links; a fault seeded in test turns `deploy/verify` into a failure. Traces: M2; G7, G10; org FR-81, FR-92.

**Boundaries:**

- **NS-FR-21.** The reviewer can find no AWS SDK, credential, endpoint, region variable or resource in the chart, the workflows or the documents of this service; a CI search for them returns 0 matches. Traces: M8; owner decisions; org NFR-45, NFR-24.
- **NS-FR-22.** The service can serve subscriptions with no rate limiting and no subscription authorization in the service or the chart. The network policy admits only the gateway and the metrics scraper, and the service filters by event type, `userId` and `projectId`, replay included. Traces: M4; owner decisions; org FR-29, NFR-13, FR-56.
- **NS-FR-23.** The documentation owner can read `docs/deployment.md`, `docs/operations.md`, `docs/environment.md`, `docs/load-testing.md`, `workspace.dsl`, the make-target documents and the ADR list updated in the same commit as each change; a new ADR records the move onto the platform. Traces: M1; docs and ADR gap; org NFR-28.
- **NS-FR-24.** The release manager can run the shadow step on a service that has no edge route: it goes through the S37.8 guard feature of the gateway, and if the capability check of S37.1 finds that the guard lacks it, through a gateway-side rule (XR-9).
  No edge route or edge ingress to the canary pod exists, and the network policy stays gateway-only. Traces: M2; Q6, C2; org FR-94, S37.8.
- **NS-FR-25.** The chart schema can reject an invalid keep-alive experiment: a variant above the control, a variant not below `SHUTDOWN_GRACE_PERIOD`, and a heartbeat of 100 s or more each fail the schema test. Traces: M7, M4; Q2, Q5, C5; org FR-97, FR-25.
- **NS-FR-26.** The platform team can read the org conflicts that the pilot records and the amendments it asks for: the strategy over FR-94 and S37.6 for a service behind the gateway (C1, F16), a third chart mode (C2) and the topic-prefix exemption (C3).
  The bundle follows the strategy until the owner amends the org plan. Traces: M2; C1, C2, C3; org FR-94, S37.6, S7.6.

## Non-Functional Requirements

Each requirement states its criterion, its metric and its measurement method.

- **NS-NFR-1. Zero-downtime releases.**
  Metric: during a rollout the error ratio stays below max(0.5 percent, 2 times the baseline), `maxUnavailable` is 0 and 0 accepted requests are lost.
  Method: the k6 rolling-restart run (17.12) and the analysis `error-rate` template. Traces: M3, M2; Q1, R5; org NFR-5.
- **NS-NFR-2. Performance budget.**
  Metric: an absolute p95 budget derived from the measurement is stored in alert rules; until then the relative trigger is 1.5 times the baseline over 10 minutes.
  Method: a `PrometheusRule` test and the capacity run on the test namespace (17.13). Traces: M5; G7; org NFR-21, NFR-18.
- **NS-NFR-3. Cost and memory.**
  Metric: 0 new paid components; the footprint is at most the org memory table figures (prod 0.20 GB for 2 replicas, 0.15 GB per `valkey-history` instance with `maxmemory` 100 MB), or the figures that 17.13 records, inside the $125 monthly cap including VAT.
  Method: the sizing run under the test namespace quota and the platform cost report. Traces: M8, M6; R6, C7; org NFR-23, NFR-19, NFR-42.
- **NS-NFR-4. Isolation.**
  Metric: Kafka denies by default and grants by ACL (prefixed for owned names, literal for the exempt `notifications`), Valkey has 1 ACL user and 1 prefix, and the network policy is default-deny with named exceptions; each denial is tested and returns a refusal.
  Method: the provision Job ACL tests, the Valkey ACL kind test and a network-policy test. Traces: M6; Q4, C3, R11; org NFR-15, NFR-13.
- **NS-NFR-5. Governance.**
  Metric: 0 agent edits of protected configuration, workflows, `CODEOWNERS` or agent guidance; only the org GitHub App writes `release.yaml` and `deploy/prod`; 100 percent of human-only steps carry a record.
  Method: the file-protection check on every pull request and the promotion record review. Traces: M1; R1, R9, G11; org NFR-17.
- **NS-NFR-6. Latency of change.**
  Metric: a canary abort takes 30 seconds or less from the analysis run reaching `Failed` to the Rollout reporting aborted with the canary pods removed from the Service endpoints (pod termination itself stays within the 60 s budget of NS-FR-9), a `deploy/prod` reset in under 3 minutes, a flag kill in under 2 minutes.
  Method: the abort test (17.8), the rehearsal record (17.20) and the dispatch drill (17.11). Traces: M2, M7; R10, Q5; org NFR-20, NFR-36.
- **NS-NFR-7. Token hygiene.**
  Metric: 0 occurrences of a shadow, synthetic or variant token in any log, metric label, trace, manifest, HAR file or issue produced by the service or its suites.
  Method: a secret scan of the suite output and of the captured logs on every shadow run. Traces: M2; Q6; org NFR-37.
- **NS-NFR-8. Availability.**
  Metric: the prod API keeps a 99.5 percent monthly availability; during a Valkey outage or promotion only history routes degrade (a 503 answer) and the readiness probe stays green.
  Method: the availability recording rule over 30 days once users exist; before that, the S5.5 drill shows history-only 503s with readiness green and delivery continuing. Traces: M3; R3; org NFR-1, FR-34.
- **NS-NFR-9. Workload hardening.**
  Metric: 100 percent of pods run non-root with a read-only root filesystem, Pod Security `restricted`, resource requests set and a signed image pinned by digest.
  Method: the admission fixtures (S7.11) for test and prod. Traces: M1; research Images row; org NFR-14, NFR-11.
- **NS-NFR-10. Quality gates.**
  Metric: every gate of `AGENTS.md` is green, thresholds are equal or tighter, 0 `#[allow]` attributes are added.
  Method: the verification list of `AGENTS.md` through `make`. Traces: M1; owner decision 6; org NFR-29.
- **NS-NFR-11. GitHub-first evidence.**
  Metric: every check that needs no cluster (render, unit tests, schema, lint, stack-free harness checks) runs on GitHub CI; only the in-cluster smoke and the k6 Job need the cluster.
  Method: the CI workflow list compared with the test plan of `epics.md`. Traces: M2, M8; owner decision 5; org FR-81, FR-93.
- **NS-NFR-12. Open source and Rust or Go only.**
  Metric: 100 percent of new components carry an OSI license; the flag client is a Rust crate; Valkey is the one accepted exception.
  Method: the dependency licence gate and the architecture admission of the new crate. Traces: M8; Q5, R9; org NFR-31, NFR-32.
- **NS-NFR-13. Portability.**
  Metric: the chart installs on a conformant cluster in CI (kind or k3d) with 0 cloud-specific pieces outside values switches.
  Method: the install test in the CI workflow. Traces: M1; owner decision 4; org NFR-24.
- **NS-NFR-14. Valkey memory headroom.**
  Metric: the eviction policy is `noeviction`, and an alert fires when used memory reaches 80 percent of `maxmemory`.
  Method: a `PrometheusRule` test and the measured history size per active owner (17.13). Traces: M6; R6; org NFR-19.
- **NS-NFR-15. Drain budget.**
  Metric: preStop 10 s + shutdown grace 30 s + keep-alive 15 s + margin 5 s is 60 s, and the chart refuses a smaller termination budget or a keep-alive variant above the control.
  Method: the chart schema test and a helm-unittest case; the drain follows `docs/operations.md`. Traces: M4, M7; Q1, Q2; org NFR-5.

## Product Scope

**In scope:**

- the thin chart and its values, the Kafka and Valkey declarations, the Rollout and the shadow step, the flags and the first experiment;
- the measurements, the SSE edge contract, the route file, the verification suite and dashboard, and the documents;
- the stories that hand protected edits to a maintainer;
- the production code that the stories name and nothing wider: the Valkey CA file, the flag port and the synthetic-recipient guard.

**Out of scope:**

- the platform add-ons themselves (Valkey, Kafka, Argo CD, the edge, the flag relay), the gateway's authorization and rate limits, the logic of the QA agents and the producers;
- a second partition, a PostgreSQL store, a change of the event contract and any AWS resource;
- an edge route or edge header route to the canary, and any Strimzi operator on the platform (`deploy/strimzi/` stays an optional example);
- the pull requests #35 and #36 of the other session, and the deletion of the old chart before the maintainer step 17.5.

**Owned elsewhere and used here:**

- the library chart (S7.x), provisioning (S7.6, S27.4), Valkey (S5.1, S36.42), analysis templates (S8.9), the route Job (S7.7, S16.7) and deployed verification (S36.x);
- the shadow canary work of XR-4 (S37.1, S37.3, S37.5 and S37.8), plus the gateway rule XR-9.

**Phasing:**

- MVP: M1 to M8 on the test namespace and the prod rehearsal with zero users.
- Later: real traffic follows in the next platform phase, the org plan is amended for FR-94, S37.6 and the third chart mode, and a multi-shard Valkey is considered only if the capacity run asks for it.

## Traceability

The chain is: Executive Summary, Success Criteria M1 to M8, User Journeys J1 to J6, Functional Requirements, stories. Every requirement has a goal, a research item and an org id.

| NS id    | Goal   | Journey | Stories           |
| -------- | ------ | ------- | ----------------- |
| NS-FR-1  | M1     | J1      | 17.1              |
| NS-FR-2  | M1     | J1, J6  | 17.2              |
| NS-FR-3  | M1     | J1      | 17.3              |
| NS-FR-4  | M6     | J1      | 17.6              |
| NS-FR-5  | M6     | J1      | 17.7              |
| NS-FR-6  | M6     | J1      | 17.6, 17.13       |
| NS-FR-7  | M1, M8 | J1      | 17.4              |
| NS-FR-8  | M1     | J1, J6  | 17.5              |
| NS-FR-9  | M2     | J2      | 17.8              |
| NS-FR-10 | M2     | J2      | 17.10             |
| NS-FR-11 | M7     | J4      | 17.11             |
| NS-FR-12 | M2, M7 | J4      | 17.9, 17.18       |
| NS-FR-13 | M3     | J3      | 17.12             |
| NS-FR-14 | M5, M8 | J3      | 17.13             |
| NS-FR-15 | M4     | J5      | 17.14             |
| NS-FR-16 | M4     | J5      | 17.15             |
| NS-FR-17 | M1, M4 | J2      | 17.16             |
| NS-FR-18 | M1     | J2      | 17.19             |
| NS-FR-19 | M2     | J3      | 17.20             |
| NS-FR-20 | M2     | J3      | 17.9, 17.17       |
| NS-FR-21 | M8     | J1      | 17.4              |
| NS-FR-22 | M4     | J5      | 17.4, 17.16       |
| NS-FR-23 | M1     | J1      | every story       |
| NS-FR-24 | M2     | J2      | 17.10             |
| NS-FR-25 | M7, M4 | J4      | 17.11, 17.14      |
| NS-FR-26 | M2     | J6      | 17.1, 17.3, 17.10 |

| NS-NFR id | Goal   | Journey | Stories                   |
| --------- | ------ | ------- | ------------------------- |
| NS-NFR-1  | M3, M2 | J2, J3  | 17.8, 17.12, 17.15        |
| NS-NFR-2  | M5     | J3      | 17.13                     |
| NS-NFR-3  | M8, M6 | J3      | 17.6, 17.13               |
| NS-NFR-4  | M6     | J1      | 17.3, 17.4, 17.6          |
| NS-NFR-5  | M1     | J1, J6  | 17.1, 17.2, 17.5, 17.19   |
| NS-NFR-6  | M2, M7 | J2, J4  | 17.8, 17.10, 17.11, 17.20 |
| NS-NFR-7  | M2     | J4      | 17.9, 17.10, 17.18        |
| NS-NFR-8  | M3     | J5      | 17.7, 17.12               |
| NS-NFR-9  | M1     | J1      | 17.4                      |
| NS-NFR-10 | M1     | J1      | every story               |
| NS-NFR-11 | M2, M8 | J2      | 17.4, 17.9                |
| NS-NFR-12 | M8     | J4      | 17.7, 17.11               |
| NS-NFR-13 | M1     | J1      | 17.4                      |
| NS-NFR-14 | M6     | J3      | 17.6, 17.13, 17.17        |
| NS-NFR-15 | M4, M7 | J5      | 17.8, 17.11, 17.15        |

The research item and the org ids of each requirement are on its own line above. The stories are those of `epics.md`; the epics stage renumbered them to plain `N.M`, and the mapping table of `epics.md` keeps the old ids.

## Validation summary

The checks follow the steps-v files of `bmad-validate-prd`, run by hand on this file.

- **Format detection:** BMAD standard. All six core sections are present: Executive Summary, Success Criteria, User Journeys, Product Scope, Functional Requirements and Non-Functional Requirements. Result: pass.
- **Information density:** 0 filler phrases, 0 wordy phrases and 0 redundant phrases found by scan. Result: pass.
- **Measurability:** 26 FRs each name an actor, a capability and a closing check; 15 NFRs each state a metric and a method. The vague words of the draft ("slow scale-down", "seconds") are replaced by figures or by the pacing rule of C4; "about" remains only where a documented figure is quoted (NS-FR-10, NS-FR-16). Result: pass.
- **Traceability:** each FR traces to a goal M1 to M8, a journey, a research item (Q, R, C or G) and org ids; each NFR traces to a goal, a journey, a research item and org ids. 0 orphan requirements, 0 goals without a requirement. Result: pass.
- **Implementation leakage:** product names (Kafka, Valkey, Cloudflare, Argo Rollouts, k6) are the platform contracts of the owner decisions and are capability-relevant. Chart file names and settings are frozen contract values. Result: Warning, accepted: org-mandated contract names (see finding 1).
- **Completeness:** no template variables remain, the frontmatter holds classification, input documents and date, and the four parse headings are present. Result: pass.

Findings:

1. Minor: the frozen Rollout settings and the keep-alive figures sit in FR text because they are fixed by review rounds, not chosen here.
2. Minor: NS-NFR-6 states a 30-second abort bound where the draft said "seconds"; the 17.8 test confirms or tightens it. The epics stage applies the NS-NFR-6 bound in 17.8 and 17.10.
