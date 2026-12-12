---
stepsCompleted: [1, 2, 3, 4, 5, 6, 7, 8]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/53
  - specs/53-k8s-migration/research.md
  - specs/53-k8s-migration/product-brief.md
  - specs/53-k8s-migration/prd.md
  - specs/issue-307-k8s-native-platform/ (VilnaCRM-Org/bootstrap-infrastructure: epics.md, prd.md, architecture.md, migration-strategy.md)
workflowType: architecture
project_name: notification-service Kubernetes migration
user_name: product owner
lastStep: 8
date: 2026-12-12
author: bmad-autonomous-planning (create-architecture stage, plan iteration 2)
---

# Architecture: the Kubernetes migration of notification-service (issue #53, epic E17)

This file places every component and fixes every limit. `prd.md` holds the requirements (`NS-FR-1` to `NS-FR-26`, `NS-NFR-1` to `NS-NFR-15`), `epics.md` cuts this file into stories. A decision taken while planning is a line `> Assumption:`.
The org plan in bootstrap-infrastructure is authoritative; where this file names a platform element it quotes the org story that owns it and adds nothing to it. Decision ids `D1` to `D16` and dependency ids `XR-1` to `XR-9` are those of the earlier draft and keep their meaning; `D17` to `D24` and `XR-10` and `XR-11` are new.
Story ids are the plain ids `17.1` to `17.20`; the mapping from the draft names (`17.4a` and so on) to these ids and to the org stories is at the top of `epics.md`.

## Tech Stack

- Rust toolchain of `rust-toolchain.toml`, edition 2024.
- Crates already in `[workspace.dependencies]`: axum, tokio, krafka, redis (cluster-async client), serde, serde_json, tracing and the Prometheus registry crate of the infrastructure layer.
- At most one new crate: the OpenFeature client for Rust with an OFREP provider (D10). Adding it needs an admission in `architecture.toml` and `deny.toml`, which are protected files, so a maintainer applies it under the label `approved-config-change`.
- The redis crate gains one feature or a small helper for a custom root certificate only if story 17.7 finds it necessary (D5); the same label applies.
- The chart, the values, the flag definitions and the route file are data files, not crates.

## Constraints

(a) Commits and pull-request titles follow `type(#53): subject`; hooks are never bypassed; pull requests are finished one at a time.
(b) No story starts before the handshake of 17.1 is recorded, and each story names the owning-session acknowledgement it relies on.
(c) Stack-free checks run on GitHub CI first: `make validate-helm-chart`, `make lint-repo`, `make docs-check`, `make validate-architecture-model`, `make validate-invariants`, `make unit-tests`. Cluster runs are limited to the smoke Job and the k6 Job.
(d) A story never edits `protected-config.toml` items, workflows, `CODEOWNERS`, `AGENTS.md`, `CLAUDE.md` or `.claude/**`; it ends with an escalation that names the line and says it needs the label `approved-config-change`.
(e) A story that adds a make target adds its row to `docs/make-targets-service.md`; a story that changes a contract regenerates the snapshots in the same commit.
(f) The owner decisions hold everywhere: no AWS, no service-side rate limiting, subscription authorization by the gateway with IAM, history in Valkey Cluster with Kafka as the source of truth, a budget of $125 a month including VAT.

## Project Context Analysis

### Requirements Overview

**Functional requirements.** The 26 requirements of the PRD fall into six groups, and each group has one architectural meaning:

| Group                             | Requirements                            | What it asks of the architecture                                                                                   |
| --------------------------------- | --------------------------------------- | ------------------------------------------------------------------------------------------------------------------ |
| Coordination and governance       | NS-FR-1, NS-FR-2, NS-FR-8, NS-FR-26     | A gate before any change, a short list of maintainer-only edits, and a register of conflicts with the org plan     |
| Kafka and Valkey                  | NS-FR-3 to NS-FR-6                      | Declarations for platform Jobs, one new Rust setting for the Valkey CA, and a one-shard topology                   |
| Chart, Rollout and release safety | NS-FR-7 to NS-FR-12, NS-FR-24, NS-FR-25 | A thin chart, a replica-ratio canary with no traffic router, a shadow path through the gateway, flags and QA hooks |
| Restart, capacity and streams     | NS-FR-13 to NS-FR-16                    | Proof by test on the platform harness, a drain order, a heartbeat below the edge bound                             |
| Route, promotion and rehearsal    | NS-FR-17 to NS-FR-20                    | Promotion by git only, a route file, a verification Job, alerts and a dashboard                                    |
| Boundaries                        | NS-FR-21 to NS-FR-23                    | No AWS, no service-side limits or authorization, documents in step with changes                                    |

**Non-functional requirements that drive the design.** The ones that shape decisions, not only tests:

- NS-NFR-1 and NS-NFR-15 (zero-downtime release, the 60 s drain budget) fix the Rollout shape and the termination arithmetic (D8, D11).
- NS-NFR-4 and NS-NFR-9 (isolation, hardening) fix the NetworkPolicy and the pod security values (D19).
- NS-NFR-6 and NS-NFR-7 (latency of change, token hygiene) fix the abort path and the rule that the service never reads a shadow token (D9, D10).
- NS-NFR-3 and NS-NFR-14 (cost, Valkey headroom) fix `noeviction` with an 80 percent alert and the sizing rules (D6, D15).
- NS-NFR-5 and NS-NFR-10 (governance, quality gates) fix who may edit what (D22).

**Scale and complexity.**

- Primary domain: platform migration of a stateful backend service (infrastructure and release engineering).
- Complexity level: high. Eleven cross-repository dependencies, eight recorded conflicts, three of which need amendments (C1 to C3), five human-only steps.
- Estimated architectural components: 9 in this repository (thin chart, route file, flag definitions, Tilt fragment, observability files, Valkey CA setting, flag port and adapter, synthetic guard, verification caller text) and 11 platform or gateway elements that it uses.
- Footprint: prod 2 replicas, test 1; `valkey-history` of about 100 MB; no new node.

### Technical Constraints and Dependencies

**Constraints.** Constraints (a) to (f) are in the section "Constraints" above.

**Platform facts the design relies on.**

- Hosting: three Contabo Cloud VPS 8 running HA k3s, test and prod as namespaces, plus a rehearsal node; Cloudflare Free with Tunnel and R2; Argo CD and Argo Rollouts; Pulumi with Pulumi Cloud Free state.
- The Cloudflare read timeout on Free is taken as 100 s (the official page says 125 s, conflict C5); no hop may be silent for longer.
- Kubernetes 1.30 or later, because the preStop hook is the kubelet `sleep` action and the image has no shell (`Chart.yaml` `kubeVersion`).
- The website goes first on the new cluster in the org plan (decision WF-1, planning assumption PA9, milestone M-WEB). That amendment is pending in bootstrap-infrastructure issue #777 and is not on the default branch of the org plan.
  This architecture therefore does not assume that this service is the first user of any platform part, and does not assume that the website has already proven any of them: every platform dependency is an `XR-n` line, and a dependency that is not done leaves the dependent criterion pending.

### Cross-Cutting Concerns Identified

| Concern                                  | Where it bites                                                  | Decisions              |
| ---------------------------------------- | --------------------------------------------------------------- | ---------------------- |
| Long-lived connections across a release  | Canary steps, drain, the tunnel, the keep-alive experiment      | D8, D10, D11, D21      |
| Dependency outage must not stop delivery | Valkey down or promoted, flag relay down                        | D5, D7, D10            |
| Gateway-only reach                       | Shadow path, NetworkPolicy, authorization, marker trust         | D9, D12, D14, D17, D19 |
| Protected configuration                  | Linter rule, workflow paths, crate admission, caller workflow   | D2, D22                |
| Org plan conflicts                       | Canary shape, chart modes, topic prefix                         | D8, D17, D18           |
| Token and secret hygiene                 | Shadow, synthetic and variant tokens, Valkey URLs, CA files     | D9, D14, D19           |
| Evidence without a cluster               | Every check that can run on GitHub CI                           | D24                    |
| Document drift                           | Chart path, environment variables, ADR list, architecture model | D23                    |

## Starter Template Evaluation

### Primary Technology Domain

A Kubernetes deployment package for an existing Rust service. The service code is not scaffolded; the starting point is the chart. The question of the starter is which chart foundation the thin chart is built on.

### Starter Options Considered

| Option                                                       | Verdict      | Reason                                                                                                                                                      |
| ------------------------------------------------------------ | ------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Keep the standalone chart `deploy/helm/notification-service` | Rejected     | It cannot render through the platform admission fixtures, has `*.yaml.txt` templates, no Rollout and no analysis; it duplicates what the library chart owns |
| Copy the chart of the website                                | Rejected     | The website has no Kafka, no Valkey and no long-lived connection; a copy forks the platform (product brief, why the current chart falls short)              |
| Raw manifests or Kustomize overlays                          | Rejected     | Bypasses the admission fixtures, the provision Job and the route Job, which read values of the library chart                                                |
| A chart on a Strimzi operator                                | Rejected     | The platform runs plain Kafka without an operator (ADR-6); `deploy/strimzi/` stays only as an optional example for adopters                                 |
| **A thin chart on the org library chart `vilna-service`**    | **Selected** | It is the platform path (S7.2, S17.4); one include renders the whole service; the platform owns Rollout, Service, HPA, PDB, spread, probes and Jobs         |

### Selected Foundation: the library chart `vilna-service`

**Rationale for selection.** The org plan makes this service the proof that a service can be a thin chart (S17.4). The library chart already carries the settled platform behaviour; this repository adds only values, declarations and the few extras that have no values hook.

**What the foundation provides and what this repository adds:**

| Library chart (bootstrap-infrastructure)                                                      | Thin chart (this repository)                                                                       |
| --------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| Rollout, Service, HPA, PDB, hostname spread, three probes, preStop, longer grace (S7.2)       | Values: image digest, replicas, resources, probes paths, lifecycle seconds, `canaryService` choice |
| Default-deny NetworkPolicy with destination classes (S7.3)                                    | Values: the gateway peer, the scraper peer, Kafka, Valkey 6379, DNS, flag relay 1031               |
| Analysis templates `error-rate`, `latency-p95`, `restarts` (S7.4) and `github-verify` (S37.4) | Values: which templates run after which step                                                       |
| `kafka-provision` Job (S7.6) and the route Job (S7.7)                                         | Values: `kafka.topics`, `kafka.users`, `kafka.acls`; `deploy/routes/notification-service.json`     |
| Admission fixtures (S7.11), k6 harness (S7.12)                                                | Values files that pass them; the scenario parameters                                               |
| Shadow modes `plugin` and `fallback` (S37.6, S37.7)                                           | The third mode `gateway-guard` is requested (D17, XR-10)                                           |

**Initialization.** Story 17.3 adds the dependency on `vilna-service` to `deploy/chart/Chart.yaml`, commits `Chart.lock` and runs the dependency build through the existing target `make validate-helm-chart`, which 17.3 extends to the new directory.
The version of the library chart is not fixed by this plan: 17.3 pins the newest published release and records it in `Chart.lock`.

> Assumption: the library chart exposes a values hook for extra egress rules, extra alert rules and extra environment variables. Where it does not, 17.4 adds one named `templates/<kind>.yaml` extra and records the missing hook as a request in XR-1; it never copies the library templates.

**Versions that the decisions rely on.**

| Element                  | Version or pin                                                          | Source                                          |
| ------------------------ | ----------------------------------------------------------------------- | ----------------------------------------------- |
| Rust toolchain           | 1.100.1, edition 2024                                                   | `rust-toolchain.toml`                           |
| Kubernetes               | 1.30 or later                                                           | `Chart.yaml` `kubeVersion`                      |
| Valkey                   | 8 or later, cluster mode, AOF `everysec`                                | `values.yaml` comment; platform add-on `valkey` |
| redis crate              | 1.8.3 with `cluster-async`, `tokio-comp`, `tokio-rustls-comp`, `script` | `Cargo.toml`                                    |
| krafka                   | =0.32.1                                                                 | `Cargo.toml`                                    |
| Argo Rollouts            | the version pinned by the platform; fields confirmed by 17.8            | S7.2                                            |
| `vilna-service`          | pinned by `Chart.lock` in 17.3                                          | D2                                              |
| OpenFeature client crate | exact version chosen by the spike of 17.11 and pinned                   | D10                                             |

## Core Architectural Decisions

### Decision Priority Analysis

**Critical decisions (block implementation):** D1 (the org plan wins), D2 (thin chart), D3 and D18 (Kafka declaration and the prefix exemption), D8 (the canary shape), D9 and D17 (the shadow path and its chart mode), D5 (the Valkey CA), D22 (the gate before any change).

**Important decisions (shape the architecture):** D4, D6, D7 (Valkey), D10 (flags), D11 (streams and drain), D12, D13, D14, D19, D20, D21, D24.

**Deferred decisions (after the MVP):**

- A multi-shard Valkey, only if the capacity run of 17.13 asks for it.
- Enabling the HPA, until the capacity measurement exists.
- A second experiment and any flag beyond the two of D10.
- More than one partition (ADR 0029 holds the trigger).
- Real traffic, which follows in the next platform phase.
- The amendment of FR-94, S37.6 and the third chart mode by the org plan owner (C1, C2).

**Decisions by category** (the records below keep their numeric order):

| Category                                                | Decisions                          |
| ------------------------------------------------------- | ---------------------------------- |
| Data architecture (Kafka, Valkey, history)              | D3, D4, D5, D6, D7, D18            |
| Authentication and security                             | D12, D14, D16, D19                 |
| API and communication patterns (streams, flags, routes) | D10, D11, D12                      |
| Infrastructure and deployment                           | D1, D2, D8, D9, D13, D15, D17, D24 |
| Observability and proof                                 | D20, D21                           |
| Governance and documentation                            | D22, D23                           |

### Decision Records

**D1. The org plan is authoritative; this bundle plans the gap.** Story ids S17.1 to S17.10 and their scope are kept. A split story keeps its org origin in its title, and the mapping table at the top of `epics.md` lists it. The org estimate of 22 engineer-days becomes 30 (see `implementation-readiness.md`, finding F7).
A conflict inside the org plan is recorded, not smoothed over: C1 to C8 of `research.md`, with the amendments of D8, D17 and D18 asked of the plan owner. The website-first amendment (#777) is pending and is treated as an assumption, never as a proof.
Rejected: planning from the issue text alone (it names Strimzi-era files, C8); amending the org plan from this repository (the org plan is read-only here).

**D2. Thin chart on the library chart.** `deploy/chart/` holds `Chart.yaml` with the dependency on `vilna-service` (pinned, `Chart.lock`), `values.yaml`, `values.schema.json`, `values-local.yaml`, `values-test.yaml`, `values-prod.yaml`, `release.yaml`, `templates/` with one `{{ include "vilna-service.all" . }}` file plus extras, `sealed/{test,prod}/`, and `tests/` for helm-unittest.
The route file is `deploy/routes/notification-service.json`, the flags are in `deploy/flags/`, and the Tilt fragment is `deploy/Tiltfile`.
Story 17.3 starts `deploy/chart/` (the skeleton that its Kafka values and Helm tests render through) and story 17.4 completes it and keeps the old `deploy/helm/notification-service`, because the workflows and a protected Bats file still name it and CI must stay green; story 17.5, done by a maintainer under the label, updates those references and removes the old chart, so that one chart remains.
`release.yaml` is a placeholder written only by the org GitHub App after the first release. Template files end in `.yaml`; a CI check fails when a `*.yaml.txt` file returns, and the ignore rule for `deploy/chart/templates/**` is the maintainer step 17.2.
Rejected: keeping both charts after 17.5 (two sources of truth); templates that copy the library (a fork); a values file per cluster (test and prod are namespaces of one cluster).

**D3. Kafka is provisioned by the platform Job, not by Strimzi.** The org plan runs Apache Kafka as a plain StatefulSet without an operator (ADR-6) and provisions topics, SCRAM users and ACLs with the `kafka-provision` Job from `kafka.topics`, `kafka.users` and `kafka.acls`. The chart declares, in values: topic `notifications` (1 partition; RF 3, min ISR 2 in prod;
RF 1 in test), the user `notification-service`, and the ACLs below. The connection settings of issue #19 (SCRAM-SHA-512 over TLS, CA file re-read at every connection) stay valid; only the source of the CA Secret changes (cert-manager CA `kafka-ca`).
`deploy/strimzi/` is kept as an optional example for adopters who run Strimzi, with a README line that says it is not the platform path.

| Resource                     | Operations            | Origin                                                                                                                    |
| ---------------------------- | --------------------- | ------------------------------------------------------------------------------------------------------------------------- |
| Topic `notifications`        | Read, Write, Describe | own topic; exempt from the prefix rule by D18 (the org migration strategy line 412 says `notifications` is grandfathered) |
| Group `notification-history` | Read                  | own group                                                                                                                 |
| Topic `iam.events.v1`        | Read, Describe        | foreign, listed in `platform/kafka-grants.yaml` (S7.6)                                                                    |

> Assumption: the unread-count publisher is not idempotent (best effort, latest value wins, ADR 0030). If story 17.3 finds otherwise, `IdempotentWrite` is added to the declaration; no other ACL is added. Retention of `notifications` is 7 days as today.

Rejected: Strimzi objects on the platform (no operator runs there, R2); a wildcard or prefixed ACL on `notifications` (D18); granting the user more than the three lines of the table; creating the topic by hand.

**D4. `valkey-history` is a platform add-on.** The org plan puts it in the add-on `valkey` of bootstrap-infrastructure: `valkey-history` in 1-shard cluster mode, prefix `nh:`, one ACL user per service, `maxmemory` about 100 MB, a replica in prod, a single instance in test, scripted promotion (S5.1, S5.5, S36.42, decision of 2026-12-12). This repository deploys no Valkey.
The chart takes the seed URLs (with the ACL user and password) from a SealedSecret and mounts the CA. The egress NetworkPolicy opens the Valkey namespace on the client port 6379 for the primary and the replica pods only.
Port 16379 is the cluster bus between Valkey nodes; a client never uses it, so it is not opened to the service (the org lists 16379 for `valkey-history` as a platform port; the narrower rule is tighter and contradicts nothing).
The ACL user `notification-service` runs only on keys `nh:*`, with the scripting commands, the cluster-topology commands the client issues and `PING`; `FLUSH*`, `KEYS` and `SCAN` are denied. The exact command set is verified by the kind test of 17.6 and 17.7 (A5).
Rejected: a Valkey StatefulSet in this chart (the platform owns it, S5.1); opening 16379 (never used by a client); one shared Valkey password (one ACL user per service).

**D5. The service learns the Valkey CA.** `rediss://` today verifies against the public roots only, but the platform issues Valkey certificates from its own CA (cert-manager). Story 17.7 adds `VALKEY_TLS_CA_FILE`, valid only with `rediss://`, never printed.
A changed file takes effect without a restart: the spike of 17.7 decides between re-reading the file at every new connection, like `KAFKA_TLS_CA_FILE`, and rebuilding the client when the file changes, because the redis cluster client takes its certificates when it is built (`ClusterClientBuilder::certs`, applied at `build()`).
The spike also decides whether the redis crate needs a feature; if it does, a maintainer admits it under the label.
If neither a rebuild nor a re-read is sound, the fallback is an automatic rolling restart when the CA Secret changes, which NS-FR-5 allows: a Secret-change reloader controller that the platform runs restarts the Rollout (the ask goes to the platform owner with XR-2), and the CA Secret is mounted as a directory, never a `subPath`, so the file follows the Secret.
A values annotation that hashes the CA Secret is not a trigger, because it changes only on a Helm render and cert-manager rotates the Secret without one. If the platform runs no reloader and neither in-process path is sound, story 17.7 stops with an escalation; a manual restart is never the answer.
Rejected: accepting invalid certificates or hostnames (`danger_accept_invalid_hostnames` is never used); adding the platform CA to the image (a rotation would need a new image); plaintext `redis://` between pods (S36.42 requires TLS and AUTH).

**D6. Valkey sizing and eviction.** `maxmemory` stays at 100 MB at launch. An owner holds at most 100 notifications of at most 4 KiB, with 7 keys.
Planning figures (assumption, replaced by the measurement of 17.13): an owner with 100 notifications of 1 KiB uses about 130 KiB, so 100 MB serves about 600 fully loaded owners or several thousand typical ones (10 to 30 notifications a day).
The policy is `noeviction`: an evicted tombstone would bring a deleted notification back, and a write that cannot be stored must surface as the 503 problem and an alert, not as silent loss. An alert fires at 80 percent of `maxmemory`. The lever is a values change of the platform:
`maxmemory` to 256 MB costs about 0.16 GB more per instance, inside the steady budget of 17.5 GB of 72 GB, so the $125 cap is unaffected (the nodes are fixed-price).
Rejected: `allkeys-lru` or `volatile-lru` (silent loss, tombstone resurrection); raising `maxmemory` before the measurement; a PostgreSQL store (owner decision: Valkey Cluster, Kafka is the source of truth).

**D7. One-shard cluster behaviour.** With one shard a lost primary needs the scripted promotion (a runbook step of the platform). History operations answer 503 and the history consumer pauses without committing, as ADR 0030 says; delivery and readiness are unaffected.
The docs say "three masters or more" for a self-run cluster; story 17.7 adds the one-shard topology with a replica as a supported platform topology and tests the client against it. The P2 rehearsal repeats the Valkey loss drill of S5.5 with the real service.
Rejected: asking the platform for three shards (cost, no need at 100 MB); making readiness depend on Valkey (delivery must survive an outage).

**D8. A replica-ratio canary behind the gateway.** The org architecture decides a replica-ratio canary for services behind the gateway and the Gateway API plugin only for edge-routed sites (org migration strategy line 271, repeated at lines 779 and 1246). notification-service is reached through api-gateway-service,
so no HTTPRoute exists on that hop and the plugin could not shift user traffic to it.
The Rollout is therefore a basic canary: no `trafficRouting`, no `setCanaryScale`, no `matchTrafficWeight`, no `scaleDownDelaySeconds` (all of them need `trafficRouting` or a blue-green strategy). The frozen shape, to be confirmed against the pinned Rollouts version by 17.8:

```yaml
spec:
  minReadySeconds: 30
  strategy:
    canary:
      canaryService: notification-service-canary
      maxSurge: 1
      maxUnavailable: 0
      steps:
        - setWeight: 25
        - analysis:
            templates:
              - templateName: github-verify
              - templateName: error-rate
              - templateName: latency-p95
              - templateName: restarts
        - pause:
            duration: 90s
        - setWeight: 50
        - analysis:
            templates:
              - templateName: error-rate
              - templateName: latency-p95
              - templateName: restarts
        - pause:
            duration: 90s
        - setWeight: 100
```

The steps are `setWeight` 25, 50 and 100, which Argo Rollouts turns into pod counts of the new ReplicaSet (the pod count nearest the weight, choosing between `replicas` and, because `maxSurge` is 1, `replicas + 1` total pods, and rounding up when tied). Both ReplicaSets sit behind the one Service the gateway uses, so a ready canary pod receives its share of new connections at once.
The gateway's route (`deploy/routes/notification-service.json`) targets the plain Service of the chart, whose selector Argo does not manage and which selects the pods of both ReplicaSets; only `canaryService` is declared, for the S37.8 shadow route. If `stableService` were declared, Argo would rewrite its selector to the stable pod hash and the canary would get no user traffic.
With 2 replicas in prod and `maxSurge` 1, step 25 runs one canary pod beside two stable pods (1/3; the stable set is not scaled down), step 50 runs one beside one (1/2) and step 100 runs two.
Test has 1 replica: one canary beside one stable at steps 25 and 50, so the two steps differ only in prod. These shares are by pod count and by new connection, not by request weight.
The fields used, and why: `canaryService` only (it selects only the canary pods, which the gateway guard of S37.8 targets for the shadow suite; no `stableService` is declared); `maxSurge: 1` and `maxUnavailable: 0` (a new pod is ready before any old pod is removed, one pod at a time);
`minReadySeconds: 30` (a new pod must stay ready for 30 s before it counts as available, so removals are spaced); `analysis` steps (they block the Rollout until the run ends); `pause` steps of 90 s after steps 25 and 50 (longer than the 60 s termination budget plus endpoint propagation, so the previous scale-down has finished before the next step).
The 90 s pause after step 50 also covers the stable scale-down from 2 to 1.
The org text of S17.5 ("25, 50, 100 by replica ratio") is followed; FR-94 and S37.6 (`trafficRouting` with 5, 25, 50, 100) are not, and finding F16 asks the plan owner to amend one of them.
Abort: a failed analysis aborts the Rollout; NS-NFR-6 bounds the time from the run reaching `Failed` to an aborted Rollout with the canary pods out of the Service endpoints at 30 s, and pod termination itself stays within the 60 s budget.
Rejected: `trafficRouting` with the Gateway API plugin (no HTTPRoute on the gateway hop); blue-green (it switches every stream at one instant and doubles the pods); `stableService` (it starves the canary of user traffic and the shared Service of its stable pods); a plain rolling Deployment (no analysis, no abort);
weighted upstreams in the gateway (new gateway code, out of scope); `scaleDownDelaySeconds` (ignored without a traffic router, C4).

**D9. Shadow end-to-end on the canary pod.** The shadow suite of S37.3 runs against the canary pod through `canaryService`: the gateway guard of S37.8 (gateway-side token validation and the `shadow-api` host) routes a request with a valid shadow token to the canary Service, with the `github-verify` analysis through the public edge.
There is no header route and no `setCanaryScale`; those belong to the plugin.
If the capability check S37.1 finds that the guard lacks a feature (the S37.8 guard feature is missing), the fallback is a gateway-side rule, not an edge route: an edge HTTPRoute to the canary Service would bypass the gateway and IAM and contradict the gateway-only NetworkPolicy (D19) and the marker-trust rule (D14). The rule is XR-9; no edge ingress to the pod exists.
Argo Rollouts skips every step, analysis included, on the first revision of a new Rollout (no stable ReplicaSet exists), so the first digest in a namespace never runs the in-Rollout shadow analysis. The shadow gate of that revision is the dispatched `deploy/verify` run of `deployed-verify.yml` after the first sync:
the same shadow suite goes through the gateway guard to the `canaryService`, which on a first install selects the only ReplicaSet, and promotion to prod still needs that status for the digest (17.10). The first prod install is therefore never a first sight of the digest.
The first step is `setWeight: 25` followed at once by an `analysis` step (the shadow analysis plus `error-rate`, `latency-p95` and `restarts`) that holds the Rollout until it passes; only then does the pause and step 50 start.
Honest record: no valid replica-ratio configuration keeps a ready canary pod off the shared Service, so in prod the first step carries about 1/3 of the new connections for the whole shadow run and analysis of step 25.
The pre-user guarantee therefore rests on test: promotion to prod is by ref and needs `deploy/test`, `deploy/verify` and the e2e status of the same digest, which ran the full shadow suite in test (F5).
Either way the service itself adds no routing logic and never reads the shadow token: it sees an ordinary request. The shadow suite is the repository's e2e scenarios tagged for the target (the org suite of #25 stays the cross-service gate); prod uses profile `prod` (`@prod-safe` specs and synthetic recipients only).
A failed shadow run aborts the Rollout within the NS-NFR-6 bound, the stable ReplicaSet keeps serving, `deploy/*` is failure and an issue opens; in prod the FR-47 path follows (reset under 3 minutes, `hold-prod`). No shadow token appears in a log, a label, a manifest or an issue (NS-NFR-7).
Rejected: an edge header route to the canary (bypasses gateway and IAM); skipping the shadow step for this service (owner decision: shadow end-to-end on canary pods); a shadow header read by the service (the service would hold routing logic and a token).

**D10. Flags and experiments.** The service evaluates flags through OpenFeature with the OFREP provider against the GO Feature Flag relay (egress to the `flags` namespace, port 1031). The code default is the safe state; the definitions are `deploy/flags/test.yaml` and `deploy/flags/prod.yaml`, changed by pull request and checked by `flags-lint`. Two flags:
`notification-history-enabled` (kill switch: when it serves off, the history routes answer the existing 503 problem and the history consumer pauses; delivery is untouched) and `notification-stream-keepalive` (the first experiment: control 15 s, variant 10 s, evaluated once per connection with a hashed targeting key).
The experiment block names the primary metric (reconnects per hour per 1000 streams) and the guardrails (slow-client disconnects, 5xx ratio). `STREAM_KEEP_ALIVE` is also the stalled-send bound (`TCP_USER_TIMEOUT` and the write deadline) and must stay below `SHUTDOWN_GRACE_PERIOD` (30 s), and the termination budget is 10 + 30 + keep-alive + 5 = 60 s (`docs/operations.md`).
So every variant is at or below the control value (15 s): the flag schema rejects a variant above the control or not below `SHUTDOWN_GRACE_PERIOD`, and a chart schema test proves that the grace period covers the largest allowed variant. A kill sets the control shape through `flag-kill.yml` and takes effect within 2 minutes (NFR-36).
The service does not map the forced-variant header itself; the gateway validates the token and the relay maps the header into the context (FR-100).

> Assumption: the keep-alive interval is the first experiment because it is the only service parameter whose edge interaction (FR-25) is worth measuring.
> Today `STREAM_KEEP_ALIVE` is one process-wide value, so a keep-alive chosen per connection is new code (17.11): the comment or ping interval varies per connection, the send bound stays at the process value, and the variant is never longer than it.
> The relay is reached with a bounded timeout and a relay outage serves the code default, so delivery never depends on it. The licence of the client crate must be OSI-approved (NS-NFR-12).
> Rejected: a bespoke flag protocol (OFREP is the platform one); a variant longer than the control (breaks the drain budget); flags read only at start (a kill would need a restart, not 2 minutes); a process-wide variant (it cannot be an experiment per connection).

**D11. SSE through the tunnel and the drain.** Path: browser, Cloudflare Free, Tunnel (`cloudflared`, 2 replicas), edge, gateway, pod.
Rules: the heartbeat (15 s) is below 100 s and below the idle timeout of `cloudflared`, the edge and the gateway; the chart schema rejects a keep-alive of 100 s or more and the termination budget rule stays (grace above preStop plus shutdown plus keep-alive). The response keeps `content-type: text/event-stream`, `cache-control: no-cache` and `x-accel-buffering: no`.
The 100 s figure is the smaller of the org text and the official page (125 s, C5); the idle timeout of `cloudflared` is unconfirmed by official text and stays pending until 17.14 runs.
The termination budget is 60 s: preStop 10 s, shutdown grace 30 s, keep-alive 15 s and margin 5 s (`docs/operations.md:184-190`).
On a drain the order is: preStop sleep (the pod leaves its Service endpoints and the gateway drops it from its upstream list), SIGTERM, then the listener refuses new connections within about 10 milliseconds (`docs/operations.md:157`) and the streams end within 2 s (SSE ends after its queued events, WebSocket close code 1001);
the client reconnects to another pod with `Last-Event-ID` or `notificationCursor` and the catch-up of #18 fills the gap. The sleep exists because the gateway learns of the removal a little after the hook starts (`docs/operations.md:188`).
Because there is no `scaleDownDelaySeconds` without `trafficRouting`, the pace comes from `maxUnavailable: 0`, `maxSurge: 1`, `minReadySeconds: 30` and a pause of 90 s after steps 25 and 50: one old pod is removed at a time, only after a new pod has been ready for 30 s, and each removal runs the 10 s preStop sleep, then SIGTERM,
then the grace of the 60 s budget.
Rejected: a heartbeat near the edge bound (no margin); a shell `preStop` exec (the image has no shell); a smaller termination budget (a stalled stream would end with status 1).

**D12. Route registration and authorization.** `deploy/routes/notification-service.json` lists the stream routes (`GET /api/events/stream`, `GET /api/events/ws`, `POST /api/graphql`) and the history routes with the rights IAM requires; it is applied by the route Job as the last canary step with a projected ServiceAccount token (S7.7, S16.7).
Argo Rollouts runs no step on the first revision of a new Rollout, so the same idempotent Job is also rendered as a post-sync hook, which registers the routes on the first install; a repeat is a no-op (17.16).
The gateway with IAM authorizes who may subscribe for which user and project and applies rate and connection limits; the service filters by type, `userId` and `projectId`, replay included, and trusts the principal headers only from the gateway (ADR 0025). The NetworkPolicy admits the gateway namespace and the metrics scraper only.
Rejected: authorization or rate limiting in the service or the chart (owner decisions); an edge ingress to the pods.

**D13. Promotion by git only.** The pipeline is the org one: merge, publish (image and chart signed by digest), release pull request by the org GitHub App writing `release.yaml`, Argo CD sync in test with canary and analysis, `deploy/test` and `deploy/verify` statuses, the org e2e suite (#25) on the source SHA (`deploy/test-e2e`), soak, then `promote.yml` fast-forwards `deploy/prod`.
No agent writes `release.yaml` or `deploy/prod`. The maintainer sign-off of 17.19 is a recorded review of the promotion, not a ref move.
The P2 rehearsal (17.20) is human-only and runs in bootstrap-infrastructure with a deliberately bad revision of this service (the values-only fault `MAX_SUBSCRIBERS` of 1, A7; the hub admits the first stream and rejects the second, so every check that must see the fault holds two concurrent streams on one pod): abort, reset in under 3 minutes, block and hold, and no re-promotion.
Rejected: a manual `kubectl` or Argo CD click to prod; an agent that moves the ref; a promotion that skips the e2e of the same digest.

**D14. Synthetic recipients and QA hooks.** A synthetic recipient is a user id in a reserved range agreed with the gateway (S37.17): recorded as XR-5.
The gateway adds the marker header for traffic with a valid QA token; the service refuses (403 problem) a mark-read, mark-all or delete for a non-synthetic owner when the marker is present, and excludes synthetic owners from the unread-count publish metrics label set by the platform series `synthetic="qa-agent"`.
Findings are opened by `qa-finding.yml`; the service has no GitHub code. The thin caller of `deployed-verify.yml` lives in `.github/workflows/` and is written by a maintainer (workflows are never edited by an agent); this plan supplies its content in `docs/deployment.md`.
The marker is trusted only from the gateway (D12, D19): the NetworkPolicy admits the gateway only, and the gateway must remove any client-supplied marker header before it adds its own for traffic with a valid QA token, otherwise an ordinary client could send the marker through the gateway.
The strip rule is gateway work, part of the request of XR-5 (sent in 17.1); a test through the gateway that a client-supplied marker does not pass is a criterion of 17.18.
Rejected: the service validating QA tokens (it would hold a secret and trust logic); a GitHub client in the service; a synthetic range chosen here alone (the gateway must agree).

**D15. Cost and memory.** Prod: 2 replicas, requests 100m and 64 Mi, limits 1 CPU and 256 Mi (`values.yaml:167-173` of the current chart; to be tightened by 17.13), about 0.20 GB in the org table; a canary surge pod adds one replica for minutes. Test: 1 replica. `valkey-history` costs about 0.15 GB per instance (primary and replica in prod, one in test).
No new paid component, no AWS line; the shadow runs use free hosted runner minutes of the public repositories (NFR-38). The footprint stays inside the $125 monthly cap including VAT (NS-NFR-3).
Rejected: a new node or a paid service for the pilot; sizing from a laptop baseline (a lower bound only).

**D16. No AWS and no service-side limits.** The chart and workflows hold no AWS variable; `AWS_REGION` and SQS stay removed (ADR 0023). No gate file is edited for this; 17.4 adds a helm-unittest assertion that the rendered manifests contain no `AWS_` name. The service has no rate limiter and the chart sets no per-client limit;
`docs/operations.md` keeps saying that the edge and the gateway own it. A CI search for AWS names in the chart, the workflows and the documents returns 0 matches (NS-FR-21).
Rejected: a service-side token bucket; an AWS-backed secret store or queue.

**D17. A third shadow mode of the library chart: `gateway-guard` (conflict C2).** The chart of S37.6 and S37.7 fails its schema test unless the values select the plugin mode or the fallback mode, and both need an edge route. A service behind the gateway has neither, yet S37.8 (fourth criterion) already presumes that such a service renders a shadow step.
The amendment asked of the org plan is one more value of the same switch:

- `rollout.shadow.mode` (proposed name, the plan owner decides) accepts `plugin`, `fallback` and `gateway-guard`; this chart sets `gateway-guard` in `values.yaml`, so test and prod run the same shape.
- In that mode the library chart renders a `canaryService`, no `trafficRouting`, no `setCanaryScale`, no `setHeaderRoute`, no managed route and so no `ignoreDifferences` for HTTPRoute rules, and a `github-verify` analysis after `setWeight` 25 that dispatches the suite against the shadow host of S37.8 and names the service route set.
- The schema rejects the mode when `canaryService` is missing, when `trafficRouting` is present, and when the references to the S37.1 capability record and the S37.8 gateway rule record are missing, so the shadow step is never lost silently. A chart that selects no mode at all still fails.
- The mode has its own render test and its own k3d run with a two-revision gateway and a two-revision upstream service (the test of S37.8).

Until XR-10 ships, this repository sets the values and tests what it passes; the Rollout render criteria stay pending and no local copy of the Rollout template is made, because a copy would fork the library chart (D2).
Rejected: forcing the `fallback` mode (it creates an edge HTTPRoute to the canary Service that bypasses the gateway); a local `templates/rollout.yaml` (a fork); dropping the shadow step for this service (owner decision).

**D18. The topic `notifications` is exempt from the service-prefix rule by an exact, listed exemption (conflict C3).** S7.6 fails a topic or user named without the service prefix, while the strategy (line 412) grandfathers `notifications` and S17.3 grants Write on it; the org plan does not say how the template exempts it. The specification:

- The chart declares `kafka.topics[0].name: notifications` with `exempt: true`. The exemption is honoured only for a pair (service, topic) that the platform lists in `platform/kafka-grants.yaml` under a new key `ownedTopicExemptions` (proposed name, the plan owner decides), with the owner `notification-service` and the reason `grandfathered (strategy line 412)`.
  A declaration with `exempt: true` and no listed pair fails the Job.
- The ACL on the exempt topic uses the literal pattern for the exact name `notifications`, never a prefixed or wildcard pattern. The user name `notification-service` keeps the prefix and is not exempt.
- The Job still never deletes, and a second run changes nothing.
- Tests, in the kind run of 17.3: the pair listed is accepted; another service declaring `notifications` is rejected; a topic named `notifications-2` is rejected; a write to a topic of another prefix is denied; the second run is a no-op.

Until XR-11 ships, story 17.3 records the answer and its render criteria stay pending.
Rejected: renaming the topic (it changes the event contract and every producer, out of scope, ADR 0015 and `docs/producer-contract.md`); a global switch that disables the prefix check (any service could claim any topic); a prefixed ACL on `notif` (it would grant other names).

**D19. Isolation and workload hardening.** Pods run as non-root (uid 65532), with a read-only root filesystem, no privilege escalation, all capabilities dropped and the `RuntimeDefault` seccomp profile (values of the current chart, lines 182-195, kept or tightened); the namespaces carry Pod Security `restricted`;
images are signed and pinned by digest, and the admission fixtures (S7.11) deny `:latest`.
The NetworkPolicy is default-deny in both directions with these exceptions:

- ingress from the gateway pods (namespace and pod selector together) and from the metrics scraper, and from nothing else; no edge ingress ever exists (D9);
- egress to the Kafka brokers on the listener port that the platform publishes, to Valkey on 6379 only, to DNS, to the flag relay on 1031, and to a telemetry collector only when tracing is configured; each further egress is a named destination class of S7.3.

Kafka denies by default and grants by ACL (D3); Valkey has one ACL user and one prefix (D4). Secrets are SealedSecrets in `deploy/chart/sealed/{test,prod}/` (the Kafka user password and the Valkey URLs); no value of this chart holds a credential, and the service never prints a URL, a CA body or a token.
Each denial is tested: the provision Job ACL tests, the Valkey ACL kind test and a network-policy test.
Rejected: a service mesh for mutual TLS (not on the platform, memory and budget); an allow-all egress for convenience; mounting the Valkey password into the ConfigMap.

**D20. Observability, analysis and post-deploy verification.** The service exports `/metrics`, scraped through the ServiceMonitor of the library chart. The analysis templates `error-rate`, `latency-p95` and `restarts` (S7.4) query the platform metrics store with a minimum traffic; their dry run is S8.9.
Alert rules stay as code in `deploy/observability/prometheusrule.yaml` with rule tests in `deploy/observability/tests/alerts.test.yaml`, and 17.17 and 17.6 add:

- an absolute p95 budget alert derived from the measurement of 17.13 (until then the relative trigger is 1.5 times the baseline over 10 minutes);
- an alert at 80 percent of `maxmemory` of `valkey-history`, over the exporter metrics of the platform add-on (if XR-2 shows that the platform already ships it, the story records the pointer instead of duplicating the rule);
- the dashboard values and `grafana-dashboard.json`, and runbook links in each alert.

Post-deploy verification is the thin caller of `deployed-verify.yml` (a workflow, written by a maintainer from the text in `docs/deployment.md`; correlation id in `run-name`, pinned by SHA) plus a minimal smoke Job in the cluster; a fault seeded in test turns `deploy/verify` into a failure.
Rejected: a full end-to-end suite as an in-cluster Job (cost, and the owner decision is GitHub CI first); an endpoint in the service that reports shadow state (routing logic in the service); alerts defined in the platform for this service only.

**D21. Proof under load and through the edge.**

- Rolling restart (17.12): the platform k6 harness (S7.12) runs a publisher, REST clients and SSE clients through the gateway while the pods restart; clients reconnect with their cursor and each event arrives once (at-least-once delivery with client-side deduplication, ADR 0017). The bound is 0 lost events and an error ratio below max(0.5 percent, 2 times the baseline).
  The scenario parameters live in `tests/Load/k8s/`, next to the existing `run-k8s-load-test.sh` and `make k8s-load-tests`.
- Capacity (17.13): measured on the test namespace under its quota. The outputs are subscribers per pod, memory per connection, the event-rate ceiling and Valkey memory per owner; `MAX_SUBSCRIBERS`, requests, limits and the HPA values derive from them, and the absolute p95 budget goes into the `PrometheusRule` with its rule test.
  The baseline of a hosted runner stays a lower bound only. Issue #23 is absorbed by this story and closed by a maintainer.
- SSE through the tunnel (17.14): an SSE client of the k6 harness stays connected across 2 heartbeats through Cloudflare Tunnel, the edge and the gateway.
- Drain (17.15): a canary step or pod drain drops the stream; the client resumes from `Last-Event-ID` or its `notificationCursor` inside the replay window, and a connection attempt after SIGTERM is refused.

Every claim that needs the platform is marked `[cluster]` and stays pending until a run exists.
Rejected: measuring capacity on prod (no users, rehearsal only); a restart test that restarts only one pod; a test that omits the tunnel (the edge is the risk, G8).

**D22. Governance: coordination, escalation and protected changes.** Story 17.1 records the handshake with the session that owns notification-service pull requests: the pull requests it keeps (#35, #36), those it hands over, and the correction of issue #53 by its owner (F9). Without the acknowledgement no pull request opens (constraint (b)).
The human-only steps are 17.1, 17.2, 17.5, 17.19 and 17.20.
A story that needs a protected edit does not make it. It ends with an escalation block with four lines: the file, the line or rule, the reason, and the sentence that the change needs the label `approved-config-change`. The list of such items is the table under "Protected and approval-gated changes".
Commits and pull-request titles follow `type(#53): subject`, hooks are never bypassed, and one pull request is finished before the next starts so that GitHub Actions is not flooded.
Rejected: an agent edit that a maintainer reviews afterwards (NS-NFR-5 allows 0 such edits); merging several pull requests at once; starting any story before 17.1.

**D23. Documentation, ADR and architecture model stay in step.** Story 17.4 writes ADR 0034 (the number is the next free one, A8), "The service runs on the org platform", which supersedes the parts of ADR 0028 about the chart path and the template names, and adds its row to `docs/adr/README.md`.
`docs/deployment.md`, `docs/operations.md`, `docs/environment.md`, `docs/load-testing.md`, `docs/make-targets-service.md` and `workspace.dsl` change in the same commit as the change they describe; `make docs-check` and `make validate-architecture-model` run on every pull request.
`docs/environment.md` gains `VALKEY_TLS_CA_FILE`, the flag settings and the synthetic marker header name; `docs/operations.md` gains the one-shard topology (D7) and the Rollout drain; `docs/deployment.md` gains the platform path, the Kafka declaration, the route file and the text of the thin caller (D14, D20).
`workspace.dsl` models the flag relay as an external system with one relationship when the flag crate lands (17.11); Kafka and the Valkey Cluster are already modelled, and a new crate or dependency changes the model in the same commit.
Rejected: one documentation story at the end (drift between commits); documents that describe the platform beyond what this repository uses.

**D24. Evidence runs on GitHub first and the chart stays portable.** Every check that needs no cluster runs on GitHub CI hosted runners: render, helm-unittest, schema tests, lint, the documentation and invariant checks, the Rust unit tests with coverage and mutation of the diff.
A kind install test proves that the chart installs on a conformant cluster with no cloud-specific piece outside values switches (NS-NFR-13).
Only the in-cluster smoke Job, the k6 Job and the capacity run use the cluster. The workflow files that call these checks are edited by a maintainer (17.5, 17.9); stories supply the text.
Rejected: validating a change only after it reaches the test namespace (slow feedback, shared cluster load); a chart that works only on the Contabo cluster.

### Decision Impact Analysis

**Implementation sequence.**

1. 17.1 (D22); then 17.2 (maintainer); then 17.3 (D2, D3, D18: the chart skeleton and the Kafka declaration); then 17.4 (D2, D19, D23, D24).
2. 17.5 (maintainer), then 17.6 and 17.7 (D4 to D7). The Valkey TLS and ACL spike of 17.7 runs before the values are frozen.
3. 17.8 (D8) and 17.9 (D14, D20, D24), then 17.10 (D9, D17) and 17.11 (D10).
4. 17.17 (D20); then 17.12 and 17.13 (D21), 17.14 and 17.15 (D11, D21).
5. 17.16 (D12) and 17.18 (D14), then 17.19 (D13) and the human-only rehearsal 17.20.

**Cross-component dependencies.**

- D8, D9 and D17 are one chain: the canary shape needs the shadow path, and the shadow path needs the chart mode and the gateway guard.
- D10, D11 and the termination arithmetic share one constant, `STREAM_KEEP_ALIVE`: the variant of the experiment must stay at or below the control.
- D3 and D18 depend on XR-3 and XR-11; D4 to D7 on XR-2; D17 on XR-10.
- D19 depends on D12: the gateway-only ingress is what makes the marker header and the principal headers trustworthy.

## Implementation Patterns and Consistency Rules

### Pattern Categories Defined

**Critical conflict points identified:** 14 areas where two implementers could choose differently: chart file and key naming, template naming, environment variable naming, flag keys and variant names, duration formats, error answers, metric labels, secret handling, file placement of the new Rust code, layer boundaries, test naming, cluster-evidence marks, escalation blocks and commit titles.

### Naming Patterns

**Chart naming.**

- Values keys are camelCase, as in the current chart (`streamKeepAliveSeconds`, `preStopSleepSeconds`). Durations in values are integer seconds with a `Seconds` suffix; the chart converts them to the unit strings the service reads (`15s`).
- Values files are `values-local.yaml`, `values-test.yaml` and `values-prod.yaml`; the environment names are `local`, `test` and `prod` and nothing else.
- Templates end in `.yaml`, one resource kind per file, named after the kind (`prometheusrule.yaml`). helm-unittest files are `tests/<kind>_test.yaml`. A `*.yaml.txt` file never returns.
- SealedSecrets are `deploy/chart/sealed/<env>/<name>.yaml` with the names `notification-service-kafka` and `notification-service-valkey`.

**Configuration naming.**

- Environment variables are upper snake case and follow the existing table of `docs/environment.md`: `VALKEY_TLS_CA_FILE` sits next to `VALKEY_URLS`, and is valid only with `rediss://` seeds.
- Flag keys are kebab case: `notification-history-enabled` and `notification-stream-keepalive`. The variants of the second are `control` (15 s) and `short` (10 s).
  > Assumption: the variant name `short` is chosen here; 17.11 may rename it, and the flag definitions, the schema and the dashboard change together if it does.

**Code naming.** Follow the repository's Rust conventions and `AGENTS.md`. New items: a port named after the capability (for example `KeepAlivePolicy` in the event-stream application layer and `HistorySwitch` in the history application layer), an adapter named after the protocol (`OfrepFlags`).

### Structure Patterns

**Project organization.**

- The layers are the crates: domain, application, infrastructure, one set for each bounded context, and the composition root `crates/service`. A port is a trait in the application layer of the context that uses it; its adapter is in an infrastructure layer; the composition root wires them.
- The Valkey CA setting extends `crates/service/src/config/valkey.rs` and the link in `crates/notification/history/infrastructure/src/valkey/link.rs`.
- The OFREP adapter is one type in `crates/shared/infrastructure`; the composition root implements each context port over it. `make architecture` decides in 17.11 whether this placement passes; a change of the context allow-list would be a protected change.
- The synthetic guard is an application-layer check on the three history mutation routes of the history context.

**File structure.** Deployment data lives under `deploy/`; documents under `docs/`; load scenarios under `tests/Load/`; contract snapshots under `.github/`. Nothing deployment-related is added to `crates/`.

### Format Patterns

- Errors use the problem-details model of ADR 0003: the history outage answers the existing 503 problem, the synthetic guard answers a 403 problem documented in the OpenAPI snapshot. No new error shape exists.
- Flag definitions and the route file are plain data; the route file is JSON, flag definitions are YAML checked by `flags-lint`.
- Contract snapshots under `.github/` are regenerated in the same commit as a contract change (constraint (e)).

### Communication Patterns

- Kafka: the service reads `notifications` and `iam.events.v1` and writes `notifications` (the unread count); no other topic. The history consumer group is `notification-history`.
- Valkey: only through the `redis` cluster client with Lua scripts, keys `nh:{owner}:...`, no locks.
- Gateway: the principal headers and the synthetic marker are trusted only from the gateway peer; the service never reads a shadow, QA or variant token.
- Flags: evaluated through the port with a bounded timeout; the relay's absence serves the code default.

### Process Patterns

- **Dependency failure.** Valkey down or promoted: history routes answer 503, the history consumer pauses without committing, delivery and readiness are unaffected. Flag relay down: the code default. Kafka down: the existing readiness rule (ADR 0019).
- **Startup.** The startup probe gives the tail time to catch up; the Rollout counts a pod available only after `minReadySeconds`.
- **Cluster evidence.** A criterion that needs the platform is marked `[cluster]` and stays pending until a run exists; nothing is faked or assumed green.
- **Escalation.** The four-line block of D22.
- **Logging.** No URL with credentials, CA body, shadow, synthetic or variant token in any log, label, trace or issue (NS-NFR-7).

### Enforcement Guidelines

**Every implementer MUST:**

- read `AGENTS.md`, the skill list and the AI agent guide before changing anything, and run the verification list of `AGENTS.md` through `make`;
- keep the frozen settings of D8, D10, D11 and D15 and change them only through this file;
- place a new item where the structure of this file says, and update `docs/` and `workspace.dsl` in the same commit.

**Pattern enforcement.** `make validate-helm-chart`, `make lint-repo`, `make docs-check`, `make validate-architecture-model`, `make architecture`, `make validate-invariants` and the schema tests check the rules; a violation is a failing pull request. A pattern change is a change of this file, reviewed with the stories that use it.

### Pattern Examples

**Good.** A new egress rule is a values entry that names a destination class; a duration in values is `streamKeepAliveSeconds: 15`; a flag read goes through a port and falls back to the default; a protected edit ends in the escalation block.

**Anti-patterns.**

- A template copied from the library chart; a `*.yaml.txt` file.
- A `stableService` in the Rollout; a `setCanaryScale`, `matchTrafficWeight`, `setHeaderRoute` or `scaleDownDelaySeconds` step.
- An edge HTTPRoute or ingress to the canary Service.
- A prefixed or wildcard ACL on `notifications`; a Valkey rule on 16379.
- A keep-alive variant above the control; a service that reads a token; a rate limiter in the service.
- An agent edit of a protected file; a claim that a `[cluster]` criterion passed with no run.

## Project Structure and Boundaries

### Complete Project Directory Structure

Added files are marked `+`, edited `~`, moved or removed `-`. The story that owns each change is in the table after the tree.

```text
notification-service/
├── Cargo.toml                                  ~ one new crate at most (OpenFeature client, D10)
├── architecture.toml, deny.toml                ~ protected: maintainer admits the crate (17.11)
├── workspace.dsl                               ~ flag relay as external system (17.11)
├── deploy/
│   ├── chart/                                  + thin chart on vilna-service (17.4)
│   │   ├── Chart.yaml, Chart.lock
│   │   ├── values.yaml, values.schema.json
│   │   ├── values-local.yaml, values-test.yaml, values-prod.yaml
│   │   ├── release.yaml                        + placeholder, written only by the org GitHub App
│   │   ├── templates/                          + all.yaml (one include) and extras named <kind>.yaml
│   │   ├── sealed/test/, sealed/prod/          + SealedSecrets: Kafka password, Valkey URLs
│   │   └── tests/                              + helm-unittest: rollout, networkpolicy, schema, grants, no AWS_
│   ├── routes/notification-service.json        + route set for the route Job (17.16)
│   ├── flags/test.yaml, flags/prod.yaml        + GO Feature Flag definitions (17.11)
│   ├── Tiltfile                                + Tilt fragment (17.4)
│   ├── observability/                          ~ p95 and 80 percent alerts, dashboard values, rule tests (17.6, 17.13, 17.17)
│   ├── strimzi/                                ~ kept, README line: optional example (17.3)
│   └── helm/notification-service/              - removed by a maintainer at 17.5
├── crates/
│   ├── service/src/config/valkey.rs            ~ VALKEY_TLS_CA_FILE (17.7)
│   ├── notification/history/infrastructure/src/valkey/link.rs   ~ custom root (17.7)
│   ├── notification/event-stream/application/  ~ keep-alive port, per-connection interval (17.11)
│   ├── notification/history/application/       ~ kill-switch port, synthetic guard (17.11, 17.18)
│   └── shared/infrastructure/src/              + OFREP adapter (17.11)
├── docs/
│   ├── adr/0034-the-service-runs-on-the-org-platform.md   + and a row in adr/README.md (17.4)
│   ├── deployment.md, operations.md, environment.md       ~ every story that changes them
│   ├── load-testing.md, make-targets-service.md          ~ 17.12, 17.13, 17.4
├── tests/Load/k8s/                             ~ scenario parameters for restart and capacity (17.12, 17.13)
├── .github/workflows/                          ~ maintainer only: publish.yml, helm.yml, thin caller (17.5, 17.9)
├── tests/CLI/bats/make_helm_chart.bats         ~ protected: maintainer path update (17.5)
├── .yamllint.yml, .prettierignore              ~ protected: one ignore rule for deploy/chart/templates/** (17.2)
└── .github/openapi-spec/, graphql-spec/        ~ regenerated when the synthetic guard adds a 403 (17.18)
```

**Moves and removals.**

| Change                       | From                               | To                              | Story                                            |
| ---------------------------- | ---------------------------------- | ------------------------------- | ------------------------------------------------ |
| Chart                        | `deploy/helm/notification-service` | `deploy/chart/`                 | added by 17.4, old chart removed by 17.5         |
| Template names               | `*.yaml.txt`                       | `*.yaml`                        | 17.4 after the rule of 17.2                      |
| Kafka objects                | `deploy/strimzi/` as the path      | values `kafka.*`                | 17.3; the directory stays as an optional example |
| Deployment                   | `Deployment` with `RollingUpdate`  | `Rollout` with the canary of D8 | 17.8                                             |
| Workflow and Bats references | the old chart path                 | the new chart path              | 17.5, maintainer                                 |

### Architectural Boundaries

**API boundaries.** No REST or GraphQL change except the 403 problem of the synthetic guard (the API section below). The public host is `api.<domain>`; the shadow host `shadow-api.<domain>` belongs to the platform and the gateway (S37.8). The service has no edge route.

**Component boundaries.**

- The service never talks to the flag relay, Kafka or Valkey except through its ports and adapters (D10, D3, D4).
- The library chart owns the Rollout, the Jobs and the analysis templates; this repository owns values, declarations and the route file.
- The gateway owns authorization, rate and connection limits, the marker header and the shadow guard; the service owns filtering by type, `userId` and `projectId`.

**Service boundaries.**

| Neighbour             | Contract                                                                                  | Direction                                             |
| --------------------- | ----------------------------------------------------------------------------------------- | ----------------------------------------------------- |
| api-gateway-service   | principal headers, marker header, shadow guard, route registration                        | gateway to service; the route Job registers the route |
| Kafka                 | topic `notifications` (read, write), `iam.events.v1` (read), group `notification-history` | both                                                  |
| `valkey-history`      | prefix `nh:`, TLS and AUTH, 6379                                                          | service to Valkey                                     |
| GO Feature Flag relay | OFREP over the `flags` namespace, 1031                                                    | service to relay                                      |
| Prometheus            | `/metrics` scrape                                                                         | scraper to service                                    |
| GitHub Actions        | `deployed-verify.yml`, `qa-finding.yml`                                                   | workflows to the public edge; no code in the service  |

**Data boundaries.** Kafka holds the events and is the source of truth. Valkey holds a rebuildable copy of the history, with 1 day TTL, 10 to 100 entries per owner, hash tags `{owner}` and no locks. No relational store exists. The service holds no secret other than the Kafka password and the Valkey URLs, both from SealedSecrets.

### Requirements to Structure Mapping

**Epic mapping.** One epic, E17, with its stories:

| Story group                                            | Directories and files                                                                                  |
| ------------------------------------------------------ | ------------------------------------------------------------------------------------------------------ |
| 17.1, 17.2 (coordination, lint rule)                   | the recorded handshake; `.yamllint.yml`, `.prettierignore` (maintainer)                                |
| 17.3 (chart skeleton, Kafka)                           | `deploy/chart/` skeleton, `values.yaml` `kafka.*`, `deploy/chart/tests/`, `deploy/strimzi/`            |
| 17.4 to 17.7 (chart, Valkey)                           | `deploy/chart/`, `crates/service/src/config/valkey.rs`, `link.rs`, `docs/adr/0034-...`                 |
| 17.8, 17.10 and 17.11 (Rollout, shadow, flags)         | `deploy/chart/values*.yaml`, `deploy/flags/`, `crates/.../application`, `crates/shared/infrastructure` |
| 17.12, 17.13 (restart, capacity)                       | `tests/Load/k8s/`, `deploy/observability/`, `docs/load-testing.md`                                     |
| 17.14, 17.15 (SSE, drain)                              | `tests/Load/k8s/`, `docs/operations.md`                                                                |
| 17.16, 17.19 (route, promotion)                        | `deploy/routes/notification-service.json`, `deploy/chart/release.yaml`                                 |
| 17.20 (rehearsal)                                      | bootstrap-infrastructure; this repository supplies the seeded revision                                 |
| 17.9, 17.17 and 17.18 (verification, dashboard, guard) | `docs/deployment.md`, `deploy/observability/`, `crates/notification/history/application`               |

**Cross-cutting concerns.**

| Concern                                     | Location                                                                   |
| ------------------------------------------- | -------------------------------------------------------------------------- |
| Termination arithmetic and keep-alive bound | `deploy/chart/values.schema.json`, `docs/operations.md`                    |
| No AWS                                      | helm-unittest assertion in `deploy/chart/tests/`; a CI search              |
| Token hygiene                               | secret scan of suite output (`deployed-verify.yml`); no token in `crates/` |
| Protected edits                             | the table at the end of this file                                          |

### Integration Points

**Internal communication.** The composition root builds the Kafka tail, the history consumer, the Valkey link, the flag adapter and the HTTP and WebSocket handlers, and passes the ports to the contexts. A Valkey or flag failure is contained at the port.

**External integrations.** Platform Kafka (SCRAM over TLS), `valkey-history` (TLS with the private CA), the flag relay (OFREP), the gateway (route Job, principal headers), Argo CD and Argo Rollouts (sync, analysis), GitHub Actions (verification, findings).

**Data flow.** A producer writes to `notifications`; every node reads the topic and fans out to its own subscribers, filtered by type, `userId` and `projectId`; the history consumer writes the copy to Valkey; a reconnecting client reads the catch-up from Valkey and Kafka; the gateway authorizes and rate-limits at the edge of the service.

### File Organization Patterns

**Configuration files.** Chart values under `deploy/chart/`; flag definitions under `deploy/flags/`; service settings are environment variables listed in `docs/environment.md`; protected quality configuration is listed in `protected-config.toml` and never edited by a story.

**Source organization.** As in the Patterns section: ports in application layers, adapters in infrastructure layers, wiring in `crates/service`.

**Test organization.** helm-unittest and schema tests in `deploy/chart/tests/`; alert rule tests in `deploy/observability/tests/`; Rust unit tests beside the code with paused time for time-dependent behaviour; load scenarios in `tests/Load/`; the repository e2e scenarios in `features/` and `tests/e2e`.

**Asset organization.** The dashboard is `deploy/observability/grafana-dashboard.json`; no other static asset is added.

### Development Workflow Integration

**Development server structure.** `values-local.yaml` and `deploy/Tiltfile` run the chart on a local cluster; the existing Compose files keep running the service for the unit and e2e tests.

**Build process structure.** `make` targets only (`make help`); the image build and signing stay in `publish.yml` and `release.yml`, which the thin caller of the org reusable workflow replaces by a maintainer edit (17.5).

**Deployment structure.** Merge, publish by digest, release pull request, Argo CD sync in test with canary and analysis, then promotion by ref (D13).

## Component Placement

| Element                                    | Location                                      | Owner                                 |
| ------------------------------------------ | --------------------------------------------- | ------------------------------------- |
| Thin chart, values, schema, tests          | `deploy/chart/`                               | this repository (17.4)                |
| Route file                                 | `deploy/routes/notification-service.json`     | this repository (17.16)               |
| Flag definitions                           | `deploy/flags/{test,prod}.yaml`               | this repository (17.11)               |
| Tilt fragment                              | `deploy/Tiltfile`                             | this repository (17.4)                |
| Dashboard and alert rules                  | `deploy/observability/`, library chart values | this repository (17.17)               |
| Library chart, Jobs, analysis templates    | `vilna-service`                               | bootstrap-infrastructure (S7.x)       |
| `valkey-history`, Kafka, grants file       | platform add-ons                              | bootstrap-infrastructure (S5.1, S7.6) |
| Shadow plugin, tokens, workflows           | platform                                      | bootstrap-infrastructure (S37.x)      |
| Valkey CA file, flag port, synthetic guard | `crates/`                                     | this repository (17.7, 17.11, 17.18)  |

Code placement follows the layers: the flag port is a trait in the application layer of the bounded context that uses it, its OFREP adapter in the infrastructure layer; the Valkey CA setting extends the existing `config/valkey.rs` and the history infrastructure link; the synthetic guard is an application-layer check on the history mutation routes.
`make architecture` and `workspace.dsl` change in the same commit as each crate relationship.

## API

No REST or GraphQL contract changes. The synthetic guard adds a 403 problem to the three history mutations (documented in the OpenAPI snapshot by story 17.18, with the snapshots regenerated); no other response changes. `VALKEY_TLS_CA_FILE`, the flag settings and the synthetic marker header name are new configuration documented in `docs/environment.md`.

## Cross-repository dependencies

| Id    | Needed from                                                             | For                                                                                                                              |
| ----- | ----------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------- |
| XR-1  | bootstrap-infrastructure S7.1 to S7.12 and S8.9                         | the library chart, provision Job, route Job, restart harness, the analysis dry run                                               |
| XR-2  | bootstrap-infrastructure S5.1, S5.5, S36.42                             | `valkey-history`, its ACL user, TLS and AUTH, the loss drill, a Secret-change reloader for the CA if 17.7 needs it               |
| XR-3  | bootstrap-infrastructure S7.6, S27.4                                    | the grants entry and the ACL and prefix tests                                                                                    |
| XR-4  | bootstrap-infrastructure S37.1, S37.3, S37.5, S37.8                     | capability check, shadow suite workflow, tokens, the gateway guard path                                                          |
| XR-5  | api-gateway-service S16.7, S16.14, S37.17                               | route registration, shadow and synthetic validation, the synthetic range, the strip of a client-supplied marker header           |
| XR-6  | bootstrap-infrastructure S36.2, S36.19, S37.3                           | verification status, dashboards, `deployed-verify.yml`                                                                           |
| XR-7  | bootstrap-infrastructure S3.1, S26.2                                    | edge install and the tunnel idle timeouts                                                                                        |
| XR-8  | this repository, issue #25                                              | the org e2e suite green on test before promotion                                                                                 |
| XR-9  | api-gateway-service (a story to open with its session)                  | a gateway-side rule that sends a request with a valid shadow token to the canary Service when the S37.8 guard feature is missing |
| XR-10 | bootstrap-infrastructure S7.2, S37.6, S37.7 (an amendment)              | the third chart mode `gateway-guard` of D17 (conflict C2)                                                                        |
| XR-11 | bootstrap-infrastructure S7.6, S27.4 and the grants file (an amendment) | the exact, listed exemption of `notifications` from the prefix rule, D18 (conflict C3)                                           |

A dependency that is not done leaves the dependent story's criterion marked pending; nothing is faked.

**Amendments asked of the org plan (NS-FR-26).**

| Conflict | Amendment asked                                                               | Followed meanwhile                         | Record |
| -------- | ----------------------------------------------------------------------------- | ------------------------------------------ | ------ |
| C1, F16  | FR-94 and S37.6 admit a replica-ratio canary for a service behind the gateway | the strategy and S17.5                     | D8     |
| C2       | the third chart mode `gateway-guard`                                          | values and tests only, pending XR-10       | D17    |
| C3       | the exact exemption of `notifications`                                        | the answer recorded in 17.3, pending XR-11 | D18    |

## Test Strategy

- **Render and unit (GitHub CI, no cluster):** helm-unittest per template and per values file for test and prod, the schema tests (keep-alive below 100 s, no `*.yaml.txt`, no `AWS_`), the grants fixture, `make validate-helm-chart`.
- **Rust:** unit tests with paused time for the Valkey CA file, the flag fallback and the synthetic guard; both sides of every bound; `make unit-tests`, `make tests-with-coverage`, `make mutation-tests-diff`.
- **kind:** the provision Job twice, the Rollout good and bad revisions, the restart under load, the SSE idle test; run on GitHub hosted runners.
- **Test namespace:** the capacity measurement and the shadow runs through `deployed-verify.yml`.
- **Prod:** only the P2 rehearsal (17.20) and read-only synthetic probes.

## Protected and approval-gated changes

| Item                                                        | Reason                                 | Who                                   |
| ----------------------------------------------------------- | -------------------------------------- | ------------------------------------- |
| `.yamllint.yml`, `.prettierignore` ignore rule              | protected linter configuration         | maintainer, label (17.2)              |
| `architecture.toml`, `deny.toml` for a new crate or feature | protected                              | maintainer, label (17.7, 17.11)       |
| `.github/workflows/*` path and caller changes               | workflows are never edited by an agent | maintainer (17.5, 17.9)               |
| `tests/CLI/bats/make_helm_chart.bats`                       | protected directory                    | maintainer (17.5)                     |
| `CODEOWNERS`, `AGENTS.md`, `CLAUDE.md`, `.claude/**`        | agent guidance and ownership           | maintainer, when a story needs a line |
| `release.yaml`, `deploy/prod`                               | only the org GitHub App writes them    | the App (17.19)                       |

## Architecture Validation Results

### Coherence Validation

**Decision compatibility.** The decisions do not contradict one another. The canary (D8) has no traffic router, so the shadow path (D9) goes through the gateway and needs the third chart mode (D17); the gateway-only NetworkPolicy (D19) and the marker-trust rule (D14) forbid any edge route, which D9 and D17 respect.
The termination budget (D11) uses the keep-alive control (D10) and the schema keeps every variant at or below it. The Kafka declaration (D3) needs the exemption (D18) for the grandfathered topic. `noeviction` (D6) matches the 503 behaviour of D7. The versions of the stack table are those of the repository.

**Pattern consistency.** The naming and structure patterns follow the existing chart and crate conventions; the process patterns restate the failure behaviour of D5, D7 and D10; the enforcement list names the `make` targets that already exist.

**Structure alignment.** Every decision has a place in the tree: data files under `deploy/`, code in the layers that `architecture.toml` defines, documents under `docs/`. The protected files are listed with their owners.

### Requirements Coverage Validation

**Epic coverage.** Epic E17 and its 20 stories are mapped in "Requirements to Structure Mapping"; each org story S17.1 to S17.10 has its split stories in the decisions (D22 for 17.1 and 17.2, D3 and D18 for 17.3, D2 for 17.3 to 17.5, D4 to D7 for 17.4 to 17.7, D8 to D10 for 17.8, 17.10 and 17.11,
D21 for 17.12 to 17.15, D12 and D13 for 17.16 and 17.19, D13 for 17.20, D14 and D20 for 17.9, 17.17 and 17.18).

**Functional requirements coverage.**

| Requirement | Decisions and components                                         |
| ----------- | ---------------------------------------------------------------- |
| NS-FR-1     | D22, constraint (b), the handshake record of 17.1                |
| NS-FR-2     | D22, the protected table, maintainer step 17.2                   |
| NS-FR-3     | D3, D18; XR-3, XR-11; values `kafka.*`                           |
| NS-FR-4     | D4; XR-2; egress rule 6379, SealedSecret, CA mount               |
| NS-FR-5     | D5, D7; `valkey.rs`, `link.rs`                                   |
| NS-FR-6     | D4, D6, D20; Valkey ACL user, `noeviction`, 80 percent alert     |
| NS-FR-7     | D2, D24; `deploy/chart/`                                         |
| NS-FR-8     | D2, D22; maintainer step 17.5                                    |
| NS-FR-9     | D2, D8, D11; Rollout values; PDB and spread of the library chart |
| NS-FR-10    | D9, D17; XR-4, XR-10; shadow analysis                            |
| NS-FR-11    | D10; `deploy/flags/`                                             |
| NS-FR-12    | D14, D20; thin caller text, synthetic guard                      |
| NS-FR-13    | D21; `tests/Load/k8s/`, XR-1                                     |
| NS-FR-14    | D21, D20, D15; capacity run, alert rule                          |
| NS-FR-15    | D11, D21; schema bound 100 s                                     |
| NS-FR-16    | D11, D21; drain order, post-SIGTERM refusal test                 |
| NS-FR-17    | D12; route file, route Job                                       |
| NS-FR-18    | D13; promotion statuses, maintainer sign-off                     |
| NS-FR-19    | D13; seeded revision, XR-1                                       |
| NS-FR-20    | D20; smoke Job, dashboard, alerts                                |
| NS-FR-21    | D16; helm-unittest assertion, CI search                          |
| NS-FR-22    | D12, D16, D19; gateway-only NetworkPolicy                        |
| NS-FR-23    | D23; ADR 0034, documents, `workspace.dsl`                        |
| NS-FR-24    | D9, D17; XR-9                                                    |
| NS-FR-25    | D10, D11; chart schema                                           |
| NS-FR-26    | D8, D17, D18; the amendments table                               |

**Non-functional requirements coverage.**

| Requirement | Decisions and components    |
| ----------- | --------------------------- |
| NS-NFR-1    | D8, D11, D21                |
| NS-NFR-2    | D20, D21                    |
| NS-NFR-3    | D15, D6                     |
| NS-NFR-4    | D3, D4, D19                 |
| NS-NFR-5    | D22, D13                    |
| NS-NFR-6    | D8, D9, D10, D13            |
| NS-NFR-7    | D9, D14, D19, D20           |
| NS-NFR-8    | D7, D4                      |
| NS-NFR-9    | D19                         |
| NS-NFR-10   | D22, constraints (a) to (e) |
| NS-NFR-11   | D24                         |
| NS-NFR-12   | D10, Tech Stack             |
| NS-NFR-13   | D24                         |
| NS-NFR-14   | D6, D20                     |
| NS-NFR-15   | D10, D11                    |

### Implementation Readiness Validation

**Decision completeness.** Every decision has its rationale and its rejected options, the frozen values are stated once with their source, and the versions that matter are in the stack table. The open versions (the library chart, the OpenFeature crate, the Rollouts pin) are fixed by a named story, not left open.

**Structure completeness.** The tree lists each file and directory that the migration adds, moves or removes, with its story and its owner; the protected files are explicit.

**Pattern completeness.** The 14 conflict points have a rule; error handling, outage behaviour, escalation and cluster-evidence marking are defined.

### Gap Analysis Results

| Priority  | Gap                                                                                                  | Handling                                                               |
| --------- | ---------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------- |
| Important | The library chart does not yet have the `gateway-guard` mode (XR-10) or the listed exemption (XR-11) | The Rollout render and the Job criteria stay pending; no fork, no fake |
| Important | The Valkey CA rotation behaviour is open (rebuild, re-read or restart)                               | Spike of 17.7; NS-FR-5 allows the restart fallback                     |
| Minor     | In test (1 replica) steps 25 and 50 give the same split                                              | Accepted; prod is 1/3 then 1/2                                         |
| Minor     | The exact command set of the Valkey ACL user (A5)                                                    | Kind test of 17.6 and 17.7                                             |
| Minor     | The idle setting of `cloudflared` is not confirmed by official text                                  | Pending until 17.14 and S26.2                                          |
| Minor     | The library chart's values hooks for extra egress and alerts are assumed                             | 17.4 records the hook or an extra, via XR-1                            |
| Minor     | The placement of the OFREP adapter in the shared kernel is assumed to pass `make architecture`       | Decided in 17.11                                                       |
| Minor     | The variant name `short` is a planning choice                                                        | Renamable in 17.11 with the flag files                                 |

### Validation Issues Addressed

- XR-4 is narrowed to S37.1, S37.3, S37.5 and S37.8, as the PRD does; S8.9 moves to XR-1, where the analysis templates of S7.4 already are.
- The wording for the S37.8 guard says "S37.8 guard feature", not a wording about the plugin.
- The abort time uses the NS-NFR-6 bound instead of "seconds".
- The sizing is the one of the current chart (100m and 64 Mi requests, 1 CPU and 256 Mi limits).

### Architecture Completeness Checklist

**Requirements analysis:**

- [x] Project context thoroughly analyzed
- [x] Scale and complexity assessed
- [x] Technical constraints identified
- [x] Cross-cutting concerns mapped

**Architectural decisions:**

- [x] Critical decisions documented with versions
- [x] Technology stack fully specified
- [x] Integration patterns defined
- [x] Performance considerations addressed

**Implementation patterns:**

- [x] Naming conventions established
- [x] Structure patterns defined
- [x] Communication patterns specified
- [x] Process patterns documented

**Project structure:**

- [x] Complete directory structure defined
- [x] Component boundaries established
- [x] Integration points mapped
- [x] Requirements to structure mapping complete

### Architecture Readiness Assessment

**Overall status:** READY FOR IMPLEMENTATION, with the criteria that need XR-2, XR-4, XR-9, XR-10 and XR-11 pending on those dependencies.

**Confidence level:** high for the repository share; medium for the cluster behaviour, which is read from documentation and not yet run.

**Key strengths:** the frozen settings are stated once with their reasons; every conflict with the org plan is a named amendment with a fallback that forks nothing; every protected edit has an owner; the shadow path never opens an edge route.

**Areas for future enhancement:** a multi-shard Valkey if 17.13 asks for it; the HPA after the capacity run; a second experiment; the website-first amendment (#777) once it merges.

### Implementation Handoff

**AI agent guidelines.** Follow every decision as written, use the patterns across all components, respect the structure and the protected list, and refer to this file for any architectural question.

**First implementation priority.** The handshake of story 17.1; then 17.2 by a maintainer, and 17.3 and then 17.4, which need no cluster.

## Validation summary

The checks follow the validation step of `bmad-create-architecture` (coherence, requirements coverage, implementation readiness, gap analysis), run by hand on this file.

- **Coherence:** 24 decisions, no contradiction found; the chain D8, D9, D17 and the shared constant of D10 and D11 were checked line by line. Result: pass.
- **Requirements coverage:** 26 of 26 functional and 15 of 15 non-functional requirements map to a decision or component (tables above). 0 orphans. Result: pass.
- **Implementation readiness:** every decision has a rationale and rejected options; versions are listed or assigned to a story; the tree covers added, moved and removed files. Result: pass.
- **Frozen decisions carried:** the replica-ratio canary 25, 50, 100 with analysis and a 90 s pause after 25 and 50; `canaryService` only; `maxSurge` 1, `maxUnavailable` 0, `minReadySeconds` 30; Valkey egress on 6379 only; keep-alive 10 s against 15 s; the strategy over FR-94 (F16); the S37.8 guard with XR-9 and no edge route;
  the Kafka grants; the provision Job; `noeviction` with the 80 percent alert; `VALKEY_TLS_CA_FILE`; the 60 s budget (10 + 30 + 15 + 5); the 100 s Cloudflare bound; website-first pending in #777. Result: pass.
- **Parse format:** `## Tech Stack` names only the Rust toolchain and crates. Result: pass.

Findings:

1. Minor: in test (1 replica) steps 25 and 50 both run 1 canary + 1 stable; prod runs 1/3 then 1/2, as research.md:133 and NS-FR-10 say. No PRD change.
2. Major: XR-10 and XR-11 are new platform asks; until they land the Rollout and the Job render criteria stay pending (D17, D18).
3. Minor: S8.9 moved from XR-4 to XR-1; S37.3 stays in XR-4 (the shadow suite) and XR-6 (the verification workflow).
4. Minor: the flag port placement and the variant name `short` are planning assumptions confirmed by 17.11.
