---
stepsCompleted: [autonomous-analyst]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/53
  - https://github.com/VilnaCRM-Org/notification-service/issues/26
  - https://github.com/VilnaCRM-Org/notification-service/issues/23
  - specs/issue-307-k8s-native-platform/epics.md (VilnaCRM-Org/bootstrap-infrastructure, section Epic E17)
date: 2026-12-12
author: bmad-autonomous-planning (analyst stage, plan iteration 1)
---

# Research: the Kubernetes migration of notification-service (issue #53, epic E17)

## The request

Issue #53 tracks epic E17 of the org-wide Kubernetes-native platform plan: move notification-service onto the `vilna-service` library chart, declare its topic and Kafka user, convert it to a canary Rollout, prove zero-downtime restarts and capacity, and promote it by git.
The owner asked for a repository bundle that plans the gap between what the repository has today and what the org plan expects.
Only planning files are written; no production code, test, workflow or protected file changes.

## Sources read

- The org plan in bootstrap-infrastructure (merged, authoritative): the epics file (Epic E17 with S17.1 to S17.10, and the stories it depends on), the PRD, the architecture and the migration strategy (section 5.2).
- Issues #53 (the E17 story list), #26 (the production-readiness tracker) and #23 (capacity, still open) of this repository.
- This repository: `deploy/helm/notification-service` (chart of #27), `deploy/strimzi/`, `deploy/observability/`, `workspace.dsl`, `docs/deployment.md`, `docs/operations.md`, `docs/environment.md`, `docs/load-testing.md`, ADRs 0013, 0015, 0028, 0029, 0030 and the bundles under `specs/`.

## What the org plan asks of this repository

| Story | Scope of the org plan |
| --- | --- |
| S17.1 | A recorded handshake with the session that owns notification-service pull requests (human-only). |
| S17.2 | One ignore rule for `deploy/chart/templates/**` in the protected lint configuration (human-only, approval label). |
| S17.3 | Topic `notifications` and a SCRAM user with exact ACLs; an idempotent provision Job. |
| S17.4 | Chart on `vilna-service`; `values-local`, `values-test`, `values-prod`, `release.yaml`, a Tilt fragment, templates renamed to `*.yaml`. |
| S17.5 | Canary Rollout 25, 50, 100 with analysis, slow scale-down, 60 s preStop and grace budget. |
| S17.6 | Rolling restart under load with no lost event; capacity on the test namespace; a p95 budget alert (issue #23). |
| S17.7 | SSE idle timeout longer than the heartbeat; `Last-Event-ID` reconnect through the edge. |
| S17.8 | Route registered by the route Job; e2e (#25) green; promotion to prod by ref. |
| S17.9 | Rehearsal on real prod: abort, reset, block, hold (bootstrap-infrastructure, human-only). |
| S17.10 | Verification through `deployed-verify.yml`, a smoke Job and a dashboard. |

The org plan also binds this service through FR-25 (heartbeat below the Cloudflare read timeout), FR-43 (zero-downtime baseline), FR-56 (the pilot), FR-81 and FR-92 (test gates, dashboard and alerts), NFR-5 (no downtime), NFR-21 (p95 budget), and through the owner principles FR-93 to FR-102 (shadow canary, experiments, QA hooks).

## What the repository has today

- **Chart (#27, PR #37).** A standalone chart at `deploy/helm/notification-service` with Deployment, Service, HPA, PDB, NetworkPolicy, ServiceMonitor, PrometheusRule and ConfigMap, helm-unittest tests and `ci/` value sets.
  The templates are named `*.yaml.txt` because the protected yamllint and Prettier configuration reads every `*.yaml` file as YAML (ADR 0028).
  `make validate-helm-chart` lints, unit-tests and schema-checks it; it is no gate of `make ci`.
- **Kafka (#19).** The service connects with SASL SCRAM-SHA-512 over TLS and reads the cluster CA from a file that is re-read at every connection (ADR 0026).
  `deploy/strimzi/` holds a Kafka, a KafkaTopic (1 partition, 3 replicas, min ISR 2, 7 days) and a KafkaUser with Read and Describe on `notifications` and on `iam.events.v1`.
  The user has no Write on `notifications` and no Read on the group `notification-history`, although ADR 0030 makes the service write `notification.unread-count` records and read the topic in that consumer group.
- **Images (#20).** Signed images on GHCR with an SBOM, built by `publish.yml` and `release.yml`.
- **Observability (#21).** `/metrics`, tracing, `PrometheusRule`, a Grafana dashboard JSON and runbooks, all as code under `deploy/observability/`.
- **k6 as a Kubernetes Job (#28).** `make k8s-load-tests`; `capacity.yml` runs the average, stress and spike profiles; `docs/load-testing.md` records the baseline of the hosted runner and states that the target-node baseline is still `pending`.
- **History (#17, #18).** ADR 0030 stores the notification history in a Valkey Cluster that the chart does not deploy; `VALKEY_URLS` comes from a Secret; `rediss://` verifies the server against the public roots only.
  `docs/operations.md` asks for three masters or more, `cluster-require-full-coverage no`, AOF `everysec` and a replica per master.
- **Shutdown.** The chart budget is preStop 10 s, `SHUTDOWN_GRACE_PERIOD` 30 s, `STREAM_KEEP_ALIVE` 15 s and a margin of 5 s, a termination grace of 60 s, which is the budget of S17.5.
- **Architecture model.** `workspace.dsl` models Kafka and the Valkey Cluster as external systems.

## Owner decisions that bound the plan

1. No AWS of any kind (the AWS test and prod accounts were emptied on 2026-12-11), and no service-side rate limiting: rate limiting is the API gateway's job.
2. Authorization of subscriptions is the gateway's job with IAM. The service only filters by event type, user id and project id, replay included (ADR 0025, issue #16).
3. The notification history (#17) lives in Valkey Cluster, not PostgreSQL: one-day TTL, 10 to 100 notifications per user, `{owner}` hash tags, the cluster-async client, no locks. Kafka stays the source of truth.
4. Release safety: as much as possible on GitHub CI, shadow end-to-end runs against canary pods with automatic rollback, A/B experiments with a kill switch, and hooks for QA agents (shadow route, kill switch, issue creation).
5. SSE specifics: an idle timeout longer than the heartbeat through the Cloudflare Tunnel, reconnect and catch-up (#18), and draining on preStop.
6. Hosting: Contabo, one HA k3s cluster on three Cloud VPS 8 nodes with test and prod as namespaces and a rehearsal node, Cloudflare Free with Tunnel and R2, Pulumi with the Pulumi Cloud Free state, a hard cap of $125 a month including VAT.

## Gap analysis

| # | Gap | Where it lands |
| --- | --- | --- |
| G1 | The chart is standalone, in `deploy/helm/`, with `*.yaml.txt` templates; the org layout is a thin chart in `deploy/chart/` on `vilna-service`. | 17.2, 17.4a, 17.4b |
| G2 | The org platform runs Apache Kafka as a plain StatefulSet and provisions topics, users and ACLs with the `kafka-provision` Job; there is no Strimzi operator. The repository declares Strimzi objects. | 17.3 |
| G3 | The Kafka user lacks Write on `notifications` and Read on the group `notification-history`. | 17.3 |
| G4 | Valkey history on the platform is `valkey-history`, one shard with a replica and a scripted promotion; the docs ask for three masters. TLS with AUTH is planned by the platform (S36.42) but the service trusts only public roots. | 17.4c, 17.4d, 17.6b |
| G5 | The Deployment is a rolling update; the org plan wants a replica-ratio canary Rollout with analysis and, from the owner principles, a shadow run on the canary pod through the canary Service. | 17.5a, 17.5b |
| G6 | The service has no OpenFeature client, no flag definitions and no kill switch. | 17.5c |
| G7 | The capacity figures are lower bounds from a hosted runner; no measurement on the target namespace; no absolute p95 alert. | 17.6a, 17.6b |
| G8 | No test proves that a stream survives the tunnel and the edge idle timeouts, or the drain of a canary step. | 17.7a, 17.7b |
| G9 | No route file for the gateway and no promotion record. | 17.8a, 17.8b |
| G10 | No verification suite declared for `deployed-verify.yml`, no thin caller, no synthetic-recipient marking. | 17.10a, 17.10c |
| G11 | The workflows and `tests/CLI/bats/` name `deploy/helm/notification-service`; they are protected or workflow files, so a maintainer edits them. | 17.4b |

## Risks

- **R1.** Two sessions touch the repository. Mitigation: S17.1 first; no story starts without the recorded acknowledgement.
- **R2.** Strimzi against the platform Kafka. The issue text says Strimzi; the org plan (ADR-6) says no operator. Resolution in `architecture.md` D3; the connection settings of #19 stay valid.
- **R3.** A one-shard Valkey cluster has no election: a lost primary needs the scripted promotion. History operations answer 503 meanwhile; delivery is not affected (ADR 0030, D2).
- **R4.** The org plan conflicts with itself on the canary: S17.5 and the strategy say a replica-ratio canary behind the gateway, FR-94 and S37.6 say `trafficRouting` with 5, 25, 50, 100. The plan follows the strategy; see D8 and finding F16.
- **R5.** Long-lived streams outlive a canary step. Resolution in D11 and 17.7b.
- **R6.** The 100 MB `maxmemory` of `valkey-history` holds a few thousand active owners at most. Measured in 17.6b; the lever is a values change inside the memory budget.
- **R7.** The estimate grows from 22 to 30 engineer-days because the owner decisions add Valkey TLS trust, flags, the shadow step and synthetic recipients. Recorded as a finding in `implementation-readiness.md`.

## Open questions and their resolutions

Each question was answered with the recommended option; the full list is in `run-summary.md`.

1. Strimzi objects or the provision Job? The Job, as the org plan says; `deploy/strimzi/` stays only as an optional example for adopters who run Strimzi (D3).
2. Which eviction policy for `valkey-history`? `noeviction` with an alert at 80 percent of `maxmemory`, because an evicted tombstone would bring a deleted notification back (D6).
3. Which first experiment? The stream keep-alive interval, guarded by a hard upper bound (D10).
4. How does a service behind the gateway get a shadow run on its canary pod? By the org shadow path of S37.8, or a gateway-side fallback rule (XR-9) when the capability check says the plugin lacks a feature (D9).
