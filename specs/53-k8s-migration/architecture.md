---
stepsCompleted: [autonomous-create-architecture, review-round-1]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/53
  - specs/53-k8s-migration/research.md
  - specs/53-k8s-migration/product-brief.md
  - specs/53-k8s-migration/prd.md
date: 2026-12-12
author: bmad-autonomous-planning (create-architecture stage, plan iteration 1)
---

# Architecture: the Kubernetes migration of notification-service (issue #53, epic E17)

This file places every component and fixes every limit. `prd.md` holds the requirements, `epics.md` cuts this file into stories. A decision taken while planning is a line `> Assumption:`. The org plan in bootstrap-infrastructure is authoritative; where this file names a platform element it quotes the org story that owns it and adds nothing to it.

## Tech Stack

- Rust toolchain of `rust-toolchain.toml`, edition 2024.
- Crates already in `[workspace.dependencies]`: axum, tokio, krafka, redis (cluster-async client), serde, serde_json, tracing and the Prometheus registry crate of the infrastructure layer.
- At most one new crate: the OpenFeature client for Rust with an OFREP provider (D10). Adding it needs an admission in `architecture.toml` and `deny.toml`, which are protected files, so a maintainer applies it under the label `approved-config-change`.
- The redis crate gains one feature or a small helper for a custom root certificate only if story 17.4d finds it necessary (D5); the same label applies.
- The chart, the values, the flag definitions and the route file are data files, not crates.

## Constraints

(a) Commits and pull-request titles follow `type(#53): subject`; hooks are never bypassed; pull requests are finished one at a time.
(b) No story starts before the handshake of 17.1 is recorded, and each story names the owning-session acknowledgement it relies on.
(c) Stack-free checks run on GitHub CI first: `make validate-helm-chart`, `make lint-repo`, `make docs-check`, `make validate-architecture-model`, `make validate-invariants`, `make unit-tests`. Cluster runs are limited to the smoke Job and the k6 Job.
(d) A story never edits `protected-config.toml` items, workflows, `CODEOWNERS`, `AGENTS.md`, `CLAUDE.md` or `.claude/**`; it ends with an escalation that names the line and says it needs the label `approved-config-change`.
(e) A story that adds a make target adds its row to `docs/make-targets-service.md`; a story that changes a contract regenerates the snapshots in the same commit.

## Decisions

**D1. The org plan is authoritative; this bundle plans the gap.** Story ids S17.1 to S17.10 and their scope are kept. A split is named `17.<n><letter>` and states which S17.x it splits. The org estimate of 22 engineer-days becomes 30 (see `implementation-readiness.md`, finding F7).

**D2. Thin chart on the library chart.** `deploy/chart/` holds `Chart.yaml` with the dependency on `vilna-service` (pinned, `Chart.lock`), `values.yaml`, `values.schema.json`, `values-local.yaml`, `values-test.yaml`, `values-prod.yaml`, `release.yaml`, `templates/` with one `{{ include "vilna-service.all" . }}` file plus extras, `sealed/{test,prod}/`, and `tests/` for helm-unittest.
The route file is `deploy/routes/notification-service.json`, the flags are in `deploy/flags/`, and the Tilt fragment is `deploy/Tiltfile`.
Story 17.4a adds `deploy/chart/` and keeps the old `deploy/helm/notification-service`, because the workflows and a protected Bats file still name it and CI must stay green; story 17.4b, done by a maintainer under the label, updates those references and removes the old chart, so that one chart remains.
`release.yaml` is a placeholder written only by the org GitHub App after the first release.

**D3. Kafka is provisioned by the platform Job, not by Strimzi.** The org plan runs Apache Kafka as a plain StatefulSet without an operator (ADR-6) and provisions topics, SCRAM users and ACLs with the `kafka-provision` Job from `kafka.topics`, `kafka.users` and `kafka.acls`. The chart declares, in values: topic `notifications` (1 partition; RF 3, min ISR 2 in prod;
RF 1 in test), the user `notification-service`, and the ACLs below. The connection settings of issue #19 (SCRAM-SHA-512 over TLS, CA file re-read at every connection) stay valid; only the source of the CA Secret changes (cert-manager CA `kafka-ca`).
`deploy/strimzi/` is kept as an optional example for adopters who run Strimzi, with a README line that says it is not the platform path.

| Resource | Operations | Origin |
| --- | --- | --- |
| Topic `notifications` | Read, Write, Describe | own topic, prefix rule exempt: the org migration strategy (line 412) says `notifications` is grandfathered |
| Group `notification-history` | Read | own group |
| Topic `iam.events.v1` | Read, Describe | foreign, listed in `platform/kafka-grants.yaml` (S7.6) |

> Assumption: the unread-count publisher is not idempotent (best effort, latest value wins, ADR 0030). If story 17.3 finds otherwise, `IdempotentWrite` is added to the declaration; no other ACL is added. Retention of `notifications` is 7 days as today.

**D4. `valkey-history` is a platform add-on.** The org plan puts it in the add-on `valkey` of bootstrap-infrastructure: `valkey-history` in 1-shard cluster mode, prefix `nh:`, one ACL user per service, `maxmemory` about 100 MB, a replica in prod, a single instance in test, scripted promotion (S5.1, S5.5, S36.42, decision of 2026-12-12). This repository deploys no Valkey.
The chart takes the seed URLs (with the ACL user and password) from a SealedSecret and mounts the CA. The egress NetworkPolicy opens the Valkey namespace on the client port 6379 for the primary and the replica pods only.
Port 16379 is the cluster bus between Valkey nodes; a client never uses it, so it is not opened to the service (the org lists 16379 for `valkey-history` as a platform port; the narrower rule is tighter and contradicts nothing).

**D5. The service learns the Valkey CA.** `rediss://` today verifies against the public roots only, but the platform issues Valkey certificates from its own CA (cert-manager). Story 17.4d adds `VALKEY_TLS_CA_FILE`, valid only with `rediss://`, never printed.
A changed file takes effect without a restart: the spike of 17.4d decides between re-reading the file at every new connection, like `KAFKA_TLS_CA_FILE`, and rebuilding the client when the file changes, because the redis cluster client takes its certificates when it is built.
A spike in that story decides whether the redis crate needs a feature; if it does, a maintainer admits it under the label.

**D6. Valkey sizing and eviction.** `maxmemory` stays at 100 MB at launch. An owner holds at most 100 notifications of at most 4 KiB, with 7 keys.
Planning figures (assumption, replaced by the measurement of 17.6b): an owner with 100 notifications of 1 KiB uses about 130 KiB, so 100 MB serves about 600 fully loaded owners or several thousand typical ones (10 to 30 notifications a day).
The policy is `noeviction`: an evicted tombstone would bring a deleted notification back, and a write that cannot be stored must surface as the 503 problem and an alert, not as silent loss. An alert fires at 80 percent of `maxmemory`. The lever is a values change of the platform:
`maxmemory` to 256 MB costs about 0.16 GB more per instance, inside the steady budget of 17.5 GB of 72 GB, so the $125 cap is unaffected (the nodes are fixed-price).

**D7. One-shard cluster behaviour.** With one shard a lost primary needs the scripted promotion (a runbook step of the platform). History operations answer 503 and the history consumer pauses without committing, as ADR 0030 says; delivery and readiness are unaffected.
The docs say "three masters or more" for a self-run cluster; story 17.4d adds the one-shard topology with a replica as a supported platform topology and tests the client against it. The P2 rehearsal repeats the Valkey loss drill of S5.5 with the real service.

**D8. A replica-ratio canary behind the gateway.** The org architecture decides a replica-ratio canary for services behind the gateway and the Gateway API plugin only for edge-routed sites (org migration strategy line 271, repeated at lines 779 and 1246). notification-service is reached through api-gateway-service,
so no HTTPRoute exists on that hop and the plugin could not shift user traffic to it.
The Rollout is therefore a basic canary: no `trafficRouting`, no `setCanaryScale`, no `matchTrafficWeight`, no `scaleDownDelaySeconds` (all of them need `trafficRouting` or a blue-green strategy).
The steps are `setWeight` 25, 50 and 100, which Argo Rollouts turns into pod counts (rounded up) of the new ReplicaSet. Both ReplicaSets sit behind the one Service the gateway uses, so a ready canary pod receives its share of new connections at once. The gateway's route (`deploy/routes/notification-service.json`) targets the plain Service of the chart,
whose selector Argo does not manage and which selects the pods of both ReplicaSets; only `canaryService` is declared, for the S37.8 shadow route. If `stableService` were declared, Argo would rewrite its selector to the stable pod hash and the canary would get no user traffic.
With 2 replicas in prod, `maxSurge` 1 and `maxUnavailable` 0: step 25 runs one canary pod next to two stable pods (about 1/3 of the pods), step 50 runs one canary and one stable pod (1/2), step 100 runs two. Test has 1 replica: one canary pod next to one stable pod (1/2) at steps 25 and 50. These shares are by pod count and by new connection, not by request weight.
The fields used, and why: `canaryService` only (it selects only the canary pods, which the gateway guard of S37.8 targets for the shadow suite; no `stableService` is declared); `maxSurge: 1` and `maxUnavailable: 0` (a new pod is ready before any old pod is removed, one pod at a time);
`minReadySeconds: 30` (a new pod must stay ready for 30 s before it counts as available, so removals are spaced); `analysis` steps (they block the Rollout until the run ends); `pause` steps of 90 s after steps 25 and 50 (longer than the 60 s termination budget plus endpoint propagation, so the previous scale-down has finished before the next step).
The values are confirmed against the pinned Rollouts version by the unit tests and the kind run of 17.5a. The org text of S17.5 ("25, 50, 100 by replica ratio") is followed; FR-94 and S37.6 (`trafficRouting` with 5, 25, 50, 100) are not, and finding F16 asks the plan owner to amend one of them.

**D9. Shadow end-to-end on the canary pod.** The shadow suite of S37.3 runs against the canary pod through `canaryService`: the gateway guard of S37.8 (gateway-side token validation and the `shadow-api` host) routes a request with a valid shadow token to the canary Service, with the `github-verify` analysis through the public edge.
There is no header route and no `setCanaryScale`; those belong to the plugin.
If the capability check S37.1 finds that the guard of S37.8 lacks a feature, the fallback is a gateway-side rule, not an edge route: an edge HTTPRoute to the canary Service would bypass the gateway and IAM and contradict the gateway-only NetworkPolicy (17.8a) and the marker-trust rule (17.10c). The rule is XR-9; no edge ingress to the pod exists. The first step is `setWeight:
25` followed at once by an `analysis` step (the shadow analysis plus `error-rate`, `latency-p95` and `restarts`) that holds the Rollout until it passes; only then does step 50 start.
Honest record: no valid replica-ratio configuration keeps a ready canary pod off the shared Service, so in prod the first step already carries about 1/3 of the new connections while the shadow run is in progress.
The pre-user guarantee therefore rests on test: promotion to prod is by ref and needs `deploy/test`, `deploy/verify` and the e2e status of the same digest, which ran the full shadow suite in test (F5).
Either way the service itself adds no routing logic and never reads the shadow token: it sees an ordinary request. The shadow suite is the repository's e2e scenarios tagged for the target (the org suite of #25 stays the cross-service gate); prod uses profile `prod` (`@prod-safe` specs and synthetic recipients only).
A failed shadow run aborts the Rollout (seconds), the stable ReplicaSet keeps serving, `deploy/*` is failure and an issue opens; in prod the FR-47 path follows (reset under 3 minutes, `hold-prod`).

**D10. Flags and experiments.** The service evaluates flags through OpenFeature with the OFREP provider against the GO Feature Flag relay (egress to the `flags` namespace, port 1031). The code default is the safe state; the definitions are `deploy/flags/test.yaml` and `deploy/flags/prod.yaml`, changed by pull request and checked by `flags-lint`. Two flags:
`notification-history-enabled` (kill switch: when it serves off, the history routes answer the existing 503 problem and the history consumer pauses; delivery is untouched) and `notification-stream-keepalive` (the first experiment: control 15 s, variant 10 s, evaluated once per connection with a hashed targeting key).
The experiment block names the primary metric (reconnects per hour per 1000 streams) and the guardrails (slow-client disconnects, 5xx ratio). `STREAM_KEEP_ALIVE` is also the stalled-send bound (`TCP_USER_TIMEOUT` and the write deadline) and must stay below `SHUTDOWN_GRACE_PERIOD` (30 s), and the termination budget is 10 + 30 + keep-alive + 5 = 60 s (`docs/operations.md`).
So every variant is at or below the control value (15 s): the flag schema rejects a variant above the control or not below `SHUTDOWN_GRACE_PERIOD`, and a chart schema test proves that the grace period covers the largest allowed variant. A kill sets the control shape through `flag-kill.yml` and takes effect within 2 minutes (NFR-36).
The service does not map the forced-variant header itself; the gateway validates the token and the relay maps the header into the context (FR-100).
> Assumption: the keep-alive interval is the first experiment because it is the only service parameter whose edge interaction (FR-25) is worth measuring.
Today `STREAM_KEEP_ALIVE` is one process-wide value, so a keep-alive chosen per connection is new code (17.5c): the comment or ping interval varies per connection, the send bound stays at the process value, and the variant is never longer than it.

**D11. SSE through the tunnel and the drain.** Path: browser, Cloudflare Free, Tunnel (`cloudflared`, 2 replicas), edge, gateway, pod.
Rules: the heartbeat (15 s) is below 100 s and below the idle timeout of `cloudflared`, the edge and the gateway; the chart schema rejects a keep-alive of 100 s or more and the termination budget rule stays (grace above preStop plus shutdown plus keep-alive). The response keeps `content-type: text/event-stream`, `cache-control: no-cache` and `x-accel-buffering: no`.
On a drain the order is: preStop sleep (the gateway drops the pod from its endpoints), SIGTERM, streams end within 2 s (SSE ends after its queued events, WebSocket close code 1001), the client reconnects to another pod with `Last-Event-ID` or `notificationCursor` and the catch-up of #18 fills the gap.
The drain keeps the order preStop sleep, SIGTERM, streams end.
Because there is no `scaleDownDelaySeconds` without `trafficRouting`, the pace comes from `maxUnavailable: 0`, `maxSurge: 1`, `minReadySeconds: 30` and a pause of 90 s after steps 25 and 50: one old pod is removed at a time, only after a new pod has been ready for 30 s, and each removal runs the 10 s preStop sleep (the gateway drops the pod from its upstream list), then SIGTERM,
then the grace of the 60 s budget.

**D12. Route registration and authorization.** `deploy/routes/notification-service.json` lists the stream routes (`GET /api/events/stream`, `GET /api/events/ws`, `POST /api/graphql`) and the history routes with the rights IAM requires; it is applied by the route Job as the last canary step with a projected ServiceAccount token (S7.7, S16.7).
The gateway with IAM authorizes who may subscribe for which user and project and applies rate and connection limits; the service filters by type, `userId` and `projectId`, replay included, and trusts the principal headers only from the gateway (ADR 0025). The NetworkPolicy admits the gateway namespace and the metrics scraper only.

**D13. Promotion by git only.** The pipeline is the org one: merge, publish (image and chart signed by digest), release pull request by the org GitHub App writing `release.yaml`, Argo CD sync in test with canary and analysis, `deploy/test` and `deploy/verify` statuses, the org e2e suite (#25) on the source SHA (`deploy/test-e2e`), soak, then `promote.yml` fast-forwards `deploy/prod`.
No agent writes `release.yaml` or `deploy/prod`. The maintainer sign-off of 17.8b is a recorded review of the promotion, not a ref move.

**D14. Synthetic recipients and QA hooks.** A synthetic recipient is a user id in a reserved range agreed with the gateway (S37.17): recorded as XR-5.
The gateway adds the marker header for traffic with a valid QA token; the service refuses (403 problem) a mark-read, mark-all or delete for a non-synthetic owner when the marker is present, and excludes synthetic owners from the unread-count publish metrics label set by the platform series `synthetic="qa-agent"`.
Findings are opened by `qa-finding.yml`; the service has no GitHub code. The thin caller of `deployed-verify.yml` lives in `.github/workflows/` and is written by a maintainer (workflows are never edited by an agent); this plan supplies its content in `docs/`.

**D15. Cost and memory.** Prod: 2 replicas, requests 100m and 64 Mi, limits 1 CPU and 256 Mi (to be tightened by 17.6b), about 0.20 GB in the org table; a canary surge pod adds one replica for minutes. Test: 1 replica. `valkey-history` costs about 0.15 GB per instance (primary and replica in prod, one in test).
No new paid component, no AWS line; the shadow runs use free hosted runner minutes of the public repositories (NFR-38).

**D16. No AWS and no service-side limits.** The chart and workflows hold no AWS variable; `AWS_REGION` and SQS stay removed (ADR 0023). No gate file is edited for this; 17.4a adds a helm-unittest assertion that the rendered manifests contain no `AWS_` name. The service has no rate limiter and the chart sets no per-client limit;
`docs/operations.md` keeps saying that the edge and the gateway own it.

## Component Placement

| Element | Location | Owner |
| --- | --- | --- |
| Thin chart, values, schema, tests | `deploy/chart/` | this repository (17.4a) |
| Route file | `deploy/routes/notification-service.json` | this repository (17.8a) |
| Flag definitions | `deploy/flags/{test,prod}.yaml` | this repository (17.5c) |
| Tilt fragment | `deploy/Tiltfile` | this repository (17.4a) |
| Dashboard and alert rules | `deploy/observability/`, library chart values | this repository (17.10b) |
| Library chart, Jobs, analysis templates | `vilna-service` | bootstrap-infrastructure (S7.x) |
| `valkey-history`, Kafka, grants file | platform add-ons | bootstrap-infrastructure (S5.1, S7.6) |
| Shadow plugin, tokens, workflows | platform | bootstrap-infrastructure (S37.x) |
| Valkey CA file, flag port, synthetic guard | `crates/` | this repository (17.4d, 17.5c, 17.10c) |

Code placement follows the layers: the flag port is a trait in the application layer of the bounded context that uses it, its OFREP adapter in the infrastructure layer; the Valkey CA setting extends the existing `config/valkey.rs` and the history infrastructure link; the synthetic guard is an application-layer check on the history mutation routes.
`make architecture` and `workspace.dsl` change in the same commit as each crate relationship.

## API

No REST or GraphQL contract changes. The synthetic guard adds a 403 problem to the three history mutations (documented in the OpenAPI snapshot by story 17.10c, with the snapshots regenerated); no other response changes. `VALKEY_TLS_CA_FILE`, the flag settings and the synthetic marker header name are new configuration documented in `docs/environment.md`.

## Cross-repository dependencies

| Id | Needed from | For |
| --- | --- | --- |
| XR-1 | bootstrap-infrastructure S7.1 to S7.12 | the library chart, provision Job, route Job, restart harness |
| XR-2 | bootstrap-infrastructure S5.1, S5.5, S36.42 | `valkey-history`, its ACL user, TLS and AUTH, the loss drill |
| XR-3 | bootstrap-infrastructure S7.6, S27.4 | the grants entry and the ACL and prefix tests |
| XR-4 | bootstrap-infrastructure S8.9, S37.1 to S37.8 | analysis dry run, capability check, shadow path, tokens |
| XR-5 | api-gateway-service S16.7, S16.14, S37.17 | route registration, shadow and synthetic validation, the synthetic range |
| XR-6 | bootstrap-infrastructure S36.2, S36.19, S37.3 | verification status, dashboards, `deployed-verify.yml` |
| XR-7 | bootstrap-infrastructure S3.1, S26.2 | edge install and the tunnel idle timeouts |
| XR-8 | this repository, issue #25 | the org e2e suite green on test before promotion |
| XR-9 | api-gateway-service (a story to open with its session) | a gateway-side rule that sends a request with a valid shadow token to the canary Service when S37.8 lacks the feature |

A dependency that is not done leaves the dependent story's criterion marked pending; nothing is faked.

## Test Strategy

- **Render and unit (GitHub CI, no cluster):** helm-unittest per template and per values file for test and prod, the schema tests (keep-alive below 100 s, no `*.yaml.txt`, no `AWS_`), the grants fixture, `make validate-helm-chart`.
- **Rust:** unit tests with paused time for the Valkey CA file, the flag fallback and the synthetic guard; both sides of every bound; `make unit-tests`, `make tests-with-coverage`, `make mutation-tests-diff`.
- **kind:** the provision Job twice, the Rollout good and bad revisions, the restart under load, the SSE idle test; run on GitHub hosted runners.
- **Test namespace:** the capacity measurement and the shadow runs through `deployed-verify.yml`.
- **Prod:** only the P2 rehearsal (17.9) and read-only synthetic probes.

## Protected and approval-gated changes

| Item | Reason | Who |
| --- | --- | --- |
| `.yamllint.yml`, `.prettierignore` ignore rule | protected linter configuration | maintainer, label (17.2) |
| `architecture.toml`, `deny.toml` for a new crate or feature | protected | maintainer, label (17.4d, 17.5c) |
| `.github/workflows/*` path and caller changes | workflows are never edited by an agent | maintainer (17.4b, 17.10a) |
| `tests/CLI/bats/make_helm_chart.bats` | protected directory | maintainer (17.4b) |
| `CODEOWNERS`, `AGENTS.md`, `CLAUDE.md`, `.claude/**` | agent guidance and ownership | maintainer, when a story needs a line |
| `release.yaml`, `deploy/prod` | only the org GitHub App writes them | the App (17.8b) |
