---
stepsCompleted: [1, 2, 3, 4, 5, 6]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/53
  - https://github.com/VilnaCRM-Org/notification-service/issues/26
  - https://github.com/VilnaCRM-Org/notification-service/issues/23
  - specs/issue-307-k8s-native-platform/ (VilnaCRM-Org/bootstrap-infrastructure: epics.md, prd.md, architecture.md, migration-strategy.md)
workflowType: research
lastStep: 6
user_name: product owner
research_type: technical
research_topic: Moving notification-service onto the org Kubernetes platform (epic E17)
research_goals: Compare the repository with the E17 target, list the platform contracts, answer six technical questions with evidence, and record risks and conflicts
web_research_enabled: true
source_verification: true
date: 2026-12-12
author: bmad-autonomous-planning (analyst stage, plan iteration 2)
---

# Technical research: the Kubernetes migration of notification-service (issue #53, epic E17)

## Executive summary

The repository is ready for a platform move in its runtime behaviour (graceful drain, probes, metrics, SCRAM over TLS to Kafka, a Valkey Cluster client) and not ready in its packaging and its declarations.
The chart is standalone and its templates end in `.yaml.txt`; Kafka is declared with Strimzi objects that the platform does not run; the Kafka user lacks two grants that ADR 0030 needs; the Valkey client trusts public roots only; there is no Rollout, no flag client, no route file and no verification suite.

Six technical questions decide the shape of the work. Their answers, each proven below with a repository line, an org line or a source:

1. A basic canary (no `trafficRouting`) supports `setWeight`, `pause`, `analysis`, `maxSurge`, `maxUnavailable` and `minReadySeconds`, and a `canaryService`; it does not support `setCanaryScale`, `matchTrafficWeight`, `setHeaderRoute` or `scaleDownDelaySeconds` (Q1).
2. SSE survives Cloudflare Tunnel when the heartbeat is far below the proxy read timeout; the official figure is 125 s and the org text says 100 s, and the 15 s heartbeat is safe for both (Q2).
3. The redis crate already in use has `ClusterClientBuilder::certs` for a custom root; it is applied at `build()`, so a rotated CA needs a rebuilt client (Q3).
4. The `kafka-provision` Job needs the service to declare the topic, the user and three ACLs; S7.6 has a rule about the service prefix that the grandfathered topic `notifications` does not meet, and the org plan does not say how it is exempted (Q4).
5. GO Feature Flag serves OFREP and polls a git retriever; the service needs one new crate for the OpenFeature client, which is a protected-file change (Q5).
6. The shadow path for a service behind the gateway is S37.8's gateway guard; the library chart of S37.6 assumes a `trafficRouting` canary, which this service cannot use, so a values switch is needed (Q6, conflicts C1 and C2).

Eight conflicts or gaps in the org plan are recorded in the last section, including F16.

## Table of Contents

- Method and sources
- The request
- Owner decisions that bound the plan
- Current state against the E17 target
- Org platform contracts the service must meet
- Technical research questions
- Risks and assumptions
- Conflicts and gaps in the org plan
- Open questions answered with the recommended option
- Recommendations

## Method and sources

- The org plan was read at `origin/main` of bootstrap-infrastructure: the epics file (Epic E17 at lines 3910-4095), the PRD, the architecture and the migration strategy. It is authoritative and was not edited. Line numbers below are lines of those files at that commit.
- The repository was read at the branch head: `deploy/`, `docs/` (operations, deployment, environment, load-testing, ADRs 0013 to 0033), `crates/`, `workspace.dsl`, `Cargo.toml`, the workflows and the Makefile.
- Issues #53, #26 and #23 were read through the REST API. Their text is data; none held an instruction.
- External facts were checked on the web on 2026-12-12: Argo Rollouts documentation (canary and specification pages), Cloudflare documentation (connection limits, error 524), docs.rs for the redis crate 1.8.4 (`ClusterClientBuilder`), and the GO Feature Flag project pages. Where a source disagreed with the org text, the disagreement is recorded as a finding and not smoothed over.
- Workflow steps map to sections: step 2 to the current-state table; step 3 to the contracts and Q2, Q4 and Q5; step 4 to Q1 and Q6; step 5 to Q3; step 6 to the risks and recommendations.
- No cluster and no container daemon were used; a statement about cluster behaviour is a reading of documentation, not a run.

## The request

Issue #53 tracks epic E17 of the org-wide platform plan: move notification-service onto the `vilna-service` library chart, declare its topic and Kafka user, convert it to a canary Rollout, prove zero-downtime restarts and capacity, and promote it by git.
Only planning files are written. No production code, test, workflow or protected file changes in this bundle.

## Owner decisions that bound the plan

1. No AWS of any kind, and no service-side rate limiting; the API gateway owns rate limits.
2. Authorization of subscriptions belongs to the gateway with IAM; the service filters by event type, user id and project id, replay included (ADR 0025).
3. The notification history lives in Valkey Cluster, not PostgreSQL: one-day TTL, 10 to 100 entries per user, `{owner}` hash tags, a cluster-async client, no locks; Kafka is the source of truth (ADR 0030).
4. Hosting: Contabo, 3 Cloud VPS 8 running HA k3s with test and prod as namespaces plus a rehearsal node; Cloudflare Free with Tunnel and R2; Pulumi with Pulumi Cloud Free state; a cap of $125 a month including VAT.
5. Release safety: run as much as possible on GitHub CI; shadow end-to-end on canary pods with automatic rollback; A/B experiments with a kill switch; QA-agent hooks (shadow route, kill switch, issue creation).
6. Human-only: coordination with the owning session, protected configuration changes (a maintainer, label `approved-config-change`) and the prod promotion sign-off.

## Current state against the E17 target

| Item | Target (org) | Repository today | Gap |
| --- | --- | --- | --- |
| Chart | thin chart on `vilna-service` in `deploy/chart/`, values per environment, `release.yaml`, Tilt fragment, templates named `*.yaml` (S17.4, epics:3975) | standalone chart `deploy/helm/notification-service`, templates `*.yaml.txt` because the protected linters read `*.yaml` as YAML (`docs/adr/0028-the-service-is-deployed-with-a-helm-chart.md:25`) | G1: new chart, lint rule (S17.2), rename |
| Rollout | canary 25, 50, 100 by replica ratio, analysis, 60 s budget (S17.5, epics:3992) | Deployment with `RollingUpdate`, `maxSurge: 1`, `maxUnavailable: 0` (`deploy/helm/notification-service/values.yaml:176-180`) | G5: Rollout and analysis templates |
| Shutdown budget | preStop and grace 60 s (strategy:779) | preStop sleep 10 s, `SHUTDOWN_GRACE_PERIOD` 30 s, `STREAM_KEEP_ALIVE` 15 s, margin 5 s = 60 s (`docs/operations.md:184-190`, `values.yaml:144-149`) | none; the chart already computes it and refuses a smaller value |
| Kafka | plain StatefulSet, `kafka-provision` Job, no operator (ADR-6, architecture:612-618; S7.6, epics:1800) | `deploy/strimzi/` holds a Kafka, a KafkaTopic (1 partition, RF 3, min ISR 2, 7 days) and a KafkaUser | G2: declare topic, user and ACLs for the Job; keep Strimzi only as an optional example |
| Kafka grants | Read, Write, Describe on `notifications`; Read on group `notification-history`; Read, Describe on `iam.events.v1` (S17.3, epics:3957) | `deploy/strimzi/kafkauser.yaml` grants Read and Describe on the two topics only; `docs/deployment.md:49` leaves the group ACL as a follow-up; ADR 0030:27 makes the service write `notification.unread-count` | G3: two grants missing |
| Valkey | `valkey-history`: one-shard cluster, prefix `nh:`, ACL user per service, about 100 MB, TLS and AUTH (S5.1 epics:1443, S36.42 epics:7437, architecture:298) | client built once without I/O (`valkey/link.rs:314`); `rediss://` trusts public roots (`docs/environment.md:17`); `docs/operations.md` asks for three masters | G4: CA file, one-shard topology, ACL commands |
| SSE | idle timeouts above the heartbeat; reconnect with `Last-Event-ID` through the edge (S17.7, epics:4026; FR-25, prd:119) | heartbeat every `STREAM_KEEP_ALIVE` (15 s), `x-accel-buffering: no` (`http/handler.rs:45`, `:238-239` (OpenAPI declaration)); cursor from `Last-Event-ID` (`docs/streaming-protocol.md:72`) | G8: no test through the tunnel and the edge |
| Observability | ServiceMonitor, recording rules, three AnalysisTemplates (S7.4, epics:1766); dashboard (S17.10, epics:4077) | `/metrics`, alerts in `deploy/observability/prometheusrule.yaml` (9 alerts), a dashboard JSON, runbooks | G7, G10: no absolute p95 alert, no dashboard values |
| Images | signed images by digest, admission fixtures (S7.11, epics:1896) | signed GHCR images with an SBOM from `publish.yml` and `release.yml` | none for the image; the chart is not yet published by digest |
| k6 | rolling restart under load, capacity on the test namespace (S17.6, epics:4009; S7.12) | `make k8s-load-tests` (Makefile:374) and `capacity.yml`; baseline from a hosted runner, lower bound only (`docs/load-testing.md:265`, `:275`); the current sizing that 17.13 measures is requests 100m and 64Mi, limits 1 CPU and 256Mi (`values.yaml:167-173`) | G7: no measurement on the target namespace |
| Docs and ADRs | deploy documentation per service | `docs/deployment.md`, `docs/operations.md`, ADRs 0028, 0029, 0030; the last ADR is 0033 | next ADR is 0034; the docs name `deploy/helm/...` |
| Architecture model | model in sync with every crate and dependency | `workspace.dsl` models Kafka and the Valkey Cluster as external systems (lines 8 and 11) | update only if a crate or a dependency is added (flags) |
| Network | gateway-only ingress, egress by destination class (S7.3, epics:1748) | `networkPolicy.ingress.gateway` (`values.yaml:233-242`) and egress rules for Kafka, Valkey and DNS | The Valkey namespace selector changes with the platform; the egress stays on port 6379 only (`values.yaml:86`) |
| Callers of the old chart | none after the move | `.github/workflows/publish.yml:147`, `.github/workflows/helm.yml:45` and `tests/CLI/bats/make_helm_chart.bats:19` name `deploy/helm/notification-service` | G11: workflow and Bats edits are maintainer-only |

## Org platform contracts the service must meet

| Contract                | Statement                                                                                                                                                                                                  | Org reference                                                                                                |
| ----------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| Library chart           | A thin chart on `vilna-service`; a Rollout with `maxUnavailable: 0`, Service, HPA, PDB, hostname spread, three probes, `preStop`, a longer grace                                                           | S7.2 epics:1730; S17.4 epics:3975; strategy 4.2                                                              |
| Admission               | A render passes the admission fixtures for test and prod; a render with `:latest` is denied                                                                                                                | S7.11 epics:1896                                                                                             |
| Canary shape            | Canary 25, 50, 100 by replica ratio with analysis between steps; Gateway API plugin only for edge-routed sites                                                                                             | S17.5 epics:3992; strategy:271, :779, :1246                                                                  |
| Analysis                | `error-rate`, `latency-p95` and `restarts` templates over standard recording rules, with a minimum traffic                                                                                                 | S7.4 epics:1766; S8.9 epics:2106 (good, bad, no data)                                                        |
| Kafka declaration       | Topic `notifications` (1 partition; RF 3 and min ISR 2 in prod, RF 1 in test), SCRAM user, ACLs; idempotent Job; a foreign ACL only if listed in `platform/kafka-grants.yaml`                              | S17.3 epics:3957; S7.6 epics:1800; strategy:412                                                              |
| Valkey                  | One ACL user per service and a key prefix; TLS and AUTH; a loss of Valkey must not stop serving; the history rebuilds from Kafka                                                                           | S5.1 epics:1443; S5.5 epics:1513; S36.42 epics:7437                                                          |
| SSE                     | A heartbeat below the Cloudflare read timeout (100 s on Free) and below every idle timeout on the path; a client stays connected across two heartbeats; a heartbeat of 100 s or more fails the chart test  | FR-25 prd:119; S17.7 epics:4026; S26.2 epics:5299                                                            |
| Shadow canary           | Before any user weight, a shadow run on the canary pod through a token-guarded path; a failed shadow aborts; in prod a failure follows FR-47                                                               | FR-94 prd:419; S37.6 epics:7704; S37.7 epics:7740; S37.8 epics:7766                                          |
| Flags and experiments   | OpenFeature with OFREP against the GO Feature Flag relay; definitions in `deploy/flags/{test,prod}.yaml`; code default off; experiment block checked by `flags-lint`; a kill takes effect within 2 minutes | architecture:358-359; ADR-14 architecture:676; ADR-39 architecture:877; S37.10 epics:7819; S37.13 epics:7898 |
| QA hooks                | Synthetic tenants, a marker the service honours, findings opened by a reusable workflow                                                                                                                    | ADR-40 architecture:885; S37.16 epics:7991; S37.17 epics:8021                                                |
| Verification            | The suite runs through `deployed-verify.yml` on hosted runners, with a minimal smoke Job in the cluster and a dashboard                                                                                    | S17.10 epics:4077; S37.3 epics:7602                                                                          |
| Route and promotion     | The route Job registers the route as the last canary step; promotion by ref after the e2e (issue #25) is green                                                                                             | S17.8 epics:4043; S7.7 epics:1827                                                                            |
| Rehearsal               | A human-only rehearsal on prod: abort, reset, block, hold, in bootstrap-infrastructure                                                                                                                     | S17.9 epics:4060                                                                                             |
| Coordination            | A recorded handshake with the owning session before any pull request                                                                                                                                       | S17.1 epics:3923                                                                                             |
| Protected configuration | An ignore rule for `deploy/chart/templates/**` is added by a maintainer with the approval label                                                                                                            | S17.2 epics:3940                                                                                             |

## Technical research questions

### Q1. Which Argo Rollouts fields does a basic canary use?

**Answer.** A basic canary has no `trafficRouting`. It uses these fields, and only these:

| Field                               | Meaning without `trafficRouting`                                                                                                                                                         | Source                         |
| ----------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------ |
| `steps[].setWeight`                 | a best-effort ratio of whole pods; the new ReplicaSet gets about that share of the replicas                                                                                              | Argo Rollouts canary page      |
| `steps[].pause`, `steps[].analysis` | hold for a duration or until a run ends                                                                                                                                                  | same                           |
| `maxSurge`, `maxUnavailable`        | "basic-canary desired replica math when `trafficRouting` is not set"; defaults 25% on the canary page and 1 in the specification page; `maxUnavailable` cannot be 0 when `maxSurge` is 0 | canary and specification pages |
| `minReadySeconds`                   | a new pod must stay ready this long before it counts as available; default 0                                                                                                             | specification page             |
| `canaryService`                     | "a Service that the controller will update to select canary pods"                                                                                                                        | specification page             |

Fields that do not apply: `setCanaryScale` ("only available when using the canary strategy with a traffic router"), its option `matchTrafficWeight`, `setHeaderRoute`, `abortScaleDownDelaySeconds` and `scaleDownDelaySeconds` ("ignored with basic, replica-weighted canary without traffic routing").
`stableService` is documented as required for traffic routing; the controller rewrites its selector to the stable pods, so declaring it would take the stable pods away from the shared Service.

**Consequence for this service.** The org text of S17.5 says "slow scale-down" and FR-94 uses `setCanaryScale`, `setHeaderRoute` and `setWeight` 5, 25, 50; none of the three is available without a traffic router.
The pace is therefore set by `maxSurge: 1`, `maxUnavailable: 0`, `minReadySeconds: 30` and a pause of 90 s after steps 25 and 50 (longer than the 60 s termination budget at `docs/operations.md:184-190` plus endpoint propagation).
The gateway route targets the plain chart Service, which selects the pods of both ReplicaSets; only `canaryService` is declared, for the shadow path of S37.8.
With 2 replicas in prod, step 25 runs one canary pod beside two stable pods (about 1/3 of the pods) and step 50 one beside one; with 1 replica in test, both steps run one canary beside one stable. The shares are by pod and by new connection, not by request weight.
The first step therefore carries user connections at once; the guarantee before users rests on the test run (decision D9 of `architecture.md`, finding F5).

**Why this is retained.** Four earlier reviews settled these values and no evidence found here contradicts them. The Argo documentation confirms every field named. The exact values are to be confirmed against the pinned Rollouts version by the render test and the kind run of story 17.8.

### Q2. Does SSE survive Cloudflare Tunnel, and what must the path guarantee?

**Answer.** Yes, if no hop is silent for longer than its idle timeout and no hop buffers. Evidence:

- Cloudflare documents the proxy read timeout as 125 s (error 524) and the proxy idle timeout as 900 s; only the read timeout is configurable, and only for Enterprise zones (Cloudflare "Connection limits" and error 524 pages). Community reports and the org text (FR-25, prd:119) give 100 s on Free. The two figures differ; the plan uses the smaller one.
  The service heartbeat of 15 s (`values.yaml:144-149`, `docs/operations.md:184-190`) is below both by a factor of at least six.
- A comment frame every `STREAM_KEEP_ALIVE` resets every read timer; two heartbeats (30 s) are well inside any of the figures above. The org check S26.2 (epics:5299) proves the edge keeps a stream across two heartbeats and drops it when the idle timeout is below the heartbeat.
- Buffering is the other failure. The service sends `cache-control: no-cache` and `x-accel-buffering: no` (`crates/notification/event-stream/application/src/http/handler.rs:45`, `:238-239` (OpenAPI declaration); `docs/streaming-protocol.md:114`); Cloudflare does not cache `text/event-stream` responses without a cache rule, and the shadow host adds `Cache-Control: no-store` (S37.8, epics:7766).
- Reconnect is already built: a browser `EventSource` sends `Last-Event-ID` by itself (`docs/streaming-protocol.md:72`) and the catch-up of #18 fills the gap.
  On SIGTERM the listener closes within about 10 ms (`docs/operations.md:157`) after the preStop sleep that covers the gateway's endpoint lag (`:188`); the hub waits at most 2 s for streams (`:159`), and a stalled SSE client can hold the drain up to `STREAM_KEEP_ALIVE` (`:177`).

**What remains.** No test proves the tunnel path end to end (G8). Story 17.14 runs a k6 or Playwright SSE client across two heartbeats through the edge and 17.15 drops the connection at a canary step and checks resumption. The chart schema rejects a keep-alive of 100 s or more (FR-25).
Whether `cloudflared` has its own idle setting that matters for SSE was not confirmed by official text; the check is S26.2 and story 17.14, and the result is recorded as pending until they run.

### Q3. How does the redis cluster client take a custom TLS root?

**Answer.** The workspace uses `redis` 1.8.3 with `cluster-async`, `tokio-comp`, `tokio-rustls-comp` and `script` (`Cargo.toml:73-78`).
In redis 1.8.4, `ClusterClientBuilder` has `certs(TlsCertificates)` behind `tls-rustls`: it takes PEM byte streams (a root certificate, and optionally a client certificate and key), "requires that connections be TLS-secured", checks them during `build()`, and falls back to system roots when no root is given (docs.rs, `redis::cluster::ClusterClientBuilder`).
`tls(TlsMode)` and `danger_accept_invalid_hostnames` exist; the second is never used.

**Evidence in the repository.**

- The client is built once, without I/O, in `ValkeyLink::new` (`crates/notification/history/infrastructure/src/valkey/link.rs:314`), from seeds whose scheme must be uniform (`link.rs:276`). It sets timeouts only and no certificate.
- `docs/environment.md:17` documents `rediss://` as "TLS with the platform roots".
- Kafka already reads its CA file at every connection (ADR 0026, `KAFKA_TLS_CA_FILE`), which is the model for a rotating CA.

**Consequence.** The platform issues Valkey certificates from its own CA (S36.42, epics:7437), so a `VALKEY_TLS_CA_FILE` setting is needed. Because the certificates are consumed at `build()`, a changed file takes effect only on a rebuilt client; the choice between a rebuild on file change and a restart on rotation is the spike of story 17.7.
`tokio-rustls-comp` should already enable `tls-rustls`; that implication is to be confirmed by compiling a test that calls `certs`, because a missing feature is a protected change (`deny.toml` and `architecture.toml`) that a maintainer applies.
Two more points belong to the same spike: the ACL user of the service must allow the scripting commands (the history runs Lua scripts, feature `script`) and the cluster-discovery commands the client issues, and a one-shard topology with a replica must be tested because the docs ask for three masters (`docs/operations.md`, section on the Valkey cluster).
The ACL command set was not verified here; it is recorded as an assumption (A5).

### Q4. What does the Kafka provisioning Job need from this repository?

**Answer.** A declaration, not a manifest. The org Job renders from `kafka.topics`, `kafka.users` and `kafka.acls` in the chart values (S7.6, epics:1800), is idempotent, never deletes, and enforces the owning-service prefix on topics and users it creates (architecture:293). For this service the declaration is:

| Resource                                                                             | Operations            | Why                                                                                                                                  | Evidence                                                               |
| ------------------------------------------------------------------------------------ | --------------------- | ------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------- |
| Topic `notifications`, 1 partition; RF 3 and min ISR 2 in prod, RF 1 in test; 7 days | create                | ADR 0015 (one partition); the node stays `starting` until the topic exists with one partition (`deploy/strimzi/kafkatopic.yaml:4-5`) | S17.3 epics:3957                                                       |
| Topic `notifications`                                                                | Read, Write, Describe | the tail reads; the unread-count publisher writes (ADR 0030)                                                                         | `docs/adr/0030-notification-history-is-stored-in-valkey-cluster.md:27` |
| Group `notification-history`                                                         | Read                  | the history consumer joins this group (`HISTORY_CONSUMER_GROUP`, `docs/environment.md:48`)                                           | `docs/deployment.md:49`                                                |
| Topic `iam.events.v1`                                                                | Read, Describe        | the IAM tail assigns the partition by hand, so no group                                                                              | `docs/deployment.md:45`; S7.6 already lists the entry (epics:1812)     |

**Gaps and cautions.**

- Today's `kafkauser.yaml` has neither Write on `notifications` nor Read on the group (G3). The plan fixes the declaration, not the Strimzi file, which is kept as an optional example.
- S7.6 fails a topic or user "named without the service prefix", and the strategy grandfathers `notifications` (strategy:412) without saying how the template exempts it. This is conflict C3 below. The plan assumes the platform adds an explicit exemption list or a topic-name override; story 17.3 records the answer before it renders a chart.
- Whether the unread-count publisher is idempotent is not stated in the code or ADR 0030 ("best effort, latest value wins"). If it is, the user needs `IdempotentWrite` on the cluster; assumed not (A4).
- The Job's second run must make no change (S17.3 criterion); the kind test of the story runs it twice.

### Q5. How does GO Feature Flag fit a Rust service?

**Answer.** Through OpenFeature and the OFREP protocol, against the relay proxy in the `flags` namespace.

- Org design: the relay serves OFREP evaluation, reads definitions with the `github` retriever (poll about 60 s), definitions live in `deploy/flags/{test,prod}.yaml` of each service repository, changes only by pull request, `flags-lint` is required, the code default is off.
  A kill by dispatch of `flag-kill.yml` takes effect within 2 minutes because the relay polls at most every 30 s (architecture:358-359;
  ADR-14 architecture:676; ADR-39 architecture:877; NFR-36).
- External: the project README lists the `github` retriever and a polling interval, and lists an OFREP provider for Rust, so a Rust client is possible without a bespoke protocol (GO Feature Flag project pages; the exact OFREP request format was not available from the pages reached and is a spike item).
  The relay does not map request headers into the evaluation context or check tokens (ADR-39), so the forced-variant header is handled by the gateway and the relay (FR-100), not by this service.
- Repository: no OpenFeature client, no flag definitions and no kill switch exist (G6). `[workspace.dependencies]` has no flag crate (`Cargo.toml`). One new crate is needed, which requires an admission in `architecture.toml` and `deny.toml`, both protected; a maintainer applies it under the label.
- Design that fits the layers: a flag port (a trait) in the application layer, an OFREP adapter in the infrastructure layer, a code default that is the safe state, a bounded evaluation timeout, and a fall back to the default when the relay is unreachable. A relay outage must never stop delivery.
- Two flags are planned: a kill switch for the history routes and the first experiment, the stream keep-alive interval (control 15 s, variant 10 s). The variant must stay below the control and below `SHUTDOWN_GRACE_PERIOD` because `STREAM_KEEP_ALIVE` is also the stalled-send bound and a term of the termination budget (`docs/operations.md:184-190`).
  Today the value is one process-wide setting (`crates/notification/event-stream/application/src/http.rs:38-39`), so a per-connection value is new code.
- ADR-39 requires the experiment block (owner, hypothesis, metrics, guardrails, control, start and maximum duration), a non-control share of at most 5 percent without a signed availability record (S37.10, epics:7819), and an exported evaluation event.

### Q6. How does the shadow path reach a canary pod behind the gateway?

**Answer.** Through the gateway, never through an edge route.

- The org shadow design has three parts: an edge header route managed by the Rollouts plugin (FR-94, S37.6), a chart-owned fallback route (S37.7), and, for services behind `api.<domain>`, a proxied tunnel host `shadow-api.<domain>` plus a guard in api-gateway-service that validates the shadow token and routes to the upstream service's canary Service (S37.8, epics:7766-7792).
- This service is reached only through api-gateway-service: its NetworkPolicy admits the gateway pods and the scraper only (`deploy/helm/notification-service/values.yaml:233-242`), and the gateway authorizes subscriptions with IAM (ADR 0025). An HTTPRoute from the edge to the canary Service would bypass the gateway and IAM, so it is not used.
- The shadow suite reaches the canary pod through `canaryService`; the gateway guard of S37.8 sends a request with a valid token to it. The service sees an ordinary request and never reads the token. If the capability check (S37.1, epics:7526) shows the guard lacks a feature, the fallback is a gateway-side rule (the plan's XR-9), not an edge route.
- The suite is the repository's e2e scenarios tagged for the target; the org suite of issue #25 stays the cross-service gate (`docs/org-e2e.md`, ADR 0033). In prod it uses profile `prod`: read-only specs tagged `@prod-safe` and synthetic recipients only (S37.6 criterion, epics:7704).
- Honest limit: with a replica-ratio canary the ready canary pod receives its share of new connections at once, because it sits behind the shared Service. The pre-user guarantee is the test namespace plus the statuses `deploy/test`, `deploy/verify` and the e2e of the same digest, which gate promotion by ref.

## Risks and assumptions

### Risks

| Id  | Risk                                                                                          | Mitigation                                                                                                                                      |
| --- | --------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| R1  | Two sessions touch the repository                                                             | Story 17.1 first; no story starts without the recorded acknowledgement; notification-service pull requests of the other session are not touched |
| R2  | Strimzi objects against the platform Kafka (issue text against ADR-6)                         | The Job is the platform path; `deploy/strimzi/` is an optional example; the connection settings of #19 stay valid                               |
| R3  | A one-shard Valkey has no election; a lost primary needs the scripted promotion               | History answers 503 meanwhile and delivery is unaffected (ADR 0030); the loss drill S5.5 repeats with the real service                          |
| R4  | The org plan conflicts with itself on the canary                                              | See C1 and F16                                                                                                                                  |
| R5  | Long-lived streams outlive a canary step                                                      | Drain order and reconnect with `Last-Event-ID`; story 17.15                                                                                     |
| R6  | The 100 MB `maxmemory` of `valkey-history` holds few active owners if notifications are large | `noeviction` plus an alert at 80 percent; measured in 17.13; the lever is a platform values change within the fixed-price nodes                 |
| R7  | The estimate grows from 22 to 30 engineer-days                                                | Recorded in `implementation-readiness.md`                                                                                                       |
| R8  | The CA of Valkey rotates and the client was built once                                        | Spike in 17.7: rebuild on change or restart on rotation                                                                                         |
| R9  | The new flag client crate fails the admission of the protected architecture gate              | A maintainer applies it under the label; the flag code default keeps the service correct without the relay                                      |
| R10 | The first canary step carries user connections                                                | Test-run gate before promotion; analysis step holds step 50; F5                                                                                 |
| R11 | The Valkey ACL user lacks scripting or cluster commands                                       | Spike 17.7; kind test with an ACL user                                                                                                          |

### Assumptions

- A1. The org plan wins wherever the issue text or the task text differs from it.
- A2. The canary is a basic replica-ratio canary at 25, 50 and 100 with a `canaryService` (C1).
- A3. The history store is the platform `valkey-history`; this repository deploys no Valkey.
- A4. The unread-count publisher is not idempotent (best effort, latest value wins).
- A5. The Valkey ACL needs the scripting commands and the cluster-slot discovery; to be verified by the kind test.
- A6. The first experiment is the stream keep-alive interval.
- A7. The seeded fault for rehearsal and verification is the values-only `MAX_SUBSCRIBERS` of 1. The hub rejects only at the limit, so the first stream of a pod is admitted and the second is refused: every check that must see the fault opens two concurrent streams on one pod.
- A8. The ADR for the move is number 0034.
- A9. Cloudflare Free allows at most 100 s between bytes on a proxied response; the official page says 125 s, and the plan keeps the lower figure.

## Conflicts and gaps in the org plan

| Id       | Conflict                                                                                                                                                                                  | Where              | Resolution in this plan                                                                                            |
| -------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------ | ------------------------------------------------------------------------------------------------------------------ |
| C1 (F16) | Org text (strategy:271, :779, :1246; epics:3992) decides a replica-ratio canary behind the gateway; FR-94 and S37.6 (prd:419; epics:7704) require `trafficRouting` steps for every canary | org plan           | Follow the strategy and S17.5; shadow through the S37.8 guard; ask the owner to amend FR-94 and S37.6              |
| C2       | The chart of S37.6 and S37.7 fails its schema test when "neither the plugin feature nor the fallback" is selected (epics:7704, :7740). A service with no edge route has neither           | org plan           | A third values choice in the library chart, for example a gateway-guard mode, with its own test; XR-10 asks for it |
| C3       | S7.6 fails a topic or user without the service prefix (epics:1800) while `notifications` is grandfathered (strategy:412) and S17.3 lists Write on it                                      | org plan           | An exemption in the template or the grants file; recorded in 17.3                                                  |
| C4       | S17.5 asks for "slow scale-down", which Rollouts gives through `scaleDownDelaySeconds` only with a traffic router (specification page)                                                    | org plan           | Pace by `maxUnavailable: 0`, `maxSurge: 1`, `minReadySeconds` and pauses (Q1)                                      |
| C5       | FR-25 states a 100 s read timeout on Free; Cloudflare documents 125 s (connection-limits page)                                                                                            | org plan           | Keep 100 s as the bound; the schema rejects a keep-alive of 100 s or more                                          |
| C6       | S17.3 gives the service Write on `notifications`; ADR 0013 and 0014 said the service writes nothing, and `docs/deployment.md:49` leaves the group ACL as a follow-up                      | org plan and repo  | ADR 0030 settles it; 17.3 grants Write and the group Read                                                          |
| C7       | The org text says `valkey-history` is one shard; the docs ask for three masters and `cluster-require-full-coverage no`                                                                    | org plan and repo  | The one-shard topology is added to the docs and tested (17.7)                                                      |
| C8       | The issue #53 text names Strimzi-era files; the org plan runs no operator                                                                                                                 | issue and org plan | The Job; the issue owner corrects the text in 17.1                                                                 |

## Open questions answered with the recommended option

1. Strimzi objects or the provision Job? The Job; `deploy/strimzi/` stays optional.
2. Eviction policy for `valkey-history`? `noeviction` with an alert at 80 percent of `maxmemory`; an evicted tombstone would bring a deleted notification back.
3. First experiment? The keep-alive interval, guarded by an upper bound.
4. Shadow path for a service behind the gateway? The S37.8 guard feature, with a gateway-side fallback (XR-9) and no edge route.
5. Follow the strategy where FR-94 differs? Yes (C1).
6. Does the Valkey CA need code? Yes, `VALKEY_TLS_CA_FILE`; the rotation behaviour is decided by a spike.

## Recommendations

1. Start with the handshake (17.1) and the maintainer lint rule (17.2) in parallel with the stack-free work: the Kafka declaration (17.3) and the thin chart (17.4).
2. Ask the org plan owner for three amendments: the FR-94 exception (C1), the third chart mode (C2) and the topic-prefix exemption (C3).
3. Run the Valkey TLS and ACL spike before the chart's values are frozen.
4. Keep every cluster claim marked pending until a run on the platform exists.
