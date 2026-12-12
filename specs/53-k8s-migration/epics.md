---
stepsCompleted: [autonomous-create-epics-stories, review-round-1]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/53
  - specs/53-k8s-migration/prd.md
  - specs/53-k8s-migration/architecture.md
date: 2026-12-12
author: bmad-autonomous-planning (create-epics-stories stage, plan iteration 1)
---

# Epics and Stories: the Kubernetes migration of notification-service (issue #53, epic E17)

This file cuts `architecture.md` into stories and adds no component. `NS-FR-<n>` and `NS-NFR-<n>` are the requirements of `prd.md`; `D<n>` and `XR-<n>` are the decisions and cross-repository dependencies of `architecture.md`; `S<n>.<m>` is a story of the org plan in bootstrap-infrastructure.
The org epic E17 has the stories S17.1 to S17.10. Here the story `17.n` is the org story `S17.n` with its scope unchanged. A story `17.<n><letter>` is a split of `S17.<n>` and says so on its first line.
The estimate is 30 engineer-days against 22 in the org plan; the added 8 days are the Valkey TLS trust (17.4d), the Valkey wiring (17.4c), the shadow step (17.5b), the flags (17.5c) and the synthetic recipients (17.10c), each derived from an org requirement (FR-92, FR-34, FR-94, FR-43, FR-102).

**How the stories run.** A story is ready when the stories of its `Depends on` line are done and the handshake of 17.1 is recorded. Pull requests are finished one at a time. Each story is committed on its own through the hooks as `type(#53): story 17.n title`.

**Rules for every story.**

- Every story carries its own tests: both sides of every bound, every error branch asserted, paused time wherever a timer is involved; no story leaves a stub behind.
- No `#[allow]`, coverage or mutation exclusion, lowered bar or protected edit. A story that needs a protected file, a workflow, `CODEOWNERS`, `AGENTS.md`, `CLAUDE.md` or `.claude/**` stops with an escalation that names the file and line and says it needs the label `approved-config-change` or a maintainer. The stories marked human-only are done by a maintainer.
- A story that changes a contract regenerates the snapshots and `workspace.dsl` in the same commit; a story that adds a make target adds its row to `docs/make-targets-service.md`.
- A story never logs, reports or uploads a token, a key, a SCRAM password, a Valkey URL, a user id outside its scenario or message data (NS-NFR-7).
- A criterion that needs the cluster ends with `[cluster]`; every other criterion is proved by render, unit tests, a linter or a document check on GitHub CI. A dependency that is not done leaves its `[cluster]` criterion pending, never faked.

**Order.** 17.1 first. Then 17.2, 17.3 and 17.4d (prepared in parallel, merged one pull request at a time), 17.4a (adds the new chart and keeps the old one), 17.4c, 17.4b (a maintainer updates the workflow and Bats references and removes the old chart), 17.5a, 17.10a, 17.5b, 17.5c, 17.6a, 17.6b, 17.7a, 17.7b, 17.8a, 17.10b, 17.10c, 17.8b, and 17.9 last.

## Epic 17: Move notification-service onto the library chart and Rollouts

**Goal:** Move the pilot service onto `vilna-service`, declare its topic, Kafka user and Valkey history store, convert it to a canary Rollout with a shadow end-to-end step, prove zero-downtime restarts and capacity, keep SSE alive through the tunnel, and promote it by git.

### Story 17.1: Coordination with the owning session

**Org story:** S17.1 · **Repository:** notification-service · **Estimate:** 1 day · **Human-only:** yes (coordination with the owning session and the owner's go-ahead)

As a product owner, I want a recorded handshake with the session that owns notification-service pull requests, so that no change collides with that session's work.

**Acceptance Criteria:**

- **Given** this bundle, **When** it is shared with the owning session, **Then** the session acknowledges in writing which pull requests it keeps (#35 and #36) and which work it hands over (the stories 17.2 to 17.10)
- **Given** no acknowledgement, **When** a pull request for a story of this bundle is about to open, **Then** it is not opened
- **Given** issue #53, **When** the handshake is recorded, **Then** the issue body is corrected by its owner to the org text (S17.10 added, the prod replication factor 3 and min ISR 2, the dependency on E36) and #23 and #26 are linked as absorbed

**Verification:** a recorded message exchange; no make target.

**Depends on:** none

**Traces:** NS-FR-1, NS-NFR-5 (FR-56, NFR-17)

### Story 17.2: Protected lint-rule change for chart templates

**Org story:** S17.2 · **Repository:** notification-service · **Estimate:** 1 day · **Human-only:** yes (protected configuration that only a maintainer edits)

As a maintainer, I want one ignore rule for `deploy/chart/templates/**` in the protected linter configuration (`.yamllint.yml` and `.prettierignore`), so that templates can be named `*.yaml`.

**Acceptance Criteria:**

- **Given** the rule pull request, **When** a maintainer adds the label `approved-config-change`, **Then** it merges and `make lint-repo` passes on a template that holds Go-template text
- **Given** an agent that is asked to edit the protected configuration, **When** it is attempted, **Then** it is escalated to a maintainer and not edited
- **Given** the rule, **When** it is read, **Then** it names only `deploy/chart/templates/**` and no other path

**Verification:** `make lint-repo` and `make validate-invariants` on the pull request; the label on the pull request.

**Depends on:** 17.1

**Traces:** NS-FR-2, NS-NFR-5 (FR-43, NFR-17)

### Story 17.3: Topic `notifications` and the Kafka user

**Org story:** S17.3 · **Repository:** notification-service · **Estimate:** 2 days · **Human-only:** no

As a service developer, I want the topic `notifications` and the SCRAM user declared in the chart values with exactly the grants ADR 0030 needs, so that the service has the access it needs and no more.

**Acceptance Criteria:**

- **Given** the values for prod, **When** rendered, **Then** the topic has 1 partition, replication factor 3, min ISR 2 and 7 days of retention, and the test values have replication factor 1
- **Given** the declared user, **When** rendered, **Then** its ACLs are exactly Read and Describe on `iam.events.v1`, Read on the group `notification-history` and Read, Write and Describe on `notifications`, and no wildcard
- **Given** the grants fixture, **When** the ACL on `iam.events.v1` is rendered, **Then** it passes only because the entry for consumer `notification-service` exists in `platform/kafka-grants.yaml`
- **Given** a declaration of a Write on a foreign topic, **When** rendered, **Then** it fails
- **Given** the provision Job, **When** it runs twice, **Then** the second run changes nothing [cluster]
- **Given** the user, **When** it writes to a topic outside the service prefix, **Then** it is denied [cluster]
- **Given** the unread-count publisher, **When** the story ends, **Then** the record says whether it is idempotent and `IdempotentWrite` is declared only if it is
- **Given** `deploy/strimzi/`, **When** the story ends, **Then** its README says it is an optional example and not the platform path, and `docs/deployment.md` says the same

**Verification:** `make validate-helm-chart`, `make docs-check`, `make lint-repo`; kind run of the provision Job twice.

**Depends on:** 17.1, S7.6, S27.4

**Traces:** NS-FR-3, NS-NFR-4 (FR-56, FR-31, NFR-15)

### Story 17.4a: Chart on `vilna-service` (split of S17.4)

**Org story:** S17.4 (split) · **Repository:** notification-service · **Estimate:** 2 days · **Human-only:** no

As a service developer, I want the chart moved to `deploy/chart/` as a thin chart on the library chart with the three values files, `release.yaml` and a Tilt fragment, so that the pilot proves the library chart.

**Acceptance Criteria:**

- **Given** the chart, **When** `helm template` runs for test and prod, **Then** it renders and passes the admission fixtures (digest-pinned image, non-root, read-only root filesystem, resource requests)
- **Given** `deploy/chart/templates/`, **When** CI runs, **Then** it fails if a `*.yaml.txt` file remains or a template is thick (more than the include and declared extras)
- **Given** the old `deploy/helm/notification-service`, **When** the story ends, **Then** it is still there and unchanged, so the workflows and the protected Bats file that name it stay green, and every invariant of its tests (probes, preStop, grace budget, PDB, NetworkPolicy to the gateway only) is a test of the new chart
- **Given** the rendered manifests, **When** searched, **Then** no name starts with `AWS_` and no rate-limit setting exists
- **Given** `values-prod.yaml`, **When** rendered, **Then** it has 2 replicas, a PDB, hostname spread and the 60 s termination budget, and `values-test.yaml` has 1 replica
- **Given** a `lifecycle.streamKeepAliveSeconds` of 100 or more, **When** the schema runs, **Then** it fails
- **Given** `release.yaml`, **When** read, **Then** it is the placeholder the org App rewrites and no agent step writes it
- **Given** `make docs-check`, **When** it runs, **Then** every path cited in the documents exists
- **Given** the move, **When** it is documented, **Then** ADR 0034 records it, states which parts of ADR 0028 it supersedes, and the row of the ADR list is added

**Verification:** `make validate-helm-chart`, `make lint-repo`, `make docs-check`, `make validate-architecture-model`.

**Depends on:** 17.2, S7.11, S12.4

**Traces:** NS-FR-7, NS-FR-21, NS-FR-22, NS-NFR-9, NS-NFR-11, NS-NFR-13 (FR-56, FR-43, FR-41, FR-45)

### Story 17.4b: Path moves in workflows and protected tests (split of S17.4)

**Org story:** S17.4 (split) · **Repository:** notification-service · **Estimate:** 0.5 day · **Human-only:** yes (workflows and `tests/CLI/bats/` are never edited by an agent)

As a maintainer, I want the workflows and protected Bats files to name the new chart path, the old chart removed and the publish workflow to call the org reusable one, so that the image and the chart are signed and pinned by digest from the new layout.

**Acceptance Criteria:**

- **Given** `.github/workflows/helm.yml` (line 45), `.github/workflows/publish.yml` (line 147) and `tests/CLI/bats/make_helm_chart.bats` (line 19), **When** the maintainer's pull request merges, **Then** none of them names `deploy/helm/notification-service` and `make validate-helm-chart` passes in CI
- **Given** the same pull request, **When** it merges, **Then** `deploy/helm/notification-service` no longer exists, only `deploy/chart/` remains, and no file of the repository still cites the old path
- **Given** the publish job, **When** it runs on a release, **Then** it calls the org reusable workflow and the image and chart verify by digest with the approved identity [cluster]
- **Given** an agent session, **When** it finds a workflow line that needs a change, **Then** it escalates the line to the maintainer and does not edit it
- **Given** the label rule, **When** the pull request touches protected files, **Then** it carries `approved-config-change`

**Verification:** `make validate-helm-chart`, `make bats`, `make validate-invariants` on the maintainer's pull request.

**Depends on:** 17.4a, 17.1

**Traces:** NS-FR-8, NS-NFR-5 (FR-56, FR-45)

### Story 17.4c: Valkey history wiring (split of S17.4)

**Org story:** S17.4 (split) · **Repository:** notification-service · **Estimate:** 1 day · **Human-only:** no

As a service developer, I want the chart to connect the service to the platform `valkey-history` with its own ACL user and TLS, so that the history works on the platform and touches nothing else.

**Acceptance Criteria:**

- **Given** `history.enabled`, **When** rendered, **Then** `VALKEY_URLS` comes from a sealed Secret by `secretKeyRef`, never from a value or the ConfigMap, and the CA is mounted as a directory
- **Given** the NetworkPolicy, **When** rendered, **Then** egress to the Valkey namespace is open on the client port 6379 for the primary and the replica pods only, and port 16379 (the cluster bus between Valkey nodes) is not opened
- **Given** the platform ACL test (S27.4 style), **When** the service user touches a key outside `nh:*`, runs `FLUSHALL`, `KEYS` or `SCAN`, **Then** each command is denied [cluster]
- **Given** the service user, **When** it runs the ingest, read, mark, delete and prune scripts, discovers the cluster topology and pings, **Then** each succeeds [cluster]
- **Given** `valkey-history` in prod, **When** the primary pod is stopped, **Then** delivery and readiness continue, history routes answer 503, and after the scripted promotion the history consumer resumes without loss [cluster]
- **Given** the sizing, **When** the story ends, **Then** `docs/operations.md` states `maxmemory` 100 MB, the policy `noeviction`, the alert at 80 percent and the one-shard topology with a replica

**Verification:** `make validate-helm-chart`, `make docs-check`; kind run against the platform Valkey fixture.

**Depends on:** 17.4a, S5.1, S36.42

**Traces:** NS-FR-4, NS-FR-6, NS-FR-21, NS-NFR-3, NS-NFR-4 (FR-34, FR-92, NFR-15)

### Story 17.4d: Valkey CA trust and one-shard compatibility (split of S17.4)

**Org story:** S17.4 (split) · **Repository:** notification-service · **Estimate:** 1.5 days · **Human-only:** no (a new crate feature, if the spike needs one, is escalated under the label)

As a service developer, I want `VALKEY_TLS_CA_FILE` and a tested one-shard topology, so that the service verifies a private Valkey CA and works against the platform store.

**Acceptance Criteria:**

- **Given** `rediss://` seeds and `VALKEY_TLS_CA_FILE` naming a PEM file, **When** the service connects, **Then** it verifies the server against that file and not against the public roots
- **Given** the variable with `redis://` seeds or an unreadable or empty file, **When** the service starts, **Then** it exits with status 2 and an `invalid configuration` line that never prints the path content or a URL
- **Given** the file is replaced, **When** the next connection opens or the client is rebuilt after the change is detected, **Then** the new CA is used without a restart; the spike decides which of the two, because the redis cluster client takes its certificates when it is built
- **Given** a test cluster with one primary and one replica, **When** the history scripts and the consumer run, **Then** every owner key lands on the one shard and no `CROSSSLOT` or `MOVED` error occurs
- **Given** the primary is stopped, **When** a history operation runs, **Then** it answers the 503 problem within `VALKEY_COMMAND_TIMEOUT`, delivery continues and `GET /api/health` stays 200
- **Given** the redis crate, **When** a feature or dependency is needed, **Then** the story stops with an escalation for `architecture.toml` or `deny.toml` under the label and builds on the maintainer's change
- **Given** the change, **When** documents are read, **Then** `docs/environment.md`, `docs/operations.md` and `workspace.dsl` describe it and `make docs-check` passes

**Verification:** `make unit-tests`, `make integration-tests`, `make architecture`, `make tests-with-coverage`, `make mutation-tests-diff`, `make docs-check`, `make validate-architecture-model`.

**Depends on:** 17.1, S36.42

**Traces:** NS-FR-5, NS-NFR-8, NS-NFR-12 (FR-92, FR-34)

### Story 17.5a: Canary Rollout (split of S17.5)

**Org story:** S17.5 (split) · **Repository:** notification-service · **Estimate:** 3 days · **Human-only:** no

As an SRE, I want the Deployment converted to a Rollout with a replica-ratio canary at 25, 50 and 100, analysis between steps, slow scale-down and a 60 second preStop and grace budget, so that releases are safe and reversible.

Org S17.5, FR-56 and the strategy (line 271) decide a replica-ratio canary behind the gateway; FR-94 and S37.6 prescribe `trafficRouting` with 5, 25, 50 and 100, which cannot reach a service behind the gateway. This story follows the strategy (D8, finding F16).

**Acceptance Criteria:**

- **Given** the prod values, **When** rendered, **Then** the Rollout has `setWeight` 25, 50 and 100 with an `analysis` step after the first two, a `pause` of 90 s after steps 25 and 50, `maxSurge` 1, `maxUnavailable` 0, `minReadySeconds` 30, a `canaryService` and no `stableService`, and no `trafficRouting`, `setCanaryScale`, `matchTrafficWeight` or `scaleDownDelaySeconds`
- **Given** the rendered Services, **When** checked, **Then** the Service that the route file targets is neither the canary Service nor a stable Service, is not managed by Argo, and selects the pods of both ReplicaSets
- **Given** the termination values, **When** rendered, **Then** the grace period is preStop plus shutdown grace plus keep-alive plus margin (60 s) and the schema fails if it is not larger than the first three
- **Given** two replicas, **When** the steps 25, 50 and 100 run, **Then** the canary has 1, 1 and 2 pods next to 2, 1 and 0 stable pods (about 1/3 and then 1/2 of the pods at steps 25 and 50), and `docs/deployment.md` records these shares and that the pod count rounds up
- **Given** a good revision, **When** promoted in test, **Then** all steps pass [cluster]
- **Given** a bad revision (error ratio above the rollback trigger), **When** analysed, **Then** the run fails and the Rollout aborts to the stable ReplicaSet [cluster]
- **Given** no data or too little traffic, **When** analysed, **Then** the run is inconclusive, pauses and never promotes [cluster]
- **Given** the HPA, **When** rendered, **Then** it targets the Rollout and its bounds keep `maxSurge` and the PDB valid

**Verification:** `make validate-helm-chart`, `make docs-check`; kind run with a good and a bad revision.

**Depends on:** 17.4a, S8.9

**Traces:** NS-FR-9, NS-NFR-1 (FR-56, FR-43, FR-48, NFR-5)

### Story 17.5b: Shadow end-to-end step and automatic rollback (split of S17.5)

**Org story:** S17.5 (split) · **Repository:** notification-service · **Estimate:** 1.5 days · **Human-only:** no

As a release manager, I want every revision to run the shadow end-to-end suite on its canary pod through the canary Service, with the first step held until it passes, so that a bad revision is stopped in seconds and rolls back by itself.

**Acceptance Criteria:**

- **Given** the values, **When** rendered, **Then** step one is `setWeight` 25 followed by an `analysis` step that holds the Rollout until the shadow analysis (the suites of `deployed-verify.yml` through the public edge with the shadow token, reaching the canary pod through the `canaryService` that the gateway guard of S37.8 targets) and the metric analyses pass,
  and the schema fails if that analysis step is missing
- **Given** the first replica-ratio step, **When** it is documented, **Then** `docs/deployment.md` states that the canary pod already receives about 1/3 of the new connections in prod during the shadow run, and that promotion to prod needs `deploy/test`, `deploy/verify` and the e2e status of the same digest
- **Given** the capability check of S37.1, **When** the guard of S37.8 lacks a feature, **Then** the values select the gateway-side fallback rule of XR-9 (never an edge route to the pod) and the schema fails if neither is selected
- **Given** a shadow run that fails, **When** the analysis ends, **Then** the Rollout aborts in seconds, the stable ReplicaSet keeps serving, step 50 never starts, `deploy/test` is failure and an issue is opened [cluster]
- **Given** the same failure in prod, **When** it happens, **Then** the FR-47 path runs: abort, reset of `deploy/prod` in under 3 minutes, `deploy/prod` failure on the source SHA and a `hold-prod` issue [cluster]
- **Given** the shadow suite in prod, **When** it runs, **Then** it uses profile `prod`: only specs tagged `@prod-safe` and synthetic recipients [cluster]
- **Given** the service logs, metrics and traces, **When** searched after a shadow run, **Then** no shadow token appears
- **Given** the health route, **When** called, **Then** it reports the image digest that `deployed-verify.yml` checks

**Verification:** `make validate-helm-chart`, `make unit-tests`, `make docs-check`; kind run with a seeded failing shadow suite.

**Depends on:** 17.5a, 17.10a, S37.1, S37.5, S37.8, XR-9

**Traces:** NS-FR-10, NS-NFR-6, NS-NFR-7 (FR-93, FR-94, FR-47, FR-81)

### Story 17.5c: Flags, kill switch and the first experiment (split of S17.5)

**Org story:** S17.5 (split) · **Repository:** notification-service · **Estimate:** 3 days · **Human-only:** no (a new crate in `architecture.toml` or `deny.toml` is escalated to a maintainer under the label)

As a release manager, I want new behaviour behind an OpenFeature flag with a kill switch and one experiment, so that a bad change or experiment is switched off in two minutes without a rollout.

**Acceptance Criteria:**

- **Given** the flag client, **When** the relay is down or slow, **Then** the code default (the safe state) is served within the call bound and delivery is unaffected
- **Given** `notification-history-enabled` off, **When** a history route is called, **Then** it answers the existing 503 problem and the history consumer pauses without committing
- **Given** the flag is on again, **When** the relay serves it, **Then** the history routes answer and the consumer resumes from its committed offset
- **Given** `deploy/flags/test.yaml` and `prod.yaml`, **When** `flags-lint` runs, **Then** both pass, the experiment flag carries an `experiment` block with a maximum duration, and a variant above the control or not below `SHUTDOWN_GRACE_PERIOD` is rejected
- **Given** the chart schema, **When** the termination budget is rendered, **Then** a test proves that the grace period covers preStop plus shutdown grace plus the largest allowed variant plus the margin
- **Given** `notification-stream-keepalive`, **When** a connection opens, **Then** the comment or ping interval is the control (15 s) or the variant (10 s) by the hashed targeting key, and the send bound and the write deadline stay at the process value of `STREAM_KEEP_ALIVE`
- **Given** a kill dispatched for the experiment, **When** the relay polls, **Then** the flag serves the control within 2 minutes [cluster]
- **Given** the flag evaluation, **When** logs and metrics are read, **Then** the targeting key appears only hashed
- **Given** the NetworkPolicy, **When** rendered, **Then** egress to the `flags` namespace is open on port 1031 only

**Verification:** `make unit-tests`, `make architecture`, `make tests-with-coverage`, `make mutation-tests-diff`, `make validate-helm-chart`, `make docs-check`, `make validate-architecture-model`.

**Depends on:** 17.4a, S37.10, S37.13

The estimate is 3 days, one more than the first plan, because a keep-alive chosen per connection is new code in the stream handlers with paused-time tests of both bounds; today `STREAM_KEEP_ALIVE` is one process-wide value.

**Traces:** NS-FR-11, NS-NFR-6, NS-NFR-12 (FR-43, FR-97, FR-98, NFR-36)

### Story 17.6a: Rolling restart under load (split of S17.6)

**Org story:** S17.6 (split) · **Repository:** notification-service · **Estimate:** 1.5 days · **Human-only:** no

As an SRE, I want the rolling-restart-under-load test for this service, so that no event is lost across a release.

**Acceptance Criteria:**

- **Given** the platform harness (S7.12) and steady load of a publisher, REST clients and SSE clients through the gateway, **When** a rolling restart runs, **Then** no accepted request and no event is lost and every client receives each event once [cluster]
- **Given** the run, **When** it ends, **Then** the error ratio stayed below max(0.5 percent, 2 times the baseline) [cluster]
- **Given** each pod, **When** it is terminated, **Then** it exits with status 0 [cluster]
- **Given** a build with `maxUnavailable` above 0, **When** the harness runs, **Then** it fails [cluster]
- **Given** a Valkey replica failover during the restart, **When** it happens, **Then** delivery continues and history routes recover [cluster]
- **Given** the k6 scenario, **When** `make lint-load-tests` runs, **Then** it passes and the scenario is listed in `docs/load-testing.md`

**Verification:** `make lint-load-tests`, `make smoke-load-tests`, `make k8s-load-tests` on the test namespace; the recorded report.

**Depends on:** 17.5a, S7.12

**Traces:** NS-FR-13, NS-NFR-1, NS-NFR-8 (NFR-5, FR-43, FR-56)

### Story 17.6b: Capacity measurement and the p95 budget (split of S17.6)

**Org story:** S17.6 (split) · **Repository:** notification-service · **Estimate:** 1.5 days · **Human-only:** no

As an SRE, I want a capacity measurement on the test namespace under its quota, so that sizing, the HPA, the Valkey memory and the p95 budget come from data (issue #23).

**Acceptance Criteria:**

- **Given** the test quota, **When** the average, stress and spike profiles run as the k6 Job against a saturating profile, **Then** subscribers per pod, memory per connection, CPU and the event-rate ceiling are recorded in `docs/load-testing.md` as a measurement, not a lower bound
- **Given** the measurement, **When** applied, **Then** `MAX_SUBSCRIBERS`, requests, limits and the HPA bounds of the values files derive from it with the rule of `docs/operations.md`
- **Given** the history load, **When** the run ends, **Then** bytes per notification and per owner are recorded and `maxmemory` 100 MB is confirmed or a new value is proposed to the platform within the memory budget
- **Given** the measured p95, **When** the rule is stored, **Then** `prometheusrule.yaml` holds an absolute p95 budget and its rule test passes
- **Given** the Valkey memory, **When** it passes 80 percent of `maxmemory`, **Then** an alert fires (rule test)
- **Given** issue #23, **When** the story ends, **Then** its acceptance criteria are each met or moved with a reason, and a maintainer closes the issue

**Verification:** `make validate-alerts`, `make validate-helm-chart`, `make docs-check`, `make k8s-load-tests`; the stored baseline.

**Depends on:** 17.6a, 17.4c, 17.4d, S7.12

**Traces:** NS-FR-14, NS-FR-6, NS-NFR-2, NS-NFR-3 (NFR-21, FR-56, NFR-19)

### Story 17.7a: SSE idle timeout through the tunnel (split of S17.7)

**Org story:** S17.7 (split) · **Repository:** notification-service · **Estimate:** 1 day · **Human-only:** no

As a service developer, I want proof that an SSE stream survives the idle timeouts of the whole path, so that no tunnel, edge or gateway setting closes a quiet stream.

**Acceptance Criteria:**

- **Given** the heartbeat of 15 s, **When** the timeouts of Cloudflare (100 s), `cloudflared`, the edge and the gateway are read, **Then** each is longer than the heartbeat and the values are recorded in `docs/operations.md`
- **Given** a client behind the tunnel, **When** two heartbeats pass with no event, **Then** it stays connected [cluster]
- **Given** a quiet stream, **When** it runs for 5 minutes through `api.<domain>` in test, **Then** it receives its keep-alives on time and is not closed [cluster]
- **Given** the response headers at the client, **When** read, **Then** the content type, `cache-control: no-cache` and no buffering hold [cluster]
- **Given** the experiment variant of 10 s, **When** it runs through the same path, **Then** the stream stays open [cluster]
- **Given** a chart value of 100 s or more, **When** the schema runs, **Then** it fails

**Verification:** `make validate-helm-chart`, `make docs-check`; Playwright or k6 SSE test on test.

**Depends on:** 17.5a, S3.1, S26.2

**Traces:** NS-FR-15 (FR-25)

### Story 17.7b: Reconnect, catch-up and the drain (split of S17.7)

**Org story:** S17.7 (split) · **Repository:** notification-service · **Estimate:** 1 day · **Human-only:** no

As a service developer, I want streams to resume without loss after a drain or a canary step, so that a release is invisible to a subscriber.

**Acceptance Criteria:**

- **Given** a canary step that removes a pod, **When** its streams end, **Then** the client reconnects to another pod with `Last-Event-ID` and receives the missed events once and in order [cluster]
- **Given** a GraphQL or WebSocket client, **When** the same happens, **Then** it resumes with `notificationCursor` [cluster]
- **Given** a pod in drain, **When** it is dropped from the endpoints during the preStop sleep, **Then** the gateway sends no new stream to it, and after SIGTERM the listener refuses new connections within about 10 milliseconds and its streams end within 2 seconds [cluster]
- **Given** a gap longer than the replay window, **When** the client reconnects, **Then** it gets the documented reset or `behind` status and the catch-up of #18 fills it from the history [cluster]
- **Given** the slow scale-down, **When** the old ReplicaSet is scaled down, **Then** no pod stops before its endpoint is gone
- **Given** the harness, **When** it runs, **Then** it uses only the registered event types and no real user id

**Verification:** `make e2e-org-check`, `make lint-load-tests`; Playwright or k6 SSE test on test.

**Depends on:** 17.7a, 17.6a

**Traces:** NS-FR-16, NS-NFR-1 (FR-25, FR-43, NFR-5)

### Story 17.8a: Route registration (split of S17.8)

**Org story:** S17.8 (split) · **Repository:** notification-service · **Estimate:** 1 day · **Human-only:** no

As a release manager, I want the route file registered by the route Job, so that the CRM subscribes through `api.<domain>` and the gateway alone authorizes it.

**Acceptance Criteria:**

- **Given** `deploy/routes/notification-service.json`, **When** validated, **Then** it lists the stream, WebSocket, GraphQL and history routes with the rights IAM requires, and schema validation passes
- **Given** a promoted revision, **When** the route Job runs as the last canary step, **Then** the routes register, a repeat is a no-op and a ServiceAccount not on the allowed list is denied [cluster]
- **Given** the registered routes, **When** the CRM subscribes through `api.<domain>`, **Then** a user with the right gets events for their own user id and a user without it is refused by the gateway [cluster]
- **Given** the service code and chart, **When** searched, **Then** no authorization or rate-limit logic exists for subscriptions; the service filters by event type, `userId` and `projectId`, replay included
- **Given** the NetworkPolicy, **When** rendered, **Then** only the gateway namespace and the scraper can reach the pod

**Verification:** `make validate-helm-chart`, `make docs-check`, `make e2e-org-check`; kind run of the route Job.

**Depends on:** 17.6b, S16.7, S7.7

**Traces:** NS-FR-17, NS-FR-22 (FR-56, FR-49)

### Story 17.8b: Prod promotion by ref and sign-off (split of S17.8)

**Org story:** S17.8 (split) · **Repository:** notification-service · **Estimate:** 1 day · **Human-only:** yes (the maintainer's sign-off; the ref is moved by the org GitHub App only)

As a release manager, I want the pilot to reach prod through git after the org e2e suite is green, so that nothing reaches prod by hand.

**Acceptance Criteria:**

- **Given** the org e2e suite of #25, **When** it is green on test for the source SHA of the release, **Then** `deploy/test-e2e` is success for that SHA [cluster]
- **Given** a failed e2e or `deploy/verify`, **When** promotion runs, **Then** nothing is promoted [cluster]
- **Given** a soaked release, **When** `promote.yml` runs, **Then** the org GitHub App fast-forwards `deploy/prod` and tags it, and no agent writes `release.yaml` or the ref
- **Given** the promotion record, **When** a maintainer reviews it, **Then** the sign-off is recorded in issue #53 with the digest, source SHA, e2e run and soak time
- **Given** an open `hold-prod` issue, **When** promotion runs, **Then** it does not promote

**Verification:** the promotion record; `make e2e-org-check`; a maintainer's review.

**Depends on:** 17.8a, 17.10a, 17.10b, 17.10c, S8.5, S16.9

**Traces:** NS-FR-18, NS-NFR-5 (FR-56, FR-45, FR-47, NFR-17)

### Story 17.9: P2 rehearsal on real prod: abort, reset, block, hold

**Org story:** S17.9 · **Repository:** bootstrap-infrastructure (this repository supplies the bad revision and the evidence) · **Estimate:** 3 days · **Human-only:** yes (a human closes the `hold-prod` issue)

As an SRE, I want abort, reset, block and hold exercised on real prod with this pilot and the App moving the ref, so that the release mechanics are proven before a user exists.

**Acceptance Criteria:**

- **Given** a deliberately bad revision made by a values-only seeded fault (`MAX_SUBSCRIBERS` of 1), **When** promoted to prod, **Then** the shadow or canary analysis fails, prod aborts, the ref resets in under 3 minutes and the next scheduled run does not re-promote it
- **Given** the previous tag missing, **When** a manual rollback is dispatched, **Then** it fails clearly and `deploy/prod` is unchanged
- **Given** the failed commit, **When** the hold issue is closed by a human, **Then** that commit and every earlier one stay excluded and a newer release promotes
- **Given** `valkey-history` in prod, **When** its primary is stopped and promoted by script, **Then** delivery continues, history routes recover and the loss of read and delete marks is recorded as accepted
- **Given** the rehearsal, **When** it ends, **Then** the times of abort, reset and flag kill are recorded

**Verification:** recorded rehearsal on prod (belongs to E8, run with the E16 and E17 pilots).

**Depends on:** 17.6b, 17.5b, 17.5c, S8.8, S16.9, S16.14

**Traces:** NS-FR-19, NS-NFR-6 (FR-47, NFR-1, NFR-20, NFR-17)

### Story 17.10a: Verification suite, thin caller and smoke Job (split of S17.10)

**Org story:** S17.10 (split) · **Repository:** notification-service · **Estimate:** 1.5 days · **Human-only:** no (the workflow file itself is written by a maintainer)

As a release manager, I want the smoke suite declared for `deployed-verify.yml` with a minimal in-cluster smoke Job, so that the service meets the CD test gates.

**Acceptance Criteria:**

- **Given** the handshake of 17.1, **When** the story starts, **Then** the owning session has accepted the change
- **Given** the repository's e2e scenarios, **When** tagged, **Then** the read-only ones carry `@prod-safe` and profile `prod` runs only those
- **Given** the suite declaration, **When** read, **Then** it lists the API e2e, Schemathesis and k6 smoke suites and the thin caller text (pinned by SHA, correlation id in `run-name`, environment `deployed-verify`) is given in `docs/` for the maintainer to add under `.github/workflows/`
- **Given** the smoke Job, **When** it runs in test, **Then** it checks `/ping`, `GET /api/health` and one stream with a keep-alive, and a seeded fault (`MAX_SUBSCRIBERS` of 1) makes it fail [cluster]
- **Given** a seeded fault in test, **When** the dispatched verification runs, **Then** `deploy/verify` is failure [cluster]
- **Given** the suite, **When** it runs, **Then** it sends the shadow header only to the hosts of the service under test

**Verification:** `make schemathesis-validate`, `make smoke-load-tests`, `make docs-check`, `make e2e-org-check`; dispatched verification run.

**Depends on:** 17.1, 17.4a, S36.2, S37.3

**Traces:** NS-FR-12, NS-FR-20, NS-NFR-7, NS-NFR-11 (FR-81, FR-92, FR-93)

### Story 17.10b: Dashboard and alert rules with runbook links (split of S17.10)

**Org story:** S17.10 (split) · **Repository:** notification-service · **Estimate:** 0.5 day · **Human-only:** no

As an SRE, I want a dashboard and alert rules with runbook links, so that an operator sees the pilot's health at a glance.

**Acceptance Criteria:**

- **Given** the library chart values, **When** rendered, **Then** the dashboard values and the `PrometheusRule` exist and every alert has a runbook link to a section of `docs/operations.md`
- **Given** the alert rules, **When** `make validate-alerts` runs, **Then** every rule test passes, including the Valkey memory, the p95 budget and the IAM tail alerts
- **Given** the dashboard, **When** read, **Then** it shows subscribers, fan-out latency, restarts, the history store state and the synthetic series
- **Given** a stale tail, **When** the alert fires, **Then** the platform alert-bridge opens an issue with the query result (platform behaviour, asserted in the rule test)

**Verification:** `make validate-alerts`, `make validate-helm-chart`, `make docs-check`.

**Depends on:** 17.4a, S36.19

**Traces:** NS-FR-20 (FR-92, FR-81)

### Story 17.10c: Synthetic recipients and the write guard (split of S17.10)

**Org story:** S17.10 (split) · **Repository:** notification-service · **Estimate:** 1.5 days · **Human-only:** no

As a security owner, I want synthetic recipients marked and a guard that refuses QA-marked writes to real recipients, so that QA agents cannot change real data.

**Acceptance Criteria:**

- **Given** a request carrying the synthetic marker from the gateway and a synthetic owner, **When** it marks read, marks all or deletes, **Then** it succeeds
- **Given** the marker and a non-synthetic owner, **When** the same mutation is sent, **Then** it answers a 403 problem and changes nothing
- **Given** a request without the marker, **When** it mutates a synthetic or real owner, **Then** behaviour is unchanged
- **Given** the marker header from a client that did not pass the gateway, **When** the pod is reached only by the gateway, **Then** the NetworkPolicy makes that impossible and the trust rule of ADR 0025 holds
- **Given** the OpenAPI and GraphQL snapshots, **When** regenerated, **Then** the 403 problem is documented and `make validate-contract-snapshots` passes
- **Given** the prod run of the refusal test, **When** it runs, **Then** it sends only a delete of a non-existent id on a non-synthetic owner and any result other than 403 fails it [cluster]
- **Given** the synthetic range, **When** agreed with the gateway (XR-5), **Then** the constant lives in one place and is documented

**Verification:** `make unit-tests`, `make integration-tests`, `make tests-with-coverage`, `make mutation-tests-diff`, `make validate-contract-snapshots`, `make openapi-diff`, `make graphql-diff`, `make docs-check`.

**Depends on:** 17.10a, S37.17

**Traces:** NS-FR-12, NS-NFR-7 (FR-102, FR-99)
