# The VilnaCRM clusters

How the service runs on the k3s clusters of VilnaCRM (`test` and `prod`), which Argo CD fills from git: the chart in `deploy/chart`, what the platform must provide, and what a maintainer must do. The decision is [ADR 0034](adr/0034-the-service-runs-on-the-library-chart.md). The older chart in `deploy/helm/notification-service`, for a cluster with Strimzi, is described in [deployment.md](deployment.md) and goes away later ([Removing the Strimzi examples](#removing-the-strimzi-examples)).

Nothing here is deployed yet. The names below are those of bootstrap-infrastructure on 2026-12-26: its `main`, its pull request 902 (Kafka and Valkey, commit `e9676fe`) and its pull request 910 (the platform side of the backends, commit `d2aef6f`). Neither pull request is merged, so a name may still change.

- [The chart](#the-chart)
- [Release and canary](#release-and-canary)
- [Streams](#streams)
- [Smoke Job](#smoke-job)
- [Checks](#checks)
- [What the platform must provide](#what-the-platform-must-provide)
- [Requests to the maintainers](#requests-to-the-maintainers)
- [Removing the Strimzi examples](#removing-the-strimzi-examples)
- [Merge order](#merge-order)
- [Rehearsal on prod](#rehearsal-on-prod)
- [Questions of the plan](#questions-of-the-plan)

## The chart

Most objects of `deploy/chart` come from the library chart `vilna-service`, whose keys are documented in bootstrap-infrastructure, in its document "vilna-service chart". `deploy/chart/templates/_helpers.tpl` adds what the library has no key for: two variables from Secrets, the volumes with the CAs of Kafka and Valkey, `minReadySeconds`, the own canary steps, the sealed URLs of Valkey and the smoke Job. In the namespaces `kafka` and `kafka-test` it adds nothing: there the platform installs the same chart a second time, only for its topics and users.

| File | Content |
| --- | --- |
| `values.yaml` | everything that test and prod share |
| `values-test.yaml` | 1 replica, the Kafka of test |
| `values-prod.yaml` | 2 replicas, the Kafka of prod |
| `values-local.yaml` | a disposable cluster; the chart package leaves it out |
| `release.yaml` | the released digests; only the release App of bootstrap-infrastructure writes it, and until its first release it names no digest and nothing is deployed |
| `vilna-service.digest` | the digest of the library chart that the check compares |

The service listens on port 8080 there, because 8081, the default of the image, is the control port of the gateway. `CORS_ALLOWED_ORIGINS` names the pages of the CRM: without it the service answers 403 to the WebSocket of a browser. It asks for the egress classes `kafka` and `valkey-history` and for nothing else, and it has no route at the edge: clients reach it through the gateway, which decides who may subscribe.

The templates end in `.yaml.txt`, which Helm renders like any other template, until the lint rule of [Requests to the maintainers](#requests-to-the-maintainers) exists.

## Release and canary

A push to `main` builds, signs and publishes the image and the chart. The release App then opens a pull request that writes `deploy/chart/release.yaml`, and Argo CD deploys test from it. The promotion to prod moves the branch that prod is deployed from.

The first revision in a namespace has no old pods to compare with, so Argo Rollouts skips every step and no analysis judges it. The smoke Job does run after the first sync.

The canary goes in steps of 25, 50 and 100 percent **of the pods**, because the gateway has no weighted route. The number of canary pods is rounded up:

| Replicas | Step 25 | Step 50 | Step 100 |
| --- | --- | --- | --- |
| 1 (test) | 1 new beside 1 old | 1 new beside 1 old | 1 new |
| 2 (prod) | 1 new beside 2 old | 1 new beside 1 old | 2 new |

An open stream stays on its pod until the pod stops. So the canary first gets new and reconnecting clients only, and the pauses of 90 seconds measure whether the new pods work, not how clients like them.

With `canaryAnalysis.enabled` each pause is followed by the analysis `canary-health`, which reads six metrics of the pods of the new revision only: the event stream is ready, the broker is reachable, the IAM tail and the tail of the unread counts run, the tail of the events is at most 30 seconds behind, and the history store answers. Two bad measurements abort the canary and the old pods stay. A missing series pauses it for a person, so an unmeasured revision after the first is never promoted; for the IAM tail one pod without the series is enough, because the others must not speak for it. The IAM tail is there because readiness does not cover it: a node that cannot read that topic is ready, and keeps the streams of a revoked session open. The history store is there for the same reason: every pod pings it, and a pod that cannot reach it is ready.

No analysis follows the step to 100 percent. With two replicas the second new pod is therefore not measured before the old ones are gone. It has the image and the settings of the first one, which was measured twice; a fault of that one pod is what the alerts `NotificationIamEventsDown` and `NotificationHistoryDown` are for.

A pod stops in at most 60 seconds: 10 s for the endpoints to forget it, at most 30 s of draining, one keep-alive of 15 s and 5 s to spare. Pods are replaced one at a time, and the next one waits until the last has been ready for 30 seconds.

## Streams

A keep-alive every 15 seconds has to be more frequent than every idle timeout between the service and the client:

| Hop | Closes a silent stream after | Source |
| --- | --- | --- |
| Gateway | 5 min | `STREAM_IDLE_TIMEOUT` of the gateway |
| Gateway route | 60 s, stored but not applied by the gateway code read for this | `idleTimeoutMs` in `deploy/routes/notification-service.json` |
| Cloudflare | 100 s | the plan; not measured here |
| Traefik, `cloudflared` | not confirmed | to be read on test |

The schema of the chart refuses a `STREAM_KEEP_ALIVE` of 30 s or more, so two keep-alives always fit into the 60 seconds of the route file, and it refuses a sum of `preStop`, drain and keep-alive that `terminationGracePeriodSeconds` does not cover. The gateway also ends every stream when the token expires or after `STREAM_MAX_LIFETIME`, one hour by default, so clients reconnect without any release too. When a pod stops, its clients reconnect with `Last-Event-ID` and another pod replays what they missed ([streaming-protocol.md](streaming-protocol.md)).

## Smoke Job

After each sync, once the Rollout is healthy, Argo CD runs a Job (a `PostSync` hook). It runs `deploy/chart/files/smoke.js` with K6 against the Service: the probes, the tails of the events and of IAM, the history store, a refused request, and two streams at once that must each get a keep-alive. It has no credentials and only reads. It is no step of the canary, because the policy `vilna-tenancy-load-jobs` of the platform lets Argo Rollouts create the Job of the synthetic load only. The price: a revision that only this Job rejects serves all clients already. The sync is then marked as failed, and a person rolls back. The platform admits its image by digest, the one of the library chart, so both change together.

`deploy/platform/verification.yaml` declares the larger suites for `deployed-verify.yml`, which does not exist yet, and says what each of them still lacks. The dashboard is `deploy/observability/grafana-dashboard.json`; its last row shows the pods of each revision during a canary.

## Checks

`make validate-service-chart` runs `scripts/validate-service-chart.sh`: the signature and digest of the library, the unit tests in `deploy/chart/tests`, lint and render for every environment with the optional objects off and on, the schemas, the admission rules of the platform, and `scripts/check-platform-requests.py`, which compares the route file, the Kafka declaration and the event types with the rest of the repository. The job `chart` of `.github/workflows/helm.yml` runs the script on every pull request that changes code; its negative tests are in the nightly Bats suite.

`scripts/ci/chart-canary.sh` tests the chart on a disposable kind cluster with Argo Rollouts. Its header lists what it checks. It takes about ten minutes. Its Kafka and its Valkey speak TLS with a private authority and give the service the rights of the platform and no more.

## What the platform must provide

This is the whole list. "Ready" means that a pull request of bootstrap-infrastructure holds it. Everything here is off until the last step.

| # | Need | State | Exactly what is missing |
| --- | --- | --- | --- |
| 1 | Tenant, namespaces, quota, network policies | ready in 910 | the merge. `deploy/platform/tenant.yaml` is the final state |
| 2 | Own Argo Rollouts controller | ready in 910, off | the namespace `argo-rollouts-notification-service` enabled in the add-on `namespaces`, then `enabled: true` in the add-on of that name. Without it nothing reconciles the Rollout |
| 3 | Sealed Secrets | ready, off | switched on in both clusters, and allowed to work in `kafka` and `kafka-test`: the list `additionalNamespaces` has our namespaces but not these two. Rows 8 and 9 depend on it |
| 4 | Kafka and Valkey running | ready in 902, off | the private authority that the owner chose for each cluster; the namespaces; the Secrets `kafka-admin`, `kafka-tls`, `valkey-tls` and `valkey-acl`; then `enabled: true` in both add-ons |
| 5 | `kafka: true` in the tenant | open | lift the refusal TN001, and create the second Application, `notification-service-kafka` and in test `notification-service-test-kafka`, which installs our chart in the namespace `kafka` or `kafka-test`. It needs the sync option `FailOnSharedResource=true` |
| 6 | Kafka user, ACLs and the topic `notification.unread-counts.v1` | the rules are ready in 902 | nothing in the grants: `Read` and `Describe` on `notifications` and `iam.events.v1` are there, and the prefix `notification.` is ours. The declaration is `deploy/platform/kafka.yaml`. Their test fixture for this service says that we have no topic; add this one |
| 7 | ConfigMaps `kafka-ca` and `valkey-ca`, key `ca.crt`, in both namespaces of the service | ready in 902, empty | the tenancy chart writes both for every tenant that may reach the stores. Put the public certificate of each authority, for each environment, into `authorities.kafka` and `authorities.valkey` of the values of the tenancy chart. Without them no pod starts |
| 8 | Secret `kafka-user-notification-service`, key `notification-service` | open | the owner makes a password of 24 to 128 letters and digits and seals it twice, for the namespace of Kafka and for ours, into `kafka.sealedUsers` |
| 9 | Secret `valkey-notification-service`, key `urls` | open | the owner seals `rediss://notification-service:<password>@valkey-history.valkey-test.svc.cluster.local:6379` for test, and the same with `valkey` for prod, into `sealedValkeyUrls` of `values-test.yaml` and `values-prod.yaml`. The hash of the password goes into the Secret `valkey-acl` of Valkey |
| 10 | Writers of `notifications` | open, not ours | 902 gives the topic to user-service. core-service writes to it as well, which no grant can allow. This service no longer does. Until user-service has declared the topic, the pods of this service do not get ready |
| 11 | Metrics | the tools are ready in 910 | one pull request at the switch-on, as the chapter "Switch on the metrics" of its document "backend launch" says. Our lines are written already, in `backend.yaml` among the test values of the observability add-on: `targets`, `watch`, `watchNamespaces`, `workloads` and `metrics.clients`. That file is for test; prod needs the same entries with the namespaces of prod. **These lists replace those of the base values: keep every entry that is there**, or the canary analyses of the website and the CRM are cut off. Both our namespaces also go into the extra namespaces of the platform tree, the project and the RBAC file of that add-on. In the tenant: `scrapePorts: [8080]`; the port also serves the API, so it stays closed to the monitoring until then. Before that, the policy for metrics has to require `followRedirects: false`, which our chart sets. Then set `monitoring.serviceMonitor` and `canaryAnalysis.enabled` in our chart |
| 12 | Alerts and dashboard | open | nothing brings `deploy/observability` to the cluster. The alerts need a place in our chart once the metrics are on, which is a change of this repository. The dashboard is one for Grafana; the plan makes dashboards with Perses (S36.19), so it has to be translated. No person gets an alert today: who receives them is open for the owner in 910 |
| 13 | Library chart | open, in no pull request | keys for variables from Secrets, CA volumes, `minReadySeconds`, an analysis argument with `podTemplateHashValue`, metrics on the HTTP port. They block nothing; each one removes a part of `_helpers.tpl` |
| 14 | Release | partly ready in 910 | 910 lets a manual run of `release-pr.yml` name this service. Open: `notification-service` in `BASELINES` and `MERGERS` of the script that decides who may write a release, a schedule, the release App on this repository, its rulesets, and the label `hold-prod` |
| 15 | Route | open | the `route-register` Job of S7.7, with `deploy/routes/notification-service.json`. Without it no client reaches the service |
| 16 | Promotion to prod and rollback | open | `promote.yml` and `service-rollback.yml` know `website` and `crm` only, in their choices and in the schedule, and ask for `/version.json` at the edge, which a service behind the gateway does not have. The proposal: compare the image digest of the Rollout with `release.yaml`, and take the result of the smoke Job |
| 17 | Verification of a deployed revision | open, in 926 | `deployed-verify.yml` of S37.3, with `deploy/platform/verification.yaml` |

Settled since the first version of this page: the addresses of Kafka and Valkey, the CA of Valkey, which the service now reads from a file, the address of the CRM (`app.vilnacrm.com`, `app.vilnacrmtest.com`), and the smoke Job, which needs no change of a policy any more.

In the route file `UPSTREAM` and `https://crm.example.test` are placeholders, as in the file of the user service: the Job that applies the file puts in the id of the upstream and the origin of the CRM.

## Requests to the maintainers

Agents do not edit protected files or workflows here, so these changes wait for a maintainer. The first two are ready as patches: apply each on a branch of its own with `git apply`. A pull request with a protected file needs the label `approved-config-change`.

1. **`deploy/platform/patches/templates-and-callers.patch`** (S17.2 and the publishing).
   - `.yamllint.yml` and `.prettierignore` leave out `deploy/chart/templates/`, because a Go template is not YAML. The values and the tests stay linted. The template gets its name `all.yaml`.
   - `scripts/check-invariants.sh`, rule (a), asks every job for `timeout-minutes`, which GitHub refuses in a job that calls a reusable workflow. The patch exempts a job whose own `uses:` names a reusable workflow of bootstrap-infrastructure at a full commit; every other job keeps the rule.
   - The two callers move from the folder `workflows` beside the patches to `.github/workflows/`. `service-publish` stays skipped until the repository variable `NOTIFICATION_SERVICE_PUBLISH_ENABLED` is `true`.
2. **`deploy/platform/patches/canary-in-ci.patch`**. A job of `.github/workflows/helm.yml` runs `scripts/ci/chart-canary.sh` on a kind cluster.
3. **One chart under the name.** `.github/workflows/publish.yml` pushes the older chart to the same package on every release. Take out its last step, "Publish the Helm chart", before the variable of `service-publish` is set.
4. **Time of the arm64 build.** The called workflow builds both platforms in 60 minutes, arm64 under emulation, and the `Dockerfile` does not cross-compile. Nobody measured it. Run it once before relying on it; if it is too slow, the builder stage has to cross-compile or the platform has to offer a native runner.
5. **Settings.** The environment `publish` with the signing secrets of the platform, the release App with its rulesets (the ones of 910 for release branches, the branch of prod and the tags of prod), the label `hold-prod`, and both packages (image and chart) public in GHCR: the release pull request leaves out a service that it cannot read.

## Removing the Strimzi examples

The platform runs Kafka as a plain StatefulSet without an operator, so `deploy/strimzi` describes a cluster that VilnaCRM will not have. Decision D3 of the plan keeps it as an optional example; the proposal is to change that and remove it together with the older chart once the new chart runs in test. One change has to touch all of these:

| What | Where |
| --- | --- |
| Delete | `deploy/strimzi`, `deploy/helm/notification-service`, `scripts/ci/helm-smoke.sh`, `scripts/validate-helm-chart.sh` |
| Port to `deploy/chart` and the stand-ins of `scripts/ci/chart-canary` | `scripts/ci/capacity.sh` and `tests/Load/k8s/capacity` |
| Workflows (maintainer) | the step `scripts/validate-helm-chart.sh` of the job `chart` in `.github/workflows/helm.yml` and the job `smoke`; `.github/workflows/publish.yml` from line 139, which packages the older chart under the same name in the registry as the new one |
| Protected test (maintainer) | `tests/CLI/bats/make_helm_chart.bats` lines 19 and 20 |
| Make | `make/service.mk`: `validate-helm-chart`, `HELM_CHART_DIR`, `HELM_EXAMPLES_DIR` |
| Documents | `README.md` lines 71 and 88, [the index](README.md), [load-testing.md](load-testing.md), [org-e2e.md](org-e2e.md), [deployment.md](deployment.md), [environment.md](environment.md), [operations.md](operations.md), [architecture.md](architecture.md), [make-targets.md](make-targets.md), [make-targets-service.md](make-targets-service.md), [repository-settings-service.md](repository-settings-service.md) |

For a maintainer only: `AGENTS.md` line 63 and `.claude/skills/verification-workflow/SKILL.md` line 28.

## Merge order

1. This repository: the chart, the own topic and the requests. It deploys nothing.
2. The two patches and the other requests to the maintainers.
3. bootstrap-infrastructure: 906, 905, 902, 904, then 910, as its document "backend launch" says. A library chart version is published with each.
4. This repository again: the library chart that has the key `kafka`, `deploy/platform/kafka.yaml` in `values.yaml`, and the sealed values for test.
5. bootstrap-infrastructure: rows 2 to 10 and 14 of the list above, then `kafka: true` and `deploy.test: true`, then the first release pull request.
6. In test: metrics (rows 11 and 12), then `canaryAnalysis.enabled`; then the route.
7. The removal of the Strimzi examples.
8. Prod, after row 16 is settled and the rehearsal below is done.

## Rehearsal on prod

S17.9 proves on the real prod that a bad release goes away by itself. It is the work of a person with access to prod, and nothing of it has been run. Do it before the first client uses the service. It needs rows 1 to 16, the analysis switched on, and two good releases that prod has served, because a rollback needs an older one.

Watch in a second terminal, from start to end:

```bash
kubectl argo rollouts --namespace notification-service get rollout notification-service --watch
```

Hold one stream open through the gateway as a logged-in user, with the types of that user. It must reconnect and miss nothing.

| # | Do | Must be seen | If not |
| --- | --- | --- | --- |
| 1 | Release a bad revision on purpose: a pull request that sets `IAM_EVENTS_TOPIC` in `values-prod.yaml` to `iam.rehearsal.v1`, a topic that does not exist. Only prod gets it: test must stay good, or it is never promoted | The new pod is ready, and the analysis `canary-health` fails at `iam-tail-up` within two minutes after the first pause. The Rollout is `Degraded`, and all old pods still serve | `kubectl argo rollouts --namespace notification-service abort notification-service` |
| 2 | Wait | the branch of prod points to the release before in less than 3 minutes after the failure, and the issue with the label `hold-prod` exists | Start `service-rollback.yml` for this service |
| 3 | Let the next scheduled promotion run | It refuses to promote the bad release again | Keep the `hold-prod` issue open and stop here |
| 4 | Start `service-rollback.yml` with a tag that does not exist | It fails and says why, and the branch of prod has not moved | Compare the branch with the commit that you noted before and put it back |
| 5 | Revert the bad value, release, and close the `hold-prod` issue | The promotion runs, both analyses and the smoke Job pass | Step 2 again |

Write down the times of each step, the names of the AnalysisRuns, and the events that the open stream received. The record belongs to S17.9 in bootstrap-infrastructure.

## Questions of the plan

S17.1 asks for an agreement with the owner of this service. The technical questions are answered here with the option that was recommended:

| Question | Answer |
| --- | --- |
| Are the names of the platform right? | Yes, they are those of 902 and 910; see the list above |
| Does Valkey use a private CA? | Yes. `VALKEY_TLS_CA_FILE` names it ([ADR 0035](adr/0035-the-unread-counts-have-a-topic-of-their-own.md)) |
| Does the topic keep its name `notifications`? | Yes. It belongs to user-service, which lists it as a name from before the naming rule. This service only reads it |
| May the service write to it? | No. The unread counts have a topic of their own |
| Where does the smoke test run? | After the sync, not as a step of the canary |

The owner decided on 2026-12-26:

1. **Who writes to `notifications`?** Only user-service. core-service gets a topic of its own, and this service then reads both, which is a change of its own here.
2. **How is a service behind the gateway promoted to prod?** By the image digest and the smoke Job (row 16), not by a public `/version.json`.
3. **Where do the certificates of Kafka and Valkey come from?** From a private authority in each cluster, as 902 proposes.
4. **What may wait?** The lint rule for a maintainer, the route for S7.7, the deployed verification for 926 and the dashboard for Perses. The Job for the topic is proven at the first sync in test. The budget of 50 ms for the fan-out is provisional until a capacity run before prod.
