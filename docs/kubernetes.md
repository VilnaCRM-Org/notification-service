# The VilnaCRM clusters

How the service runs on the k3s clusters of VilnaCRM (`test` and `prod`), which Argo CD fills from git: the chart in `deploy/chart`, what the platform must provide, and what a maintainer must do. The decision is [ADR 0034](adr/0034-the-service-runs-on-the-library-chart.md). The older chart in `deploy/helm/notification-service`, for a cluster with Strimzi, is described in [deployment.md](deployment.md) and goes away later ([Removing the Strimzi examples](#removing-the-strimzi-examples)).

Nothing here is deployed yet. The platform add-ons for Kafka and Valkey do not run, so the names marked as assumptions below are taken from the plan in bootstrap-infrastructure and may change.

- [The chart](#the-chart)
- [Release and canary](#release-and-canary)
- [Streams](#streams)
- [Smoke Job](#smoke-job)
- [Checks](#checks)
- [What the platform must provide](#what-the-platform-must-provide)
- [Requests to the maintainers](#requests-to-the-maintainers)
- [Removing the Strimzi examples](#removing-the-strimzi-examples)
- [Merge order](#merge-order)
- [Open questions](#open-questions)

## The chart

`deploy/chart` renders nothing of its own by default: every object comes from the library chart `vilna-service`, whose keys are documented in bootstrap-infrastructure, in its document "vilna-service chart". `deploy/chart/templates/_helpers.tpl` adds to the Rollout what the library has no key for: two variables from Secrets, the volume with the Kafka CA, `minReadySeconds` and the own canary steps.

| File | Content |
| --- | --- |
| `values.yaml` | everything that test and prod share |
| `values-test.yaml` | 1 replica, the Kafka of test |
| `values-prod.yaml` | 2 replicas, the Kafka of prod |
| `values-local.yaml` | a disposable cluster; the chart package leaves it out |
| `release.yaml` | the released digests; only the release App of bootstrap-infrastructure writes it, and until its first release it names no digest and nothing is deployed |
| `vilna-service.digest` | the digest of the library chart that the check compares |

The service listens on port 8080 there, because 8081, the default of the image, is the control port of the gateway. `CORS_ALLOWED_ORIGINS` names the pages of the CRM: without it the service answers 403 to the WebSocket of a browser. It asks for the egress classes `kafka` and `valkey-history` and for nothing else, and it has no route at the edge: clients reach it through the gateway, which decides who may subscribe.

The templates end in `.yaml.txt` until the lint rule of [Requests to the maintainers](#requests-to-the-maintainers) exists.

## Release and canary

A push to `main` builds, signs and publishes the image and the chart. The release App then opens a pull request that writes `deploy/chart/release.yaml`, and Argo CD deploys test from it. The promotion to prod moves the branch that prod is deployed from.

The first revision in a namespace has no old pods to compare with, so Argo Rollouts skips every step: no analysis and no smoke Job judge it. A person checks it.

The canary goes in steps of 25, 50 and 100 percent **of the pods**, because the gateway has no weighted route. The number of canary pods is rounded up:

| Replicas | Step 25 | Step 50 | Step 100 |
| --- | --- | --- | --- |
| 1 (test) | 1 new beside 1 old | 1 new beside 1 old | 1 new |
| 2 (prod) | 1 new beside 2 old | 1 new beside 1 old | 2 new |

An open stream stays on its pod until the pod stops. So the canary first gets new and reconnecting clients only, and the pauses of 90 seconds measure whether the new pods work, not how clients like them.

With `canaryAnalysis.enabled` each pause is followed by the analysis `canary-health`, which reads five metrics of the pods of the new revision only: the event stream is ready, the broker is reachable, the IAM tail runs, the tail is at most 30 seconds behind, and the history store answers. Two bad measurements abort the canary and the old pods stay. A missing series pauses it for a person, so an unmeasured revision after the first is never promoted. The IAM tail is there because readiness does not cover it: a node that cannot read that topic is ready, and keeps the streams of a revoked session open. The history store is there for the same reason: every pod pings it, and a pod that cannot reach it is ready.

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

With `smoke.enabled` the last step of a canary is a Job that runs `deploy/chart/files/smoke.js` with K6 against the Service: the probes, both tails, the history store, a refused request, and two streams at once that must each get a keep-alive. The Job has no credentials and only reads. It runs last because the one Service also selects the old pods until then. The price: a revision that only this Job rejects has already replaced every pod, and the abort makes the clients reconnect a second time.

`deploy/platform/verification.yaml` declares the larger suites for `deployed-verify.yml`, which does not exist yet, and says what each of them still lacks. The dashboard is `deploy/observability/grafana-dashboard.json`; its last row shows the pods of each revision during a canary.

## Checks

`make validate-service-chart` runs `scripts/validate-service-chart.sh`: the signature and digest of the library, the unit tests in `deploy/chart/tests`, lint and render for every environment with the optional objects off and on, the schemas, the admission rules of the platform, and `scripts/check-platform-requests.py`, which compares the route file, the Kafka declaration and the event types with the rest of the repository. In CI the Bats tests of the group `repository` run it.

`scripts/ci/chart-canary.sh` tests the chart on a disposable kind cluster with Argo Rollouts. Its header lists what it checks. It takes about ten minutes.

## What the platform must provide

These are requests to bootstrap-infrastructure. The files below `deploy/platform` hold the content.

| Need | File or detail | Blocks |
| --- | --- | --- |
| Tenant | `deploy/platform/tenant.yaml`; `kafka: true` is refused until S5.3 and S6.5 | everything |
| Argo Rollouts | the controller runs with `--namespaced` for the namespace of the website only (`platform/addons/argo-rollouts`), so it creates no pod for this service | the first start |
| Topic, user and ACLs | `deploy/platform/kafka.yaml`, applied by the provision Job of S7.6 | the first start |
| Write for the producers | user-service and core-service write to `notifications`, and the grants of S7.6 allow only Read and Describe on the topic of another service | every event |
| Grant on the IAM topic, and the exemption for the topic name | `deploy/platform/kafka-grants.yaml` | the first start |
| Kafka CA | ConfigMap `kafka-ca` with the key `ca.crt` in the namespaces of the service (assumption) | the first start |
| Secrets | `kafka-user-notification-service` (key `password`) and `valkey-notification-service` (key `urls`), sealed by a maintainer (assumption). The plan of this repository (D19) names them otherwise and puts them in a folder `sealed` of the chart; the admission rules refuse a SealedSecret in the chart, so the platform has to say where they go | the first start |
| Kafka address | `kafka.kafka.svc.cluster.local:9093`, in test `kafka.kafka-test.svc.cluster.local:9093`, SCRAM over TLS (assumption) | the first start |
| Metrics | the namespaces in `watch` and `targets` of the observability add-on, and `scrapePorts: [8080]` in the tenant file; that port also serves the API, so it stays closed to the monitoring until then; then set `monitoring.serviceMonitor` and `canaryAnalysis.enabled` in the chart | the analysis |
| Smoke Job | the policy `vilna-tenancy-load-jobs` refuses every Job of Argo Rollouts but the synthetic load; then set `smoke.enabled` | the smoke Job |
| Route | the `route-register` Job of S7.7, with `deploy/routes/notification-service.json` | clients |
| Library keys | variables from Secrets, a CA volume, `minReadySeconds`, an analysis argument with `podTemplateHashValue`, metrics on the HTTP port | removing `_helpers.tpl` |
| CRM address | `CORS_ALLOWED_ORIGINS`: `app.vilnacrm.com` and `app.vilnacrmtest.com` are the addresses of the old hosting (assumption) | the WebSocket |
| Alert on the p95 of the delivery | the number comes from a capacity run on the test cluster (S17.6) | nothing |
| Promotion | `promote.yml` asks for `/version.json` and an analysis at the edge, which a service behind the gateway does not have | prod |

In the route file `UPSTREAM` and `https://crm.example.test` are placeholders, as in the file of the user service: the Job that applies the file puts in the id of the upstream and the origin of the CRM.

## Requests to the maintainers

Agents do not edit protected files or workflows here, so these changes wait for a maintainer. The protected ones need the label `approved-config-change`.

1. **Lint rule for chart templates (S17.2).** Go templates are not YAML. In `.yamllint.yml` add the line `deploy/chart/templates/` to `ignore`, and in `.prettierignore` add the same line. Nothing else changes: the values and the tests stay linted. Then rename `deploy/chart/templates/all.yaml.txt` to `all.yaml`; from then on `scripts/validate-service-chart.sh` fails on a remaining `.yaml.txt`.
2. **Invariants rule for reusable workflows.** `scripts/check-invariants.sh`, rule (a), asks every job for `timeout-minutes`. GitHub refuses that key in a job that calls a reusable workflow, so the two callers below cannot pass. Exempt a job whose own `uses:` names a reusable workflow of `VilnaCRM-Org/bootstrap-infrastructure` at a full commit SHA; every other job keeps the rule.
3. **Callers.** After that, move `deploy/platform/workflows/service-publish.yml` and `deploy/platform/workflows/service-ci.yml` to `.github/workflows/`.
4. **Canary test in CI.** The Bats tests already run the chart check. For the canary test, which no workflow runs yet, add a job like `smoke` to `.github/workflows/helm.yml`, with the cluster name `notification-canary` and `scripts/ci/chart-canary.sh`.
5. **One chart under the name.** `.github/workflows/publish.yml` pushes the older chart to the same package on every release. Take out its packaging step (from line 147) before the variable that switches `service-publish` on is set.
6. **Time of the arm64 build.** The called workflow builds both platforms in 60 minutes, arm64 under emulation, and the `Dockerfile` does not cross-compile. Nobody measured it. Run it once before relying on it; if it is too slow, the builder stage has to cross-compile or the platform has to offer a native runner.
7. **Settings.** The environment `publish` with the signing secrets of the platform, and both packages (image and chart) public in GHCR: the release pull request leaves out a service that it cannot read.

Not protected, but left out because the open pull requests 35 and 36 change the same files: the row of ADR 0034 and the mark "amended by 0034" at ADR 0028 in `docs/adr/README.md`, and the row of this page in `docs/README.md`. Add them once those two are merged or closed.

## Removing the Strimzi examples

The platform runs Kafka as a plain StatefulSet without an operator, so `deploy/strimzi` describes a cluster that VilnaCRM will not have. Decision D3 of the plan keeps it as an optional example; the proposal is to change that and remove it together with the older chart once the new chart runs in test. One change has to touch all of these:

| What | Where |
| --- | --- |
| Delete | `deploy/strimzi`, `deploy/helm/notification-service`, `scripts/ci/helm-smoke.sh`, `scripts/validate-helm-chart.sh` |
| Port to `deploy/chart` and the stand-ins of `scripts/ci/chart-canary` | `scripts/ci/capacity.sh` and `tests/Load/k8s/capacity` |
| Workflows (maintainer) | `.github/workflows/helm.yml` line 45 and the job `smoke`; `.github/workflows/publish.yml` from line 147, which packages the older chart under the same name in the registry as the new one |
| Protected test (maintainer) | `tests/CLI/bats/make_helm_chart.bats` lines 19 and 20 |
| Make | `make/service.mk`: `validate-helm-chart`, `HELM_CHART_DIR`, `HELM_EXAMPLES_DIR` |
| Documents | `README.md` lines 71 and 88, [the index](README.md), [load-testing.md](load-testing.md), [org-e2e.md](org-e2e.md), [deployment.md](deployment.md), [environment.md](environment.md), [operations.md](operations.md), [architecture.md](architecture.md), [make-targets.md](make-targets.md), [make-targets-service.md](make-targets-service.md), [repository-settings-service.md](repository-settings-service.md) |

For a maintainer only: `AGENTS.md` line 63 and `.claude/skills/verification-workflow/SKILL.md` line 28.

## Merge order

1. The chart and the requests of this repository. Nothing is deployed by it.
2. The requests to the maintainers, in their order.
3. In bootstrap-infrastructure: Kafka and Valkey, the provision Job, the grants, the tenant and the namespace of the service for Argo Rollouts.
4. The Secrets, sealed for test. Then the publish switch, the first release pull request and `deploy.test: true`.
5. In test: metrics, then `canaryAnalysis.enabled`; the policy for the Job, then `smoke.enabled`; then the route.
6. The removal of the Strimzi examples.
7. Prod, after the promotion rule for services behind the gateway is settled.

## Open questions

1. Does the session that owns this service accept the change, and who reviews its later steps (S17.1)?
2. Are the names in [What the platform must provide](#what-the-platform-must-provide) that are marked as assumptions right?
3. Does the Valkey of the platform use TLS with a private CA? The service trusts only public roots there today, so a private CA needs a new setting first.
4. Does the topic keep its name `notifications`, with an exemption from the prefix rule? Renaming it would change every producer.
5. How is a service behind the gateway promoted to prod, without `/version.json` and an edge route?
