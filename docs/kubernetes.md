# The VilnaCRM clusters

How the service runs on the k3s clusters of VilnaCRM (`test` and `prod`), which Argo CD fills from git: the chart in `deploy/chart`, what the platform must provide, and what a maintainer must do. The decision is [ADR 0034](adr/0034-the-service-runs-on-the-library-chart.md). The older chart in `deploy/helm/notification-service`, for a cluster with Strimzi, is described in [deployment.md](deployment.md) and goes away later ([Removing the Strimzi examples](#removing-the-strimzi-examples)).

Nothing here is deployed yet: `deploy.test` and `deploy.prod` of the tenant are off, and so is the publishing. The names below are those of `main` of bootstrap-infrastructure on 2026-12-27 (v0.85.0, commit `7239074`), which holds the platform side of the backends, Kafka and Valkey, all switched off. Its order for all backends is in its document "Backend launch".

- [The chart](#the-chart)
- [Release and canary](#release-and-canary)
- [Streams](#streams)
- [Smoke Job](#smoke-job)
- [Checks](#checks)
- [What the platform must provide](#what-the-platform-must-provide)
- [Requests to the maintainers](#requests-to-the-maintainers)
- [Removing the Strimzi examples](#removing-the-strimzi-examples)
- [Owner steps for test](#owner-steps-for-test)
- [Owner steps for prod](#owner-steps-for-prod)
- [Rehearsal on prod](#rehearsal-on-prod)
- [Questions of the plan](#questions-of-the-plan)

## The chart

Most objects of `deploy/chart` come from the library chart `vilna-service`, whose keys are documented in bootstrap-infrastructure, in its document "vilna-service chart". `deploy/chart/templates/_helpers.tpl` adds what the library has no key for: two variables from Secrets, the volumes with the CAs of Kafka and Valkey, `minReadySeconds`, the own canary steps, the sealed URLs of Valkey, the alerts and the smoke Job.

The platform installs the same chart a second time, in the namespace `kafka` or `kafka-test`, for the topic, the user and the rights. There it renders only the declaration, the sealed password and the Job `provision-notification-service`, and nothing of the service. The declaration is `vilna-service.kafka` in `values.yaml`, switched off. The values of an environment only switch it on and add the two sealed passwords; `make validate-service-chart` refuses anything else in them.

| File | Content |
| --- | --- |
| `values.yaml` | everything that test and prod share |
| `values-test.yaml` | 1 replica, the Kafka of test |
| `values-prod.yaml` | 2 replicas, the Kafka of prod |
| `values-local.yaml` | a disposable cluster; the chart package leaves it out |
| `release.yaml` | the released digests; only the release App of bootstrap-infrastructure writes it, and until its first release it names no digest and nothing is deployed |
| `vilna-service.digest` | the digest of the library chart that the check compares |

The service listens on port 8080 there, because 8081, the default of the image, is the control port of the gateway. `CORS_ALLOWED_ORIGINS` names the pages of the CRM: without it the service answers 403 to the WebSocket of a browser. It asks for the egress classes `kafka` and `valkey-history` and for nothing else, and it has no route at the edge: clients reach it through the gateway, which decides who may subscribe.

The templates end in `.yaml.txt`, which Helm renders like any other template (the check compares the rendered objects), until the lint rule of [Requests to the maintainers](#requests-to-the-maintainers) exists.

## Release and canary

A push to `main` first checks that the values of test are complete (`make platform-readiness`), then builds, signs and publishes the image and the chart, once the caller of [Requests to the maintainers](#requests-to-the-maintainers) is in place. The release App then opens a pull request that writes `deploy/chart/release.yaml`, and Argo CD deploys test from it. The promotion to prod moves the branch that prod is deployed from.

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

`deploy/platform/verification.yaml` declares the larger suites for `deployed-verify.yml` of the platform, and says what each of them still lacks. The alerts of `deploy/observability/prometheusrule.yaml` are in the chart as well, as a copy that the check compares; `monitoring.alerts` switches them on. The dashboard is `deploy/observability/grafana-dashboard.json`; its last row shows the pods of each revision during a canary.

## Checks

`make validate-service-chart` runs `scripts/validate-service-chart.sh`: the signature and digest of the library, the unit tests in `deploy/chart/tests`, lint and render for every environment with the optional objects off and on, the second installation in the namespace of Kafka, the schemas, the admission rules of the platform, and `scripts/check-platform-requests.py`, which compares the route file, the Kafka declaration, the alerts and the event types with the rest of the repository. The job `chart` of `.github/workflows/helm.yml` runs the script on every pull request that changes code; its negative tests are in the nightly Bats suite.

`scripts/ci/chart-canary.sh` tests the chart on a disposable kind cluster with Argo Rollouts. Its header lists what it checks. It takes about ten minutes. Its Kafka and its Valkey speak TLS with a private authority and give the service the rights of the platform and no more.

`make platform-readiness` names what the values of an environment still lack before a release; it fails until the credentials are sealed ([make-targets-service.md](make-targets-service.md)).

## What the platform must provide

This is the whole list. "Ready, off" means that `main` of bootstrap-infrastructure holds it, switched off.

| # | Need | State | Exactly what is missing |
| --- | --- | --- | --- |
| 1 | Tenant, namespaces, quota, network policies | ready, off | nothing before the first release. `deploy/platform/tenant.yaml` is the final state |
| 2 | Own Argo Rollouts controller | ready, off | the namespace `argo-rollouts-notification-service` enabled in the add-on `namespaces`, then `enabled: true` in the add-on of that name. Without it nothing reconciles the Rollout |
| 3 | Sealed Secrets | ready, off | switched on. The list `additionalNamespaces` has our namespaces but not `kafka-test` and `valkey-test` (prod: `kafka` and `valkey`), and the policy `vilna-kafka-tenant` has to admit the Role and the RoleBinding of Sealed Secrets. Without both the password of row 8 never opens for Kafka |
| 4 | Kafka and Valkey running | ready, off | the private authority of each cluster, which needs cert-manager and the replicator; the Secrets `kafka-admin`, `kafka-tls`, `valkey-tls` and `valkey-acl`, then `enabled: true` in both add-ons. The entries under `messaging` of the observability add-on belong to it, or no alert covers them |
| 5 | `kafka: true` in the tenant | open | lift the refusal TN001, and create the second Application, `notification-service-kafka` and in test `notification-service-test-kafka`, with the sync option `FailOnSharedResource=true` |
| 6 | Kafka user, ACLs and the topic `notification.unread-counts.v1` | ready, off | nothing: the prefix `notification.` is ours, `Read` and `Describe` on `notifications` and `iam.events.v1` are granted, and the declaration is in our chart. The test fixture of the platform still says that this service has no topic |
| 7 | ConfigMaps `kafka-ca` and `valkey-ca`, key `ca.crt`, in both namespaces of the service | ready, empty | the public certificate of each authority, for each environment, in `authorities.kafka` and `authorities.valkey` of the values of the tenancy chart. Without them no pod starts |
| 8 | Secret `kafka-user-notification-service`, key `notification-service` | ready here, empty | the owner seals one password twice ([Seal the credentials](#seal-the-credentials)) |
| 9 | Secret `valkey-notification-service`, key `urls` | ready here, empty | the owner seals the URL, and the hash of its password goes into the Secret `valkey-acl` of Valkey |
| 10 | Topics of other services | open, not ours | user-service declares `notifications`; until it exists our pods do not get ready. api-gateway-service declares `iam.events.v1`; until it exists our pods are ready, but the smoke Job and the canary analysis fail, because nothing would end the streams of a revoked session. **The order of the platform launches the gateway after this service, so its topic has to come earlier:** the Application of the gateway for Kafka, not the gateway itself. core-service has declared no topic for notifications yet. When it does, reading a second topic is a change of this service, with a grant for it |
| 11 | Metrics | the tools are ready, off | one pull request at the switch-on, as "Switch on the metrics" of the document "Backend launch" says. Our lines are written already, in `backend.yaml` among the test values of the observability add-on. **These lists replace those of the base values: keep every entry that is there**, or the canary analyses of the website and the CRM are cut off. In the tenant: `scrapePorts: [8080]`; the port also serves the API, so it stays closed to the monitoring until then. Before that, the policy for metrics has to require `followRedirects: false`, which our chart sets. Then set `monitoring.serviceMonitor`, `monitoring.alerts` and `canaryAnalysis.enabled` in our chart |
| 12 | Alerts and dashboard | alerts ready here, off | who receives an alert is open for the owner. The dashboard is one for Grafana; the plan makes dashboards with Perses (S36.19), so it has to be translated |
| 13 | Library chart | open | keys for variables from Secrets, CA volumes, `minReadySeconds`, an analysis argument with `podTemplateHashValue`, metrics on the HTTP port. They block nothing; each one removes a part of `_helpers.tpl` |
| 14 | Release | partly ready | a manual run of `release-pr.yml` may name this service. Open: `notification-service` in `BASELINES` and `MERGERS` of the script that decides who may write a release, the release App on this repository and its rulesets |
| 15 | Route | ready in the library chart, off | the client of the gateway for the Job `route-register`, and a gateway that admits our account. Then `routeRegister` in our chart with `deploy/routes/notification-service.json`. Without it no client reaches the service |
| 16 | Promotion to prod and rollback | open | `promote.yml` and `service-rollback.yml` know `website` and `crm` only, and ask for `/version.json` at the edge, which a service behind the gateway does not have. The owner decided on the image digest of the Rollout and the smoke Job instead. The gate for the chart (`analysis_gap` of the platform) also refuses it: it asks for the analysis of the library, a weighted route, `minRequestRate` and no weight above 80, which a canary by pods cannot have. So the platform needs a variant of this gate for services behind the gateway that accepts our `canaryAnalysis` |
| 17 | Verification of a deployed revision | ready, off | a host in `SITES` of the platform and suites here that take `SITE_URL` (`deploy/platform/verification.yaml`). Not needed for the first deploy |

Settled since the first version of this page: the addresses of Kafka and Valkey, the CA of Valkey, which the service now reads from a file, the address of the CRM (`app.vilnacrm.com`, `app.vilnacrmtest.com`), and the smoke Job, which needs no change of a policy any more.

In the route file `UPSTREAM` and `https://crm.example.test` are placeholders, as in the file of the user service: the Job that applies the file puts in the id of the upstream and the origin of the CRM.

## Requests to the maintainers

Agents do not edit protected files or workflows here, so these changes wait for a maintainer. The first two are ready as patches: apply each on a branch of its own with `git apply`. A pull request with a protected file needs the label `approved-config-change`.

1. **`deploy/platform/patches/templates-and-callers.patch`** (S17.2 and the publishing).
   - `.yamllint.yml` and `.prettierignore` leave out `deploy/chart/templates/`, because a Go template is not YAML. The values and the tests stay linted. The template gets its name `all.yaml`.
   - `scripts/check-invariants.sh`, rule (a), asks every job for `timeout-minutes`, which GitHub refuses in a job that calls a reusable workflow. The patch exempts a job whose own `uses:` names a reusable workflow of bootstrap-infrastructure at a full commit; every other job keeps the rule.
   - The two callers move from the folder `workflows` beside the patches to `.github/workflows/`. The platform accepts a release only after a green run of a workflow with the file name `publish.yml`. So the present `publish.yml`, which publishes the image of a GitHub release, becomes `release-image.yml`, with the identity that it signs with, and loses its last step: that step pushed the older chart to the package that the new chart gets. No release exists yet, so nobody verifies the old name.
   - Both callers name v0.83.0 of bootstrap-infrastructure. The image policy of the clusters, which is off today, lists the commits of `service-publish.yml` whose signatures it will accept: v0.53.0 and v0.83.0. A newer one can be released, but the policy would refuse its images until the platform lists it.
   - `publish` stays skipped until the repository variable `NOTIFICATION_SERVICE_PUBLISH_ENABLED` is `true`.
2. **`deploy/platform/patches/canary-in-ci.patch`**. A job of `.github/workflows/helm.yml` runs `scripts/ci/chart-canary.sh` on a kind cluster.
3. **Settings.** The environment `publish` with the signing secrets of the platform, the release App with its rulesets (release branches, the branch of prod and the tags of prod), the label `hold-prod`, and both packages (image and chart) public in GHCR: the release pull request leaves out a service that it cannot read.

### The time of the build

The called workflow builds the images for amd64 and arm64 in one job of at most 60 minutes and emulates arm64. So the compiler of the `Dockerfile` always runs on the platform of the builder and cross-compiles for the other one; only the last stage, which runs no command, is of the target platform. Measured on 2026-12-27 on 4 CPUs with an empty cache and other work beside it: the arm64 image took 7 minutes, in a sandbox that took the cross compiler from Ubuntu instead of Debian. Its binary starts under emulation. user-service measured the emulated build of the same kind: its first compile step took 1,333 s, against 84 s without emulation. The whole called workflow has not run yet.

## Removing the Strimzi examples

The platform runs Kafka as a plain StatefulSet without an operator, so `deploy/strimzi` describes a cluster that VilnaCRM will not have. Decision D3 of the plan keeps it as an optional example; the proposal is to change that and remove it together with the older chart once the new chart runs in test. One change has to touch all of these:

| What | Where |
| --- | --- |
| Delete | `deploy/strimzi`, `deploy/helm/notification-service`, `scripts/ci/helm-smoke.sh`, `scripts/validate-helm-chart.sh` |
| Port to `deploy/chart` and the stand-ins of `scripts/ci/chart-canary` | `scripts/ci/capacity.sh` and `tests/Load/k8s/capacity` |
| Workflows (maintainer) | the step `scripts/validate-helm-chart.sh` of the job `chart` in `.github/workflows/helm.yml` and the job `smoke`; `release-image.yml` no longer publishes the older chart once the patch of [Requests to the maintainers](#requests-to-the-maintainers) is in |
| Protected test (maintainer) | `tests/CLI/bats/make_helm_chart.bats` lines 19 and 20 |
| Make | `make/service.mk`: `validate-helm-chart`, `HELM_CHART_DIR`, `HELM_EXAMPLES_DIR` |
| Documents | `README.md` lines 71 and 88, [the index](README.md), [load-testing.md](load-testing.md), [org-e2e.md](org-e2e.md), [deployment.md](deployment.md), [environment.md](environment.md), [operations.md](operations.md), [architecture.md](architecture.md), [make-targets.md](make-targets.md), [make-targets-service.md](make-targets-service.md), [repository-settings-service.md](repository-settings-service.md) |

For a maintainer only: `AGENTS.md` line 63 and `.claude/skills/verification-workflow/SKILL.md` line 28.

## Owner steps for test

One line is one step, in this order. "Platform" is a pull request of bootstrap-infrastructure, "here" one of this repository. Before step 14 nothing of this service runs.

| # | Do | Must be seen |
| --- | --- | --- |
| 1 | Here: apply `templates-and-callers.patch` with the label `approved-config-change` ([Requests to the maintainers](#requests-to-the-maintainers)) | every check of the pull request is green, and `publish` is skipped on `main` |
| 2 | Platform: rows 2 and 3 of [the list](#what-the-platform-must-provide) for test | `sealed-secrets` and `argo-rollouts-notification-service` are Healthy in test |
| 3 | [Seal the credentials](#seal-the-credentials) for test | three blobs and one hash, and no line says `FAILED` |
| 4 | Platform: rows 4 and 7 for test, with the hash of step 3 in the Secret `valkey-acl` under the key `notification-service` | Kafka and Valkey are Healthy; `kafka-ca` and `valkey-ca` are in `notification-service-test` |
| 5 | user-service runs in test, and the Application `api-gateway-service-test-kafka` of the gateway is on (row 10) | the topics `notifications` and `iam.events.v1` exist |
| 6 | Here: in `values-test.yaml` the three blobs and `vilna-service.kafka.enabled: true` ([where they go](#seal-the-credentials)), and `serviceMonitor: true` and `alerts: true` under `monitoring` | `make platform-readiness` passes |
| 7 | Settings of this repository. First allow the event `pull_request_target` for the workflow `service-ci.yml` only (`crm-launch.md` of bootstrap-infrastructure), or GitHub never starts that check. Then the rulesets `main: checks`, with `release / Release shape` beside the checks of today, and `main: history` (`service-release.md`, "Proposed rules for main") | a new pull request shows `release / Release shape` as required, and it reports |
| 8 | The environment `publish` with `main` as its only branch, before its secrets `COSIGN_PRIVATE_KEY` and `COSIGN_PASSWORD`: GitHub creates a missing environment without protection | its settings name only `main` |
| 9 | The variable `NOTIFICATION_SERVICE_PUBLISH_ENABLED` set to `true`. Then merge one more pull request | `publish` is green and names a digest |
| 10 | The release App on this repository, without a break its rulesets, and the label `hold-prod` | as a person, `git push origin main:refs/heads/release/test` is refused |
| 11 | Make the packages `notification-service` and `charts/notification-service` public. Platform: row 14, with the commit of step 9 as the first reviewed one | `docker pull` of the digest works without a login |
| 12 | Platform: row 11, a receiver for the alerts, and `notification-service-test` on the status page, which shows the result of the next steps | the metrics add-on is Healthy, and the page lists the namespace |
| 13 | The first release: `gh workflow run release-pr.yml -R VilnaCRM-Org/bootstrap-infrastructure -f service=notification-service`, then merge the pull request that it opens here. Nothing runs yet | `deploy/chart/release.yaml` names both digests |
| 14 | Platform: row 5 for test. Not before step 13: the chart renders nothing without the digest of a release, also in `kafka-test` | the Application `notification-service-test-kafka` is Healthy: its Job made the topic, the user and the rights |
| 15 | Platform: `deploy.test: true` for the tenant | the Rollout is Healthy with one pod, and the smoke Job has passed |
| 16 | Here: `canaryAnalysis.enabled: true` for test, once the six metrics of `canary-health` have a series. The first revision skips the analysis anyway | the next canary is measured |
| 17 | The route (row 15), when the gateway runs in test | a logged-in user holds a stream open through the gateway |

Way back: `deploy.test: false` stops new releases, but Argo CD keeps the Application and its pods until a person deletes the Application. Any other value of the variable of step 9 stops the publishing.

### Seal the credentials

In one Bash session, with `kubeseal`, `openssl`, `curl` and the public certificate of Sealed Secrets of **this** cluster as `sealing-test.crt` or `sealing-prod.crt` (`platform-tree.md` of bootstrap-infrastructure, "Switch-on order", says how to take it out of the escrow file). The first line names the environment. The block seals nothing with a certificate whose fingerprint is not the one that the platform recorded for that cluster. Never use one password in two environments. No password is shown, stored in a file or put on a command line; a blob and the hash may be copied.

```bash
bash
```

```bash
environment=test # or prod
[ -n "$BASH_VERSION" ] || exit 1
set -o pipefail
case "$environment" in
  test) ns=notification-service-test kafka=kafka-test valkey=valkey-test stack=rehearsal ;;
  prod) ns=notification-service kafka=kafka valkey=valkey stack=main ;;
esac
cert="sealing-$environment.crt"
recorded=$(curl -fsS "https://raw.githubusercontent.com/VilnaCRM-Org/bootstrap-infrastructure/main/pulumi/clusters/Pulumi.$stack.yaml" | sed -n 's/.*:sealingCertSha256: *//p')
[ "${#recorded}" -eq 64 ] && [ "$(openssl x509 -in "$cert" -outform DER | sha256sum | cut -d ' ' -f 1)" = "$recorded" ] \
  || { echo "FAILED: $cert is not the certificate of $environment" >&2; cert=; }
# seal <namespace> <name of the Secret> <where the blob goes>: reads the value from the standard input
seal() {
  local plain blob
  IFS= read -rd '' plain
  [ -n "$plain" ] && [ -n "$cert" ] || { echo "$3: FAILED, no value or no certificate" >&2; return 1; }
  blob=$(printf '%s' "$plain" | kubeseal --raw --scope strict --cert "$cert" --namespace "$1" --name "$2" --from-file=/dev/stdin) \
    || { echo "$3: FAILED" >&2; return 1; }
  printf '%s: %s\n' "$3" "$blob"
}
# fresh <name>: makes a password, and says so when that fails
fresh() { password=$(openssl rand -hex 32) && [ "${#password}" -eq 64 ] || { echo "$1: FAILED, no password was made" >&2; return 1; }; }
if fresh Kafka; then
  printf '%s' "$password" | seal "$kafka" kafka-user-notification-service vilna-service.kafka.sealedUsers.platform.notification-service
  printf '%s' "$password" | seal "$ns" kafka-user-notification-service vilna-service.kafka.sealedUsers.service.notification-service
fi
if fresh Valkey; then
  printf 'rediss://notification-service:%s@valkey-history.%s.svc.cluster.local:6379' "$password" "$valkey" \
    | seal "$ns" valkey-notification-service sealedValkeyUrls
  printf 'Secret valkey-acl, key notification-service: %s\n' "$(printf '%s' "$password" | sha256sum | cut -d ' ' -f 1)"
fi
unset password
```

The three blobs go into the values of the environment, and nothing else about Kafka does:

```yaml
sealedValkeyUrls: <blob>
vilna-service:
  kafka:
    enabled: true
    sealedUsers:
      platform: { notification-service: <blob> }
      service: { notification-service: <blob> }
```

A new password later: seal it the same way, and first change what the store knows, which is the platform blob of Kafka or the hash of Valkey. Valkey reads the hash at its start only, so restart its StatefulSet `valkey-history`; until then the old password still works. Our pods read their Secrets at the start only too, so end with a restart of the Rollout. Between the two the history does not answer. The same restart of Valkey is needed in step 4 when Valkey already runs with another hash for this service.

## Owner steps for prod

They follow after a good week in test, and wait for row 16.

| # | Do | Must be seen |
| --- | --- | --- |
| 1 | Platform: rows 2 to 4 and 7 for prod, in the order of steps 2 to 4 above, with credentials sealed for prod | the add-ons are Healthy in prod |
| 2 | user-service runs in prod, and the Application `api-gateway-service-kafka` is on | the topics `notifications` and `iam.events.v1` exist |
| 3 | Run the capacity test ([load-testing.md](load-testing.md)): the budget of 50 ms for the fan-out is provisional until then | the run stays within the budget, or the owner accepts another one |
| 4 | Here: the three blobs and `vilna-service.kafka.enabled: true` in `values-prod.yaml`; the metrics, the alerts and the analysis as in test | `make platform-readiness PLATFORM_ENV=prod` passes on the branch |
| 5 | Set the variable of the platform that lets **Promote** look at this service, and start it: it has to see the release that runs in test. Only then merge the pull request of step 4 and the release that follows from it, and no other until it is promoted | the run says `test serves` this release, and the next canary has ended well in test |
| 6 | Start **Promote** again after test has served that release for 30 minutes. Then take the variable away, so that nobody watches prod before the service runs there | the branch of prod exists here and names its digest |
| 7 | Platform: row 5, `scrapePorts` and the metrics for prod, while no canary runs. Then `deploy.prod: true` for the tenant, never before step 6: while the branch is missing, it stops the updates of **every** service. Set the variable again | the Application `notification-service-kafka` is Healthy, then two pods are ready and the smoke Job has passed |
| 8 | The [rehearsal](#rehearsal-on-prod), before the route and the first client | its record |
| 9 | The route, then the [removal of the Strimzi examples](#removing-the-strimzi-examples) | clients hold their streams through a restart |

The prepared workflow checks the values of test only, because a release goes to test first. Step 4 is the check for prod.

## Rehearsal on prod

S17.9 proves on the real prod that a bad release goes away by itself. It is the work of a person with access to prod, and nothing of it has been run. Do it before the first client uses the service. It needs rows 1 to 14 and 16, the analysis switched on, and two good releases that prod has served, because a rollback needs an older one.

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
| Are the names of the platform right? | Yes; see the list above |
| Does Valkey use a private CA? | Yes. `VALKEY_TLS_CA_FILE` names it ([ADR 0035](adr/0035-the-unread-counts-have-a-topic-of-their-own.md)) |
| Does the topic keep its name `notifications`? | Yes. It belongs to user-service, which lists it as a name from before the naming rule. This service only reads it |
| May the service write to it? | No. The unread counts have a topic of their own |
| Where does the smoke test run? | After the sync, not as a step of the canary |

The owner decided on 2026-12-26:

1. **Who writes to `notifications`?** Only user-service. core-service gets a topic of its own, and this service then reads both, which is a change of its own here.
2. **How is a service behind the gateway promoted to prod?** By the image digest and the smoke Job (row 16), not by a public `/version.json`.
3. **Where do the certificates of Kafka and Valkey come from?** From a private authority in each cluster, as the platform proposes.
4. **What may wait?** The lint rule for a maintainer, the route for S7.7, the deployed verification and the dashboard for Perses. The Job for the topic is proven at the first sync in test. The budget of 50 ms for the fan-out is provisional until a capacity run before prod.
