# Repository settings of this service

The jobs of the workflows that this service adds to those of the template. [`repository-settings.md`](repository-settings.md) is synchronised from the template and lists the jobs of the template; this file lists the others, in the same format, and the check of the invariants (rule (d)) reads both.

## `helm.yml` (Helm)

| Job | Check name | Gate | Required |
| --- | --- | --- | --- |
| `changes` | Changes (Helm) | none (decides which jobs run) | yes |
| `chart` | Helm chart | none (`scripts/validate-helm-chart.sh` and `scripts/validate-service-chart.sh`, the scripts of `make validate-helm-chart` and `make validate-service-chart`) | yes |
| `smoke` | Helm chart on kind | none (installs the chart on a kind cluster with Strimzi, `scripts/ci/helm-smoke.sh`) | yes |

The two jobs have no gate target and no place in `make ci` (see the CI-only steps in [`make-targets.md`](make-targets.md#ci-only-steps)): `chart` runs the scripts of `make validate-helm-chart` and `make validate-service-chart`, the second with the library chart from GHCR, and `smoke` needs a cluster. A documentation-only change skips both code jobs, like those of the template. On a draft the first step of `smoke` fails at once; it runs when the pull request is ready for review.

## `org-e2e.yml` (Org e2e)

| Job | Check name | Gate | Required |
| --- | --- | --- | --- |
| `harness` | Org e2e harness | none (`scripts/e2e-org.sh check`, the script of `make e2e-org-check`; it ends green on a change that no harness test reads) | yes, once a maintainer adds it after its first green run |
| `guard` | Org e2e guard | none (decides `run` or `skip` and resolves the gateway commit once, `scripts/e2e-org.sh guard`) | no (it runs for the nightly, a dispatch and the `org-e2e` label only) |
| `build-gateway` | Org e2e gateway image | none (builds the pinned api-gateway-service commit and hands the image over as an artifact) | no (stack run only) |
| `build-service` | Org e2e service image | none (builds this checkout and hands the image over as an artifact) | no (stack run only) |
| `suite` | Org e2e suite | none (`scripts/e2e-org.sh run` with the loaded images, the script of `make e2e-org`) | no (45 minutes and the whole stack: a pull request runs it when a maintainer adds the label `org-e2e`, and a push does not run it again) |

The jobs have no gate target and no place in `make ci`: `make e2e-org` needs Docker and takes too long for a gate. Only `harness` starts for an ordinary pull request. The nightly runs at 02:17 UTC on the pinned versions of `tests/e2e/org/images.lock` and is skipped when the head commit already passed it; the weekly run on Monday at 03:47 UTC builds the main commit of the gateway. The Docker Hub pulls log in with the secret `DOCKERHUB_TOKEN` (a read-only token) and the variable `DOCKERHUB_USERNAME` when the secret exists; a fork has neither and pulls anonymously, which can meet the rate limit.

## The step "Alert rules" of `repository.yml`

The job `repository-checks` has one step that the template does not have: `scripts/validate-alerts.sh`. `promtool` checks the `PrometheusRule` of `deploy/observability/` and runs its rule tests, and the script checks that every alert has a test that fires it and a runbook section in [operations.md](operations.md#alerts-and-runbooks). It is not a gate of `make ci` (the list of gates is protected configuration), so `make validate-alerts` is the local command for it and it is not in the table of gates of the template. It runs for every change.
