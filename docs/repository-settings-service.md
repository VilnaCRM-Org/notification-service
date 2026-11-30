# Repository settings of this service

The jobs of the workflows that this service adds to those of the template. [`repository-settings.md`](repository-settings.md) is synchronised from the template and lists the jobs of the template; this file lists the others, in the same format, and the check of the invariants (rule (d)) reads both.

## `helm.yml` (Helm)

| Job | Check name | Gate | Required |
| --- | --- | --- | --- |
| `changes` | Changes (Helm) | none (decides which jobs run) | yes |
| `chart` | Helm chart | none (`scripts/validate-helm-chart.sh`, the script of `make validate-helm-chart`) | yes |
| `smoke` | Helm chart on kind | none (installs the chart on a kind cluster with Strimzi, `scripts/ci/helm-smoke.sh`) | yes |

The two jobs have no gate target and no place in `make ci` (see the CI-only steps in [`make-targets.md`](make-targets.md#ci-only-steps)): `chart` runs the script of `make validate-helm-chart`, and `smoke` needs a cluster. A documentation-only change skips both code jobs, like those of the template.

## `repository.yml` (Repository)

| Job | Check name | Gate | Required |
| --- | --- | --- | --- |
| `alerts` | Alert rules | none | yes |

`alerts` runs `scripts/validate-alerts.sh`: `promtool` checks the `PrometheusRule` of `deploy/observability/` and runs its rule tests, and the script checks that every alert has a test that fires it and a runbook section in [operations.md](operations.md#alerts-and-runbooks). It is not a gate of `make ci` (the list of gates is protected configuration), so `make validate-alerts` is the local command for it and it is not in the table of gates of the template. Mark it as a required status check of the branch protection of `main`; it depends on the change detection and is skipped for a documentation-only change.
