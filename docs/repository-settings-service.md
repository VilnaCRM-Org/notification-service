# Repository settings of this service

The jobs of the pull-request workflows that this service adds to the template, in the table format of [repository-settings.md](repository-settings.md). `make validate-invariants` accepts a job that is listed there or here.

## `repository.yml` (Repository)

| Job | Check name | Gate | Required |
| --- | --- | --- | --- |
| `alerts` | Alert rules | none | yes |

`alerts` runs `scripts/validate-alerts.sh`: `promtool` checks the `PrometheusRule` of `deploy/observability/` and runs its rule tests, and the script checks that every alert has a test that fires it and a runbook section in [operations.md](operations.md#alerts-and-runbooks). It is not a gate of `make ci` (the list of gates is protected configuration), so `make validate-alerts` is the local command for it and it is not in the table of gates of the template. Mark it as a required status check of the branch protection of `main`; it depends on the change detection and is skipped for a documentation-only change.
