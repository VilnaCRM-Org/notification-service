# Repository settings of this service

The jobs of the workflows that this service adds to those of the template. [`repository-settings.md`](repository-settings.md) is synchronised from the template and lists the jobs of the template; this file lists the others, in the same format, and the check of the invariants (rule (d)) reads both.

## `helm.yml` (Helm)

| Job | Check name | Gate | Required |
| --- | --- | --- | --- |
| `changes` | Changes (Helm) | none (decides which jobs run) | yes |
| `chart` | Helm chart | G32 | yes |
| `smoke` | Helm chart on kind | none (installs the chart on a kind cluster with Strimzi, `scripts/ci/helm-smoke.sh`) | yes |

The `smoke` job has no gate target: it needs a cluster, so it has no place in `make ci` (see the CI-only steps in [`make-targets.md`](make-targets.md#ci-only-steps)). A documentation-only change skips both code jobs, like those of the template.
