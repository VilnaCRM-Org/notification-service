---
name: load-testing
description: Use when adding, changing or running a K6 scenario or a latency budget.
---

# Load Testing

## Use This Skill When

- A K6 scenario under `tests/Load/scripts/` is added or changed.
- A latency budget in `tests/Load/config.json.dist` is questioned or measured.
- A load profile has to be run locally or in a Kubernetes cluster.

## Commands

- `make smoke-load-tests` runs every scenario with the smoke profile; always start here.
- `make execute-load-tests-script scenario=<name>` runs one scenario with all four profiles; set `runSmoke=false`, `runAverage=false`, `runStress=false` or `runSpike=false` (each defaults to `true`) to skip profiles.
- `make load-tests` runs every scenario with all four profiles.
- `make k8s-load-tests` runs one scenario as a Kubernetes Job against the deployed service (`scenario=<name>`, default `health`; `profile=smoke|average|stress|spike|all`, default `smoke`; `namespace=<ns>`, `api_host=<service>`, `api_port=<port>`, `remote_write_url=<url>`, `keep_job=true`); it needs `kubectl` and a cluster, not Docker.
- `make lint-load-tests` lints and format-checks the load-test JavaScript.

## Rules

- Smoke first, then the larger profiles; the larger profiles are not part of any pipeline.
- A scenario is a script under `tests/Load/scripts/` and an entry in `tests/Load/config.json.dist`; the shipped example is `health`.
- The local Docker targets (`make smoke-load-tests`, `make execute-load-tests-script`, `make load-tests`) start their own isolated production-image environment and remove it afterwards; do not point them at a shared service. `make k8s-load-tests` runs against the deployed service (see the cluster rule below).
- The four `health` budgets in `tests/Load/config.json.dist` are protected values; changing one needs the configuration approval label. Every budget change, of either scenario, records its measurements in the table `Measured values` of `docs/load-testing.md` (append rows, never overwrite them).
- Derive a budget with the rule of `docs/load-testing.md`: `min(ceiling, max(50, 3 x worst p99 rounded up to 10))`, where the worst p99 is taken over three consecutive `make load-tests BUILD_IMAGE=0` runs of the production image and any hosted-runner value; the floor is 50 ms and the ceilings stay as documented.
- Never loosen a budget so that a failing run passes; find the slow path.
- Results go to `tests/Load/results/` and stay out of git.
- Cluster runs use `make k8s-load-tests`; the Job template is `tests/Load/k8s/k6-job.yaml` and mounts the scenarios from ConfigMaps built from `tests/Load`, so a new scenario needs no change of the template. The service accepts connections from the API gateway only: run the Job in a namespace the network policy admits. The `subscriptions` scenario needs a publisher of `load.test` events on the cluster's topic.
- Every held subscriber holds one socket of the service; the production service sets the open-file limit `nofile` to 1048576, so `Too many open files (os error 24)` under load means that limit is missing from the stack under test.
- The `health` scenario makes no network call inside the service (no probe calls a backing service since SQS was removed), so a slow health run points at the service or the machine, not at a dependency.

## Verification

```bash
make smoke-load-tests
make lint-load-tests
```

Continue with `documentation-sync` when a scenario or budget is documented and with `quality-standards` for the protected budget values.
