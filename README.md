[![SWUbanner](https://raw.githubusercontent.com/vshymanskyy/StandWithUkraine/main/banner2-direct.svg)](https://supportukrainenow.org/)

# VilnaCRM Notification Service

[![Quality](https://github.com/VilnaCRM-Org/notification-service/actions/workflows/quality.yml/badge.svg)](https://github.com/VilnaCRM-Org/notification-service/actions/workflows/quality.yml)
[![Tests](https://github.com/VilnaCRM-Org/notification-service/actions/workflows/tests.yml/badge.svg)](https://github.com/VilnaCRM-Org/notification-service/actions/workflows/tests.yml)
[![Contracts](https://github.com/VilnaCRM-Org/notification-service/actions/workflows/contracts.yml/badge.svg)](https://github.com/VilnaCRM-Org/notification-service/actions/workflows/contracts.yml)
[![Security](https://github.com/VilnaCRM-Org/notification-service/actions/workflows/security.yml/badge.svg)](https://github.com/VilnaCRM-Org/notification-service/actions/workflows/security.yml)
[![codecov](https://codecov.io/gh/VilnaCRM-Org/notification-service/graph/badge.svg)](https://codecov.io/gh/VilnaCRM-Org/notification-service)
[![Latest release](https://img.shields.io/github/v/release/VilnaCRM-Org/notification-service)](https://github.com/VilnaCRM-Org/notification-service/releases/latest)
[![License](https://img.shields.io/github/license/VilnaCRM-Org/notification-service)](LICENSE)

Real-time event delivery hub for VilnaCRM frontends over Server-Sent Events and WebSocket

## Baseline

- Rust 1.100.1, pinned in `rust-toolchain.toml`, in a workspace with domain, application and infrastructure crates per bounded context
- REST and GraphQL endpoints with generated OpenAPI and GraphQL contract snapshots under `.github/`
- Delivery stores nothing: the events live in one Kafka topic that every node reads. Only the notification history (issue #17) keeps data, in a Valkey Cluster (one day, the newest 100 notifications of a user), and lets a client that was away read exactly what it missed after a cursor over REST, GraphQL or a resuming stream (issue #18), and an outage of the cluster never stops the delivery of events
- A second tail reads the IAM topic `iam.events.v1` and ends the streams of a revoked session or user within about 2 seconds (SSE and GraphQL end, a WebSocket closes with 1008); an outage of that tail never stops delivery (issue #24)
- An architecture gate (`make architecture`) that keeps domain crates free of frameworks
- Unit, integration, end-to-end, mutation and load tests
- A Make command surface that runs natively or in containers
- Workflows for quality, tests, contracts, change control, security, releases and template updates

## Supported host platforms

| Platform | Status |
| --- | --- |
| Linux x86_64 | Verified in CI |
| Linux aarch64 | Supported through `RUN_IN_CONTAINER=1`; not verified |
| macOS | Supported through `RUN_IN_CONTAINER=1`; not verified |
| Windows | Supported through WSL 2; not verified |

## Quick start

Check the host, then set up the repository:

```bash
make doctor
make bootstrap
```

When the stack is running, these addresses answer:

| URL | What it serves |
| --- | --- |
| <http://localhost:8081/api/docs> | OpenAPI documentation |
| <http://localhost:8081/api/graphql> | GraphQL endpoint |
| <http://localhost:8081/api/health> | Readiness report |
| <http://localhost:8081/ping> | Liveness probe |
| <http://localhost:8081/metrics> | Prometheus metrics (for the monitoring system, not for clients) |
| <http://localhost:8080> | Architecture model viewer |

[`docs/getting-started.md`](docs/getting-started.md) covers native mode, container mode, the development container, stopping and cleaning.

## AI workflow

The repository carries guidance for AI coding assistants in `AGENTS.md`, `CLAUDE.md` and `.claude/skills/`. The prompt pattern that works best is explicit and repository-aware:

> Read `AGENTS.md`, pick the matching skill, implement the change, and verify it with `make ci`.

The single list of verification targets is in the "Verification" section of [`AGENTS.md`](AGENTS.md). Other files link to it and do not repeat it.

## Everyday commands

`make help` prints every target. [`docs/make-targets.md`](docs/make-targets.md) describes each one, its class, what it needs and where its test is.

## CI model

Pull requests run the Quality, Tests, Contracts, Change control, Security, Repository, Helm and Org e2e workflows, including the smoke load profile. At night the full mutation suite and the Bats suite run on `main` when it changed since they last passed; a failure opens an issue. A weekly schedule runs a clean bootstrap, the security gates and the dev-container build. The average, stress and spike load profiles run on demand (`make load-tests`). A release is cut from `main` when conventional commits call for one. Every workflow calls the same Make targets that run locally, so a green local run predicts a green pull request; the one exception is the smoke test of the Helm chart, which needs a kind cluster and runs `scripts/ci/helm-smoke.sh`. [`docs/repository-settings.md`](docs/repository-settings.md) lists the required status checks and repository settings.

## Creating a service and receiving updates

Create a repository from this template and follow [`docs/new-service.md`](docs/new-service.md): set the package identity in the workspace manifest, adjust `bmalph/config.json` and the badges above, and choose one template-sync flavour. The two guides in the `.github` directory, `TEMPLATE_SYNC_APP.md` and `TEMPLATE_SYNC_PAT.md`, explain how updates of the template reach a service; each names the other by its bare file name, so deleting one flavour leaves no broken citation.

## Cloud load testing

The k6 scenarios live in `tests/Load/`. `make load-tests` runs them locally, and `make k8s-load-tests` runs one as a Kubernetes Job against the service deployed in a cluster. Profiles, budgets, the isolated environment and the Job are in [`docs/load-testing.md`](docs/load-testing.md).

## Documentation

- [`docs/README.md`](docs/README.md) — index of all documents
- [`docs/getting-started.md`](docs/getting-started.md) — prerequisites and first request
- [`docs/architecture.md`](docs/architecture.md) — layers, crates, request flow and error model
- [`docs/adr/README.md`](docs/adr/README.md) — decision records
- [`docs/notification-history.md`](docs/notification-history.md) — the per-user notification history and its catch-up after a cursor
- [`docs/deployment.md`](docs/deployment.md) — the Helm chart and the Strimzi objects for Kubernetes
- [`docs/new-service.md`](docs/new-service.md) — creating a service from the template
- [`docs/environment.md`](docs/environment.md) — environment variables
- [`docs/make-targets.md`](docs/make-targets.md) — Make targets
- [`docs/operations.md`](docs/operations.md) — probes, logs and shutdown
- [`docs/troubleshooting.md`](docs/troubleshooting.md) — common failures
- [`docs/extension-seams.md`](docs/extension-seams.md) — where a service extends the template
- [`docs/load-testing.md`](docs/load-testing.md) — load tests
- [`docs/org-e2e.md`](docs/org-e2e.md) — the org-wide end-to-end suite: the real gateway, IAM, the service, Kafka and the Valkey Cluster (`make e2e-org`)
- [`docs/repository-settings.md`](docs/repository-settings.md) — repository settings
- [`CONTRIBUTING.md`](CONTRIBUTING.md) — how to contribute
- [`SECURITY.md`](SECURITY.md) — how to report a vulnerability

## License

This project is released under [CC0-1.0](LICENSE).
