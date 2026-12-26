# Documentation

Index of the documents in this directory. The PHP-to-Rust mappings are part of the references: variable names in [`environment.md`](environment.md) and target names in [`make-targets.md`](make-targets.md).

## Start here

| Document | Content |
| --- | --- |
| [Getting started](getting-started.md) | prerequisites, `make doctor`, `make bootstrap`, the first request, native mode, container mode, the development container, stopping and cleaning |
| [Creating a service](new-service.md) | package identity, the removal of the example context, `make new-context`, wiring, service-owned Make targets, secrets, variables and labels, the choice of a sync flavour |
| [Troubleshooting](troubleshooting.md) | doctor findings, Docker versions, slow first start, port clashes, an interrupted Bats run, rate-limited tool installation, builds behind a TLS-intercepting proxy |

## Reference

| Document | Content |
| --- | --- |
| [Environment variables](environment.md) | every variable with default, consumer and PHP name; the placeholder policy of `.env` and `.env.test` |
| [Make targets](make-targets.md) | every target with class, needs and help text; the PHP-to-Rust target table; CI-only steps; where each gate's passing run and negative test are; targets without a Bats test |
| [Producer contract](producer-contract.md) | the one page for services that write events: envelope, ids, scope, type names and versioning, size, privacy, Kafka settings, rejections, the event type registry and the conformance kit |
| [Notification history](notification-history.md) | the per-user history: the notification and what is stored, the REST and GraphQL operations, the owner parameter and its trust model, the cursor, the TTL and the cap, removal, the live unread count, durability, behaviour when Valkey is down, the checklist for a producer of a history type |
| [Request collection](requests.http) | one request for each endpoint, in the plain-text `.http` format |
| [Architecture](architecture.md) | layers, crates and bounded contexts; request flow; the notification history; error model; statelessness; deployment assumptions; link to the architecture model |
| [Decision records](adr/README.md) | the architecture decision records, in the form context, decision, consequences |
| [Extension seams](extension-seams.md) | where Redis, tracing and metrics and authentication plug in |

## Operations and project settings

| Document | Content |
| --- | --- |
| [Deployment](deployment.md) | the Helm chart, the Strimzi objects, install, values (the Valkey secret and the history settings), probes and shutdown, sizing, NetworkPolicy, monitoring, release and version pinning |
| [The VilnaCRM clusters](kubernetes.md) | the chart on the library chart of the platform, canary, smoke Job, what the platform must provide, requests to the maintainers, the rehearsal on prod |
| [Operations](operations.md) | the health-probe runbook, log schema, shutdown sequence, metrics, tracing, the runbook of every alert, the notification history (Valkey outage, durability, sizing), toolchain and tool-version updates, first measurements, scan exceptions |
| [Org-wide end-to-end suite](org-e2e.md) | what the suite proves and does not, the topology and ports, the pins and their bump, `make e2e-org` and its variables, how to read `report.md`, the scenarios, the Kafka outage rule, how to add a scenario, the workflow and its maintainer setup, the drift list, the pending scenarios and the cross-repository dependencies XR-1 to XR-8 |
| [Load testing](load-testing.md) | profiles, budgets, the `subscriptions` and `history` scenarios, adding a scenario, the isolated environment, the Kubernetes Job |
| [Repository settings](repository-settings.md) | required status checks, merge settings, secrets, variables and labels, code scanning, follow-ups |

The ordered list of quality gates is in the verification section of [`AGENTS.md`](../AGENTS.md#verification). Contribution rules are in [`CONTRIBUTING.md`](../CONTRIBUTING.md).
