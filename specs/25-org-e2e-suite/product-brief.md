---
stepsCompleted: [autonomous-create-brief]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/25
  - specs/25-org-e2e-suite/research.md
date: 2026-12-07
author: bmad-autonomous-planning (create-brief stage, plan iteration 1)
---

# Product Brief: org-wide end-to-end integration suite (issue #25)

## Problem

Every service proves its own side. The chain a CRM user depends on (a producer service writes an event, Kafka carries it over TLS and SCRAM, the API gateway authenticates the client and strips and injects the principal headers, notification-service delivers to the owner, the browser is allowed through CORS) is proved nowhere. Drift between repositories (an event type name, an id format, a header, a CORS rule) would be found by users. Today three such drifts already exist and no test shows them: user-service writes `user.account.*` types that the registry does not list and the issue calls `user.password_changed`; core-service builds ids as `prefix + hex` that the producer contract rejects and has no Kafka publisher; no route file for notification-service exists anywhere.

## Users

- **Maintainers of notification-service**, who need to know before a release that the service still works behind the real gateway and over the real Kafka setup.
- **Maintainers of the gateway, user-service, core-service and the CRM**, who need a failure report that says which component and which scenario broke, and a place where their contract is exercised by someone else.
- **Release managers**, who read the nightly result as the go signal of the org-wide readiness tracker (#26, "After the release").

## Goals

1. One command, `make e2e-org`, starts the organisation's chain in compose and runs eight named scenarios against it.
2. A nightly workflow and a manual dispatch run the same suite with pinned versions and publish a report that names the component and the scenario of every failure.
3. A scenario whose dependency is missing is shown as pending with the dependency named, never green and never faked; a recorded cross-repository dependency with a ready-to-file issue text exists for every gap.
4. The suite costs one nightly run and no run per pull request; a cheap check protects the harness itself.

## Non-goals

- Changing the gateway, user-service, core-service or the CRM, or filing issues in their repositories (the plan only proposes the texts).
- Authorization decisions of the gateway beyond what the scenarios observe; load, capacity and security testing.
- Proving the Kubernetes deployment, the Helm chart, Strimzi ACLs or the CRM page (other issues).
- A production change of notification-service: the suite adds tests, scripts, compose files, a workflow and documentation.

## Success measures

- All eight scenarios have an automated assertion; five run on day one (1, 2 with the stand-in producer, 3, 5, 7) and scenario 8 runs its CORS half; scenarios 4 and 6 are pending with their dependency and flip by removing one tag.
- Every job of the nightly workflow (gateway build, service build, suite) finishes within the 45 minutes that the repository allows a job, the whole workflow within about 45 minutes warm; a failed run names the component, the scenario and the step.
- The harness check runs without Docker (minutes on a runner, a runner start only when no relevant path changed) and fails a floating image reference, a pending scenario without a dependency and a registry mismatch.

## Constraints

C1 to C7 of `research.md`: only notification-service is edited, no AWS, nightly and dispatch, and a pull request only when a maintainer adds the label `org-e2e` (the one way to a hosted-runner proof before the merge, D25; the cost is bounded by the label), protected files untouched, honest about the sandbox, commit and title convention, open questions answered with the recommended option.

## Risks

Heavy builds of the gateway; drift in the pinned sources; flaky stream assertions; the stand-in producer being mistaken for the real one. Mitigations are decisions D3, D4, D14 and D9 of `architecture.md`.
