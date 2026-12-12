---
stepsCompleted: [autonomous-create-brief]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/53
  - specs/53-k8s-migration/research.md
date: 2026-12-12
author: bmad-autonomous-planning (create-brief stage, plan iteration 1)
---

# Product Brief: the Kubernetes migration of notification-service (issue #53, epic E17)

## Problem

notification-service is the pilot of the org-wide Kubernetes-native platform, and it has never been deployed.
Its chart is standalone, its Kafka user lacks two grants the history needs, its Valkey dependency is described but not tied to the platform store, and nothing proves that a long-lived stream survives a canary step or the Cloudflare Tunnel.
Until it moves onto the shared library chart and Rollouts, the platform has no proof that its admission, promotion, rollback and shadow-verification mechanics work with a real service.

## Users

- **Service developers** who need one thin chart, three values files and a promotion that needs no hand-made manifest.
- **SRE and release managers** who need a canary that aborts by itself, a restart that loses nothing and a measured capacity.
- **The API gateway and the CRM** which subscribe through `api.<domain>` and must keep their streams across a release.
- **QA agents** which need a shadow route, a kill switch and a way to open findings, with no write access to real data.
- **The maintainers** who alone change protected configuration, workflows and the production ref.

## Goals

1. The service runs from a thin chart on `vilna-service` in test and prod, promoted by git only.
2. Its topic, user, grants and Valkey history store are declared and isolated by prefix and ACL.
3. A release is a canary with a shadow end-to-end run on one canary pod, metric analysis and automatic rollback.
4. A restart under load loses no event and a client resumes from its cursor.
5. Capacity is measured on the test namespace and stored as an absolute p95 budget.
6. New behaviour sits behind an OpenFeature flag with a kill switch, and an experiment can be killed in two minutes.
7. All of it fits the hard budget of $125 a month including VAT, with no AWS resource.

## Non-goals

- Production code beyond what the stories name: the Valkey CA file, the flag port, the synthetic-recipient guard.
- Service-side rate limiting and subscription authorization: both belong to the API gateway with IAM.
- A PostgreSQL store, a second partition, or any change of the event contract.
- Editing protected configuration, workflows, `CODEOWNERS`, `AGENTS.md`, `CLAUDE.md` or `.claude/**`: a maintainer does that.
- The logic of the QA agents; this plan provides the hooks only.

## Success measures

- The pilot reaches prod through `release.yaml` and the `deploy/prod` ref and through nothing else.
- A seeded bad revision aborts in test and in the P2 rehearsal in prod, and the ref resets in under 3 minutes.
- The rolling-restart test shows zero lost events and an error ratio below the larger of 0.5 percent and twice the baseline.
- A stream stays open across two heartbeats through the tunnel and resumes from `Last-Event-ID` after a drain.
- The p95 budget and the Valkey memory alert exist as rules with a stored measurement.

## Constraints

- The org plan is authoritative; this bundle plans the gap and contradicts no requirement of it; where the org plan conflicts with itself (finding F16) the bundle follows FR-94.
- Another session owns the repository's feature pull requests (#35, #36); no story starts before the handshake of 17.1.
- Pull requests are finished one at a time so that CI is not flooded.
- Repository gates are tighten-only; a protected file changes only under the label `approved-config-change`.

## Risks

See `research.md`: the two-session overlap, Strimzi against the platform Kafka, the one-shard Valkey promotion, the inconsistency in the org plan about the canary (finding F16), the first canary step that already carries user traffic, streams that outlive a canary step, the size of `valkey-history`, and an estimate that grows from 22 to 30 engineer-days.
