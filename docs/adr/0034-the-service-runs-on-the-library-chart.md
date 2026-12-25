# 0034. The service runs on the library chart of the platform

Planning decisions: epic E17 (issue #53) and D2, D3, D8, D11 and D19 of `specs/53-k8s-migration/architecture.md`; the model is the website, which is live on the same platform. It amends [ADR 0028](0028-the-service-is-deployed-with-a-helm-chart.md) for the clusters of VilnaCRM and leaves its chart in place until that chart is removed.

## Context

VilnaCRM moves to k3s clusters that Argo CD fills from git. The platform owns the namespaces, the network policies, Kafka as a plain StatefulSet and Valkey, and admits only what its rules allow. Services share the library chart `vilna-service`. ADR 0028 describes a chart that stands alone next to a Strimzi cluster, which the platform does not have.

The service differs from the website in three ways: it sits behind the gateway and has no route at the edge, it needs credentials, and its clients hold streams open for up to an hour.

## Decision

- **A thin chart.** `deploy/chart` takes every object from the library. What the library cannot express yet is added to its rendered Rollout in one helper, not in a copied template, so that hardening and fixes of the library still arrive. A render with anything but one Rollout fails.
- **A canary by pods.** Steps of 25, 50 and 100 percent of the pods, one surge pod, none unavailable. A weighted route would need a route at the edge, past the authorization of the gateway; the schema of the chart refuses one.
- **The analysis judges the service, not its traffic.** It reads readiness, the broker, the IAM tail, the lag, the history store and the tail of the unread counts of the new pods. An error rate at the edge does not exist for this service, and a revision without the IAM tail is ready while it ignores revoked sessions.
- **What the platform refuses today is off by default.** The metrics object and the analysis are written and tested, and each has a switch.
- **Requests are files.** The Kafka declaration, the tenant and the workflow callers are in `deploy/platform`, and a check compares them with the chart, the routes and the event registry.
- **The smoke Job runs after the sync.** The platform lets Argo Rollouts create one kind of Job, the synthetic load, so the smoke test is a PostSync hook of Argo CD. It judges the released revision and can no longer abort the canary; the analysis does that.
- **Kafka access is literal and minimal.** Read, Write and Describe on the own topic `notification.unread-counts.v1` ([ADR 0035](0035-the-unread-counts-have-a-topic-of-their-own.md)), Read and Describe on `notifications` and `iam.events.v1`, Read on the group `notification-history`. The producer is idempotent, which needs no `IdempotentWrite` since Kafka 3.0: `Write` on the topic is enough.

## Differences from the plan

- D8 asks for a Service `notification-service-canary` and for the analysis before the pause. The library renders that Service only for a route at the edge, and an analysis right after a new weight would measure pods that have not started, so the pause comes first.
- D15 asks for a CPU limit of one core. The chart sets none, like the website: a limit throttles the pod during the replay after a restart.
- D19 names the Secrets otherwise; the names here follow the plan of the platform.
- The shadow step, the flags and the guard for synthetic traffic (17.10, 17.11 and 17.18 of the plan) are not part of this.

## Consequences

The chart can be reviewed and tested before the platform is ready, on a kind cluster with stand-ins. The helper is coupled to the shape of the library's Rollout, which the unit tests pin; each key that the library gains removes a part of it. Until the older chart is removed the repository has two, and only one of them may be published.

## Alternatives rejected

- **A copy of the library's Rollout template.** It would drift from the library.
- **A canary weighted at the edge.** Clients would reach the service without the gateway.
- **Waiting for the platform.** The contracts are written down, and most of the chart does not depend on the open ones.
