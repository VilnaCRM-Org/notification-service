# 0028. The service is deployed with a Helm chart

> Amended by [ADR 0034](0034-the-service-runs-on-the-library-chart.md): on the VilnaCRM clusters the service runs on the library chart of the platform.

Planning decisions: the production readiness tracker (issue 26) and issue 27; the deployment target is plain Kubernetes with a Strimzi Kafka cluster, with no AWS service, and the registry is GHCR. Builds on [ADR 0013](0013-every-node-reads-kafka-directly.md), [ADR 0015](0015-one-topic-one-partition.md) and [ADR 0023](0023-sqs-is-removed.md).

## Context

The repository had a Dockerfile and compose files and nothing that Kubernetes can install. The Dockerfile `HEALTHCHECK` is ignored by Kubernetes, and the sizing of `docker-compose.prod.yml` (one CPU, 256 MiB, 5000 subscribers, a limit of 1 048 576 open files) was carried nowhere. The infrastructure repository installs the service with values of its own and needs a versioned artifact to pin.

The service trusts the subscription scope that the API gateway authorised, and rate limiting is the gateway's job, so the network is part of the security of the service: a pod that can reach it directly can subscribe to any scope.

## Decision

The repository holds a Helm chart, `deploy/helm/notification-service`, published to GHCR as an OCI chart with the release and pinned by the infrastructure repository. The chart makes these choices:

- the image is referenced by digest; a tag alone is refused unless `image.allowUnpinned` is set, which only the throw-away cluster of the smoke test does;
- the pod runs as 65532 with a read-only root file system, no privilege escalation, no capabilities and the runtime default seccomp profile, and mounts no service account token;
- liveness is `/ping`, readiness and startup are `/api/health`; the `preStop` hook is the `sleep` action of the kubelet (Kubernetes 1.30), because the image has no shell, and `terminationGracePeriodSeconds` is the sum of that sleep, `SHUTDOWN_GRACE_PERIOD`, `STREAM_KEEP_ALIVE` and a margin; the chart refuses a configuration in which the keep-alive is not below the grace period, because the drain could then exit with status 1;
- the SCRAM password is a `secretKeyRef` into the secret that Strimzi writes for the `KafkaUser`, and the cluster CA is mounted as a directory with its one certificate, never with `subPath`, so a renewed CA reaches the pod;
- a NetworkPolicy admits the configured gateway peer only and refuses to render without one, so no value of the chart yields an unrestricted policy; egress goes to the Strimzi brokers and to DNS;
- the Prometheus Operator objects are off by default, so a cluster without their CRDs installs the chart;
- the Strimzi objects of the service (a topic with exactly one partition, a user with `Read` and `Describe`) are examples in `deploy/strimzi`, validated against the CRD schemas by the chart check and used by the smoke test.

The chart is checked by `make validate-helm-chart` and by the pull-request job that runs its script: `helm lint --strict`, helm-unittest suites and kubeconform with the Strimzi and Prometheus Operator schemas at a pinned commit of the CRD catalog, all in containers whose images carry a tag and a digest. A second pull-request job installs the chart on a kind cluster with Strimzi. The check is not a gate of `make ci`: a gate target needs an allow rule in `.claude/settings.json`, which is protected configuration, and a workflow may run only gate targets and the CI-only targets of the invariants check, so the job calls the script; promoting the target to a gate is a change that a maintainer approves.

The templates end in `.yaml.txt`. The protected configuration of yamllint and Prettier reads every `.yaml` file as YAML, and Go-template text is not YAML; Helm accepts `.txt` and renders it. The unit tests run on a copy named `.yaml`.

## Consequences

A cluster operator installs one versioned artifact with a few values, and every default is the production reference. A change of the chart cannot reach main with an invalid manifest, a wrong schema or a failed unit test, and the pull request shows a real install.

The smoke test uses the plain SCRAM listener, because trusting the private cluster CA needs the service to read `KAFKA_TLS_CA_FILE` (issue 19). Until the smoke test moves to the TLS listener, the TLS values are covered by the unit tests only. Secrets are namespaced, so the chart is installed in the namespace of the Kafka cluster or the two secrets are copied; the guide says so.

The extension `.yaml.txt` is unusual. A maintainer who approves an ignore rule for the template directory in the two protected linter configurations can rename the files; nothing else changes, because the unit-test copy then needs no renaming.

Alternatives rejected: kustomize (no values schema, no OCI artifact to pin, no helpers to check the Kafka settings together), manifests in the infrastructure repository only (the sizing and the shutdown arithmetic would live away from the service they describe), an exec `preStop` hook (the image has no shell), and a NetworkPolicy that defaults to the namespace (it would admit every pod of the namespace, not the gateway).
