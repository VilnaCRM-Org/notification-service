# Deployment on Kubernetes

For the clusters of VilnaCRM, with the chart in `deploy/chart`, read [kubernetes.md](kubernetes.md). This guide is for a cluster of your own.

The service runs on plain Kubernetes with a Strimzi Kafka cluster. This guide covers the Helm chart in `deploy/helm/notification-service`, the Strimzi objects in `deploy/strimzi` and what the cluster must provide. Nothing here needs a cloud provider: the image comes from GHCR, the events from Kafka, and the service stores nothing ([ADR 0028](adr/0028-the-service-is-deployed-with-a-helm-chart.md)).

- [Prerequisites](#prerequisites)
- [Strimzi objects](#strimzi-objects)
- [Install](#install)
- [Values](#values)
- [Probes and shutdown](#probes-and-shutdown)
- [Sizing](#sizing)
- [NetworkPolicy](#networkpolicy)
- [Monitoring](#monitoring)
- [Secrets and the cluster CA](#secrets-and-the-cluster-ca)
- [Release and version pinning](#release-and-version-pinning)
- [The chart files](#the-chart-files)
- [Checks of the chart](#checks-of-the-chart)

## Prerequisites

| Need | Why |
| --- | --- |
| Kubernetes 1.30 or later | the `preStop` hook is the `sleep` action of the kubelet, because the image has no shell; the chart refuses older clusters through `kubeVersion` |
| Helm 3.8 or later (4 works too) | installs an OCI chart |
| A Strimzi cluster with a SCRAM listener | the service reads one topic and logs in as a SCRAM user ([operations.md](operations.md#connecting-to-a-cluster-with-a-private-certificate-authority)) |
| A CNI plugin that enforces NetworkPolicy | the policy is what restricts the service to the API gateway; without enforcement it has no effect |
| An API gateway whose pods carry a known label | the gateway authorises the subscriptions and rate-limits; the service trusts the scope it passes on and is reachable from the gateway only |
| Optional: the Prometheus Operator CRDs | only for `serviceMonitor.enabled` and `prometheusRule.enabled` |

Secrets are namespaced. Strimzi writes the secret of a `KafkaUser` and the secret of the cluster CA into the namespace of the cluster, and a pod can mount only secrets of its own namespace. Install the chart in the namespace of the Kafka cluster, or copy the two secrets into the namespace of the release (with a secret replicator or an external secrets operator) and keep them in step.

## Strimzi objects

`deploy/strimzi` holds the objects that the service needs, as examples for a cluster named `kafka`; apply them in the namespace of the cluster, with the name of the cluster in the label `strimzi.io/cluster`.

| File | Object | What it fixes |
| --- | --- | --- |
| `deploy/strimzi/kafkatopic.yaml` | `KafkaTopic` `notifications` | exactly one partition ([ADR 0015](adr/0015-one-topic-one-partition.md)), three replicas with two in sync, `cleanup.policy` `delete`, seven days of retention. The service never creates the topic and never adds partitions |
| `deploy/strimzi/kafkauser.yaml` | `KafkaUser` `notification-service` | SCRAM-SHA-512, and `Describe` and `Read` on the topics `notifications` and `iam.events.v1`, nothing else |
| `deploy/strimzi/kafka.yaml` | `Kafka` and `KafkaNodePool` `kafka` | a single-node cluster for a test cluster only; the kind smoke test installs it |

The objects use `kafka.strimzi.io/v1`, served by Strimzi 0.49 and later. An older operator serves `kafka.strimzi.io/v1beta2` only: change the `apiVersion` line of the two files.

### The IAM topic

The IAM tail ([ADR 0032](adr/0032-streams-are-closed-on-iam-revocation-events.md)) reads the topic `iam.events.v1` of the same cluster with the credentials of the event tail. The Strimzi cluster is named `iam` and holds both `iam.events.v1` and `notifications`. The principal needs `Read` and `Describe` on the literal topic `iam.events.v1`, and no group ACL: the tail assigns its partition by hand and commits no offset. `deploy/strimzi/kafkauser.yaml` grants both topics.

The platform manifest of the gateway, `gateway:deploy/platform/strimzi/kafkausers.yaml` (lines 101 to 123, the path is relative to the root of the gateway repository), is the single owner of the `notification-service` `KafkaUser` there. The `deploy/strimzi/kafkauser.yaml` of this repository, for a cluster named `kafka`, is for a standalone cluster: never apply it beside the platform manifest, two owners of one user overwrite each other.

The topic has exactly one partition; with another count the tail reports `down` and the alert `NotificationIamEventsDown` fires. The group of the notification history ([The notification history](#the-notification-history)) has no group ACL in the platform manifest yet; that is a follow-up and not part of this change. With `iamEvents.enabled: false` the chart still passes the five settings, which the service validates with `IAM_EVENTS_ENABLED=false`, renders no IAM alert, and the principal needs no ACL on the topic.

## Install

```bash
helm install notification-service oci://ghcr.io/vilnacrm-org/charts/notification-service \
  --version <release> --namespace <kafka-namespace> --values my-values.yaml
```

The chart is published to GHCR with every release, signed with cosign, and its version is the version of the release and of the image. `my-values.yaml` holds at least:

```yaml
image:
  # The digest of the release image, for example from
  #   docker buildx imagetools inspect ghcr.io/vilnacrm-org/notification-service:<release>
  digest: sha256:<64 hexadecimal digits>
kafka:
  bootstrapServers: kafka-kafka-bootstrap.<kafka-namespace>.svc:9093
  sasl:
    username: notification-service
    existingSecret: notification-service
  tls:
    caSecret: kafka-cluster-ca-cert
networkPolicy:
  ingress:
    gateway:
      podSelector:
        matchLabels:
          app.kubernetes.io/name: <label of the gateway pods>
```

An install without `image.digest`, without `kafka.bootstrapServers`, or with SASL but without the secret of the user fails at `helm template` with a message that names the value. A release image is always referenced by digest; a tag alone is refused unless `image.allowUnpinned` is set, which is for a throw-away cluster.

To check what the chart would create, `helm template` with the same values prints the manifests. The values that are always required are listed in `deploy/helm/notification-service/ci/minimal-values.yaml`.

## Values

`deploy/helm/notification-service/values.yaml` documents every value, and `values.schema.json` rejects an unknown key and a wrong type. The ones that matter:

| Value | Default | Meaning |
| --- | --- | --- |
| `image.digest` | none, required | the release image by digest; `image.tag` is optional and only shown next to it |
| `replicaCount` | `2` | independent nodes, each reads Kafka on its own ([ADR 0013](adr/0013-every-node-reads-kafka-directly.md)); ignored with `autoscaling.enabled` |
| `kafka.bootstrapServers` | none, required | comma-separated `host:port` of the listener |
| `kafka.securityProtocol` | `sasl_ssl` | `plaintext`, `ssl`, `sasl_plaintext` or `sasl_ssl` |
| `kafka.sasl.*` | SCRAM-SHA-512, password key `password` | the username (or `usernameKey`) and the secret of the `KafkaUser`; the password is a `secretKeyRef`, never a value |
| `kafka.tls.caSecret` | empty | the secret with the cluster CA; empty trusts the public roots only |
| `valkeyUrlsSecret.name`, `.key` | empty, `valkey-urls` | the Secret that holds `VALKEY_URLS` (comma-separated seed URLs of the Valkey Cluster) of the [notification history](notification-history.md); injected with `secretKeyRef`, never a value of the chart |
| `valkey.port`, `valkey.connectTimeout`, `valkey.commandTimeout` | `6379`, empty, empty | the port of the egress rule of the NetworkPolicy, and `VALKEY_CONNECT_TIMEOUT` and `VALKEY_COMMAND_TIMEOUT` of [`environment.md`](environment.md) (an empty value leaves the variable unset) |
| `history.enabled` | `false` | turns the history on; without it the chart renders a delivery-only deployment (no `VALKEY_URLS`, no Valkey egress). With it, rendering fails when `valkeyUrlsSecret.name` is empty |
| `history.consumerGroup`, `batchMaxRecords`, `eventTypes`, `ttl`, `cap`, `sessionTimeout`, `progressRefresh` | empty | the `HISTORY_*` settings of [`environment.md`](environment.md) (`progressRefresh` is `HISTORY_PROGRESS_REFRESH`); an empty value leaves the variable unset, so the default of the service applies (`eventTypes` unset stores nothing) |
| `history.catchUpStoreWait` | empty | `CATCH_UP_STORE_WAIT` of [`environment.md`](environment.md), how long a catch-up stream waits for the progress mark of the history consumer; it must stay longer than `history.progressRefresh`, or the service refuses to start (exit status 2). Both are rendered only with `history.enabled` |
| `iamEvents.enabled`, `.topic`, `.lookback`, `.closeGrace`, `.required` | `true`, `iam.events.v1`, `15m`, `30s`, `false` | the `IAM_EVENTS_*` and `IAM_CLOSE_GRACE` settings of [`environment.md`](environment.md); the schema bounds the lookback to `0s` to `168h` (no day unit) and the grace to `0s` to `10m`; `enabled: false` also drops the alerts of the tail. The chart checks less than the service: a duration is one number with the unit `h`, `m` or `s` (the service also takes `ms`, compound values such as `1h30m`, a bare `0` and leading zeros; the chart refuses all of these), and the topic is checked against the Kafka grammar, so `.` and `..` are refused. The chart also refuses what the service refuses at start with exit status 2: `iamEvents.required` with `iamEvents.enabled: false`, `iamEvents.topic` equal to `kafka.topic`, and a lookback shorter than the grace |
| `config.*` | the sizing below | any other variable of [`environment.md`](environment.md); the names the chart sets itself (`VALKEY_*`, `HISTORY_*`, `IAM_*` and `CATCH_UP_STORE_WAIT` included) are refused here |
| `lifecycle.*` | 10 s preStop, 30 s grace, 15 s keep-alive, 5 s margin | the shutdown budget, see below |
| `networkPolicy.*` | enabled | gateway ingress, Kafka and DNS egress |
| `podDisruptionBudget`, `topologySpread`, `autoscaling` | on, on, off | availability and placement |
| `serviceMonitor`, `prometheusRule` | off | Prometheus Operator objects |
| `service.ipFamilyPolicy`, `service.ipFamilies` | unset | left to the cluster; no default is IPv6 only |

The container binds `0.0.0.0` (the image default). On an IPv6-only or dual-stack cluster that must reach the pod over IPv6, set `config.APP_HOST` to `::`; the kubelet probes the pod IP.

## The notification history

The history needs a Valkey Cluster (Valkey 8 or later, cluster mode, three masters or more, AOF with `appendfsync everysec`) that the chart does not deploy, and is off by default. The cluster must set `cluster-require-full-coverage no` on every node and give every master at least one replica; without the first, one failed master takes the whole cluster down, and the owners of the healthy masters get 503 as well. Both are explained in [the cluster](operations.md#the-cluster). Nothing about it is required: a chart without these values renders a delivery-only deployment that runs without Valkey.

```yaml
valkeyUrlsSecret:
  name: notification-history-valkey # holds redis://user:password@host:6379,... (or rediss://) under the key below
  key: urls
history:
  enabled: true
  eventTypes: order.paid:orderId+amount,user.created
  ttl: 24h
  cap: 100
config:
  EVENT_TYPES: order.paid,user.created,notification.unread-count
```

- **The Secret.** `VALKEY_URLS` may carry a password, so it comes from `valkeyUrlsSecret` with `secretKeyRef` into the pods and never lands in the ConfigMap. `history.enabled` without the Secret fails at `helm template` with a message that names the value.
- **No migration.** There is no schema, so the chart has no migrate Job and no hook policy. The keys of the history carry the TTL, and an upgrade needs no step before the new pods start.
- **The settings.** `history.eventTypes` should list the same types as the registry ([producer contract](producer-contract.md#the-registry)), with `notification.unread-count` in `config.EVENT_TYPES` so that the live count reaches the streams.
- **The network.** With the history on, the NetworkPolicy also allows egress to Valkey on `valkey.port` (6379, TCP), to the pods that match `networkPolicy.egress.valkey.podSelector` (default `app.kubernetes.io/name: valkey`) in the namespace of the release or in the one its `namespaceSelector` names. A cluster client talks to every node of the cluster, so the selector must match all of them. For a cluster outside Kubernetes, clear both selectors and add the addresses with `networkPolicy.egress.additionalTo`.
- **The alert.** `NotificationHistoryDown` is defined in `deploy/observability/prometheusrule.yaml` with the other alerts of the service, not in the `PrometheusRule` of the chart, which holds the alerts on the Deployment ([runbook](operations.md#notificationhistorydown)). A node with the history off exports no history series, so the alert never fires for it.

## Probes and shutdown

| Probe | Path | Why |
| --- | --- | --- |
| liveness | `/ping` | touches no dependency, so a Kafka outage never restarts a healthy process |
| readiness | `/api/health` | `204` while the event stream is current ([operations.md](operations.md#health-probe-runbook)); a node cut off from Kafka leaves the Service endpoints |
| startup | `/api/health` | gives the tail up to five minutes (60 tries, five seconds apart) to catch up with the topic before liveness starts |

The Dockerfile `HEALTHCHECK` is ignored by Kubernetes; these probes replace it.

A pod stops in this order: the `preStop` sleep (10 s) lets the gateway drop the pod from its endpoints, then SIGTERM starts the drain, which ends within `SHUTDOWN_GRACE_PERIOD` (30 s). A stream whose client stalled ends about `STREAM_KEEP_ALIVE` (15 s) after it stalled, so the keep-alive stays below the grace period for the pod to exit with status 0 ([operations.md](operations.md#shutdown-sequence)). `terminationGracePeriodSeconds` is the sum of the three and a margin, 60 s with the defaults, so SIGKILL never arrives first. The chart fails to render when a changed `lifecycle` value breaks either rule. A rolling update starts a pod before it stops one (`maxSurge` 1, `maxUnavailable` 0).

## Sizing

The defaults are the production reference of `docker-compose.prod.yml`: requests of 100 millicores and 64 MiB, limits of one CPU and 256 MiB, `MAX_SUBSCRIBERS` 5000 and an event window of 16 MiB and 20 000 events. [operations.md](operations.md) has the memory estimate per subscriber; a larger window or more subscribers need a larger memory limit.

A Kubernetes pod has no `ulimit` setting. The service raises its soft limit of open files to the hard limit at start, so the hard limit of the container runtime on the node (1 048 576 on the common runtimes) must be well above `MAX_SUBSCRIBERS`.

With `autoscaling.enabled` the load is the number of open streams, which CPU only approximates. Scale-down is slow on purpose (one pod every five minutes after a ten-minute window), because a removed pod drops its subscribers and they reconnect.

## NetworkPolicy

The service trusts the scope that the API gateway authorised, so only the gateway may reach it. The policy selects the pods of the release and:

- admits TCP to the service port from the peer in `networkPolicy.ingress.gateway`, a `podSelector`, a `namespaceSelector` or both (a pod must then match both). A gateway without any selector is an error: the chart never renders a policy that admits every pod;
- admits Prometheus too when `networkPolicy.ingress.prometheus.enabled` is set, and further peers through `additionalFrom`;
- allows egress to the Strimzi broker pods on ports 9092 and 9093 (`networkPolicy.egress.kafka`, with a `namespaceSelector` when the cluster is in another namespace), with `history.enabled` to Valkey on `valkey.port`, 6379 by default (`networkPolicy.egress.valkey`), and to the cluster DNS on port 53, and to nothing else; `additionalTo` adds rules, for example for a broker outside the cluster or for a node-local DNS cache at its link-local address.

The kubelet probes the pod from its node, which NetworkPolicy implementations admit. The kind smoke test checks that a pod with the label of the gateway reaches the service and that a pod without it does not.

## Monitoring

`serviceMonitor.enabled` renders a `ServiceMonitor` that scrapes the `http` port of the Service from any namespace, and `prometheusRule.enabled` a `PrometheusRule` with alerts on the availability and the restarts of the Deployment and, with the monitor, on a scrape target that is down. Both are off by default, so a cluster without the Prometheus Operator CRDs installs the chart. Labels that select the objects (for example `release: prometheus`) go in `serviceMonitor.labels` and `prometheusRule.labels`. The metrics themselves and their alerts come with the observability work of the service (#21); `serviceMonitor.path`, `serviceMonitor.port` and `prometheusRule.additionalRules` follow it.

## Secrets and the cluster CA

The password is injected with `secretKeyRef` from the secret that Strimzi writes for the `KafkaUser`; the chart never copies it. The cluster CA is mounted as a directory that holds the one key `ca.crt` (the secret also holds a PKCS12 store and its password, which the pod does not get), and `KAFKA_TLS_CA_FILE` names the file. The service reads the file at every new Kafka connection, and the kubelet updates a mounted secret in place, so a renewed CA needs no restart ([operations.md](operations.md#connecting-to-a-cluster-with-a-private-certificate-authority)). The chart mounts without `subPath`, which the kubelet never updates.

## Release and version pinning

The release creates the image and the chart together: the chart is packaged with the version of the release and published as an OCI artifact to `ghcr.io/vilnacrm-org/charts/notification-service`, signed like the image. The infrastructure repository pins the chart by `--version` (or by digest) and the image by `image.digest`, and moves both in one commit when it adopts a release. The version in `Chart.yaml` is a placeholder that the release overwrites; it is never published.

Verify a chart or an image before installing it:

```bash
cosign verify \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  --certificate-identity-regexp '^https://github\.com/VilnaCRM-Org/notification-service/\.github/workflows/publish\.yml@refs/(heads/main|tags/v[0-9]+\.[0-9]+\.[0-9]+)$' \
  ghcr.io/vilnacrm-org/charts/notification-service@<digest>
```

## The chart files

The templates in `deploy/helm/notification-service/templates` end in `.yaml.txt`, for example `deployment.yaml.txt`. Helm renders every file there except those whose name starts with an underscore or ends in `.tpl`, and accepts the extension `.txt`; a name that ends in `.yaml` would be read as YAML by the repository linters (yamllint and Prettier, whose configuration is protected), and Go-template text is not YAML. The unit tests run on a copy in which the extension is `.yaml`, because helm-unittest reads rendered text as structured YAML only for such names (`scripts/validate-helm-chart.sh` makes the copy). A maintainer who approves an ignore rule for the template directory in the two linter configurations can rename the files to `.yaml`.

## Checks of the chart

`make validate-helm-chart` lints the chart with `--strict` for every values file in `deploy/helm/notification-service/ci`, runs the helm-unittest suites in `deploy/helm/notification-service/tests`, and checks every rendered manifest and the Strimzi examples with kubeconform against the schemas of Kubernetes and of the Strimzi and Prometheus Operator CRDs. It needs Docker and network access (kubeconform downloads the schemas; the CRD catalog is pinned to a commit). The pull-request workflow `helm.yml` runs its script, `scripts/validate-helm-chart.sh`, in the job `chart` (the target is no gate of `make ci`: a gate needs an allow rule in a protected file, so run the target yourself for a change below `deploy/`), and runs `scripts/ci/helm-smoke.sh` in the job `smoke` on a kind cluster: it installs the Strimzi operator and the single-node cluster, creates the topic and the user, installs the chart, and checks readiness against the single-partition topic, `/ping` and `/api/health`, that only a pod with the label of the gateway reaches the service, and that a rolling restart ends every old pod with status 0. The smoke test uses the plain SCRAM listener, because trusting the Strimzi cluster CA needs `KAFKA_TLS_CA_FILE`; the TLS values of the chart are covered by the unit tests.
