# Operations

Runbooks for operating the service and for maintaining the repository that hosts it. Every command named here is a Make target (see `docs/make-targets.md`) or a command of the `service` binary. Variable names and defaults are listed in `docs/environment.md`.

## Contents

- [Health-probe runbook](#health-probe-runbook)
- [Logs and request ids](#logs-and-request-ids)
- [Shutdown sequence](#shutdown-sequence)
- [Event stream](#event-stream)
- [Notification history](#notification-history)
- [Observability](#observability)
- [Toolchain update procedure](#toolchain-update-procedure)
- [Tool-version review](#tool-version-review)
- [First measurements](#first-measurements)
- [Build caches in CI](#build-caches-in-ci)
- [The org-wide end-to-end suite](#the-org-wide-end-to-end-suite)
- [Accepted findings: `.trivyignore` and `.gitleaksignore`](#accepted-findings-trivyignore-and-gitleaksignore)

## Health-probe runbook

`GET /api/health` answers `204` with an empty body when every probe succeeds. Otherwise it answers `500` with a problem document of type `/problems/dependency-unavailable`. Its `failures` member holds one entry per failing dependency, and `detail` joins the messages with a semicolon and a space. The messages are fixed and identical in every environment: the fixed message of the dependency, which for a failure that the service can tell apart ends with a fixed reason, a closed set of texts (`Event stream is not ready: the TLS handshake failed`, `Event stream is not ready: authentication failed`). The underlying cause is never returned: it is a log line `health probe failed` at `WARN` with the fields `dependency` and `cause` (the whole error chain, outermost first, joined by a colon and a space, for example `probe failed: dispatch failure: <reason>`), and it carries the request id of the probe request.

`GET /ping` is the liveness check. It touches no dependency, so a dependency outage never restarts a healthy process. Use `/ping` for container and process liveness and `/api/health` for readiness behind a load balancer.

All probes run concurrently and each has a deadline of `HEALTH_PROBE_TIMEOUT` (default 3 seconds). A probe that hangs counts as failed, and its `cause` is `timed out after 3s`. No probe does network I/O: the cache probe works in memory and the event-stream probe reads the state the tail already keeps, so a health request costs no call to a backing service ([ADR 0023](adr/0023-sqs-is-removed.md)).

To see the cause, filter the log for the probe line:

```sh
docker compose logs app | jq -c 'select(.message == "health probe failed")'
```

### `Cache is not working`

Wire identifier: `dependency` is `cache`. The probe stores the key `health_check` with the value `ok` and a 60-second lifetime through the `Cache` port, reads it back and compares.

Likely causes:

- the shipped adapter is the in-process `MokaCache`, which cannot be unreachable, so a failure means the write or the comparison failed: look at `cause` for a cache error or a value mismatch;
- after a service replaced the adapter with an external one (see `docs/extension-seams.md`): the cache server is down, refuses the credentials or is slower than the probe deadline.

Checks:

1. Read the `cause` of the `health probe failed` line with `dependency` equal to `cache`.
2. For an external cache, connect to it from the service's network with its own client and run a write and a read.
3. Check that the adapter's connection and operation timeouts are below `HEALTH_PROBE_TIMEOUT`; the shipped in-process cache has none, and a new adapter must keep the rule.

No response of the service depends on cache content, so this failure reports a degraded dependency but loses no data.

### `Event stream is not ready`

Wire identifier: `dependency` is `event_stream`. The probe reads no broker: it reads the state the tail of this node publishes after every round and passes while the node is started and its last successful watermark read and its last catch-up to the end of the topic are each at most `EVENT_TAIL_STALE_AFTER` (default 10 seconds) old.

The `cause` of the `health probe failed` line names the first reason that holds:

- `the topic is unreachable`, `the topic does not exist` or `the topic must have exactly one partition, it has N`: the start-up fault of the tail, or, for the partition count, the fault of a started node that found a partition added to the topic (see the entries `event topic unreachable` and `event topic invalid`);
- `the TLS handshake with the broker failed: check that KAFKA_TLS_CA_FILE holds the authority that signed the certificate of the broker` (the health answer reads `Event stream is not ready: the TLS handshake failed`): the broker answers, but its certificate does not chain to the trusted authorities (the file of `KAFKA_TLS_CA_FILE`, or the public roots when it is unset), the file cannot be read any more or holds no certificate, or the broker refused the handshake. It replaces `the topic is unreachable`, in the start-up fault and in the stale observation alike. See [the TLS entries](#the-tls-handshake-with-the-broker-failed);
- `the broker rejected the SASL credentials: check KAFKA_SASL_USERNAME, KAFKA_SASL_PASSWORD and KAFKA_SASL_MECHANISM` (the health answer reads `Event stream is not ready: authentication failed`): the TLS handshake passed and the SASL exchange failed. It replaces `the topic is unreachable` in the same way. See [the credentials entry](#the-broker-rejected-the-sasl-credentials);
- `the node is starting`: the tail has not reached its start goal yet;
- `the topic is unreachable`: the watermark reads of a started node have failed for longer than `EVENT_TAIL_STALE_AFTER`;
- `the event tail is behind`: the position of a started node has stayed below the end of the topic for longer than `EVENT_TAIL_STALE_AFTER`.

A started node whose probe fails still accepts subscriptions. Check `GET /api/events/status` (`state`, `reason`, `brokerReachable`, `lag`) and the reachability of `KAFKA_BOOTSTRAP_SERVERS` from the service's network. The response of `GET /api/health` says `Event stream is not ready` for every cause, and adds `: the TLS handshake failed` when the broker refused the TLS handshake and `: authentication failed` when it rejected the SASL credentials; both reasons are fixed texts and never carry the error. The full cause is the log line `health probe failed`, and the line `event topic unreachable` (start-up) or `event tail failed` carries the error chain of the first failure, whose second part names a TLS or a SASL failure (`the TLS handshake failed: ...`, `the SASL credentials were rejected: ...`). `GET /ping` stays up throughout.

#### The TLS handshake with the broker failed

1. Read the error chain of `event topic unreachable` or `event tail failed`. `UnknownIssuer` or `invalid peer certificate` means the certificate of the broker does not chain to the trusted authorities; `no certificates found` or `Failed to open CA bundle` means the file of `KAFKA_TLS_CA_FILE` is empty, not PEM or gone; `NotValidForName` means the host in `KAFKA_BOOTSTRAP_SERVERS` is not a name of the broker certificate.
2. With Strimzi, `KAFKA_TLS_CA_FILE` must hold the `ca.crt` of the secret `<cluster>-cluster-ca-cert`, mounted as a directory (not with `subPath`, which the kubelet never updates), and `KAFKA_BOOTSTRAP_SERVERS` must be an address of the TLS listener, for example `<cluster>-kafka-bootstrap.<namespace>.svc:9093`.
3. Compare the file with the cluster: `kubectl get secret <cluster>-cluster-ca-cert -o jsonpath='{.data.ca\.crt}' | base64 -d | openssl x509 -noout -subject -enddate`. Replace the file or the secret; the next connection of the node reads it, no restart is needed, and the probe passes again within seconds of the first successful read.
4. Without `KAFKA_TLS_CA_FILE` the node trusts the public roots only, which never include a private authority.

#### The broker rejected the SASL credentials

The TLS handshake passed, so the CA is right. Check `KAFKA_SASL_USERNAME`, `KAFKA_SASL_MECHANISM` (a Strimzi `KafkaUser` of type `scram-sha-512` needs `SCRAM-SHA-512`) and `KAFKA_SASL_PASSWORD`, which comes from the key `password` of the secret that Strimzi writes for the user. The value of the password is never logged. The user needs the `Describe` and `Read` operations on the topic; a missing ACL is not a credentials failure and shows as an unavailable topic with a broker error in the chain.

### Several failures at once

When more than one probe fails, `detail` lists all messages in registration order (cache, event stream) and `failures` holds one entry for each. Work through each section above independently. A body that contains the message of a healthy dependency is a defect; report it.

### Starting without dependencies

`serve` does not wait for dependencies. With the Kafka broker down, `/ping` answers at once and `/api/health` answers with the problem document naming the event stream, and the log shows `event topic unreachable` once, and with the IAM tail enabled (the default) `IAM tail failed` once as well. This is the intended behaviour, not a failure of the service.

## Logs and request ids

`serve` writes one JSON object per line on stdout and nothing else on stdout or stderr. The other commands write plain text. Keys:

| Key | Present | Content |
| --- | --- | --- |
| `timestamp` | always | RFC 3339, UTC, microseconds |
| `level` | always | `ERROR`, `WARN`, `INFO`, `DEBUG` or `TRACE` |
| `message` | always | fixed text from the list below |
| `target` | always | Rust module path |
| `service`, `release`, `environment` | always | `notification-service`, the version of the binary, and `DEPLOYMENT_ENVIRONMENT` or else `APP_ENV` |
| `request_id` | inside a request | the id of the request, the same as in `spans` |
| event fields | per message | flattened into the top level; a field that is on no list of `crates/service/src/telemetry/fields.rs` is `[REDACTED]` |
| `span` | inside a request | the innermost open span: `{"name":"http.request","http.request.method":…,"http.route":…,"request_id":…}`, or a span opened inside the request |
| `spans` | inside a request | every open span, outermost first; the first element is always the `http.request` span with the `request_id` |

Fixed messages:

| Message | Level | Fields | Meaning |
| --- | --- | --- | --- |
| `invalid configuration` | ERROR | `variable`, `reason` | one entry per problem; `serve` then exits with status 2 |
| `open file limit` | INFO | `before`, `after` | at start, the soft limit of open files before and after `serve` raised it to the hard limit (see [Open files, sockets, allocator and build](#open-files-sockets-allocator-and-build)) |
| `open file limit not raised` | WARN | `error` | at start, the kernel refused to raise the soft limit of open files; `serve` runs with the limit it has, and streams may end with `EMFILE` under load |
| `listening` | INFO | `addr`, `env`, `version` | start-up marker |
| `request completed` | INFO | `http.response.status_code`, `duration_ms` | the access log, exactly one per request that reaches the router, `/ping`, 404 and 405 included; a request that the HTTP server refuses itself writes none: on an HTTP/1.1 connection, a request-target over 65 534 bytes gets its bare 414 (maintainer decision M6), a malformed request head its bare 400 and a head of more than 100 header fields its bare 431 (see [Answers before a stream opens](streaming-protocol.md#answers-before-a-stream-opens)) |
| `request failed` | ERROR | `error` | the error chain behind a 5xx problem |
| `panic` | ERROR | `panic`, `panic.location` | the location, and the text when the source fixes it (a text that holds a value is left out); the request gets a 500 problem and the process keeps running |
| `health probe failed` | WARN | `dependency`, `cause` | see the health-probe runbook |
| `unread count not published` | WARN | `operation` (`unread publish`), `reason` (`unavailable`), `suppressed`, `error` | the unread count of an owner could not be published to Kafka (the broker is down or too slow); best effort, the next change publishes the current count. Rate bounded per operation and reason: the first line at once, then at most one every 10 seconds, whose `suppressed` counts the failures left out since the previous line |
| `unread count not read` | WARN | `operation` (`unread read`), `reason` (`unavailable`), `suppressed`, `error` | the unread count could not be read from the notification history, so none was published; bounded like `unread count not published` |
| `unread count tail failed, restarting` | ERROR | `topic` | the task that reads `UNREAD_COUNT_TOPIC` panicked and starts again after `KAFKA_RETRY_DELAY`; events, the history and readiness are not affected, the streams get no new count until it reads again |
| `event tail ready` | INFO | `position` | the node read to the end of the topic for the first time and accepts subscriptions from now on; written once |
| `event topic invalid` | ERROR | `reason` (`topic-not-found`, `partition-count`), `topic`, `partitions` (only with `partition-count`: the number the topic has) | once per change of the fault: the topic does not exist or has not exactly one partition. At start the node stays `starting` and retries after `KAFKA_RETRY_DELAY`; on a started node (a partition added while it runs) the readiness probe fails, the node keeps reading partition 0 and the count is read again every 10 seconds |
| `event topic valid again` | INFO | `topic`, `partitions` (1) | a started node whose partition count was wrong found one partition again |
| `event topic unreachable` | WARN | `error` | at start, when the fault changes to a broker or topic that cannot be read; the node stays `starting` and retries |
| `event tail failed` | WARN | `error` | the first failed round of the tail after a successful one (broker away, partition leader away, a batch the client cannot decode); written once per outage |
| `event tail recovered` | INFO | `position` | the first successful round after `event tail failed` |
| `events lost to retention` | ERROR | `from`, `to`, `distance` | retention removed records the tail had not read yet; the tail jumped to the earliest retained offset, and the `distance` events between were lost for every client of this node; counted in `retentionLosses` |
| `event record rejected` | WARN | `offset`, `reason` | a record that is not a valid event was skipped; `reason` is `missing value`, `value too large`, `not a JSON object with the envelope members`, `invalid id`, `invalid type`, `invalid occurredAt` or `invalid scope` (a `userId` or `projectId` that is not a string of 1 to 128 characters of `A-Z a-z 0-9 . _ : -`); the value, key and headers are never logged; counted in `rejectedRecords` |
| `iam event applied` | INFO | `type`, `offset`, `closed` | the tail applied an IAM record of the type `type` that ended `closed` streams of this node (0 when none was open); one entry for each applied record, counted in `notification_iam_events_in_total{outcome="applied"}` |
| `IAM record rejected` | WARN | `offset`, `reason` | a record of the IAM topic that is not a valid IAM event was skipped; `reason` is `missing value`, `value too large`, `not a JSON object with the envelope members` (a bad `occurredAt` counts here), `invalid id`, `invalid type`, `not an IAM type` or `invalid data`; counted in `notification_iam_events_in_total{outcome="rejected"}` |
| `IAM events lost to retention` | WARN | `from`, `to`, `distance` | retention removed records of the IAM topic that the tail had not read; every stream of the node is ended (`reason` `gap`) and the tail continues from the earliest retained offset |
| `IAM topic invalid, reading partition 0` | ERROR | `topic`, `partitions` | the IAM topic has not exactly one partition; the tail reads partition 0 and reports `down` |
| `IAM topic valid again` | INFO | `topic`, `partitions` (1) | the IAM topic has one partition again |
| `IAM tail failed` | WARN | `error` | the first failed round of the IAM tail, at start or after a successful round (broker or topic unreachable, a refused ACL); written once per outage |
| `IAM tail recovered` | INFO | none | the first successful round after `IAM tail failed` |
| `IAM tail task died, restarting` | ERROR | none | the IAM task panicked; the supervisor starts it again after `KAFKA_RETRY_DELAY` |
| `replay capped` | INFO | `from`, `to` | a resume started at the replay floor instead of its cursor, because the cursor was more than `EVENT_REPLAY_MAX_EVENTS` below the tail; counted in `replayCapped` |
| `replay failed` | WARN | `transport` (`sse`, `ws`, `graphql-sse`), `error` | a replay below the memory window could not read Kafka, and its stream ended (WebSocket close code 1011; a GraphQL subscription ends without `complete`); the client reconnects |
| `subscribers fell behind` | WARN | `count` | once per batch of the tail in which subscribers fell more than `SUBSCRIBER_BUFFER` events behind; they catch up on their own connections |
| `subscriber evicted` | WARN | `transport` (`ws`), `types` (the number of event types of the connection), `last_id` | a WebSocket write missed its deadline of `STREAM_KEEP_ALIVE`; best effort, because the send bound of the operating system usually ends such a connection first, without an entry |
| `subscription rejected` | WARN | `detail` | a subscription request of any transport, a GraphQL subscription included, got a 503: `the node is starting`, `the node is at its subscriber capacity` or `the node is shutting down` |
| `trace export did not flush` | WARN | `error` | at shutdown, the spans still buffered could not be sent to the collector in time (3 seconds for each export, at most 5 seconds for the flush); the exit status does not change (see [Tracing](#tracing)) |
| `shutdown signal received` | INFO | `signal` | start of the shutdown sequence |
| `background task failed` | ERROR | `task` (`tail`) | the tail loop died; the shutdown sequence runs and `serve` then logs `serve failed` and exits with status 1 |
| `grace period elapsed, forcing shutdown` | WARN | `grace_period` | `serve` then exits with status 1 |
| `stopped` | INFO | none | `serve` then exits with status 0 |
| `serve failed` | ERROR | `error` | bind or runtime failure; `serve` then exits with status 1 |

Every text is scrubbed before it is written: credentials, e-mail addresses, phone numbers and query strings become `[REDACTED]`, and an address of the internet is cut to its network ([ADR 0036](adr/0036-the-log-is-safe-to-read.md)). The path of a request is never logged, because a client chooses it; `http.route` has its template.

Lines written outside a request (start-up, shutdown) carry no request span.

The level filter is `LOG_LEVEL`. It takes `tracing_subscriber::EnvFilter` directives: a level such as `debug`, or per-target levels such as `info,event_stream_application=debug`. The directive `krafka=error` is always added: the Kafka client writes errors only, and the entries of the event tail report its states. The directive `redis=off` is added too: the Valkey client writes nothing, because its warnings name the host and port of a node that is down and its errors repeat about 280 times a second while the whole cluster is unreachable. The history reports that outage with its own `history database call failed` warning, which is rate bounded: per operation and reason it writes the first failure at once, then at most one line every 10 seconds, whose field `suppressed` counts the failures that were left out since the previous line. The warnings `history kafka call failed` (per operation and reason), `history round failed, retrying` (per task), `unread count not published` and `unread count not read` (per operation and reason) of a broker or store outage are bounded the same way. An invalid directive is a configuration error, and so is `debug` or `trace` outside `APP_ENV=dev`. Request and response bodies, request headers other than the request id, and the value of the secret variable `KAFKA_SASL_PASSWORD` are never logged.

### Request ids

The header is `x-request-id`. An inbound value is accepted when it matches `^[A-Za-z0-9._-]{1,128}$`; any other value is dropped and a UUID is generated. The id is echoed on every response of the router, including 404, 405, panic and timeout responses. A request that the HTTP server refuses before the router, such as a request-target over 65 534 bytes on an HTTP/1.1 connection, gets no `x-request-id` and is not logged, so a client's complaint about a bare 414 has no log entry to look for (see [Answers before a stream opens](streaming-protocol.md#answers-before-a-stream-opens)). The id is the field `request_id` of the first element of `spans` of every log line of the request, also of the lines written inside a span the request opened. To follow one request:

```sh
docker compose logs --no-log-prefix app | jq -c 'select(.request_id == "<id>")'
```

A client that reports a problem should quote the `x-request-id` of the response; the bug-report template asks for it.

## Shutdown sequence

1. At t = 0 the process receives SIGTERM or SIGINT and logs `shutdown signal received`. The listener closes: new connections are refused within about 10 milliseconds. In-flight requests continue.
2. The tail loop and the IAM tail stop at once; a broker call in flight is cut.
3. The hub closes: every SSE response ends after its queued events, every WebSocket gets its queued frames and the close code 1001, and a subscription request answers the 503 problem `the node is shutting down`. The process waits at most 2 seconds for the streams to end; a WebSocket client that takes no data is then left behind and cut without its close frame when the process exits.
4. When the last in-flight request has completed, the process logs `stopped` and exits with status 0. An idle service exits within 2 seconds, also with the broker down.
5. At t = `SHUTDOWN_GRACE_PERIOD` (default 30 seconds) with a connection still open, the process logs `grace period elapsed, forcing shutdown` at `WARN`, drops the remaining connections and exits with status 1 within 2 seconds.

A tail loop that dies (`background task failed`) runs the same sequence from step 2 and ends with `serve failed` and exit status 1.

An exit status 1 has one of the causes in the table below; with `grace period elapsed, forcing shutdown` as the last entry, at least one connection was cut off by the end of the grace period. In that case check the access log for requests that did not log `request completed`, and consider raising `SHUTDOWN_GRACE_PERIOD` or lowering `HTTP_REQUEST_TIMEOUT` (default 10 seconds). Status 2 is always an invalid configuration.

Exit statuses of `serve`:

| Status | Meaning | Last entries |
| --- | --- | --- |
| 0 | a signal, and the tail loop, the streams and every request ended inside `SHUTDOWN_GRACE_PERIOD` | `shutdown signal received`, `stopped` |
| 1 | the grace period ended with a connection still open | `grace period elapsed, forcing shutdown` |
| 1 | the tail loop of the event stream died; the shutdown sequence ran | `background task failed`, `serve failed` |
| 1 | the socket could not be bound, or the runtime failed | `serve failed` |
| 2 | the configuration is invalid; nothing was started | one `invalid configuration` per problem |

An SSE client that stopped taking data shortly before the signal keeps the HTTP drain open until the send bound ends its connection, about `STREAM_KEEP_ALIVE` after it stalled (see [The send bound and HTTP/2](#the-send-bound-and-http2)). That is why `SHUTDOWN_GRACE_PERIOD` must be longer than `STREAM_KEEP_ALIVE`: the defaults are 30 and 15 seconds, and a configuration whose grace period is not longer is invalid (`invalid configuration` for `SHUTDOWN_GRACE_PERIOD`, exit status 2, also from `check-config`), so a clean shutdown cannot end with status 1 because of a stalled stream.

### Termination timeout and preStop delay

The orchestrator's termination timeout, `terminationGracePeriodSeconds` on Kubernetes (`stop_grace_period` in Compose), must outlast the whole sequence, or SIGKILL ends the process before it can exit. The recommended value is the sum of four parts:

```text
terminationGracePeriodSeconds = preStop + SHUTDOWN_GRACE_PERIOD + STREAM_KEEP_ALIVE + margin
                              =     10 +                    30 +                  15 +      5 = 60
```

- `preStop` is a sleep before SIGTERM (10 seconds). The pod is removed from the endpoints of its Service and from the API gateway's upstream list at the same moment the preStop hook starts, but the gateway learns of it a little later; the sleep keeps the process accepting connections until the gateway has stopped sending new ones. The image has no shell, so the hook is the `sleep` action of the kubelet (Kubernetes 1.30 or later). Without the sleep the first new clients after the signal get a refused connection.
- `SHUTDOWN_GRACE_PERIOD` (30 seconds) is the drain of the process itself.
- `STREAM_KEEP_ALIVE` (15 seconds) is the longest a stalled stream can still hold the drain open after the grace period began; the margin is for the kubelet's own latency. The Helm chart (`deploy/helm/notification-service`) computes the sum from its `lifecycle` values and refuses to render when the keep-alive is not below the grace period or an explicit `terminationGracePeriodSeconds` does not exceed the three parts. The Compose files of this repository keep `stop_grace_period: 15s`, a value a protected test pins: it covers an idle service, which exits within 2 seconds, but not a drain that waits for a stalled stream, so a Compose deployment that needs exit status 0 there sets `stop_grace_period: 60s` in its own override file.

When `SHUTDOWN_GRACE_PERIOD` or `STREAM_KEEP_ALIVE` changes, change the termination timeout with them.

The container healthcheck runs `["/app/service", "healthcheck"]` (the image has no shell) every 10 seconds with a timeout of 3 seconds and 3 retries; it probes `/ping` on the address in `APP_HOST` (the loopback address when `APP_HOST` is `0.0.0.0` or `::`, as in the image), so a service bound to one specific address is probed on that address.

## Event stream

The service delivers the events of one Kafka topic to its clients over Server-Sent Events, WebSocket and GraphQL subscriptions over Server-Sent Events on `/api/graphql`; the protocol is specified in [`streaming-protocol.md`](streaming-protocol.md) and the design in [`architecture.md`](architecture.md#the-event-stream). Every node reads the whole topic itself, without a consumer group, keeps its position in memory and sends each event to its own subscribers. There is no leader and no state shared between nodes besides the topic: a node can be added, restarted or removed without configuring the others, and a client resumes on any node.

### The topic and its one partition

- The topic is `KAFKA_TOPIC` (default `notifications`) on the brokers of `KAFKA_BOOTSTRAP_SERVERS`. It must have **exactly one partition**: one partition gives one total order of the events, so a single number, the event id (offset plus 1), is a cursor that every node understands.
- The operator creates the topic before the nodes start. The service never creates a topic and never asks a broker to create one. A node whose topic does not exist stays `starting` with the reason `topic-not-found`, a topic with another number of partitions keeps it `starting` with `partition-count`; it writes `event topic invalid` once per change, retries after `KAFKA_RETRY_DELAY` and becomes ready as soon as the topic exists with one partition.
- The partition count is checked at start, in every round of the tail until the check first passes, and then every 10 seconds while the node runs. A topic that has more than one partition, at start or later, is reported by the entry `event topic invalid` with the fields `topic` and `partitions`; a node that has not started stays `starting` with the reason `partition-count`, and a node that has started fails the readiness probe (`GET /api/health` answers 500, the cause is `the topic must have exactly one partition, it has N`) while it keeps serving what it reads from partition 0, so the status route still shows `ready`. The events written to the other partitions are never read, so with a wrong count the service is degraded for every client: never add partitions to the topic. The client of a node caches the metadata for at most 5 seconds, so a partition added to the topic is found within about 15 seconds. When the topic has one partition again the fault clears by itself (`event topic valid again`). The design for more than one partition is in [ADR 0029](adr/0029-multi-partition-design-and-trigger.md).
- In the development stack the broker's health check creates `notifications` with one partition (`docker-compose.yml`), and `make ensure-kafka` starts the broker with its host listener on `127.0.0.1:9095` for the tests that run on the host.

A topic for production, created with the tools of the Kafka distribution (the values are the recommendations of the next section):

```sh
kafka-topics.sh --bootstrap-server <broker:port> --create --topic notifications \
  --partitions 1 --replication-factor 3 \
  --config min.insync.replicas=2 --config cleanup.policy=delete --config retention.ms=<milliseconds>
```

**Recreating the topic.** The offsets of a recreated topic start at 0 again. A running node keeps its position, which is now above the end of the new topic, and delivers nothing new. Its readiness probe does not notice: the position is at or above the end the node reads, so the node counts as caught up. After you delete and recreate the topic, restart every node. The cursors that clients hold name events of the old topic; a cursor above the end of the new topic is clamped to that end, so such a client receives every later event and none of the old ones. Tell the client teams, because they reload their state through the owning services.

### Broker settings a deployment needs

The service only reads: it produces nothing, joins no consumer group and commits nothing. What it can deliver therefore depends on how the topic and its producers are set up. These settings belong to the Kafka deployment, not to the service:

| Setting | Where | Recommendation | Why |
| --- | --- | --- | --- |
| replication factor | topic | 3 | the partition stays readable, and its records stay, when a broker is lost |
| `min.insync.replicas` | topic | 2 | together with `acks=all`, a write is acknowledged only when two replicas hold it |
| `acks` | every producer | `all`, with `enable.idempotence=true` | an acknowledged event survives the loss of the partition leader; idempotence keeps the producer's own retries from writing duplicates (clients remove the rest by the envelope `id`) |
| `retention.ms`, `retention.bytes` | topic | at least the longest time a client may be away and still expect a complete resume | a resume reaches back to the earliest retained offset at most (see [How far back a replay reaches](#how-far-back-a-replay-reaches)) |
| `cleanup.policy` | topic | `delete` | compaction removes older events of a key, which a resuming client would then never receive |
| `max.message.bytes` | topic | not much above `EVENT_MAX_DATA_BYTES` (default 65 536) | the broker compares it with the record batch after compression, so it refuses an oversized record to its producer only when `compression.type` is `none` on the topic and its producers (see [Oversized records](#oversized-records)) |
| `auto.create.topics.enable` | broker | `false` | a mistyped topic name stays an error that the status route shows |
| transactions | producers | keep them short | the service reads with read-committed isolation: a record of an open transaction, and every record after it, waits until the transaction ends |
| access rights | broker | `Describe` and `Read` on the topic for the service's principal | the service reads metadata, watermarks and records, and nothing else |

The connection settings of the service are the `KAFKA_*` variables of `docs/environment.md`: the security protocol (`KAFKA_SECURITY_PROTOCOL`, plaintext, TLS or SASL), the certificate authorities for TLS (`KAFKA_TLS_CA_FILE`, see [Connecting to a cluster with a private certificate authority](#connecting-to-a-cluster-with-a-private-certificate-authority)), the client id and the time-outs. Each node holds one Kafka connection for its tail, one for its watermark reads, and up to `EVENT_REPLAY_PERMITS` readers for replays, which stay open for the next replay. Every call to a broker is bounded by `KAFKA_REQUEST_TIMEOUT` (the tail's fetch also by `KAFKA_FETCH_MAX_WAIT`), so a broker that does not answer can never hang a node.

#### Connecting to a cluster with a private certificate authority

The company cluster is Strimzi on Kubernetes. Its brokers present certificates that the Strimzi cluster CA signed, a private authority, so the service must trust that authority and log in as a SCRAM user. Both come from secrets that Strimzi writes:

| Setting | Value | Source |
| --- | --- | --- |
| `KAFKA_SECURITY_PROTOCOL` | `sasl_ssl` | the listener of the cluster has `tls: true` and `authentication: scram-sha-512` |
| `KAFKA_BOOTSTRAP_SERVERS` | `<cluster>-kafka-bootstrap.<namespace>.svc:9093` | the service of the TLS listener; the name must be one the broker certificates carry |
| `KAFKA_TLS_CA_FILE` | `/etc/kafka-ca/ca.crt` | the key `ca.crt` of the secret `<cluster>-cluster-ca-cert`, mounted as a volume |
| `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME` | `SCRAM-SHA-512`, the name of the `KafkaUser` | the `KafkaUser` of the service, with `Describe` and `Read` on the topic |
| `KAFKA_SASL_PASSWORD` | the key `password` of the secret that has the name of the `KafkaUser` | `secretKeyRef` of the pod; never a plain value in a manifest |

`KAFKA_TLS_CA_FILE` replaces the public roots: the node trusts exactly the certificates in the file, and a file with several certificates (a bundle) trusts all of them. `check-config` and `serve` refuse a file that cannot be read or holds no PEM certificate, and refuse the variable with a protocol that has no TLS.

The file is read again each time the node opens a Kafka connection. The tail, the watermark reads and each replay reader open a new one at their first call and again after any failed call, and keep a connection that works. A renewal of the cluster CA therefore needs no restart:

1. Strimzi adds the new certificate to `ca.crt` next to the old one and the kubelet updates the mounted file (up to a minute or two);
2. the brokers are rolled and present certificates of the new authority; their old connections end, and each node reconnects, reading the bundle that now holds the new certificate;
3. after the old certificate has left the secret, the bundle holds the new one only, which is the authority of the brokers by then.

A connection that is still open keeps the trust it was made with, and never drops by itself because the file changed. A file that was replaced by one that does not match the brokers is noticed at the next reconnection, as `the TLS handshake with the broker failed` in the readiness probe; restore the file and the next connection passes. Client certificates (the Strimzi `tls` user type) and OAUTHBEARER are not supported.

#### The topic of the unread counts

With `UNREAD_COUNT_TOPIC` the history writes the unread counts to a topic of its own and each node reads it ([ADR 0035](adr/0035-the-unread-counts-have-a-topic-of-their-own.md)). The topic must exist, because the service creates none, and must have exactly one partition. The principal needs `Read`, `Write` and `Describe` on it, and then no `Write` on `KAFKA_TOPIC`. A retention of one day is enough while the tail of a node is never away from the topic for longer than that, because only the latest count of a user matters. After a longer outage the counts that expired are skipped: a client keeps the number it has until the next change of that user or until it reads `GET /api/notifications/unread-count`. Raise the retention when you accept longer outages.

When `notification_unread_counts_ready` is 0, or a bell does not move while `notification_history_unread_published_total{outcome="published"}` grows, check in this order: the topic exists, it has one partition, the principal may read it. `GET /api/health` does not report this tail, and `GET /api/notifications/unread-count` answers the right number meanwhile.

#### Oversized records

Every node skips a record whose value is larger than `EVENT_MAX_DATA_BYTES`, measured on the uncompressed value, and writes `event record rejected` with the reason `value too large`; the event is lost for every client. The broker compares `max.message.bytes` with the record batch after compression, so with producer or topic compression a value larger than `EVENT_MAX_DATA_BYTES` can be accepted by the broker and then be skipped by every node, and its producer gets no error. A deployment therefore takes one of two measures: every producer checks the size of the value against `EVENT_MAX_DATA_BYTES` before it writes, or the deployment relies on the broker limit and sets `compression.type` to `none` on the topic and on its producers, so that the broker refuses an oversized record to its producer.

### Readiness and the status route

A node accepts subscriptions from the first time its position reached the end of the topic (it is then `started`, and writes `event tail ready`). Its readiness probe, the `event_stream` entry of `GET /api/health`, is stricter: it passes only while the last successful watermark read and the last time the position reached the end are each at most `EVENT_TAIL_STALE_AFTER` old (default 10 seconds). A load balancer that routes new clients by `GET /api/health` therefore stops sending them to a node that is cut off from Kafka, or whose tail is stuck, while the other nodes deliver. The probe fails with the first of four reasons that holds (the first and the third are replaced by a TLS or a credentials reason when the broker refused the connection for its security), which the log line `health probe failed` carries as its `cause`; the [runbook entry `Event stream is not ready`](#event-stream-is-not-ready) explains each:

1. the fault of the topic: `the topic is unreachable`, `the topic does not exist` or `the topic must have exactly one partition, it has N` (a start-up fault, or a partition added while the node runs);
2. `the node is starting`;
3. `the topic is unreachable`: no successful watermark read for `EVENT_TAIL_STALE_AFTER`;
4. `the event tail is behind`: the position has not reached the end for `EVENT_TAIL_STALE_AFTER`.

A started node whose probe fails still accepts subscriptions, so that a client that reaches it is served from its memory window. Lower `EVENT_TAIL_STALE_AFTER` to take such nodes out of rotation sooner; it must stay well above the watermark period of 1 second and above `KAFKA_REQUEST_TIMEOUT`, or a slow watermark read fails the probe.

`GET /api/events/status` shows what a node knows about its tail and its subscribers. It reads no broker, answers in every state (also while the node is starting or shutting down) and never answers 503. The GraphQL query `eventStreamStatus` returns the same fields.

```sh
curl -s http://localhost:8081/api/events/status | jq
```

| Field | Meaning | What to look for |
| --- | --- | --- |
| `state` | `starting`, `ready` or `shutting-down` | `ready` on every node in rotation |
| `reason` | while `starting`: `broker-unreachable`, `topic-not-found`, `partition-count` or `catching-up`; else `null` | `catching-up` after a start is normal while the node reads the last `EVENT_WINDOW_START_EVENTS` offsets into its window |
| `brokerReachable` | the last watermark read succeeded | `false` with `ready`: the broker or partition leader is away; open streams stay open, nothing new arrives |
| `position`, `endOffset`, `lag` | the tail position, the end of the topic at the last watermark read, and the difference, as decimal strings | a `lag` that keeps growing: the node cannot keep up with the topic, or a batch cannot be decoded (`event tail failed` in the log) |
| `windowFirst`, `windowLast` | the lowest cursor the memory window serves, and the newest event in it | how far back a resume is served from memory |
| `subscribers` | open streams on this node | compare with `MAX_SUBSCRIBERS` |
| `rejectedRecords` | invalid records skipped since the process started | a rise: a producer writes records that are not valid envelopes (`event record rejected` names the offset and the reason) |
| `retentionLosses` | times since the process started that retention removed records before the tail read them | anything above 0: retention is too short for this node's tail; the `distance` field of `events lost to retention` gives the number of offsets lost |
| `replayCapped` | resumes since the process started whose start the cap of `EVENT_REPLAY_MAX_EVENTS` raised | a rise: clients come back from further away than the cap reaches |

### The send bound and HTTP/2

The service sets the socket option `TCP_USER_TIMEOUT` to `STREAM_KEEP_ALIVE` on every connection it accepts. The kernel then ends a connection whose peer leaves sent data unacknowledged, or announces a zero window, for longer than that, and the stream's slot and buffers are freed. A client that reads slowly or idles is not affected: the bound counts only while the kernel waits for the peer. WebSocket writes have a deadline of the same length. Each frame of a write batch, and the batch's flush, has its own deadline, so a client that takes some data in every period is never evicted. This is the only case in which the service ends a connection because of its client, and it writes no log entry for the kernel's part.

The send bound works on Linux, for HTTP/1.1 connections. It does not end an SSE stream, or a GraphQL subscription stream, on an HTTP/2 connection that is stalled by its own flow control while the connection stays alive: such a stream keeps its slot and its buffers until its client leaves. Behind a proxy the bound acts on the proxy's connection to the service, not on the client's connection to the proxy (see [The edge proxy](#the-edge-proxy)).

### Sizing a node

The memory of a node is bounded by its variables. Size them by this rule: `MAX_SUBSCRIBERS` times the cost of an idle connection, plus `EVENT_WINDOW_MAX_BYTES`, plus `EVENT_REPLAY_PERMITS` replay pages, stays below half the memory limit of the container. The other half is left to what the rule does not count: the runtime and the allocator's own overhead, the HTTP server's write buffers, the frames queued for slow subscribers (at most `SUBSCRIBER_BUFFER` shared frames each), the operating system's socket buffers, and the Kafka client. A WebSocket's write buffer holds at most one batch (16 frames, 16 KiB) plus the largest event; when an event reaches every WebSocket subscriber at once, 5 000 of them hold up to about 78 MiB plus 5 000 times the largest event in those buffers, which the other half must cover. What stays allocated after a burst is that buffer: 16 KiB plus the largest frame sent on the connection.

| Part | Cost to count |
| --- | --- |
| an idle WebSocket connection | about 6 KiB, an estimate: no measurement exists |
| an idle SSE stream | about 20 KiB, an estimate: no measurement exists |
| the memory window | `EVENT_WINDOW_MAX_BYTES` (default 64 MiB); the window counts each event's object, type name and scope ids plus 128 bytes, which approximates the memory it holds |
| one replay page | up to 500 events, about 1 MiB plus one record batch (the client's fetch limits are soft) |

A GraphQL subscription holds what an SSE stream holds, plus the one execution result it is writing, which holds at most one copy of the event object: count it as an SSE stream.

`EVENT_WINDOW_MAX_EVENTS` needs no memory budget of its own. The window charges each event its object, its type name, its scope ids and 128 bytes against `EVENT_WINDOW_MAX_BYTES`, so that bound caps the window's memory whatever the count bound is; raising `EVENT_WINDOW_MAX_EVENTS` (default 100 000, at most 10 000 000) adds no memory beyond it. The count bound only shortens the window further: it decides first when `EVENT_WINDOW_MAX_EVENTS` × (128 bytes + the average size of an event's object and type name) is below `EVENT_WINDOW_MAX_BYTES`.

Worked example, with the estimates above: the production reference `docker-compose.prod.yml` gives the service a memory limit of 256 MiB, sets `MAX_SUBSCRIBERS` to 5 000 and `EVENT_WINDOW_MAX_BYTES` to 16 MiB (`16777216`, with `EVENT_WINDOW_MAX_EVENTS` and `EVENT_WINDOW_START_EVENTS` at 20 000), so the rule leaves 128 MiB. With WebSocket clients only: 5 000 × 6 KiB (about 29 MiB) + 16 MiB + 4 × 1 MiB is about 49 MiB, within the rule. With SSE clients only: 5 000 × 20 KiB (about 98 MiB) + 16 MiB + 4 MiB is about 118 MiB, within it too. With the default window of 64 MiB the SSE case would be about 166 MiB, above the rule; a deployment that needs the larger window lowers `MAX_SUBSCRIBERS` or raises the memory limit.

### Open files, sockets, allocator and build

Every connection holds one file descriptor, so the open-file limit caps the connections of a node before `MAX_SUBSCRIBERS` does. Docker starts a container with a soft limit of 1 024 unless told otherwise, which ends streams with `EMFILE` (`os error 24`) under load. Two settings keep the limit high:

- at start `serve` raises its soft limit of open files (`RLIMIT_NOFILE`) to the hard limit and logs `open file limit` with the fields `before` and `after`; when the kernel refuses, it logs `open file limit not raised` at `WARN` and serves with the limit it has;
- the compose files give the `app` container `ulimits.nofile` with soft and hard limit 1 048 576, so the raise starts from a high hard limit. Outside compose, set the same limit in the orchestrator (for Kubernetes, on the node's container runtime) and keep `MAX_SUBSCRIBERS` well below it: the Kafka client, the listener and the replays use descriptors too.

Every accepted connection has Nagle's algorithm off (`TCP_NODELAY`), so a small frame written right after another leaves at once instead of waiting for the acknowledgement of the first. The binary keeps the allocator of glibc: measured against mimalloc on a 1-vCPU container, glibc delivered the same fan-out with about 25% less CPU, about a fifth less memory per connection and a p99 several times lower. The release profile builds it with thin link-time optimisation and one code-generation unit (`[profile.release]` of `Cargo.toml`). Panics still unwind, so a panicking handler answers 500 and the process lives on.

How many subscribers one node can serve at what latency has not been measured. The design target of the service is 10 000 subscribers on a node of 4 vCPU and 8 GiB, with a fan-out below 100 ms (99th percentile) at 100 events per second; it is a target, not a measured figure, and the K6 scenario measures a different interval. Plan capacity by the memory rule, watch `subscribers` and the node's CPU, and add nodes for more subscribers. Adding nodes does not raise the event rate the system can carry: every node reads and validates every event of the one partition.

### The edge proxy

The service speaks plain HTTP and limits streams per node, not per client. The proxy or load balancer in front of it must:

- **limit connections per client address**: the service sets no limit per client, so without this one client can take every slot of a node (`MAX_SUBSCRIBERS`), and every client after it gets the 503 `the node is at its subscriber capacity`;
- keep streams open: an idle or read time-out above `STREAM_KEEP_ALIVE`, because a keep-alive comment or a ping arrives every `STREAM_KEEP_ALIVE` and nothing else may arrive for a long time; no limit on the total duration of a response on `/api/events/stream`, `/api/events/ws` and `/api/graphql`, or one long enough that the reconnects it causes do not matter;
- not buffer `text/event-stream` responses, on `/api/events/stream` and on `/api/graphql` alike: the service sends `x-accel-buffering: no`, which nginx honours; other proxies need their own setting;
- pass the WebSocket upgrade (`Upgrade`, `Connection`) and the headers `Accept`, `Origin`, `Last-Event-ID` and `Sec-WebSocket-*` unchanged, and `If-None-Match` and `ETag` of the state route of the history (a proxy that strips either turns every 304 into a 200 with a body);
- route new connections by readiness (`GET /api/health`) and to any node: a client may reconnect to a node other than the one it had;
- terminate TLS and add `Strict-Transport-Security`, as for every route.

**Who may reach the pods.** The service filters a subscription by the `userId` and `projectId` it states and does not check that the client may state them ([ADR 0025](adr/0025-scoped-subscriptions.md)): the API gateway with IAM authorizes the scope and proxies the request. The deployment must therefore make the pods reachable only from the gateway, for example with a Kubernetes NetworkPolicy that admits the gateway's pods and nothing else on the service port; the Helm chart at `deploy/helm/notification-service` ships that policy as a template (see [Deployment](deployment.md#networkpolicy)). The template alone does not activate the policy: it must be rendered with the gateway's selector, and the cluster's CNI plugin must enforce NetworkPolicy. A client that reaches a pod directly can subscribe for any user or project.

**What `/api/graphql` needs.** A GraphQL subscription is an event stream on the GraphQL path, the answer to a POST or a GET whose `Accept` asks for `text/event-stream`, and a query sent the same way is a short event stream. The path therefore needs what the SSE route needs, three things in particular:

- no buffering of `text/event-stream` responses on `/api/graphql`, or the results and the keep-alive comments reach the client late and in bursts;
- an idle or read time-out above `STREAM_KEEP_ALIVE`, because a subscription writes nothing but a keep-alive comment every `STREAM_KEEP_ALIVE` while no event of its types arrives;
- HTTP/2 between the clients and the proxy, recommended: a browser opens at most 6 HTTP/1.1 connections per origin and every open subscription holds one of them, and the service does not serve the single connection mode of graphql-sse, which would carry the subscriptions of a page on one stream (its PUT reservation gets the 405 problem). The proxy's own connections to the service can stay HTTP/1.1, which keeps the send bound working (next paragraph).

A proxy that caches answers must honour the `Vary: accept` of the answers to a GET of `/api/graphql`: the same URL answers a GET with an event stream, the explorer page in `dev` or the 405 problem, depending on `Accept`.

The send bound of the service acts on the connection the proxy opened to it. It ends the stream of a stalled client only when the proxy passes the back-pressure through (no response buffering) on its own HTTP/1.1 connection to the service per stream; otherwise the proxy's time-outs must end a client that takes no data.

### The IAM tail

A second tail of the node reads the IAM topic `IAM_EVENTS_TOPIC` (`iam.events.v1`) and ends the streams that an IAM revocation concerns ([ADR 0032](adr/0032-streams-are-closed-on-iam-revocation-events.md); the protocol side is in [Revocation by IAM](streaming-protocol.md#revocation-by-iam)). It runs beside the event tail, has its own supervisor and shares nothing with the delivery path: whatever happens to it, events are delivered, the history is served and `GET /api/health` answers as before (unless `IAM_EVENTS_REQUIRED=true`). `GET /api/events/status` shows it as `iamEvents` (`state`, `reason`, the position, the lag, the counters, `closedStreams`).

- **Closures of a node.** The streams that the node ended are the sum of `notification_iam_streams_closed_total` (streams that were open when the record was applied) and `notification_iam_registrations_revoked_total` (streams that opened after a closure that the node remembers and ended when they registered). `iamEvents.closedStreams` is the same sum.
- **A node with the feature disabled.** With `IAM_EVENTS_ENABLED=false` the node reads no IAM topic and ends no stream; `notification_iam_events_tail_up` is 0 on it. An alert on that gauge must not apply to such a node: use the Helm chart, which renders it only with `iamEvents.enabled`, or silence it (architecture D11, no extra metric).
- **The outage of the tail.** While the IAM broker or topic cannot be read, the tail reports `down` with a fixed reason, tries again every `KAFKA_RETRY_DELAY` and delivery goes on; the streams that a revocation concerns stay open on this node. When the tail reads again it continues from its position, so a revocation committed during the outage is applied late, and not lost, while the topic still holds its record (see the retention gap below); a stream that the gateway admitted after enforcing the change stays open. See [NotificationIamEventsDown](#notificationiameventsdown).
- **A node that restarts.** A node holds no stream before it starts, so it applies only the records of the last `IAM_EVENTS_LOOKBACK` before its start (15 minutes by default, never less than `IAM_CLOSE_GRACE`) and then reads on. Every client of the old node reconnects through the gateway, which authorizes the new streams.
- **Panics.** A panic of the IAM task is logged (`IAM tail task died, restarting`), counted in `notification_iam_events_restarts_total` and the task starts again from its last position after `KAFKA_RETRY_DELAY`; the state is `down` with `the IAM tail task died` until the next round. See [NotificationIamEventsRestarting](#notificationiameventsrestarting).
- **A retention gap.** When the broker removed records the tail had not read (an outage longer than the retention of the topic, 7 days by default), the tail cannot know which revocations were lost. It logs `IAM events lost to retention`, ends every stream that is open on that node (`reason` `gap`) and continues from the earliest retained record. The clients reconnect through the gateway, which refuses the revoked ones.
- **The reconnect wave of a global cut-off.** `iam.global_tokens.cut_off` ends every stream of the older policy on every node within about 2 seconds, and the clients reconnect together. The clients reconnect with the growing, randomized delay of the [reconnect rule](streaming-protocol.md#reconnecting); the node accepts the wave up to `MAX_SUBSCRIBERS` and answers the rest with the 503 `the node is at its subscriber capacity`, and the gateway rate limits apply. Plan the capacity of the gateway and of the nodes for all clients returning at once, and do not issue a global cut-off for a single account.
- **A position that stands still.** The tail reads committed records only. IAM's relay writes its records in a transaction, and a reader that reads committed records stops before the first open transaction, so the position of the tail may stand still for up to IAM's `KAFKA_TRANSACTION_TIMEOUT` (10 seconds by default) when a relay died in the middle of one, until the broker aborts it. A revocation behind the open transaction is applied after that. This is not an outage: `tail_up` stays 1.
- **A lag that overstates.** `notification_iam_events_lag` is measured against the high watermark of the partition. The aborted records and the transaction markers occupy offsets that carry no record to read, so the lag may stay above 0 on an idle topic or overstate the records still to read; read the trend, not the absolute value.

### How far back a replay reaches

A client that resumes with a cursor receives the events above it from the node's memory window or, below the window, from Kafka. How far back that reaches is the lower of two limits:

1. the earliest offset the topic still retains (its retention settings);
2. `EVENT_REPLAY_MAX_EVENTS` offsets (default 1 000 000) below the position of the node that serves the resume.

Events below that floor are not delivered and the client is not told; a replay that was raised by the second limit is counted in `replayCapped` and logged as `replay capped`. Offsets are not events: transaction markers, aborted records, invalid records and events of other types take offsets too. For a topic that receives 100 records per second, the default reaches back about 2.8 hours (1 000 000 / 100 seconds); this is arithmetic, not a measurement. To reach further, raise the topic's retention and `EVENT_REPLAY_MAX_EVENTS` (at most 100 000 000) together; each replay then reads more pages from Kafka, still under the `EVENT_REPLAY_PERMITS` permits of its node.

A resume within the memory window reads nothing from Kafka. The window starts at `EVENT_WINDOW_START_EVENTS` offsets below the end of the topic when the node starts and keeps the newest `EVENT_WINDOW_MAX_EVENTS` events within `EVENT_WINDOW_MAX_BYTES`; `windowFirst` of the status route shows where it starts.

## Notification history

The history ([`notification-history.md`](notification-history.md)) is the one part of the service that keeps data, in a Valkey Cluster. Everything here concerns a deployment that sets `VALKEY_URLS`; a delivery-only deployment needs none of it.

### The cluster

The service needs a Valkey Cluster (Valkey 8 or later, cluster mode, three masters or more) that it reaches through the seed URLs of `VALKEY_URLS`. Set `cluster-require-full-coverage no` on every node: with the default `yes`, one master that is down for the cluster node timeout (and has no replica to take over) puts the whole cluster in the state `fail`, and the owners of the masters that are still up get 503 as well. With `no`, only the owners whose slots lie on the failed master see errors, while the other owners keep their answers. Give every master a replica so that a failover restores the failed slots; a cluster whose live masters are a minority (two of three down) refuses every call, whatever the setting. Locally, `make ensure-valkey` runs a cluster of three masters on `localhost:7001` to `7003` for the host tests, and the compose stack runs `valkey-1` to `valkey-3` inside its network ([`make-targets-service.md`](make-targets-service.md)). The Helm chart deploys no Valkey: it takes the URLs from the Secret `valkeyUrlsSecret` and allows egress on `valkey.port` ([deployment.md](deployment.md#the-notification-history)). The history has no schema and no migration, so there is nothing to apply before a new version starts, and a rollback of the service needs no step on the cluster.

#### A cluster with a private certificate authority

With `rediss://` URLs the node trusts the public roots. `VALKEY_TLS_CA_FILE` names a PEM file that replaces them, as `KAFKA_TLS_CA_FILE` does for the brokers. Mount it as a directory, not with `subPath`, so that a renewal reaches the pod. `check-config` and `serve` refuse a file that cannot be read or holds no PEM certificate. While the service runs, the file is read again at every connect and after every failed call: when its content changed, the next call connects again. For a renewal put the old and the new certificate into the file before the nodes of the cluster present the new one. A file that goes missing later, or does not match, shows as an outage of the store ([Valkey outage](#valkey-outage)). A connection that works keeps the authorities it started with, so **after the key of an authority was stolen, take it out of the file and restart the pods**; the same holds for Kafka.

### Durability

Run the managed cluster with AOF and `appendfsync everysec`. A crash of a master can then lose about one second of acknowledged writes:

- User actions in that second (a mark or a delete) are undone: the notification comes back as it was before the action, and the client repeats the action.
- Notifications are not lost for good: the consumer replays them from Kafka. Its offsets are committed only after the scripts of a batch are acknowledged and a replay is idempotent, so a notification that the cluster lost is stored again when the group reads the record again.

After a restore of the cluster from a snapshot or after a failover that lost more than a second, reset the offsets of `HISTORY_CONSUMER_GROUP` to the time of the snapshot, so that the notifications since then are read again; the ids make this safe, and a notification that expired or was deleted stays so (a tombstone absorbs the replay). A rebuild reaches only as far back as the topic retains records ([How far back a replay reaches](#how-far-back-a-replay-reaches)) and, for the history, as far back as `HISTORY_TTL`.

### Retention and sizing

`HISTORY_TTL` (default 24 hours) and `HISTORY_CAP` (default 100) decide what is kept: a notification expires one TTL after its `occurredAt`, and an owner keeps the newest `HISTORY_CAP` ([`notification-history.md`](notification-history.md#the-ttl-and-the-cap)). There is no sweep and no job: scripts prune an owner before every read and write, and Valkey expires the keys. `reason="expired"` and `reason="over_cap"` of `notification_history_skipped_total` count the records that were too old or too far down to store.

- **Shorten the TTL or lower the cap.** The next read or write of an owner prunes what is now outside; an owner that nobody touches again expires by the `EXPIRE` of its keys within the old TTL. The notifications are gone for good.
- **Lengthen the TTL or raise the cap.** Only notifications that are still stored are kept longer. A consumer group that is new (a changed `HISTORY_CONSUMER_GROUP`) starts at the earliest offset the topic still retains and stores what is within the new TTL and cap.
- **The topic bounds a rebuild.** The history can be rebuilt from the topic only as far back as the topic retains records.
- **Sizing.** One notification is at most 4 KiB (its parameters, plus a few bytes of the type code, the time and the id), and an active owner holds up to `HISTORY_CAP` of them, so about 100 notifications of at most 4 KiB: up to roughly 400 KiB for one active owner, much less for typical parameters. Plan the memory of the cluster as the owners active within one TTL times that figure, plus the same again for the replicas and the headroom for the AOF rewrite. Tombstones count toward the cap and are as small as an id and a score.

### The catch-up

A client that was away reads what it missed with `after`, `since` or a stream opened with `notificationCursor` ([`notification-history.md`](notification-history.md#catching-up), [`streaming-protocol.md`](streaming-protocol.md#catching-up-a-notification-client)). It needs no component beyond the history: three keys more for each owner (`s`, `k` and `n`) and one progress key for the consumer group.

- **After a rollout.** The notifications that pods without the index stored have no key: for up to `HISTORY_TTL` after the last of those pods is gone, `after` and the streams never return them and `retentionGap` is true, so every client that reconnects lists from scratch in that period. Expect a burst of list calls (`notification_catch_up_requests_total{mode="list"}`, and `outcome="retention_gap"` for the catch-ups) and no more than that; it ends by itself. An old pod that trims a tombstone raises the floor for a key nobody lost, a spurious gap of the same kind. An old pod that deletes a notification that is already read leaves the `ETag` of the state route unchanged, so a client that revalidates keeps the deleted one until anything else changes the owner; it ends with the last old pod.
- **The consumer is behind.** A catch-up stream waits at most `CATCH_UP_STORE_WAIT` (default 3 s) for the progress mark of the history consumer to reach the position of its node, and then replays up to the mark it read. When the mark is missing, or below the memory window, the stream writes the `CatchUp` status `behind` and goes on live: `notification_catch_up_streams_total{outcome="behind"}` rises, `notification_history_consumer_lag` is high or `notification_history_consumer_running` is 0, and clients retry with back-off. Find why the consumer is behind with [`NotificationHistoryDown`](#notificationhistorydown) and the lag; nothing is lost, the clients only keep their cursor longer.
- **The store is down.** A catch-up request answers the 503 problem of the history, and a stream that cannot read the store ends without a frame (`outcome="unavailable"`); clients reconnect with their cursor. Delivery of live events is not affected.
- **Unknown cursors.** `outcome="cursor_unknown"` (REST) and `outcome="reset"` (streams) count the cursors that the owner's keys do not know: another user's, a forged one, or one whose keys expired. A steady rate after a flush of the cluster, a restore, or an idle owner (the epoch key lives at least 7 days) is normal; the clients list from scratch. No log line, label or answer holds a cursor, an epoch or an owner id.
- **The wait settings.** `HISTORY_PROGRESS_REFRESH` (default 1 s) is how often the consumer rewrites its unchanged mark (the mark lives the longer of three refreshes and `KAFKA_FETCH_MAX_WAIT` plus one refresh) and `CATCH_UP_STORE_WAIT` (default 3 s) how long a stream waits for it; the second must be longer than the first, or `service check-config` and `serve` refuse the configuration with exit status 2. Lower `CATCH_UP_STORE_WAIT` to answer `behind` sooner, raise it for a consumer that is often seconds behind; a stream does not depend on the setting while the consumer is on time. The Helm chart sets them with `history.progressRefresh` and `history.catchUpStoreWait`.
- **After an offset reset.** The mark keeps the maximum while a consumer refreshes it, so after you reset the offsets of `HISTORY_CONSUMER_GROUP` (a restore, [Durability](#durability)) delete the key `nh:{progress:<HISTORY_CONSUMER_GROUP>}` in the cluster (`DEL` on that one key), or catch-up streams read a mark above the new position of the group until it expires; a stopped consumer expires it after three refresh periods.
- **Sizing.** The index adds one sorted-set entry (the id and a number) and, for a notification with a project, one hash entry for each notification, and one small hash for each owner, a few entries next to the body of at most 4 KiB, so the figure of [Retention and sizing](#retention-and-sizing) stays the order of magnitude it was; every script now also reads the index of its owner (at most `HISTORY_CAP` entries) to reconcile it, so a script costs a little more at the cap and the smoke load scenario measures `rest_page`, `rest_catch_up` and the others on an owner at the cap ([load testing](load-testing.md#the-history-scenario)). Every catch-up walk touches at most `HISTORY_CAP` entries.

### Valkey outage

While the cluster is unreachable the node keeps delivering events and answering `GET /api/health`. A history operation that cannot reach it within `VALKEY_COMMAND_TIMEOUT` answers 503 (`The notification history is unavailable.`), the consumer pauses without committing and retries after `KAFKA_RETRY_DELAY`, `notification_history_database_up` is 0, `notification_history_consumer_lag` rises with the records that are written meanwhile (the consumer reads the same batch again and commits nothing) and `GET /api/notifications/status` shows `databaseReachable` false. After 5 minutes `NotificationHistoryDown` fires as a warning ([runbook](#notificationhistorydown)). When the cluster returns, the consumer continues from the committed offsets and `notification_history_consumer_lag` falls to 0 once it has committed them, so no notification is lost unless the outage lasted longer than the retention of the topic. A failover inside the cluster is followed by the client on its own (`MOVED`, `ASK` and a new topology); the calls that fail in the meantime answer 503 and are safe to retry. The failure of one master leaves the owners of the other masters served (`cluster-require-full-coverage no`): the calls to the owners on the failed master answer 503 within `VALKEY_COMMAND_TIMEOUT` until a replica takes over or the master returns. One bounded exception: when a slot moves (a reshard or a replica promotion) while another master is frozen, that is unresponsive with its connections open or with its packets dropped, the first call that meets `MOVED` makes the client refresh its slot map, and the redis cluster client dispatches no call until the refresh is over. The refresh pings the existing connection of every known node (bounded by `VALKEY_COMMAND_TIMEOUT`), reconnects to a node that did not answer (bounded by the connect limit of the node) and pings again (`VALKEY_COMMAND_TIMEOUT` again). Calls to the owners of the healthy masters can then answer 503 for a transient of at most 2 × `VALKEY_COMMAND_TIMEOUT` + min(`VALKEY_CONNECT_TIMEOUT`, `VALKEY_COMMAND_TIMEOUT`/2): 2.5 s with the defaults (1 s and 2 s), measured at 2.43 to 2.47 s with a frozen master that drops SYN, 7.43 to 7.47 s with `VALKEY_COMMAND_TIMEOUT=3s` and 1.21 s with 500 ms. It is a property of the client, which stops dispatching during a slot refresh; the service does not shorten the per-call bound of `VALKEY_COMMAND_TIMEOUT` to hide it, and lowering `VALKEY_COMMAND_TIMEOUT` shrinks the window in proportion. It happens only during a topology change while a master is frozen or unreachable without a refused connection: a master that is stopped refuses the connection at once and causes no transient. The integration tests `a_slot_move_while_one_master_is_frozen_leaves_the_healthy_owners_available` and `the_window_of_a_slot_move_with_a_frozen_master_follows_the_command_timeout` assert the bound.

## Observability

The node reports on itself in three ways: JSON logs (see [Logs and request ids](#logs-and-request-ids)), Prometheus metrics and OpenTelemetry traces. The decision is [ADR 0027](adr/0027-metrics-tracing-and-alerts-as-code.md).

### Metrics

`GET /metrics` serves the Prometheus text exposition format (version 0.0.4) on the port of the service, outside `/api`, like `/ping`. It is an operation of the OpenAPI document and is for the monitoring system: the gateway routes `/api` to clients and must not route `/metrics`. That the gateway does not route it is the only control on that path: `/metrics` shares the API port, on which the gateway is admitted, so a `NetworkPolicy` that admits the monitoring namespace restricts the other sources only and cannot hold the boundary against a gateway that misroutes `/metrics`. Holding it would take a separate listener, which [ADR 0027](adr/0027-metrics-tracing-and-alerts-as-code.md) rejected. A scrape never reads the broker; it reads the counters and the state the node already holds. `deploy/observability/servicemonitor.yaml` is an example of the scrape for the Prometheus Operator (interval 15 seconds).

No label holds a value a client chose. `transport`, `operation` and `reason` are fixed sets of the code, and `event_type` is a type of `EVENT_TYPES` or the one value `(other)`; the event types a subscriber asks for, `userId` and `projectId` are never labels, so the number of series is bounded by the configuration (at most 1 000 types for two families).

| Series | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `notification_subscribers` | gauge | `transport` (`sse`, `ws`, `graphql-sse`) | connections registered in the hub of this node |
| `notification_subscribers_limit` | gauge | none | `MAX_SUBSCRIBERS` |
| `notification_events_in_total` | counter | `event_type` | valid events the tail read |
| `notification_events_delivered_total` | counter | `event_type` | frames queued for subscribers; one event queued for three subscribers counts 3 |
| `notification_fan_out_duration_seconds` | histogram | `le` | time one event took to reach the queues of every subscriber of its type, measured in the hub from the lock to the last `try_send`; events nobody subscribed to are not observed. It is the hub's share of the delivery latency; the network to the client is not in it |
| `notification_subscribers_fell_behind_total` | counter | none | subscribers that fell more than `SUBSCRIBER_BUFFER` events behind with an event; they catch up on their own connections |
| `notification_records_rejected_total` | counter | `reason` (`missing_value`, `value_too_large`, `shape`, `invalid_id`, `invalid_type`, `invalid_occurred_at`, `invalid_scope`) | records the tail skipped because they are not valid events; `rejectedRecords` of the status route is their sum |
| `notification_retention_losses_total` | counter | none | times retention overtook the tail, which jumped to the log start (`retentionLosses`) |
| `notification_slow_client_disconnects_total` | counter | `transport` | connections closed because the client did not take its data in time; only the WebSocket write deadline is seen by the service, an SSE client that stalls is cut by the kernel at `STREAM_KEEP_ALIVE` without an entry |
| `notification_kafka_read_errors_total` | counter | `operation` (`metadata`, `watermarks`, `fetch`, `seek`, `replay`) | failed reads of the topic |
| `notification_replay_queue_depth` | gauge | none | replays waiting for one of the `EVENT_REPLAY_PERMITS` permits to read Kafka |
| `notification_replays_capped_total` | counter | none | replays that started at the replay floor (`replayCapped`) |
| `notification_iam_events_in_total` | counter | `outcome` (`applied`, `ignored`, `rejected`) | records of the IAM topic the tail handled |
| `notification_iam_streams_closed_total` | counter | `reason` (`session`, `user`, `global`, `gap`) | streams closed by a record of the IAM topic |
| `notification_iam_events_tail_up` | gauge | none | 1 while the IAM tail is reading its topic, 0 otherwise |
| `notification_iam_events_lag` | gauge | none | records between the IAM tail and the end of its topic |
| `notification_iam_close_duration_seconds` | histogram | `le` | time from the read of an IAM record to the return of the closing call for it, with the buckets of the fan-out histogram |
| `notification_iam_events_restarts_total` | counter | none | restarts of the IAM task after a panic |
| `notification_iam_identity_headers_invalid_total` | counter | `header` (`subject`, `subject_kind`, `session`, `policy_version`) | identity headers that were present but not valid |
| `notification_iam_recent_closures_evicted_total` | counter | none | marks of recent IAM closures that the hub evicted into its floor because 1 024 targets were remembered |
| `notification_iam_registrations_revoked_total` | counter | none | streams that a remembered IAM closure ended when they registered; `notification_iam_streams_closed_total` does not count them, so the closures of a node are the sum of both |
| `notification_tail_lag_offsets` | gauge | none | offsets between the position of the tail and the end of the topic at its last watermark read; absent before the first read |
| `notification_tail_lag_seconds` | gauge | none | seconds since the tail was last at the end of the topic, read when the route is scraped; a tail that hangs makes it grow, and readiness fails when it passes `EVENT_TAIL_STALE_AFTER` |
| `notification_event_stream_ready` | gauge | none | 1 while the node is started and its tail is fresh, the rule of the readiness probe |
| `notification_broker_reachable` | gauge | none | 1 while the last watermark read succeeded |
| `notification_build_info` | gauge | `version` | always 1 |
| `notification_history_stored_total` | counter | none | notifications the history consumer stored (only while `VALKEY_URLS` is set; the history series are absent while the history is disabled) |
| `notification_history_skipped_total` | counter | `reason` (`not_scoped`, `type_not_stored`, `invalid`, `too_large`, `expired`, `duplicate`, `over_cap`) | records the history consumer did not store |
| `notification_history_unread_published_total` | counter | `outcome` (`published`, `failed`) | unread-count records written to the topic |
| `notification_unread_counts_ready` | gauge | none | 1 while the tail of `UNREAD_COUNT_TOPIC` is started and its last read of the broker and its last time at the end of the topic are each at most `EVENT_TAIL_STALE_AFTER` old, 0 otherwise; absent while the variable is unset |
| `notification_catch_up_requests_total` | counter | `mode` (`list`, `after`, `since`), `outcome` (`ok`, `retention_gap`, `cursor_unknown`) | catch-up requests of the history by operation and result (only while `VALKEY_URLS` is set) |
| `notification_catch_up_streams_total` | counter | `outcome` (`live`, `behind`, `reset`, `unavailable`) | catch-up streams that finished their check and replay, by how they went on |
| `notification_catch_up_frames_total` | counter | `kind` (`replayed`, `floor_dropped`) | frames the replay of a catch-up stream wrote (`replayed`); `floor_dropped` stays registered and is always 0, because the replay no longer drops a notification at the `Last-Event-ID` of the connection |
| `notification_history_database_up` | gauge | none | 1 while the last call to the Valkey Cluster succeeded; 0 until the first success |
| `notification_history_consumer_running` | gauge | none | 1 once a consumer round has succeeded, 0 at the start, after a failed round and after a restart; a consumer that fails every round stays at 0 |
| `notification_history_consumer_lag` | gauge | none | records between the committed offset of the history consumer and the high watermark, summed over its partitions: a batch that was read and not yet stored is still behind. It keeps its last value while the broker does not answer, and is updated after every poll and every commit; while the consumer holds no partition (it rejoins its group after a restart of the broker, for at most `HISTORY_SESSION_TIMEOUT`) it is computed from the committed offsets of the group and the end offsets of the partitions it had before |
| `notification_history_restarts_total` | counter | none | restarts of the history consumer after a failure |

With `UNREAD_COUNT_TOPIC` the counters of the tail (`events_in`, `records_rejected`, `retention_losses`, `kafka_read_errors`) hold both topics; the log entries of the second tail carry the span `unread_counts`.

Per-request HTTP metrics (rate, errors, latency by route) are not recorded: the gateway sees every request. Every node reads every event of the one partition, so the counters of `events_in` and `records_rejected` are the same on every node; alert on one of them, not on their sum.

### Alerts and runbooks

`deploy/observability/prometheusrule.yaml` is the `PrometheusRule` of the service and `deploy/observability/grafana-dashboard.json` its dashboard (import it in Grafana, or put it in a `ConfigMap` that the Grafana sidecar loads). `make validate-alerts` runs `promtool check rules` and the rule tests of `deploy/observability/tests/alerts.test.yaml`, which fire every alert under a simulated condition, and fails when an alert has no such test or its `runbook_url` names a section that is not below. The job `repository-checks` runs the same check. A unit test of the service fails when a rule or a panel of the dashboard names a series that `/metrics` does not serve.

| Alert | Severity | Fires when | Section |
| --- | --- | --- | --- |
| `NotificationRetentionLoss` | critical | `notification_retention_losses_total` rose in the last 10 minutes | [below](#notificationretentionloss) |
| `NotificationRecordsRejected` | warning | records were rejected in the last 15 minutes, for 5 minutes | [below](#notificationrecordsrejected) |
| `NotificationTailLagHigh` | critical | `notification_tail_lag_seconds` is above 10 for 1 minute | [below](#notificationtaillaghigh) |
| `NotificationKafkaReadErrors` | warning | reads of the topic fail, for 5 minutes | [below](#notificationkafkareaderrors) |
| `NotificationFanOutSlow` | warning | the p95 of `notification_fan_out_duration_seconds` is above 50 ms for 10 minutes | [below](#notificationfanoutslow) |
| `NotificationNotReady` | critical | `notification_event_stream_ready` is 0 for 2 minutes | [below](#notificationnotready) |
| `NotificationSubscribersNearLimit` | warning | subscribers are above 80% of `MAX_SUBSCRIBERS` for 5 minutes | [below](#notificationsubscribersnearlimit) |
| `NotificationHistoryDown` | warning | the history Valkey Cluster is unreachable or its consumer is stopped, for 5 minutes | [below](#notificationhistorydown) |
| `NotificationIamEventsDown` | warning | `notification_iam_events_tail_up` is 0 for 5 minutes | [below](#notificationiameventsdown) |
| `NotificationIamEventsRestarting` | warning | the IAM task was restarted more than twice in 10 minutes | [below](#notificationiameventsrestarting) |

The thresholds are in the expressions of the rule file. The lag of 10 seconds is the default of `EVENT_TAIL_STALE_AFTER`; when a deployment sets another bound, change the rule, its test and the table together. The Kafka tools do not read the variables of the service. For the TLS and SASL listener write a file `client.properties` with the login of an operator, never the one of the service, and keep it out of the repository: `security.protocol=SASL_SSL`, `sasl.mechanism=SCRAM-SHA-512`, `sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="<operator>" password="<password>";`, `ssl.truststore.type=PEM` and `ssl.truststore.location=<path of ca.crt>`. The PEM file is used as it is, so no truststore has to be built. A `PLAINTEXT` broker needs neither the file nor the option that names it.

Log entries are found with `kubectl logs <pod> | jq -c 'select(.message == "<message>")'`.

#### NotificationRetentionLoss

Retention removed records that a tail had not read yet, so the node jumped to the log start and the records between were never delivered by it. The log entry of step 1 says which topic: with the span `unread_counts` it is `UNREAD_COUNT_TOPIC`, without it `KAFKA_TOPIC`. Look at and change that topic in the steps below. Every node of the deployment reads the same topic and loses the same events if its tail is as slow.

1. Read the entry `events lost to retention` (`from`, `to`, `distance`) in the logs of the pod: `distance` is how many events were lost.
2. Compare the retention of the topic (`kafka-configs.sh --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" --command-config client.properties --entity-type topics --entity-name <topic> --describe --all`: `retention.ms`, `retention.bytes`) with the time the node was away. A node that was stopped or starved of CPU for longer than the retention loses events, and so does a broker whose retention is shorter than the longest outage you accept.
3. Raise the retention of the topic (see [Broker settings a deployment needs](#broker-settings-a-deployment-needs)) and check that `notification_tail_lag_seconds` is low (see [NotificationTailLagHigh](#notificationtaillaghigh)).
4. Subscribers that need lost events must read them from their source of truth: a reconnect with a cursor below the log start continues from the log start. Lost counts need nothing: the next change of the user or a read of `GET /api/notifications/unread-count` gives the right number.

The alert clears 10 minutes after the last loss. A loss is never normal: do not silence it.

#### NotificationRecordsRejected

The tail skips records that are not valid events. A rising count means that a producer writes records that break the envelope; subscribers lose nothing the node could have delivered, and the producer loses the events it thought it sent.

1. The label `reason` names the rule: `missing_value` (a record without a value), `value_too_large` (above `EVENT_MAX_DATA_BYTES`), `shape` (not a JSON object with `id`, `type`, `occurredAt` and `data`, or a member twice), `invalid_id`, `invalid_type`, `invalid_occurred_at` or `invalid_scope` (`userId` or `projectId` is not a valid scope id; the label never holds the id itself).
2. The entry `event record rejected` gives the `offset` and the reason; the value, the key and the headers are never logged. Read the record at that offset with the Kafka tools (`kafka-console-consumer.sh --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" --command-config client.properties --topic <topic> --partition 0 --offset <offset> --max-messages 1`; the topic is `UNREAD_COUNT_TOPIC` when the entry has the span `unread_counts`, and `KAFKA_TOPIC` otherwise) and find the producer from its headers.
3. Fix the producer. The envelope a producer must write is the table of [Events, ids and cursors](streaming-protocol.md#events-ids-and-cursors).

The alert clears 15 minutes after the last rejected record.

#### NotificationTailLagHigh

The tail of a node has not been at the end of the topic for more than 10 seconds: subscribers of that node receive events late, and its readiness fails at `EVENT_TAIL_STALE_AFTER`, which takes the node out of the Service.

1. Open the dashboard row "Tail": `notification_tail_lag_offsets` grows when the node reads slower than the producers write, and stays flat when the tail is stuck.
2. A rising `notification_kafka_read_errors_total` means the broker is the cause: see [NotificationKafkaReadErrors](#notificationkafkareaderrors).
3. Without read errors the node is too slow: every node reads and validates every event. Check CPU throttling of the pod (`container_cpu_cfs_throttled_seconds_total`) and raise the CPU limit; adding nodes does not help, because every node reads the whole partition.
4. Check the size of the records: a record near `EVENT_MAX_DATA_BYTES` costs more to read and to encode once per subscriber's type.

#### NotificationKafkaReadErrors

Reads of the event topic (`KAFKA_TOPIC`) or of the topic of the unread counts (`UNREAD_COUNT_TOPIC`) fail; the span `unread_counts` in the log marks the second. The label `operation` is `metadata` (the topic check), `watermarks`, `fetch` (the long poll of the tail), `seek` or `replay` (the page read of a replay).

1. Check the Kafka pods (`kubectl get pods -l strimzi.io/cluster=<cluster>`) and the leader of partition 0 of both topics.
2. Check that the pod reaches the bootstrap servers: `KAFKA_BOOTSTRAP_SERVERS`, the `NetworkPolicy` towards the brokers, the TLS and SASL settings (`event topic unreachable` and `event tail failed` carry the error chain, which never holds a secret).
3. `replay` alone means that the replay reads fail while the tail reads fine: check `EVENT_REPLAY_PERMITS` and the brokers' load.

A node keeps its subscribers during an outage and continues from its position when the broker returns; the alert clears 5 minutes after the last failed read.

#### NotificationFanOutSlow

One event in twenty takes longer than 50 ms to reach the queues of its subscribers. The budget is provisional: no capacity run on the nodes of VilnaCRM has been made yet, so replace it with the measured value in the rule, its test and here.

1. Compare `notification_subscribers` with the capacity of a node ([Sizing a node](#sizing-a-node)): the time grows with the subscribers of a type.
2. Check CPU throttling and the load of the Kubernetes node. If the pod is not throttled, add replicas. They take new connections only: an open stream stays on its node, so the load moves as clients reconnect, at the latest when the gateway ends their streams at its `STREAM_MAX_LIFETIME`. To move it at once, restart the pods one after the other (`kubectl argo rollouts restart notification-service`); the clients resume without a loss.

#### NotificationNotReady

The event stream of a node has failed its readiness rule for 2 minutes. `/api/health` answers 500 and the node leaves the Service; its existing streams stay open.

1. `GET /api/health` and the logs say why: the section [`Event stream is not ready`](#event-stream-is-not-ready) of the health-probe runbook lists the four causes (starting, topic missing or with the wrong partition count, broker unreachable, tail behind).
2. `notification_broker_reachable` tells a broker problem from a slow tail; `notification_tail_lag_seconds` shows the age.
3. A node that is starting for more than a few minutes has a start window that is too large for its CPU: see `EVENT_WINDOW_START_EVENTS`.

#### NotificationSubscribersNearLimit

A node holds more than 80% of `MAX_SUBSCRIBERS` connections; at the limit it answers new subscriptions with the 503 problem `the node is at its subscriber capacity`.

1. The dashboard shows the split by `transport`. A sudden rise is a client that reconnects in a loop or a fleet restart; look at the gateway's logs for the source.
2. Add replicas: the gateway spreads new connections over the nodes. Every node reads the whole partition, so the replicas cost memory and CPU, not Kafka reads of a different part.
3. Raise `MAX_SUBSCRIBERS` only with the memory rule of [Sizing a node](#sizing-a-node) and the open-file limit of [Open files, sockets, allocator and build](#open-files-sockets-allocator-and-build) in mind, and change the limit in the rule if it is not a ratio.

#### NotificationHistoryDown

The notification history of a node cannot reach its Valkey Cluster, or its consumer has stopped, for 5 minutes. New notifications are not stored (the consumer pauses without committing its offsets and retries after `KAFKA_RETRY_DELAY`, so nothing is lost while Kafka retains the records), and the history routes answer the 503 problem `The notification history is unavailable.`. Event delivery and `GET /api/health` are not affected: the alert is a warning and does not page for delivery. A node whose `VALKEY_URLS` is unset exports no history series, so it never fires this alert.

1. `GET /api/notifications/status` on the pod tells the cause: `databaseReachable` false is Valkey, `consumerRunning` false with a reachable cluster is the consumer.
2. Valkey: check the Valkey pods or the managed service, `CLUSTER INFO` (`cluster_state:ok`), the Secret behind `VALKEY_URLS`, the `NetworkPolicy` towards the Valkey port of every node and `VALKEY_COMMAND_TIMEOUT`; the log lines of the history carry the error class and never a URL.
3. Consumer: `notification_history_consumer_lag` that keeps rising while `notification_history_database_up` is 0 is the backlog of the outage; `notification_history_restarts_total` rising means a loop keeps failing; read the log of the pod for the cause. A consumer that stands by (one partition has one active member) still counts as running, because its empty polls succeed. A consumer that has not yet completed a round, or fails every round, reports `consumerRunning` false and holds the gauge at 0, so the alert counts its whole outage.
4. When the cluster returns, the consumer continues from the committed offsets and `notification_history_consumer_lag` falls to 0 once it has committed them. A node that was down longer than the retention of the topic lost the records that Kafka had already deleted.

The alert clears when both Valkey and the consumer have been up for one evaluation.

#### NotificationIamEventsDown

The IAM tail of a node has not read its topic `IAM_EVENTS_TOPIC` for 5 minutes, so the streams that an IAM revocation concerns stay open on this node until it reads again. Event delivery, the history and `GET /api/health` are not affected (with `IAM_EVENTS_REQUIRED=true` the health answer is 500 with `iam_events` as well, and the pod leaves the load balancer). The alert is a warning. A node with `IAM_EVENTS_ENABLED=false` exports `notification_iam_events_tail_up` 0 too: the static rule of `deploy/observability` does not tell it from a down tail, so apply it only to deployments that read the topic. The decision (architecture D11) is to keep the static rule and add no metric: on a node with the feature disabled, deploy with the Helm chart, which renders the alert only with `iamEvents.enabled`, or silence the alert for that node.

1. `GET /api/events/status` on the pod shows `iamEvents.state` and the fixed `reason`: `the topic is unreachable`, `the topic does not exist`, `the topic must have exactly one partition, it has {n}`, a refusal of the broker for its security, or `the IAM tail task died` (the task panicked and waits to be started again).
2. A missing topic or a refused ACL: the principal needs `Read` and `Describe` on the literal topic `iam.events.v1` and no group ACL ([deployment.md](deployment.md#the-iam-topic)); the topic must have exactly one partition.
3. `the IAM tail task died` with `notification_iam_events_restarts_total` rising: read the ERROR entry `IAM tail task died, restarting` in the log of the pod (a broker problem is the WARN `IAM tail failed`, not this), see [NotificationIamEventsRestarting](#notificationiameventsrestarting).
4. The tail applies the closures of the last `IAM_EVENTS_LOOKBACK` when it reads again, so a closure that happened during the outage is applied late and not lost, while the topic still holds its record.

#### NotificationIamEventsRestarting

The task of the IAM tail panicked three or more times in 10 minutes (the alert uses `increase(...) > 2.5`, because `increase` extrapolates to the edges of the window and two restarts of a pod that has been up for a while read about 2.2). The supervisor logs each panic, counts it in `notification_iam_events_restarts_total`, publishes `down` with `the IAM tail task died` and starts the task again after `KAFKA_RETRY_DELAY` from its last position, with the boot instant it had. Nothing else of the node is affected.

1. Read the log of the pod around the entry of the panic; a record that makes the task panic is read again after each restart, so the restarts repeat until the record is skipped or the topic is fixed.
2. Compare `notification_iam_events_in_total{outcome="rejected"}` and the status member `iamEvents.rejectedRecords`: a producer that writes records which break the contract is the usual cause.
3. Report the entry to the maintainers: a panic is a bug of the service.

### Tracing

Set `OTEL_EXPORTER_OTLP_ENDPOINT` to the base URL of an OTLP/HTTP collector, for example `http://otel-collector.observability:4318`, and the node exports its spans there as protobuf to `<endpoint>/v1/traces`. Unset, it builds no exporter and costs nothing. The exporter speaks HTTP over rustls and never writes to standard output or standard error; an `https` collector is verified against the root certificates of the system.

Two spans are exported, and nothing else:

| Span | Opened | Attributes |
| --- | --- | --- |
| `http.request` | for every request that reaches the router | `http.request.method` (`_OTHER` for a method outside the HTTP standard), `http.route`, `request_id` |
| `event.deliver` | while the tail holds an event and hands it to the subscribers, for a record that carries a valid `traceparent` header | `event.type`, `event.id`, `event.sequence`, `subscribers.behind` |

One trace spans the producer, Kafka and the delivery:

1. A producer puts the W3C `traceparent` of its own span into the headers of the Kafka record it writes. The node reads that header of every record and no other header and no key. A value that is not a valid `traceparent` of version `00` is ignored.
2. When the tail reads the record, `event.deliver` is a child of the producer's span: it shows in the producer's trace with the time the event spent in the node. A record without a `traceparent` opens no span, so the node starts no trace of its own for it.
3. A request that carries the `traceparent` header of the gateway makes `http.request` a child of the gateway's span, so a trace of a subscription starts at the gateway and shows the request here.

A trace that a producer or the gateway started keeps their sampling decision; of the traces the node starts itself, the share `OTEL_TRACES_SAMPLER_ARG` (default `1`, so all) is exported. The request spans of the monitoring system's scrapes of `/metrics` and of the probes are traces of the node's own: lower the ratio, or have the collector drop spans whose `http.route` is `/metrics` or `/ping`, when they are too many.

No request or response body, no header but the request id and the trace context, no value of an event and no log entry becomes an attribute or an event of a span. The level of `LOG_LEVEL` does not change what is exported.

At shutdown the node sends the spans still in its buffer after the server drained, then stops the exporter and exits. Each export has a 3-second timeout, the SDK waits at most 5 seconds for the whole flush and the stop takes at most 3 more; a collector that does not answer usually costs the 3 seconds of one export and one `trace export did not flush` entry, never the exit status. Allow `SHUTDOWN_GRACE_PERIOD` plus 8 seconds in the termination grace period of the container.

## Toolchain update procedure

The Rust toolchain version is held in three places. `make validate-invariants` fails when they differ, and all three are protected configuration:

| Place | What it holds |
| --- | --- |
| `rust-toolchain.toml` | the channel, for every local and CI build |
| `Dockerfile` | the tag (and digest) of the builder image, a literal `FROM` reference |
| `Cargo.toml` | `rust-version` in `[workspace.package]` |

Dependabot opens one pull request for the toolchain file and one for the images. Do not merge them separately: each leaves the three places unequal and fails the invariant gate.

1. Create one branch from `main`.
2. Take the toolchain change of the Dependabot toolchain pull request and the builder-image change (tag and digest) of the Docker pull request, and set `rust-version` to the same version. Close both Dependabot pull requests when yours is open.
3. Review `make/tool-versions.mk` for the new toolchain (see the next section), because Dependabot cannot update that file.
4. Run `make ci`. Fix new compiler or clippy findings; do not weaken a lint or add a suppression to pass.
5. Open one pull request, title `chore(#<issue>): update Rust to <version>`, and ask a maintainer to add the label `approved-config-change`. The change-control job fails without it because the files are protected.
6. Merge with squash. Releases are not triggered by a `chore` commit.

## Tool-version review

Every tool the Make targets and the scripts use has its version, or its image reference with tag and digest, in `make/tool-versions.mk`. Dependabot cannot update this file, so a maintainer reviews it with each toolchain update and at least once a quarter.

CI installs the cargo tools with `taiki-e/install-action`, pinned by commit, with `fallback: none`. A version may therefore be raised only to a version that the file `manifests/<tool>.json` of the pinned install action lists. The pinned commit lists every cargo tool at its pinned version, and `typos` up to 1.52.0.

1. Look up the newest release of the tool and read `manifests/<tool>.json` at the pinned action commit.
2. If the newer version is listed, change it in `make/tool-versions.mk` and in every `tool:` entry of the workflows. `make validate-invariants` fails when a `tool:` entry differs from the file.
3. If it is not listed, first bump the install action (a pull request that changes the pin and its tag comment), then raise the tool.
4. For an image, take the tag and the digest from the registry and keep both in the reference.
5. Run `make ci` and open a pull request with the label `approved-config-change`.

## First measurements

These tables record what the first runs cost, so that later changes can be judged against them. Every figure of this section was measured before PostgreSQL and the template's example context were removed ([ADR 0020](adr/0020-postgresql-is-removed.md)): those runs started a database container, ran its migration step and the gate of the query metadata, and built and tested the example crates. The figures are kept as history; none of them was measured on the current workspace. The local values were entered by Story 10.5; the hosted-runner values are those of the first complete pipeline run, on commit `db7fe08` of the bootstrap pull request on 2026-11-11, of the first run of the scheduled workflow on `main`, on commit `3e0bd3e` on 2026-11-11, of a dispatch of that workflow on the branch of the follow-up pull request #2, on commit `027e1f1` on 2026-11-11, of the first warm pull-request runs, on commits `e9eef29` and `95547ba9506b6e54d04747203b1a1a06ba693904` of pull request #2 on 2026-11-12, and of a second dispatch of the scheduled workflow on that branch, on commit `da5ea9c` on 2026-11-12 (run 43151995703). No documentation-only pull request has run yet: its duration (budget 5 minutes) is an estimate, below.

Conditions of the local runs, 2026-11-11: a virtual machine with 4 vCPUs, 15 GB of memory and Linux 6.18, a fresh clone in a temporary directory (project name `service-clone`), no build directory and no compiler cache. Cargo ran with `CARGO_INCREMENTAL=0` and `CARGO_PROFILE_DEV_DEBUG=0` and everything else at its default. The hosted jobs use the same two settings: the pull-request jobs that run cargo on the runner receive both from the toolchain action (`actions-rust-lang/setup-rust-toolchain` sets them), and the scheduled clean-clone job `clean-bootstrap-ci`, which does not use that action, sets both in the `env` of its workflow. The pinned tools were already installed on the machine, so `make bootstrap` did not compile them. Both container images were built beforehand from the same commit and the runs used `BUILD_IMAGE=0`, so the image builds are not part of any duration below. The development image had been built earlier the same day, and its inputs (`make/tool-versions.mk`, `scripts/install-tools.sh`, `scripts/install-bats.sh` and the base image) had not changed since. The machine was shared with other work (load average 3.84 at the start of `make bootstrap`). The commit is `d152806`.

Local runs, on that machine:

| Command | Date | Duration | Budget of the PRD | Budget met | Notes |
| --- | --- | --- | --- | --- | --- |
| `make bootstrap` | 2026-11-11 | 116 s (1 min 56 s) | `GET /ping` within 15 minutes | yes, without tool and image builds (see the conditions) | clean clone, no build directory; `GET /ping` answered 200 right after the command returned; it compiled no tool and built no image (see the conditions) |
| `make ci` | 2026-11-11 | 1482 s (24 min 42 s) | within 45 minutes on 4 vCPUs | yes, without the production image build (see the conditions) | after `make bootstrap`, cold build directory; exit 0, 297 Bats tests, all `ok`; stages below |
| `make start` | 2026-11-11 | 12 s | within 60 s with images and cache present | yes | after the `make ci` run, images and build output present, the stack stopped before |
| `make ci base_ref=HEAD` (Story 10.4, for comparison) | 2026-11-11 | 1575 s (26 min 15 s) | within 45 minutes on 4 vCPUs | yes | warm compiler cache and build directory in the working tree, commit `ecbca71`, 295 Bats tests; this run is not comparable with the cold run above: it used other cargo settings and ran beside other work |
| `make mutation-tests` (Story 9.3, all 8 shards, one after the other) | 2026-11-11 | 339 s to 1146 s per shard, see below | none | not applicable | 665 mutants: 409 caught, 256 unviable, none missed or timed out |
| `npx --yes @devcontainers/cli@0.90.0 build`, the two features of `.devcontainer/devcontainer.json` only (partial) | 2026-11-11 | 79 s | none | not applicable | partial evidence: `build` was replaced by a development image built earlier on this machine (plus the network settings the machine needs), so only the two feature layers were built; common-utils 2.7.1 created the user `dev` (uid and gid 1000, groups `dev` and `docker`) and docker-in-docker 4.1.3 with `moby: false` installed Docker 29.9.3, Compose v2.40.3 and buildx v0.39.0 on Debian trixie; the first full build of the committed definition, by the job `devcontainer-build` of the scheduled run on commit `3e0bd3e` (below), failed in the common-utils feature, which this run did not show because the kernel setting `fs.protected_regular` is 0 on this machine; the build of the fixed definition passed on a hosted runner (run 43119953189, below) |

The budgets are the ones of the PRD. All three are met by the local runs; no budget, threshold or timeout was changed. The local runs are not a measurement of a cold hosted runner: they excluded the installation of the tools and both image builds (see the conditions). The hosted runs of commit `db7fe08` measured the two image builds, each in a job that starts without any cache (the image caches are saved on `main` only, and `main` had not run these workflows):

| Part excluded locally | Hosted job and step | Duration |
| --- | --- | --- |
| cold build of the development image | `Bats: surface`, build step 16:29:11Z to 16:32:05Z | 2 min 54 s |
| cold build of the production image | `Smoke load tests`, build step 16:28:40Z to 16:32:40Z | 4 min 0 s |

Estimate for a cold hosted runner, from these figures and the local runs (a sum of figures from two machines with 4 vCPUs each, not a measurement): `make bootstrap` about 116 s plus 2 min 54 s, that is about 4 min 50 s, plus the installation of the pinned tools, which no run has measured (budget 15 minutes); `make ci` about 24 min 42 s plus 4 min 0 s, that is about 28 min 42 s (budget 45 minutes). The first run of the scheduled job `clean-bootstrap-ci`, which runs both commands on a clean clone on a hosted runner, measured them and confirms the budgets of both (see the scheduled run below).

Stages of the `make ci` run, from the timestamps of the log (the stage that was running was sampled every 2 s, so each boundary is accurate to about 2 s):

| Stage | Duration |
| --- | --- |
| 1 `ci-preflight` | 50 s |
| 2 `ci-static-analysis` | 3 min 53 s |
| 3 `ci-tests` | 3 min 11 s |
| 4 `ci-contracts` | 28 s |
| 5 `ci-mutation` | 2 s (empty diff, no mutants) |
| 6 `ci-delivery` | 54 s |
| 7 `ci-cli` | 15 min 24 s |
| Total | 24 min 42 s (1482 s) |

The six Bats groups run one after the other inside stage 7, files in alphabetical order. The duration of a test is the time between its result line and the one before it, so the first test of a file also carries its `setup_file`. Each file belongs to the group of its `file_tags` line.

| Group | Tests | Duration |
| --- | --- | --- |
| `surface` | 78 | 6 min 9 s |
| `repository` | 144 | 3 min 0 s |
| `load` | 24 | 2 min 22 s |
| `tests` | 16 | 1 min 53 s |
| `quality` | 24 | 1 min 5 s |
| `contracts` | 11 | 57 s |
| Total | 297 | 15 min 26 s |

The sum is two seconds above the stage because the first Bats line is counted from the start of the command.

Mutation run of Story 9.3 on commit `3650cd4`, on the same machine with its own backing services of the time (the database and LocalStack, both removed since), the shards run one after the other with the mutation slot of the machine: 665 mutants in 8 shards of 84 (the last one 77), all of them tested, none missed, none timed out. The duration of a shard from its start to its exit, which includes waiting for a free slot and the unmutated baseline build of the shard itself (339 s for the first shard, falling to 11 s for the last as the build directory warmed):

| Shard | Mutants | Caught | Unviable | Duration |
| --- | --- | --- | --- | --- |
| 0/8 | 84 | 47 | 37 | 1146 s |
| 1/8 | 84 | 38 | 46 | 819 s |
| 2/8 | 84 | 30 | 54 | 556 s |
| 3/8 | 84 | 58 | 26 | 358 s |
| 4/8 | 84 | 30 | 54 | 371 s |
| 5/8 | 84 | 70 | 14 | 433 s |
| 6/8 | 84 | 70 | 14 | 339 s |
| 7/8 | 77 | 66 | 11 | 375 s |

On the bootstrap pull request the hosted workflow counts 697 mutants for commit `d152806` (every file is new against `main`, which holds only the root commit) and divides them into shards of 150, which gives 5 shards. The 665 mutants above belong to the earlier commit `3650cd4`. The durations on 2026-11-11 for commit `d152806` are in the table of the pull-request jobs below. The planning job divides the mutants into shards of 150 (at least 1 and at most 8 shards); that divisor was not changed then. Since 2026-12-26 a pull request gets shards of about 50, because 121 mutants of slow crates passed the 45-minute limit in one shard. The mean time per mutant was not computed: the local shards waited for slots and shared the machine, so a mean from them would not be a stable figure for the divisor.

Smoke load test: the `health` profile ran inside `make ci` (stage 6) with a p99 of 14.79 ms against the budget of 500 ms that `tests/Load/config.json.dist` held at the time of the run. The budget shipped since then is 50 ms, derived from the hosted-runner measurements; a p99 of 14.79 ms is within it (see `docs/load-testing.md`).

Pull-request jobs on a hosted runner, commit `db7fe08` of the bootstrap pull request, 2026-11-11, from the start and end times of the latest check run of each name. No Rust or image cache was restored, because the caches are saved on `main` only, so these are cold figures:

| Job | Date | Duration | Notes |
| --- | --- | --- | --- |
| `format-check` | 2026-11-11 | 17 s | check `Formatting check` |
| `static-analysis` | 2026-11-11 | 2 min 11 s | check `Static analysis` |
| `tests` | 2026-11-11 | 4 min 6 s | check `Tests and coverage` |
| `e2e-tests` | 2026-11-11 | 2 min 38 s | check `End-to-end tests` |
| `mutation-shard` (longest shard) | 2026-11-11 | 11 min 46 s | shard 1/5 of commit `db7fe08`; the other four took 6 min 0 s, 7 min 18 s, 8 min 37 s and 9 min 8 s. Earlier, on commit `d152806`, shard 1/5 took 15 min 32 s and the other four 5 min 28 s, 7 min 32 s, 7 min 49 s and 9 min 0 s |
| `bats-group` (longest group) | 2026-11-11 | 10 min 19 s | group `surface`, which includes the cold build of the development image (2 min 54 s); the other groups took 9 min 0 s (`contracts`), 8 min 38 s (`load`), 7 min 2 s (`tests`), 4 min 41 s (`quality`) and 3 min 56 s (`repository`) |
| `schemathesis` | 2026-11-11 | 4 min 34 s | check `Schemathesis` |
| `smoke-load-tests` | 2026-11-11 | 5 min 21 s | check `Smoke load tests`, which includes the cold build of the production image (4 min 0 s) |
| `image-scan` | 2026-11-11 | 5 min 30 s | check `Production-image scan` |
| `docs-check` | 2026-11-11 | 1 min 41 s | check `Documentation drift` |

The whole pull request on that commit: the first check started at 16:28:08Z, the last check other than the mutation check (`Makefile tests (Bats)`) ended at 16:39:01Z, 10 min 53 s later, and the mutation check (`Mutation tests`) ended at 16:43:53Z, 15 min 45 s after the first start. This is within the cold budget of 40 minutes, the mutation check apart, and within the 45 minutes per shard of the mutation check; the Bats requirement of 20 minutes, read per group because the six groups are separate jobs, is met by the longest group with 10 min 19 s.

The warm budget of 20 minutes was measured on pull request #2, the first pull request after the push of `3e0bd3e` to `main` had saved the caches. The figures come from the check suites and check runs of each commit (GitHub API, `commits/<sha>/check-suites` and `commits/<sha>/check-runs`). The push time is the creation time of the first check suite of the commit, and the end is the end of the last of the 36 required checks of `docs/repository-settings.md`. All 36 ran on both commits. `Protected configuration` failed on both, because the pull request changes protected files and carries no `approved-config-change` label yet; that is the gate working, and its time counts like that of any other check.

| Commit | Date | Push (first check suite) | Last required check | Duration | Budget met | Notes |
| --- | --- | --- | --- | --- | --- | --- |
| `e9eef29` | 2026-11-12 | 00:29:14Z; the first check started at 00:29:21Z | `Makefile tests (Bats)`, 00:38:14Z | 9 min 0 s | yes (20 minutes) | warm: the toolchain steps restored the entries saved by the push of `3e0bd3e` with `full match: true` (for example `v0-rust-tests-...` in `Tests and coverage` and `v0-rust-mutation-...` in `Mutation shard 0/1`); 50 check runs: 47 jobs of the seven pull-request workflows, 2 code-scanning results and the skipped review bot; the mutation check `Mutation tests` was among them and ended at 00:33:37Z (4 min 23 s), so the figure is the same with and without it; the longest job was `Bats: surface` (8 min 39 s), the first recorded exception of NFR40 |
| `95547ba9506b6e54d04747203b1a1a06ba693904` | 2026-11-12 | 01:16:22Z; the first check started at 01:16:29Z | `Makefile tests (Bats)`, 01:25:43Z | 9 min 21 s | yes (20 minutes) | partly warm: this commit renamed the shared keys `mutation-in-place` and `bats-tests-in-place`, under which nothing was saved yet (`No cache found.`), so `Mutation shard 0/1` and `Bats: tests` ran cold; `Mutation tests` ended at 01:21:09Z (4 min 47 s); the longest job was again `Bats: surface` (9 min 1 s); 50 check runs, as above |

Estimate of that time for a documentation-only pull request (budget 5 minutes), not a measurement; the job names are older than the shared jobs of 2026-12-26. When the change detection gives `code=false`, only the seven `Changes (...)` jobs, `Secrets scan`, `Repository invariants`, `Documentation drift`, `Repository lint`, `Pull-request title` and `Protected configuration` run. The aggregators `Mutation tests` and `Makefile tests (Bats)` pass as soon as their skipped jobs are resolved, and every other job is skipped. These jobs do the same work for a documentation-only change as for a code change. On the two commits above the longest of them took 49 s and 44 s (`Repository lint`), and the last of them ended 57 s (`e9eef29`) and 52 s (`95547ba9506b6e54d04747203b1a1a06ba693904`) after the push. `Changes (Tests)` ended 12 s after the push on both, and each aggregator started 2 to 3 s after its last need and took 3 to 4 s. A documentation-only pull request should therefore complete in about 1 minute, if runners are as available as on these runs. The first documentation-only pull request after the merge replaces this estimate with its measurement.

Scheduled run on a hosted runner: run 43107219243 of the workflow `Scheduled verification`, started by hand (`workflow_dispatch`) on `main` after the merge of the bootstrap pull request, commit `3e0bd3e`, 2026-11-11, on GitHub-hosted runners with the label `ubuntu-24.04`. The job `Clean bootstrap and make ci` (`clean-bootstrap-ci`) restores no cache (its log does not show the number of CPUs of the runner); its `make bootstrap` installed the pinned tools, built the development image and started the stack. Durations from the start and end times of the steps and of the job:

| Step of `clean-bootstrap-ci` | Duration | Budget of the PRD | Budget met | Notes |
| --- | --- | --- | --- | --- |
| `Bootstrap` (`make bootstrap`) | 447 s (7 min 27 s) | `GET /ping` within 15 minutes | yes | the application container reported healthy at the end of the step; its health check sends `GET /ping` |
| `Run every gate` (`make ci`) | 1828 s (30 min 28 s) | within 45 minutes | yes | exit 0, 378 Bats tests, all `ok` |
| `Require a clean working tree` | 0 s (start and end in the same second) | none | not applicable | passed: the two commands left the working tree unchanged |
| the whole job | 2294 s (38 min 14 s) | none | not applicable | from the start to the end of the job |

This run confirms the budgets of NFR35 for `make bootstrap` (15 minutes) and `make ci` (45 minutes) on a hosted runner, from a clean clone with no restored cache and no manual step (NFR34). It did not measure the third budget, `make start` with images and build output present (60 s), which only the local run above measured (12 s). The job therefore has two more steps between `Bootstrap` and `Run every gate`: `Stop the stack` (`make stop`) and `Start the stack and time it`. The second times `make start`, writes `make start: <seconds> s (budget 60 s)` to the job summary and fails above 60 s; the failure summary names either step. Both run before `make ci`, so a dispatch on a branch measures them too, although its `make ci` stops at the configuration guard (see the dispatch below). The next dispatch on the branch measured it on a hosted runner: run 43151995703 of `Scheduled verification` (`workflow_dispatch` on commit `da5ea9c`, 2026-11-12, runner label `ubuntu-24.04`), job `Clean bootstrap and make ci` (job 130963102019): `Bootstrap` 452 s, `Stop the stack` 3 s, and `Start the stack and time it` printed `make start: 12 s (budget 60 s)`. The third budget of NFR35 is met on a hosted runner as well. The job then stopped at `validate-configuration`, as every dispatch on that branch does (see below).

The mutation shards of the same run ran `make mutation-tests` over the whole workspace in 5 shards; every shard and the job `Mutation tests` passed: 699 mutants, 459 caught, 240 unviable, none missed or timed out. The duration is that of the job:

| Shard | Mutants | Caught | Unviable | Duration |
| --- | --- | --- | --- | --- |
| 0/5 | 140 | 58 | 82 | 9 min 17 s |
| 1/5 | 140 | 92 | 48 | 15 min 36 s |
| 2/5 | 140 | 72 | 68 | 7 min 6 s |
| 3/5 | 140 | 116 | 24 | 8 min 46 s |
| 4/5 | 139 | 121 | 18 | 8 min 19 s |

The job `Development container build` (`devcontainer-build`) of the same run failed after 2 min 55 s. The `dev` stage of the `Dockerfile` built; the common-utils feature then stopped with `/home/dev/.bashrc: Permission denied`, because the `dev` stage gave the home directory the sticky bit and the runner's kernel refuses root an append to a file of another user in such a directory (`fs.protected_regular`). The `Dockerfile` now gives the home directory mode `0777` without the sticky bit, and the build of the fixed definition passed on a hosted runner (run 43119953189, below).

Dispatch on the branch of pull request #2: run 43119953189 of `Scheduled verification`, started by hand (`workflow_dispatch`) on commit `027e1f1`, 2026-11-11, runner label `ubuntu-24.04`. Durations from the start and end times of the jobs and steps:

| Job | Duration | Result | Notes |
| --- | --- | --- | --- |
| `Development container build` (job 130857597533) | 2 min 55 s (175 s), of which the build step 2 min 51 s | passed | FR95 and FR118 for the build: the devcontainers CLI 0.90.0 built the `dev` stage of the `Dockerfile` (the tool installation `[dev 5/6]` 109.5 s; `[dev 6/6]` now gives `/home/dev` mode `0777`) and both features, common-utils in 16.8 s (`useradd` warns that `/home/dev` exists; no error) and docker-in-docker in 13.6 s (`docker-in-docker-debian script has completed!`); last line `{"outcome":"success",...}` |
| `Clean bootstrap and make ci` | 8 min 23 s | failed, as expected on a branch | `Bootstrap` passed in 472 s (7 min 52 s), within the 15 minutes of NFR35; `make ci` stopped after 11 s at `validate-configuration`: the guard compares the branch with `main`, where 13 protected files differ, and a dispatch carries no pull-request label (`[FAIL] Configuration validation failed`, `Approve with the label approved-config-change`); this is the guard working, not a defect |
| `Mutation shard 0/5` to `Mutation shard 4/5`, `Mutation tests` | 7 min 26 s to 15 min 54 s per shard | passed | over the whole workspace |
| `Security gates` | 2 min 24 s | passed | |
| `Code scanning (rust)`, `Code scanning (actions)` | 9 min 30 s, 52 s | passed | |

Since that run the job `devcontainer-build` also starts the container and checks it from inside (FR118). Each check is a step of its own, with its own log under `target/`, and the failure summary names the failing step and shows the end of its log:

1. `npx --yes @devcontainers/cli@0.90.0 up --workspace-folder .` starts the container with the docker-in-docker entry point and runs its `postCreateCommand`, `make install-hooks && make doctor`; the doctor requires `docker info` to answer.
2. `npx --yes @devcontainers/cli@0.90.0 exec --workspace-folder . docker info` reaches the inner container engine.
3. `npx --yes @devcontainers/cli@0.90.0 exec --workspace-folder . make format-check` runs a toolchain target with the pinned toolchain.
4. `npx --yes @devcontainers/cli@0.90.0 exec --workspace-folder . make start-deps` starts the services of `DEPS` through compose on the inner engine: the Kafka broker since [ADR 0023](adr/0023-sqs-is-removed.md); the run below, before it, started LocalStack and the database, both removed since.

The CLI version of every step equals `DEVCONTAINER_CLI_VERSION` of `make/tool-versions.mk` (G31 rule (b)). Run 43119953189 had only the build step. Run 43151995703 (dispatch on commit `da5ea9c`, 2026-11-12, runner label `ubuntu-24.04`), job `Development container build` (job 130963101979), passed every step:

| Step | Duration | Result | Last lines of its log |
| --- | --- | --- | --- |
| Build the development container | 164 s | passed | `{"outcome":"success","imageName":["vsc-rust-service-template-..."],...}` |
| Start the development container (`up`) | 7 s | passed | `Running the postCreateCommand from devcontainer.json...`; the doctor printed `[OK]` for every tool, among them `Docker Engine 29.9.3`, `Docker Compose plugin 2.40.3`, `cargo, toolchain 1.99.1` and `cocogitto 7.0.0`; `{"outcome":"success",...,"remoteUser":"dev","remoteWorkspaceFolder":"/app"}` |
| Reach the container engine inside the container (`docker info`) | under 1 s | passed | `Server Version: 29.9.3` |
| Run a toolchain target inside the container (`make format-check`) | 1 s | passed | `cargo fmt --all --check`, exit 0 |
| Start the backing services through the inner engine (`make start-deps`) | 29 s | passed | `Container app-database-1  Healthy`, `Container app-localstack-1  Healthy` |

This is the hosted proof of FR118: in the container the toolchain targets work and the container engine is reachable.

## Build caches in CI

Every job that compiles Rust code or builds an image restores a cache that a run on `main` saved; pull requests restore and never save (NFR40). Since the pull-request workflows no longer run on a push to `main`, their nightly run saves the caches: a changed lock file is cached the night after its merge. The run records further down are older and name the jobs and keys of their time. NFR40 names four exceptions, numbered as in open item 5 of the delivery document of the planning bundle: (1) the `surface` Bats group, which compiles inside the development container; (2) the weekly `devcontainer-build` job, which builds without a layer cache on purpose; (3) the weekly job `Clean bootstrap and make ci` (`clean-bootstrap-ci`) of `scheduled.yml`, which restores no cache because FR95 and NFR34 require its `make bootstrap` and `make ci` to start from a clean checkout with no restored cache; (4) for the rerun clause, on a rerun of a pull-request commit, the third-party crates that a mutation shard still compiles because its packages need them and the saver on `main` did not build them (see [the package selection](#what-a-restored-cache-cannot-cover-the-package-selection)). Images use the BuildKit layer cache of GitHub (`type=gha`, scopes `prod-image` and `dev-image`, written with `mode=max` on `main` only).

### Rust caches

The toolchain action (`actions-rust-lang/setup-rust-toolchain` 2.0.1) runs `Swatinem/rust-cache` 2.9.3. It caches `target/` and the registry, git checkouts and installed binaries of the cargo home under the key `v0-rust-<cache-shared-key>-Linux-x64-<hash 1>-<hash 2>`. Hash 1 covers the compiler version and every variable whose name starts with `CARGO`, `CC`, `CFLAGS`, `CXX`, `CMAKE` or `RUST`; hash 2 covers the manifests, `Cargo.lock`, `rust-toolchain.toml` and `.cargo/config.toml`. The only restore key is the key without hash 2, matched as a prefix, so a changed lock file restores the previous entry of the same shared key. Before saving, rust-cache removes the build output of the workspace crates and keeps that of the third-party crates.

rust-cache saves nothing when the restore was an exact hit (`Cache up-to-date.`). An entry is therefore never refreshed while the lock file and the toolchain stay the same. When what a saver builds changes, rename its shared key, or the old entry stays in use. For this reason `mutation` became `mutation-in-place` and `bats-tests` became `bats-tests-in-place` when cargo-mutants started building in the checkout. The entries saved under the old names held no build of the dependencies that the in-place builds need.

| Shared key | Saver (on `main`) | Other jobs that restore it |
| --- | --- | --- |
| `check` | `static-analysis` | `code-scanning` (scheduled) |
| `service-checks` | `service-checks` | `repository-checks`, `change-control` |
| `crate-isolation` | `crate-isolation` | none |
| `tests` | `tests` | none |
| `e2e` | `e2e-tests` | none |
| `mutation-in-place` | `mutation-shard` with index 1, in `scheduled.yml` | `mutation-plan`, the other shards |
| `bats-<group>`, for the group `tests` `bats-tests-in-place` | `bats-group`, one key per group | none |

The job `crate-isolation` (`Crate isolation`) of `quality.yml` restored `check` until pull request #2 and saved nothing. Its command selects other packages, features and targets than the saver of that key, so it recompiled hundreds of third-party compile units on every run, a rerun of an unchanged commit included (see [the package selection](#what-a-restored-cache-cannot-cover-the-package-selection)). It now saves a key of its own on `main`, and no other job restores it. The job of the query metadata had the same problem and got the same fix in pull request #2; it was removed with the database ([ADR 0020](adr/0020-postgresql-is-removed.md)), and its key with it. The gate step writes its output to `target/crate-isolation.log` (with `set -o pipefail`, so the step keeps the status of the gate), and the step after it, which runs even when the gate failed, prints `Third-party crates compiled: <count>`: the `Compiling` and `Checking` lines without a path, after the colour codes are removed. rust-cache removes the files at the top of `target/` before it saves, so a restored entry never brings an old log back.

Cost against the repository's cache quota of 10 GB: pull request #2 added two entries on `main`, one per key, so the workflows used 14 Rust cache keys instead of 12; with the key of the query metadata gone they used 13, and 12 since the short checks share jobs. A new entry exists only after a push to `main` has saved it, so its size is to be measured after the merge of pull request #2. The neighbouring entries, as the toolchain steps of `Crate isolation` and of the job of the query metadata printed when they restored them: `check` `Cache Size: ~422 MB (442408998 B)` and `service-debug` `Cache Size: ~372 MB (390088549 B)` (jobs 131262929871 and 131262929917). If the entry of `crate-isolation` is of the same order, it adds about 0.4 GB; that is an estimate, not a measurement.

### Mutation testing builds in the checkout

By default cargo-mutants copies the source tree to a scratch directory in the system temporary directory, without `target/` (its option `copy_target` is off by default), and builds there. The restored cache then cannot help: the hosted rerun of an unchanged commit compiled 321 third-party crates in `Mutation shard 0/1`, and the entry it restored, saved by a run on `main` that had also built in a scratch copy, held no dependency build output.

The CI jobs therefore set `MUTANTS_IN_PLACE: '1'`: the `mutation-shard` and `bats-group` jobs of `scheduled.yml`. There, the Bats file `make_tests.bats` passes the value on to its G15 test, because every Bats test unsets the Make variables of the caller. Exactly the value `1` adds `--in-place` to the command of `mutation-tests` and `mutation-tests-diff`, and any other value adds nothing. It is not an argument hook: no other flag can reach cargo-mutants this way, and `make_tests.bats` checks this. cargo-mutants then builds in the checkout and reuses the `target/` that the cache restored. The timeouts do not change, because cargo-mutants derives the test timeout from the baseline test time and sets no build timeout here.

Keep the switch unset locally. In place, cargo-mutants writes each mutant into the source file and writes the original text back after the mutant, also when the build tool fails. The tree is the same at the end, but it is rewritten while the run lasts, and a run killed in between leaves a mutant behind. A property test that a mutant makes fail can also leave a `proptest-regressions/` file next to its source. A scratch copy collects the same file, which every mutant of the run then reads, so the outcomes do not depend on the mode. In place, the file stays in the working tree; the hosted checkout is discarded after the job.

The same selection was run both ways on 2026-11-12 with cargo-mutants 27.1.0: 23 mutants in four files, the fixture function of the G15 test appended to `xtask/src/cli.rs`. Both runs gave 17 caught, 2 missed, 4 unviable and no timeout, with the same outcome for every mutant and status 2 for both. The G15 test of `make_tests.bats` compiled 40 third-party crates in a scratch copy (24.9 s) and none in place with a warm `target/` (16.8 s).

### What a restored cache cannot cover: the package selection

Which third-party crates cargo builds, and with which features, depends on the packages that a command selects. cargo-mutants builds its baseline with `--package` for every package that has a mutant in the shard, and then each mutant with `--package` for its own package. The saver on `main` builds only the selections of its own shard. On the current tree the full run has 701 mutants in 5 shards, and the saver's shard holds the mutants of `health-check-application`, `health-check-domain`, `health-check-infrastructure` and `service`. A pull-request shard whose mutants lie elsewhere still compiles the crates that differ.

The figures of this subsection were measured before the removal of PostgreSQL and the example context ([ADR 0020](adr/0020-postgresql-is-removed.md)); the rows and the job that belong to those parts are kept as history. The table below gives the third-party compile units of one pull-request shard, counted from the `Compiling` lines without a path. Each count starts from a target directory that holds exactly what the saver builds: its baseline and one build per package, 508 compile units from an empty directory. The commands are the cargo-mutants build commands replayed in a scratch copy of commit `027e1f1` on 2026-11-12.

| Packages with mutants in the shard | Baseline | Per-package builds | Total |
| --- | --- | --- | --- |
| `service` | 0 | 0 | 0 |
| `health-check-domain` | 0 | 0 | 0 |
| `shared-application` | 0 | 0 | 0 |
| `xtask` | 17 | 0 | 17 |
| `shared-domain` | 15 | 0 | 15 |
| `shared-infrastructure` | 15 | 0 | 15 |
| the three crates of the example context (removed since) | 49 | 8, 7, 13 | 77 |
| `service`, `shared-domain` | 13 | 0, 9 | 22 |

Before the switch, every shard compiled every third-party crate of its selection on every run.

A warm-up on the saver does not close the gap. It was measured with every package with mutants built alone, plus the whole workspace: that costs 213 compile units on the saver and raises the build output from 2.80 GB to 4.64 GB. After it, 4 of 9 sampled baselines of two or three packages still compiled 2, 14, 31 and 38 crates, and a shard can select any of the 2047 combinations of the 11 packages with mutants. Unifying features across the workspace needs the unstable `-Zfeature-unification`; stable cargo 1.99.1 ignores `resolver.feature-unification`.

The saver's own selections also go stale. When the mutant count moves the slice boundaries, the saver's shard holds other packages, but its entry is replaced only when the lock file or the toolchain changes.

This gap is the fourth recorded exception of NFR40, for its rerun clause: 0 to 77 third-party compile units per pull-request shard, against 321 to 345 before the switch, and 0 for the selections of the saver itself. A cache saved per pull request would close it, but each entry of about 800 MB would take a share of the repository's cache quota of 10 GB for every pull request and commit, and the quota would evict the entries of `main` that every other job restores.

The same cause made two jobs of `quality.yml` recompile on every run while they restored the entry of another job (the second one went with the database):

- `Crate isolation` restored `check`. Its saver, `static-analysis`, runs two clippy passes (`cargo clippy --locked --workspace --lib --bins --all-features` and `cargo clippy --locked --workspace --all-targets --all-features`, each followed by its lint options) and `cargo doc --locked --workspace --no-deps --document-private-items`, each over the whole workspace at once, so in each of them cargo builds a third-party crate with the union of the features that all crates of the workspace ask for. `make check-crate-isolation` runs `cargo hack check --workspace --each-feature --locked`, which checks each crate alone, once per feature set of the crate; the crates of the template declare no features of their own, so the hosted log shows one `cargo check --locked` per crate (`running ... on <crate> (1/13)` to `(13/13)`). Cargo resolves features per selection, so a third-party crate is built with the features that this one crate selects, without the other crates and without the dev-dependencies, and each such feature set is a compile unit of its own that the `check` entry does not hold.
- `Persistence query metadata` restored `service-debug`. Its saver, `check-requirements`, builds only the `service` binary. The gate of the query metadata ran the prepare check of the sqlx command-line tool over all targets and features of the workspace, which also builds the tests and the other targets of every crate, and with them the dev-dependencies, `cucumber` among them, that the `service-debug` entry does not hold.

The third-party compile units of the gate step, counted in the hosted logs as the new count step counts them (the `Compiling` and `Checking` lines without a path, after the colour codes are removed):

| Job | Commit | Restored entry | Third-party compile units |
| --- | --- | --- | --- |
| `Crate isolation` (job 130883700953) | `e9eef29` | `v0-rust-check-...`, `full match: true` | 224 (53 `Compiling`, 171 `Checking`) |
| `Persistence query metadata` (job 130883700960) | `e9eef29` | `v0-rust-service-debug-...`, `full match: true` | 354 (55 `Compiling`, 299 `Checking`) |
| `Crate isolation` (job 131262929871) | `6a9dd24` | the same entry of `check`, `full match: false` | 224 (50 `Compiling`, 174 `Checking`) |
| `Persistence query metadata` (job 131262929917) | `6a9dd24` | the same entry of `service-debug`, `full match: false` | 354 (56 `Compiling`, 298 `Checking`) |

On `e9eef29` the restore was an exact hit, so these are the counts that a rerun of an unchanged commit gave. On `6a9dd24` only `.cargo/config.toml` had changed since the entry was saved (one `[env]` line; no manifest and not `Cargo.lock`), so hash 2 of the key was `24b880c7` against `f2938adc` of the entry and the restore matched by prefix only. The counts are the same: what the two jobs missed was their own selection, not a change of the key files. Unlike the mutation shards, each of the two jobs ran one fixed command on every run, so an entry that the job saves itself holds exactly what that command builds. Since pull request #2, `Crate isolation` saves a key of its own on `main` (see [the Rust caches](#rust-caches)), as the job of the query metadata did until its removal.

### Checking the rerun clause on hosted runners

The proof comes only from hosted logs. In the logs, `<hash>` stands for the two hashes of the key.

On the first run on `main` (nightly or started by hand) after a key was renamed or added:

- `Crate isolation`: toolchain step `No cache found.`. The step after `make check-crate-isolation` prints `Third-party crates compiled: <count>`, with a high count on this cold run. The post step of the toolchain action prints `... Saving cache ...` for `v0-rust-crate-isolation-Linux-x64-<hash>` and the size of the entry.
- `Mutation shard 0/<n>` (index 1), toolchain step: `No cache found.`. The mutation step's command ends in `--shard 0/<n> --in-place`. The step after it prints `Third-party crates compiled by cargo-mutants in this shard: <count>`, with a high count on this cold run. The post step of the toolchain action prints `... Saving cache ...` for `v0-rust-mutation-in-place-Linux-x64-<hash>`. The entry is far larger than the 121,575,024 bytes of the old `mutation` entry. The artifact `mutants-1` has no `Copied source tree` line in `debug.log`, and the `Compiling` lines of `log/baseline.log` name paths in the checkout.
- `Bats: tests`: `No cache found.` for `v0-rust-bats-tests-in-place-Linux-x64-<hash>`, the TAP line `# G15: <count> third-party crates compiled by cargo-mutants (MUTANTS_IN_PLACE=1)`, and `... Saving cache ...` at the end.
- A saver job that fails or is cancelled still saves, unless its restore was an exact hit. The toolchain action passes its default `cache-on-failure: true` to rust-cache, so the post step of rust-cache also runs after a failure, a cancellation or the job timeout (`post-if: success() || env.CACHE_ON_FAILURE == 'true'`). A missed mutant leaves the entry complete, because cargo-mutants tests every mutant before it exits 2. A job that was cancelled or timed out, or whose baseline failed, saves only what it built until then, and an exact hit never refreshes that entry. So check that the first saver run after a rename got to the end. Its mutation step prints the cargo-mutants summary `<count> mutants tested in <time>: ...`, which comes only after the last mutant, and `Bats: tests` prints the TAP line of G15. `Crate isolation` got to the end when its gate step passed. If any of these is missing, rename the key again.

On a rerun of an unchanged pull-request commit, started after that run (for the mutation and Bats lines: on a second run of `scheduled.yml` on `main`, started by hand):

- `Crate isolation`: `Restored from cache key "v0-rust-crate-isolation-Linux-x64-<hash>" full match: true.` and `Third-party crates compiled: 0`.
- `Mutation plan` and every `Mutation shard k/n`: `Restored from cache key "v0-rust-mutation-in-place-Linux-x64-<hash>" full match: true.`. Each shard prints `Third-party crates compiled by cargo-mutants in this shard: 0` when its packages are among the saver's selections. Otherwise it prints the count of the table above for its selection, the same on the first attempt and on the rerun, because pull-request runs save nothing.
- `Bats: tests`: `Restored from cache key "v0-rust-bats-tests-in-place-Linux-x64-<hash>" full match: true.` and `# G15: 0 third-party crates compiled by cargo-mutants (MUTANTS_IN_PLACE=1)`. The G15 selection is the same on every run.

Some of this could be proven on the pull request that introduced the switch, before it was merged, because pull requests ran both suites then. Today, start `scheduled.yml` by hand on the branch instead:

- The mutation shards run in place: the command ends in `--in-place`, `debug.log` has no `Copied source tree` line, and the paths of `log/baseline.log` lie in the checkout.
- The outcome counts match the earlier run of the same diff.
- The G15 test passes in place: its TAP line shows `MUTANTS_IN_PLACE=1`, and the test checks that the planted file and `git status` are unchanged afterwards.

Recorded on pull request #2, head `95547ba9506b6e54d04747203b1a1a06ba693904` (run 43133361295 of `Tests`, 2026-11-12), before the merge:

- `Mutation shard 0/1` (job 130902830997): the mutation step's command ends in `--shard 0/1 --in-place`. It printed `Found 8 mutants to test` and `8 mutants tested in 3m: 8 caught`: the same 8 mutants of `crates/service/src/config.rs` with the same outcomes as the run of the earlier head `e9eef29` without the switch (job 130883880975, `8 mutants tested in 2m: 8 caught`; no Rust file changed between the two heads). In the artifact `mutants-1`, `debug.log` has no `Copied source tree` line, the `build_dir` of the worker is the checkout, and the `Compiling` lines of `log/baseline.log` name paths in the checkout. The count step printed `Third-party crates compiled by cargo-mutants in this shard: 321`. That is a cold count: the toolchain step found no entry under the new key (`No cache found.`).
- `Bats: tests` (job 130902681311): `No cache found.` for the new key, the TAP line `# G15: 20 third-party crates compiled by cargo-mutants (MUTANTS_IN_PLACE=1)` followed by `ok 13 G15: a function whose tests miss a mutant makes mutation-tests-diff fail with a MISSED line`, and 24 of 24 tests `ok`.

The count 0 on a rerun can be shown only after the merge. Before it, no saved entry has the new names, and pull requests do not save. Caches saved by a push to the pull request's branch are not visible to its `pull_request` runs. The rerun result is to be filled from run `<id>`: the rerun of one unchanged pull-request commit across all seven pull-request workflows, after the first push to `main` has saved the renamed keys, with the count line of every shard and the G15 TAP line of `Bats: tests`.

The key `crate-isolation` (pull request #2) is checked the same way, after the merge of pull request #2. Before it, the runs of the pull request find nothing under the new name (`No cache found.`) and compile the selection of the job from nothing, so its count line shows a cold count. Pull request #2 also added a key for the job of the query metadata; job and key went with the database, so the checks below name only `crate-isolation`. Check to run:

1. The first push to `main` after the merge: in `Crate isolation`, the gate step passed and the post step of the toolchain action printed `... Saving cache ...` for `v0-rust-crate-isolation-Linux-x64-<hash>` with its `Cache Size`. Result: to be measured after the merge of pull request #2.
2. The rerun of one unchanged pull-request commit after that push, the run of the previous paragraph: the job prints `Restored from cache key ... full match: true.` and `Third-party crates compiled: 0`. Result: to be measured after the merge of pull request #2.
3. The quota: in the same rerun, every other job that restores a key still restores the entry that `main` saved. A `No cache found.` there means that the quota of 10 GB evicted an entry of `main`. Then the key cannot be kept within the quota, and the counts of the table in [the package selection](#what-a-restored-cache-cannot-cover-the-package-selection) are recorded as a fifth exception of NFR40 instead. Result: to be measured after the merge of pull request #2.

## The org-wide end-to-end suite

`make e2e-org` runs the real gateway, IAM, the service, Kafka and the Valkey Cluster as one Compose project and proves the chain a CRM user depends on; the workflow `org-e2e.yml` runs it every night on the pinned versions and every Monday on the gateway's `main`. The full description is in [`org-e2e.md`](org-e2e.md). For the operator, three points matter:

- A red nightly run names a component in its report (`gateway`, `notification-service`, `kafka`, `valkey`, `iam`, `client`, `recorder`, `producer`, `contract` or `harness`); start with the saved, redacted logs in `logs/` of the uploaded artifact.
- The outage scenario measures how the service and the gateway behave when Kafka is unreachable for W seconds (10 by default, at most 15). An outage longer than the gateway's `FRESHNESS_HARD_BOUND` (30 s) closes the streams through the gateway by design; that is not a defect of the service.
- The run removes its containers, networks and volumes (unless `ORG_E2E_KEEP=1`); it leaves the two images and a build cache of 2.3 to 6.5 GB behind. `make e2e-org-down` removes a kept project; `docker image rm` and `docker builder prune` free the space.

## Accepted findings: `.trivyignore` and `.gitleaksignore`

A finding of a scanner is fixed, not accepted, unless no fix exists. An accepted finding is an entry with a date, a reason and a review date, so that nothing stays accepted without a decision.

`.trivyignore` lists vulnerability identifiers for the image scan (`make image-scan`, severities HIGH and CRITICAL). One identifier per line, with the comment lines directly above it:

```text
# 2026-11-10: libexample 1.2.3 in the runtime layer; no fixed package exists yet.
# The vulnerable function is not reachable from the service. Review by 2027-02-10.
CVE-2026-00000
```

`.gitleaksignore` lists fingerprints of accepted secret-scan findings, one fingerprint per line, with a dated comment above it. Take the fingerprint from the finding that `make secrets-scan` prints (`<commit>:<file>:<rule>:<line>` for a history finding, `<file>:<rule>:<line>` for a working file):

```text
# 2026-11-10: documented example token in an example file, not a credential. Review by 2027-02-10.
config/example.txt:generic-api-key:42
```

Rules for both files:

1. Add an entry only in a pull request that states why the finding cannot be fixed. A real secret is never accepted: revoke and rotate it, then remove it from the history.
2. Every entry carries the date of acceptance, the reason and the review date. The review date is at most three months away.
3. When the review date has passed, either remove the entry (the finding is fixed) or renew it with a new date and reason.
4. Both files belong to the service after a repository is created from the template, and template sync ignores them.

## Verify and pin the release image

Every release publishes `ghcr.io/vilnacrm-org/notification-service:<version>` (see `publish.yml`). Take the digest, verify the signature, then pin the digest in the deployment; a tag can move, a digest cannot.

```bash
IMAGE=ghcr.io/vilnacrm-org/notification-service
VERSION=1.2.3 # the release to verify, without the leading v
DIGEST=$(docker buildx imagetools inspect "$IMAGE:$VERSION" --format '{{ .Manifest.Digest }}')

# Signature: only the publish workflow of this repository, run from main or from a release tag, may have signed it.
cosign verify \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  --certificate-identity-regexp '^https://github\.com/VilnaCRM-Org/notification-service/\.github/workflows/publish\.yml@refs/(heads/main|tags/v[0-9]+\.[0-9]+\.[0-9]+)$' \
  "$IMAGE@$DIGEST"

# SBOM and SLSA provenance (BuildKit attestations stored with the image).
docker buildx imagetools inspect "$IMAGE@$DIGEST" --format '{{ json .SBOM }}'
docker buildx imagetools inspect "$IMAGE@$DIGEST" --format '{{ json .Provenance }}'
```

These BuildKit attestations are manifests inside the signed image index, so the cosign signature of `$IMAGE@$DIGEST` covers them through the index digest; they are not separate cosign attestations, and `cosign verify-attestation` does not apply.

Pin the result in the deploy repository as `image: ghcr.io/vilnacrm-org/notification-service@sha256:<digest>` (Kubernetes) or `image.digest` in the Helm values. A cluster can enforce the signature with an admission policy (for example Kyverno `verifyImages` or the Sigstore policy-controller) using the same issuer and the same anchored identity (a pattern without the ref after `@` would also accept a run of a branch). The Helm chart, when published, is `oci://ghcr.io/vilnacrm-org/charts/notification-service` and is signed the same way.
