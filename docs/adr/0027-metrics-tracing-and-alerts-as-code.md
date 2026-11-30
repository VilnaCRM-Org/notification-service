# 0027. Metrics, tracing and alerts as code

Planning decisions: issue 21, "Prometheus metrics, OpenTelemetry tracing, alerts and dashboards", and the decisions of the repository owner that fix the deployment: plain Kubernetes with Strimzi Kafka, no AWS, a gateway that is the only caller.

## Context

The service was operated from JSON logs and the counters of `/api/events/status`. Prometheus and OpenTelemetry were described as extension seams, not built, and the runbooks defined no alert and no on-call path. A delivery hub for an organisation cannot be operated blind (issue 21).

The decisions below are bounded by earlier ones: the layers of [ADR 0001](0001-workspace-and-layers.md) and the architecture gate of [ADR 0002](0002-architecture-gate.md) fix which crate a layer may use, `architecture.toml` is protected configuration, and [ADR 0022](0022-every-route-in-the-openapi-document.md) puts every route in the OpenAPI document. The service runs on plain Kubernetes with Strimzi Kafka, behind a gateway that is the only caller, and it never filters or limits by anything but event type, user and project.

## Decision

1. **Metrics are a port.** `StreamMetrics` lives in the domain crate of the context. The tail, the hub and the subscriptions take it through a `with_metrics` builder and default to `NoMetrics`, so no use case names an exporter.
2. **The exporter is an adapter that needs no crate.** `PrometheusMetrics` in the infrastructure crate keeps lock-free counters and writes the text exposition format by hand. The infrastructure allow-list of `architecture.toml` stays as it is. The gauges that depend on the state of the node (readiness, broker reachability, lag, limit) are written when the route is scraped, by the composition root, from the state the node already holds; a stuck tail shows as a growing age and never as a stale number.
3. **No label holds a value a client chose.** Transport, read operation and reject reason are fixed sets in the code. An event type is a label only when it is in `EVENT_TYPES`; any other type counts under `(other)`. The event types a subscriber asks for, `userId` and `projectId` are never labels, so the number of series is bounded by the configuration.
4. **`GET /metrics` sits outside `/api`**, as `/ping` does, and is an operation of the OpenAPI document. It is for Prometheus. The gateway routes `/api` to clients and does not route `/metrics`. That is the only control on the path: `/metrics` shares the API port, on which the gateway is admitted, so a `NetworkPolicy` for the monitoring namespace restricts the other sources only.
5. **Tracing lives in the composition root.** The OpenTelemetry crates (`opentelemetry`, `opentelemetry_sdk`, `opentelemetry-otlp`, `tracing-opentelemetry`) are dependencies of the `service` crate only, where `architecture.toml` allows any crate. The exporter is OTLP over HTTP with the TLS of rustls (`reqwest-rustls`), which keeps `deny.toml` unchanged: `native-tls` and `openssl-sys` stay banned. The endpoint is `OTEL_EXPORTER_OTLP_ENDPOINT`; unset builds nothing.
6. **The producer's trace comes from the record headers.** `TopicRecord` carries the `traceparent` of the record, a value object that accepts only a valid version `00` header. The tail opens `event.deliver` for a record that has one, and a `TraceLink` port, implemented in the composition root, makes the producer's span its parent. The request span reads the `traceparent` of the gateway. Only spans of the workspace are exported, never an event of the log.
7. **Alerts and the dashboard are code.** `deploy/observability/` holds a `PrometheusRule`, a Grafana dashboard and `promtool` rule tests that fire every alert under a simulated condition. `make validate-alerts` runs them, and the repository workflow runs that target. Every alert carries a `runbook_url` that points at a section of `docs/operations.md`.

## Consequences

- A new metric is a method of the port, a field of the adapter and a row of the table in `docs/operations.md`; the compiler finds the callers.
- The OpenAPI contract grows by one operation, which is not a breaking change; its version moves to 2.2.0.
- The node needs a network path to the collector only when the endpoint is set. A collector that is down loses spans and nothing else; the flush at shutdown is bounded at 3 seconds.
- Per-route HTTP latency histograms are not recorded: the gateway sees every request and its metrics answer that question. The service records what only it knows.

## Alternatives considered

- *The `prometheus` crate in the infrastructure crate.* It would need an entry in the protected allow-list of `architecture.toml`, and it brings a protobuf dependency for a text format a few hundred lines write.
- *The gRPC OTLP exporter.* It brings `tonic` and a second HTTP stack; OTLP over HTTP reaches every collector and every managed backend.
- *A separate metrics port.* It would keep `/metrics` off the API port without a policy, but it would add a listener, a setting and a probe. The consequence of rejecting it is that only the gateway's routing keeps `/metrics` from clients: a separate listener would be needed to hold the boundary against a gateway that misroutes it.
