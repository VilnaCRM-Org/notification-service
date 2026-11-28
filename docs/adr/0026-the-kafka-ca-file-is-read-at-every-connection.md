# 0026. The Kafka CA file is read at every connection

Planning decisions: issue 19 (connect to the company Kafka cluster with a private CA and SCRAM); it builds on [0016](0016-krafka-pinned-behind-a-port.md), whose port keeps the client out of the domain and application crates.

## Context

The company event bus is Strimzi Kafka on Kubernetes. Its brokers present certificates that the Strimzi cluster CA signed, a private authority, so a client that trusts only the public roots cannot connect. The cluster CA is renewed on a schedule: Strimzi adds the new certificate to the secret `<cluster>-cluster-ca-cert` next to the old one, rolls the brokers, and later removes the old one. A service that loaded the authority once at start would fail after the roll until someone restarted every node. SCRAM-SHA-512 over TLS already worked; only the trust and its reload were missing, and the health answer could not tell a TLS failure from a credential failure or from a broker that is simply away.

## Decision

`KAFKA_TLS_CA_FILE` names a PEM file. With `ssl` or `sasl_ssl` the client trusts the certificates in that file instead of the public roots (the pinning rule of the client: a custom bundle replaces the roots), and a bundle of several certificates trusts all of them. `check-config` and `serve` read the file once at start and refuse a file that is unreadable or holds no PEM certificate, and refuse the variable with a protocol without TLS; they open no connection.

The service never watches the file and never reloads a shared trust store. Every connection of the node is a `Kafka` handle that the adapter builds on demand (the tail, the probe and each replay reader), and the client reads the file when it builds a handle. A handle is dropped after a failed call and rebuilt by the next one, so the file is read again exactly when a connection is made again, and a renewed bundle is trusted by the next connection without a restart, a signal or a new dependency. A connection that works keeps the trust it was made with.

The adapter tells a security refusal from every other failure. The client reports a failed TLS handshake and a failed SASL exchange alike as an authentication error and tells them apart by the message; the adapter maps the first to `Refusal::Tls`, the second to `Refusal::Credentials`, and an unusable CA file (a configuration error of a connection that has one) to `Refusal::Tls`. The refusal sits in the error chain of `TopicError::Unavailable` as `Refused`, so the port keeps its two variants and every adapter that knows nothing of it stays correct, and `TopicError::refusal()` reads it. The tail publishes the refusal of its last failed round in `TailState`; the readiness probe replaces `the topic is unreachable` with a TLS text or a credentials text, and the log lines `event topic unreachable` and `event tail failed` carry the chain.

The body of `GET /api/health` does not change. ADR 0006 and the health runbook promise the same fixed message in every environment and never return a cause; the distinct reason is the `cause` of the log line `health probe failed`. `GET /ping` touches no dependency and stays up. The status route and the contract snapshots are unchanged: `brokerReachable` stays `false` and `reason` stays `broker-unreachable` for a refusal.

## Consequences

A Strimzi CA renewal needs no restart and no operator action once the secret is mounted as a directory (a `subPath` mount is never updated by the kubelet). A wrong CA, an expired broker certificate, a missing file or a wrong password fails readiness with a text that names the setting to check, while the node keeps serving its memory window and `/ping` stays up.

Limits: an open connection is not recycled when the file changes, so a change shows at the next reconnection, usually the roll of the brokers that a renewal causes; a node whose connections never fail never reads the new file, which is also the case in which it needs none. The tell-apart rests on the text of one client error in the pinned version `=0.32.0` (`TLS handshake failed`), which an integration test against a real broker with a private CA checks, so an update of the client that changes it fails a test and not production. Client certificates (mutual TLS), OAUTHBEARER and AWS MSK IAM stay unsupported. Replacing the client by `rdkafka` (0016) keeps the setting and the port, and needs its own mapping of the two refusals.

Alternatives rejected: a file watcher or a periodic reload task (a new moving part for what a reconnect gives for free), the client's own `tls_reload_interval` (it reloads the files of a running handle on a timer and reports nothing to the service), a new `TopicError` variant (every consumer of the port would have to handle it), and putting the cause in the body of `GET /api/health` (it changes the contract of ADR 0006 and the OpenAPI snapshot, and a response must not tell a caller more about the infrastructure than the status).
