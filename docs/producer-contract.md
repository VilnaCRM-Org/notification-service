# Producer contract

This is the one page that every VilnaCRM service follows when it writes events for notification-service: user-service, core-service and every service that follows. It states what a record must look like, which type names exist, who may receive an event, and what happens to a record that breaks a rule. The reader side (routes, cursors, replay) is in [`streaming-protocol.md`](streaming-protocol.md); the broker side is in [`operations.md`](operations.md#broker-settings-a-deployment-needs). The registry that this page explains is [`event-types.yaml`](../event-types.yaml).

- [The record](#the-record)
- [The envelope](#the-envelope)
- [Scope: userId and projectId](#scope-userid-and-projectid)
- [Event types and versioning](#event-types-and-versioning)
- [The registry](#the-registry)
- [Size](#size)
- [Ordering and delivery](#ordering-and-delivery)
- [Privacy and content rules](#privacy-and-content-rules)
- [Kafka settings producers must use](#kafka-settings-producers-must-use)
- [When a record is rejected](#when-a-record-is-rejected)
- [Conformance kit](#conformance-kit)
- [Checklist for a new producer](#checklist-for-a-new-producer)

## The record

A producer writes one Kafka record per event to the one topic of the deployment (`KAFKA_TOPIC`, exactly one partition). The record value is one JSON object, the envelope, encoded as UTF-8. The record key and the record headers are never forwarded to a client and play no part in validity; a producer may set a key for its own use. The service reads the topic and never writes to it.

## The envelope

```json
{"id":"0194f3c2-7b1e-7c3a-9d52-4a1f6e8b2c10","type":"crm.broadcast","occurredAt":"2026-11-14T10:00:00Z","data":{"message":"Maintenance tonight"}}
```

| Member | Required | Rule |
| --- | --- | --- |
| `id` | yes | a UUID in the 36-character hyphenated form. Write it in lower case; the service accepts either case and lowers it. Use UUID version 7. Not a prefix with hex digits, not the 32-character form without hyphens: both are rejected as `invalid id`. Writing the same event twice (a retry) must reuse the same `id`: clients deduplicate by it. |
| `type` | yes | a registered event type name, see [Event types and versioning](#event-types-and-versioning) |
| `occurredAt` | yes | an RFC 3339 time in UTC, ending with `Z` or `+00:00`, from 1970 to 9999, with an optional fraction of seconds: the time the event happened. Any other offset is rejected as `invalid occurredAt`. |
| `data` | yes | a JSON object that follows the schema of the type in the registry, within the [size](#size) limit. The service itself accepts any JSON value and does not check the schema, so the producer does. |
| `userId` | when the type's scope says so | the user the event is about, see [Scope](#scope-userid-and-projectid) |
| `projectId` | when the type's scope says so | the project the event is about |

Members outside this table are ignored by the service and never reach a client. A member name that occurs twice among the top-level members of the envelope makes the record invalid. Inside `data` a repeated name is not rejected and the last value wins, so a producer never writes one: another JSON reader may keep the first value instead. A producer may also set the Kafka header `traceparent` (W3C Trace Context) to link its trace to the delivery; the service does not forward it today.

## Scope: userId and projectId

By default every subscriber of a type receives every event of that type. Data that is meant for one user or one project is therefore carried only in an event that is scoped by the optional top-level members `userId` and `projectId`.

- Each member is an opaque string of 1 to 128 characters that matches `^[A-Za-z0-9._:-]+$`. Never put an e-mail address, a name or a token in it; it is an identifier the subscribing frontend also knows.
- A subscription carries the parameters `userId` and `projectId` with the same names and rules on the SSE, WebSocket and GraphQL routes.
- **Matching rule.** An event without `userId` and `projectId` goes to every subscriber of its type. An event with a scope member goes only to the subscribers whose subscription carries the same value for that member; when the event has both members, both must match. A subscription that carries no value for a member the event has does not receive the event.
- A scope member that is present but invalid makes the record invalid: it is counted, logged with a fixed reason and never delivered unscoped.
- The service checks no identity. Which `userId` and `projectId` a frontend may subscribe for is decided by the API gateway with IAM before the subscription reaches the service; the service is reachable only from the gateway.

The registry records the scope of every type: `none` (no scope member), `user` (`userId` required), `project` (`projectId` required) or `both`. A producer sets exactly the members its type's scope names, and the gateway grants subscriptions to a scoped type only for the matching identifiers.

> The filtering and the validation of the scope members are the runtime part of issue #16. Until it is merged the service ignores `userId` and `projectId` and delivers an event to every subscriber of its type, so a producer writes no scoped data before that change ships. The reason text of an invalid scope member is added to the table under [When a record is rejected](#when-a-record-is-rejected) by the same change.

## Event types and versioning

- **Name.** 1 to 128 characters matching `^[a-z][a-z0-9]*([._-][a-z0-9]+)*$`, for example `user.created`. The service rejects a record whose `type` breaks this rule as `invalid type`.
- **Namespace.** The first segment names the area, not a team: `user.*` (user-service), `crm.customer.*` and `crm.broadcast` (core-service and the CRM), `iam.*` (identity and access). A new area needs a new first segment in a registry change that the notification-service maintainers approve.
- **Past tense for facts.** Name what happened (`user.created`), not what should happen.
- **Additive evolution.** A type may gain an optional member of `data` at any time. A producer never removes a member, renames it, changes its meaning or type, or makes an optional member required. Consumers ignore members they do not know.
- **Breaking change.** A breaking change gets a new type name, conventionally with a version suffix: `user.created.v2`. The producer writes both types during the migration; the old type is marked deprecated in its registry description and removed only after the last subscriber has moved. Changing the scope of a type is a breaking change.
- **A type is owned by one service.** Only the owner writes it.

## The registry

[`event-types.yaml`](../event-types.yaml) lists every type with its owner service, the JSON Schema of `data`, its scope and a one-line meaning. It is the source for four things:

1. The `EVENT_TYPES` value of a deployment, the catalog that `GET /api/event-types` announces. Print it with `cargo run --locked -p xtask --bin event-types -- value`.
2. The table below, which `make check-event-types` compares with the registry. Print the table with the same command and `table`.
3. The API gateway and IAM, which read the registry to know which types exist and how each is scoped when they grant subscriptions.
4. The `HISTORY_EVENT_TYPES` value of a deployment, the types that the notification history stores. A type opts in with `history: { parameters: [..] }`, where `parameters` lists the members of `data` that are copied into the parameters of a notification: scalars (a string, a number, an integer or a boolean) that are properties of `data`, named `^[a-z][A-Za-z0-9]*$`, and never named like a credential or an address (a name that contains `password`, `token`, `secret`, `code`, `otp`, `recovery`, `email` or `mail`, in any letter case). Print the value with the same command and `history-value`; its entries are `<type>` or `<type>:<member>+<member>`.

<!-- event-types:start -->
| Type | Owner | Scope | Meaning |
| --- | --- | --- | --- |
| `crm.broadcast` | `core-service` | none | A short message for every subscriber of the type, such as an announcement or a maintenance notice |
| `load.test` | `notification-service` | user | A synthetic event that only the isolated load-test stack publishes, so that the history scenario has notifications to read; no production producer writes it |
| `notification.unread-count` | `notification-service` | user | The number of unread notifications of a user, written by the notification service itself after a change of the history |
| `user.account.all_sessions_revoked` | `user-service` | user | All of the account's sessions were revoked for a reason other than a password change; the data carries the reason and the number of sessions |
| `user.account.email_changed` | `user-service` | user | The email address of the account was changed |
| `user.account.name_changed` | `user-service` | user | The full name of the account was changed |
| `user.account.password_changed` | `user-service` | user | The password of the account was changed |
| `user.account.password_reset` | `user-service` | user | The password of the account was reset with a confirmed reset token |
| `user.account.two_factor_disabled` | `user-service` | user | Two-factor authentication was disabled for the account |
| `user.account.two_factor_enabled` | `user-service` | user | Two-factor authentication was enabled for the account |
<!-- event-types:end -->

`make check-event-types` (gate G32, stage 2 of `make ci`) fails when the registry does not parse (an unknown scope or member, a missing `data`), has a type name that breaks the naming rule, a duplicate, an owner that is not a service name, or a data schema that is not an object schema that states `additionalProperties`, when the table above differs from the registry, when a `history` member lists a parameter that is not a scalar property of `data`, is listed twice or is named like a credential or an address, when a configuration file of this repository (`.env`, `.env.test`, the compose files) sets `EVENT_TYPES` to a name that the registry does not list, or when such a file sets `HISTORY_EVENT_TYPES` to a type that the registry does not mark with `history` or to a parameter list that differs from the registry's. The gate does not check a data schema against the JSON Schema meta-schema: a malformed keyword value (for example `required: message`) is found by the validator library that the producer uses on its own samples. A type therefore cannot be added to a deployment or to this page without a registry entry. The job runs on every pull request, also when only documentation changes.

**To add a type,** a producer team opens a pull request here that adds the entry to `event-types.yaml`, pastes the output of `table` between the markers, and, when the type is scoped, adds a sample to the [conformance kit](#conformance-kit). Adding a type to the registry does not make the service validate `data` against its schema: the service checks the envelope only (the registry's schema is for producers and for the gateway), so a producer validates `data` itself.

## Size

`data` and the whole record value together are limited by `EVENT_MAX_DATA_BYTES` (default 65 536 bytes), measured on the uncompressed value, envelope included. A larger value is skipped by every node as `value too large` and the event is lost for every client, also when the broker accepted it because of compression. Producers check the size before they write (see [Oversized records](operations.md#oversized-records)). Keep events small: carry identifiers and let the client query the owning service for the rest.

## Ordering and delivery

- The topic has one partition, so the order of the events is the order of the offsets, the same for every subscriber. Two events written by different producers have no order that either producer can rely on; `occurredAt` is informational and is not used to sort.
- Delivery to a client is at least once. A client removes duplicates by the envelope `id`, so a producer that retries a write must reuse the `id`.
- A record of an aborted or open transaction is not delivered until its transaction commits. Keep transactions short.
- Retention bounds a replay: a client that was away longer than the topic's retention cannot resume completely and reloads its state from the owning service.

## Privacy and content rules

- **No secrets.** No password, token, API key, session identifier, signed URL or other credential, in any member.
- **No personal data in unscoped events.** An event with scope `none` reaches every subscriber of its type, so it holds nothing that is meant for one user or one project.
- **Scoped data only in scoped events.** Data for one user or project goes only in an event whose type has the matching scope and carries `userId` or `projectId`. Even then, never an e-mail address, a phone number or a token; send identifiers and let the client fetch details.
- **Minimal data.** Include only what a client needs to react to the event. The gateway scopes who may subscribe; it cannot hide a member of an event the subscriber may receive.

## Events that become notifications

The notification history ([`notification-history.md`](notification-history.md)) stores an event for its user when the event has a `userId` and its type is in `HISTORY_EVENT_TYPES`. A producer that wants an event in the history of a user follows the checklist below, on top of every rule of this page.

1. **Scope the event to one user.** Write `userId`. An event without a scope, or with a `projectId` only, is not stored.
2. **Reuse the `id` on a retry.** The envelope `id` is the id of the notification, and a repeated `id` of the same user stores nothing twice. Write `occurredAt` as the time of the fact: a record older than `HISTORY_TTL` is not stored.
3. **Keep `data` small and plain.** The history copies only the members that the registry lists under `history.parameters`, and only a string of at most 256 characters, a number or a boolean at the top level. Carry identifiers and let the CRM fetch details. Never put an e-mail address, a phone number, a token or any secret in `data`.
4. **List the members in the registry.** Add `history: { parameters: [..] }` to the entry of the type in `event-types.yaml`. `make check-event-types` refuses a member that is not a scalar property of `data`, a member listed twice and a member named like a credential or an address (`password`, `token`, `secret`, `code`, `otp`, `recovery`, `email`, `mail`).
5. **A change of a parameter is additive.** Add a member and list it; never rename or retype one. A breaking change is a new type name.

The service writes one type itself: `notification.unread-count`, scoped to the user, with `data` `{"unread": N}`, after every change of the history. On an installation with `UNREAD_COUNT_TOPIC` the record goes to that topic, which belongs to this service, and nothing is written to the event topic. It is owned by `notification-service`, so no other producer writes it, and it is never stored in the history.

## Kafka settings producers must use

| Setting | Value | Why |
| --- | --- | --- |
| `acks` | `all` | an acknowledged event survives the loss of the partition leader |
| `enable.idempotence` | `true` | the producer's own retries write no duplicates |
| `transaction.timeout.ms` | short, for example 10 000 or less | the service reads committed records only: an open transaction holds back every later record for every client until it ends or times out |
| `compression.type` | `none`, or an own size check before writing | the broker limit applies after compression, the service limit before |
| `max.in.flight.requests.per.connection` | 5 or less | idempotence keeps the order of one producer with up to five |

Topic-level settings (replication, `min.insync.replicas`, retention, `cleanup.policy=delete`) belong to the Kafka deployment and are in [`operations.md`](operations.md#broker-settings-a-deployment-needs).

## When a record is rejected

A producer gets no error from the service: the service only reads. A record that breaks a rule is skipped by every node, never delivered, and leaves a gap in the event ids. Every node writes one WARN entry, `event record rejected`, with the `offset` and a fixed `reason`, and counts it in `rejectedRecords` (see [`operations.md`](operations.md#logs-and-request-ids)). The value, the key and the headers are never logged.

| `reason` | Cause |
| --- | --- |
| `missing value` | the record has no value (a tombstone) |
| `value too large` | the value is larger than `EVENT_MAX_DATA_BYTES` |
| `not a JSON object with the envelope members` | not UTF-8, not JSON, not an object, a required member missing or of the wrong JSON type, or a member name that occurs twice |
| `invalid id` | `id` is not a hyphenated UUID |
| `invalid type` | `type` breaks the naming rule |
| `invalid occurredAt` | `occurredAt` is not an RFC 3339 time in UTC |

The log does not name the producer, because the record carries no producer member; read the `offset` against the topic to find the record. A counter per producer type, with the metrics export of issue #21, is the follow-up that makes rejections visible per type. Until then, a producer team must not rely on the service to notice a bad record: **validate every envelope against the [conformance kit](#conformance-kit) in the producer's own CI, and check the size and the schema of `data` before writing.** A registered type that the service rejects is a bug of the producer, found by the producer's tests.

## Conformance kit

[`producer-kit/`](../producer-kit/) holds sample envelopes that producer repositories can run in their own CI. The kit is at the top level of the repository, not under `docs/`, so that a change to it counts as a code change and runs the parser test. The kit tests the envelope: the type names of the scoped samples are illustrations, not registered types, and `registeredType` in the manifest says which is which (a test compares the flag with the registry).

- `valid/*.json`: envelopes the service accepts, among them scoped events with `userId` and `projectId`, a UUID v7 and a fractional `occurredAt`. A sample with a registered type has an object as `data` that follows the schema of the type.
- `invalid/*`: envelopes the service rejects (one is deliberately not JSON, so it has a `.txt` name), one rule each, among them the `prefix + hex` id that core-service builds today.
- `manifest.json`: for each sample whether it is accepted and the `reason` of a rejection (the texts of the table above), and `maxDataBytes` and, for a valid sample, `registeredType`.

The org-wide end-to-end suite ([`org-e2e.md`](org-e2e.md)) uses the same kit for its stand-in producer, and its drift list records where the pinned producers differ from this contract (user-service's UUID v5 ids, core-service's `customer_created_<hex>` ids). A producer repository copies the directory (or reads it from a pinned tag of this repository), builds each envelope with its own code for the valid samples, and checks that its own envelope validator accepts exactly the valid samples and rejects each invalid sample with the matching rule. This repository runs the same files through the real envelope parser in the test `crates/notification/event-stream/application/tests/producer_kit.rs`, so the samples and the code cannot drift apart: a rule that changes in the parser fails that test until the kit and this page change with it.

## Checklist for a new producer

1. Register each type in `event-types.yaml`, with its scope and the schema of `data`.
2. Generate the `id` as a lowercase UUID v7, once per event, and reuse it on a retry.
3. Write `occurredAt` in UTC with `Z`.
4. Set `userId` and `projectId` exactly as the scope of the type says; never put personal data or a secret in `data`.
5. Check the value is at most `EVENT_MAX_DATA_BYTES` and validate `data` against the registry schema before writing.
6. Configure `acks=all`, idempotence and a short transaction timeout.
7. Run the conformance kit in CI.
