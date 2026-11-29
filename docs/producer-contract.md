# Producer contract

This is the one page that every VilnaCRM service follows when it writes events for notification-service. It covers the record, the envelope, ids, scope, size, event types, versioning, ordering and privacy. The reading side (how clients receive events) is in [`streaming-protocol.md`](streaming-protocol.md); the Kafka deployment is in [`operations.md`](operations.md). The registry of event types is [`event-types.json`](event-types.json).

- [The record](#the-record)
- [The envelope](#the-envelope)
- [Scope: `userId` and `projectId`](#scope-userid-and-projectid)
- [Size](#size)
- [Event types and the registry](#event-types-and-the-registry)
- [Versioning](#versioning)
- [Content rules](#content-rules)
- [Delivery guarantees](#delivery-guarantees)
- [When a record is rejected](#when-a-record-is-rejected)
- [Conformance kit](#conformance-kit)
- [Adding an event type](#adding-an-event-type)
- [The `user.account.*` names](#the-useraccount-names)

## The record

Every event is one Kafka record on the one topic of the deployment (`KAFKA_TOPIC`, default `notifications`), which has exactly one partition and which the service never creates.

| Part | Rule |
| --- | --- |
| value | the envelope, one UTF-8 JSON object, at most `EVENT_MAX_DATA_BYTES` bytes in total (see [Size](#size)) |
| key | the audience id: the `userId` of a `user` event, the `projectId` of a `project` event, and any stable value, or none, for a `global` event. The service never reads the key and never forwards it; it is for the producer's own partitioning and for operators. It gives no ordering guarantee here, because the topic has one partition and the service reads it as one sequence. |
| headers | none are required, and none are read or forwarded. A producer may add `traceparent` (W3C Trace Context) for its own tracing. |
| producer settings | `acks=all` with `enable.idempotence=true`; transactions, if used, are short, because the service reads with read-committed isolation and a record behind an open transaction waits. The topic settings are in [`operations.md`](operations.md#broker-settings-a-deployment-needs). |

## The envelope

```json
{
  "id": "0195a5c2-7d52-7a11-9c3e-5b6d1f0a2e55",
  "type": "user.account.name_changed",
  "occurredAt": "2026-11-28T10:15:30Z",
  "userId": "0195a5c2-7d52-7a11-9c3e-5b6d1f0a2e00",
  "data": { "code": "name_changed" }
}
```

| Member | Required | Rule |
| --- | --- | --- |
| `id` | yes | a UUID in the 36-character hyphenated form, **lower case**. Version 7 is recommended for a new event. A deterministic version 5 UUID is allowed, and recommended, when the producer must write the same event again after a failure (a retry, an outbox relay, a redrive): the same input then gives the same `id`, so every copy is recognisable as a duplicate. A prefix plus hex (`evt_9f2c…`), a UUID without hyphens and a counter are not accepted. The service lower-cases an upper-case UUID, but a producer must write lower case. |
| `type` | yes | a registered event type name, 1 to 128 characters matching `^[a-z][a-z0-9]*([._-][a-z0-9]+)*$` (see [Event types and the registry](#event-types-and-the-registry)) |
| `occurredAt` | yes | the time the event happened, an RFC 3339 time in UTC from 1970 to 9999 that ends with `Z` (`2026-11-28T10:15:30Z`, a fraction is allowed). `+00:00` is accepted; any other offset is not. It is the time of the event, not of the write: it is what clients sort by. |
| `data` | yes | a JSON object that matches the `dataSchema` of the type in the registry. The service accepts any JSON value, but the contract is an object, so that members can be added later. |
| `userId` | when the scope is `user` | the audience: a lower-case hyphenated 36-character UUID string, see [Scope](#scope-userid-and-projectid) |
| `projectId` | when the scope is `project` | the audience: a lower-case hyphenated 36-character UUID string, see [Scope](#scope-userid-and-projectid) |

A member name must not occur twice in the object (the record is skipped). `userId` and `projectId`, when present, must be a lower-case hyphenated 36-character UUID string: `null`, a number, an upper-case UUID and every other spelling drop the whole record (counted as `invalid userId` or `invalid projectId`). Members other than the six of this table are ignored by the service and never reach a client, so a producer cannot use them to carry data.

## Scope: `userId` and `projectId`

Each type in the registry has a scope that says who may see its events:

| Scope | Audience | Envelope members |
| --- | --- | --- |
| `user` | one user | `userId` is required, `projectId` is absent |
| `project` | the members of one project | `projectId` is required; omit `userId` unless the event is meant for one user in that project |
| `global` | every subscriber of the type | neither |

### Matching rule

`userId` and `projectId` are both match keys, and a subscription must satisfy every key the event carries (AND):

- a `global` event carries neither key and reaches every subscriber of its type;
- a `user` event reaches the subscriptions that hold that `userId`;
- a `project` event reaches the subscriptions that hold that `projectId`;
- a `project` event that also carries a `userId` narrows the audience to the subscriptions that hold **both** the `projectId` and the `userId`.

A producer therefore **omits `userId` on a project-wide event**. It sets `userId` on a `project` event only to mean "only this user, in this project".

The frontend passes the user or project id of a subscription, and the gateway and IAM authorise it. notification-service **enforces** the scope as [`streaming-protocol.md`](streaming-protocol.md#scoped-subscriptions-and-the-gateway) describes (scoped subscriptions, [issue #16](https://github.com/VilnaCRM-Org/notification-service/issues/16)): it checks no token itself, but it delivers a `user` or `project` event only to subscriptions that hold the matching id, and a subscription without a scope receives global events only. A malformed `userId` or `projectId` is never ignored and never widens the audience: the record is dropped.

## Size

The limit is on **the whole record value**, the complete envelope with all its members and its white space, measured in bytes on the uncompressed UTF-8 text: at most `EVENT_MAX_DATA_BYTES` (default 65 536, that is 64 KiB; the setting accepts 1 to 1 048 576). The service checks it before it parses anything. The name of the setting says `DATA`, but it does not limit `data` alone: `data` has what remains after the other members. Registered types keep `data` far below the limit; a producer should treat 8 KiB as a design ceiling. A larger value is skipped by every node and lost for every client, and the producer gets no error unless it checks the size itself (see [`operations.md`](operations.md#oversized-records)), so a producer checks the length of the serialised value before it writes, and refuses to write a larger one.

## Event types and the registry

A type name is lower case, matches the pattern above, and starts with the owning service's namespace (the test holds the mapping from owner to prefix in one place and fails when an entry's name does not start with its owner's prefix): `user.…` for user-service, `crm.…` for core-service, `iam.…` for IAM. [`event-types.json`](event-types.json) is the registry. For each type it holds:

| Member | Content |
| --- | --- |
| `name` | the type name, unique in the registry |
| `owner` | the one service that writes the type |
| `scope` | `user`, `project` or `global` |
| `description` | one sentence on when it is written |
| `dataSchema` | the JSON Schema of `data` (the subset named in the file's `description`) |
| `samples` | valid `data` values, at least one |
| `invalidSamples` | `data` values that the schema must refuse |
| `deprecated` | optional boolean, `true` while the type is being retired (see [Versioning](#versioning)) |
| `replacedBy` | optional string, the registered name that replaces a deprecated type; allowed only with `deprecated: true`, it must name another registered type |

Only the owner writes a type. A service writes only registered types. The registry is the list that the API gateway and IAM read to know which types exist and how they are scoped; the catalog of `GET /api/event-types` (`EVENT_TYPES`) is the comma-separated list of the registry's names, which `jq -r '[.types[].name] | join(",")' docs/event-types.json` prints.

The service does not enforce the registry at runtime: a well-formed event of an unregistered type is still delivered. The registry is enforced in CI, and by producers (see [Conformance kit](#conformance-kit)).

A producer must not use the name of one of its internal domain events as a type unless the event reaches the bus with the content that the registry describes: the type is a public contract, a domain event is not (see [The `user.account.*` names](#the-useraccount-names)).

## Versioning

- A registered type evolves **additively**: a new optional member of `data`, a new value of an open string such as `params.reason`. A client ignores members it does not know.
- Anything else is **breaking**: removing or renaming a member, changing a type or a meaning, making an optional member required, narrowing a value, changing the scope. A breaking change gets a **new type name** (for example a `.v2` suffix, `user.account.password_changed.v2`). The producer writes both names until the consumers have left the old one, then retires the old one in the registry. While both are written, the old entry carries `deprecated: true` and `replacedBy` with the new name, so that consumers and the gateway can see the migration; the entry is removed when the producer stops writing the type.
- A new member is added to `dataSchema` in the same change that starts writing it, and the registry's `registryVersion` rises only when the registry file's own format changes.
- The envelope itself (`id`, `type`, `occurredAt`, `data`, the scope members) follows the same rule. A new envelope member is additive.

## Content rules

- `data` never holds a secret or a credential: no password, token, recovery code, one-time code, session id or key.
- It never holds an e-mail address, a phone number or a name. Say that the address changed (`user.account.email_changed`), never what it is.
- Anything meant for one user or one project is in an event scoped by `userId` or `projectId`, never in a `global` event. A `global` event is safe for every client.
- Free text for display is not carried either: `data` carries a stable `code` and its `params`, and the client renders the text.

## Delivery guarantees

- **At least once.** A producer may write an event twice (a retry after a late acknowledgement, a relay, a redrive); every copy has the same `id`.
- **No deduplication in notification-service.** Both copies reach the client. **Clients deduplicate by `id`**, for at least the producer's retry horizon.
- **No ordering guarantee.** Producers have several workers and retries, so records are not written in `occurredAt` order. **Clients sort by `occurredAt`** (equal times by `id`).
- A producer does not rely on the service for anything else: no acknowledgement and no feedback reach the producer. Clients can replay: a client that resumes with a cursor receives the retained events of its types and scope above that cursor, back to the replay floor ([`streaming-protocol.md`](streaming-protocol.md#resume-the-window-and-the-replay-floor)). An event below the floor, or a record the service skipped, is never replayed, so a producer cannot count on replay to repair a lost or rejected event.

## When a record is rejected

The service skips a record that is missing, too large, not UTF-8, not a JSON object with the four members, or whose `id`, `type` or `occurredAt` break the rules above. It logs `event record rejected` once at `warn` with the offset and one fixed reason (never the value) and counts it in `rejectedRecords` of `GET /api/events/status` ([`operations.md`](operations.md#readiness-and-the-status-route)). It tells the producer nothing, and the event is lost for every client. A counter and log per producer type are tracked in [issue #21](https://github.com/VilnaCRM-Org/notification-service/issues/21). Until then each producer validates before it writes, with the kit below, and alerts on its own failures.

## Conformance kit

The kit is in the repository, so that producer repositories can run it in their own CI:

- [`event-types.json`](event-types.json): for each type, valid `samples` and `invalidSamples` of `data`. Build one envelope per sample (a fresh `id`, the `type`, an `occurredAt`, the scope member) and compare it with what your serializer writes.
- [`conformance/invalid-envelopes.json`](conformance/invalid-envelopes.json): record values that the service skips, each with its reason. Your serializer must never produce one.

The service checks the kit against its own parser: the test `producer_contract` in `crates/notification/event-stream/application/tests/integration/` fails when the registry is malformed (a name that breaks the pattern, a duplicate, an unknown scope or owner, a name outside its owner's namespace, a bad `deprecated` or `replacedBy`, a type without a sample, a sample the schema refuses, an invalid sample that the schema accepts) or when `parse_event`, the parser the service uses, accepts or refuses a sample or an invalid envelope differently from the file (including a malformed `userId` or `projectId`). It runs with `make integration-tests` and `make tests-with-coverage`.

**This repository's CI checks registry parity and reserved names in `docs/` and kit files; each producer repository must run the same check on the types it writes.** [`conformance/event-types.txt`](conformance/event-types.txt) holds the `EVENT_TYPES` line of the repository, generated from the registry (`jq -r '[.types[].name] | sort | join(",")' event-types.json`). The test fails when the line and the registry differ in either direction, and when a `docs/` file or kit file uses a name of the reserved `user.account.` family that has no registry entry. A producer repository does the same check on the types it writes with the files it copied from here.

## Adding an event type

1. Name it `<namespace>.<domain>.<event>` (all lower case) and check that no internal domain event of the owner has that name.
2. Add it to [`event-types.json`](event-types.json) with owner, scope, `dataSchema`, at least one sample and one invalid sample.
   A type of a new owner (for example a `core-service` type under `crm.`) also needs that owner registered in `OWNER_PREFIXES` in `crates/notification/event-stream/application/tests/integration/producer_contract.rs`, with its namespace prefix; the test refuses an unknown owner. New `user-service` types need no mapping change.
3. Add the name to [`conformance/event-types.txt`](conformance/event-types.txt) and run `make integration-tests` (the `producer_contract` test).
4. Add the type to `EVENT_TYPES` in the deployments that should announce it.
5. In the producer, validate every envelope against the registry before writing, and keep the type switched off in a deployment until its scope is enforced (see [Scope](#scope-userid-and-projectid)).

## The `user.account.*` names

user-service ([pull request 549](https://github.com/VilnaCRM-Org/user-service/pull/549)) first named its types `user.password_changed`, `user.email_changed`, `user.name_changed`, `user.two_factor_enabled`, `user.two_factor_disabled`, `user.all_sessions_revoked` and `user.password_reset`. Two of these, `user.two_factor_enabled` and `user.all_sessions_revoked`, are also the names of internal domain events of user-service, one of which carries an e-mail address; user-service plans to put its domain events on the company bus ([issue 536](https://github.com/VilnaCRM-Org/user-service/issues/536)).

notification-service has one topic and one namespace of type names, so the two sets **do** meet there: an event published as a domain event and a notification would share a type, the registry would have to give one name two different `data` schemas, and a client subscribed to the name would receive both. Keeping the names is safe only while the domain events never leave user-service, and nothing guarantees that. Renaming costs the least now, because the producer is switched off until #16 ships and nothing is deployed.

The decision is therefore to rename **all seven** types to the `user.account.*` family, so that the family is consistent and one prefix names every account notification:

| Name in pull request 549 | Registered name |
| --- | --- |
| `user.password_changed` | `user.account.password_changed` |
| `user.password_reset` | `user.account.password_reset` |
| `user.email_changed` | `user.account.email_changed` |
| `user.name_changed` | `user.account.name_changed` |
| `user.two_factor_enabled` | `user.account.two_factor_enabled` |
| `user.two_factor_disabled` | `user.account.two_factor_disabled` |
| `user.all_sessions_revoked` | `user.account.all_sessions_revoked` |

The `code` in `data` keeps its value (`password_changed`, …). `user.account.*` is reserved for the notifications described in the registry, whose `data` holds no personal data. A domain event placed on the bus later takes a name outside this family (for example `user.domain.<event>`) and its own registry entry.
