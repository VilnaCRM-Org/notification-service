# 0024. Producer contract and event type registry

Planning decisions: issue #22, shared with the scope design of issue #16.

## Context

Every VilnaCRM service writes events for notification-service, and their rules were spread over `streaming-protocol.md` and `operations.md`. Producers already diverge: core-service builds event ids as a prefix and hex digits, which the envelope parser rejects as `invalid id`. A producer gets no answer from the service, which only reads the topic, so a rule that is not written down and tested in the producer's own CI is found only as a gap in the ids. The API gateway, which grants subscriptions with IAM, also needs to know which event types exist and which of them are scoped to a user or a project.

## Decision

- [`producer-contract.md`](../producer-contract.md) is the one page producers follow: the envelope, ids, scope, type names and versioning, size, ordering, privacy, Kafka settings and the visible effect of a rejection.
- [`event-types.yaml`](../../event-types.yaml) is the machine-readable registry: for each type its owner service, the JSON Schema of `data`, its scope (`none`, `user`, `project` or `both`) and a meaning. `make check-event-types` (gate G32) validates it, compares the table of the contract with it and checks that every `EVENT_TYPES` set in a configuration file of the repository is registered. The tool is a second binary of the `xtask` crate, `event-types`, because the protected files of the `xtask` command line cannot take a new command without a maintainer approval.
- The envelope gains the optional top-level members `userId` and `projectId`, each an opaque string of 1 to 128 characters matching `^[A-Za-z0-9._:-]+$`. The subscription parameters of the SSE, WebSocket and GraphQL routes use the same names. **Matching rule:** an event without `userId` and `projectId` goes to every subscriber of its type; an event with a scope member goes only to subscribers whose subscription carries the same value for that member, and when the event has both members both must match. A present but invalid member rejects the record, which is counted, logged with a fixed reason and never delivered unscoped. The runtime part is issue #16; this record and the registry fix the contract it implements.
- Authorization stays outside the service. Rate limiting and the decision which `userId` and `projectId` a frontend may subscribe for are made by the API gateway with IAM; notification-service filters by type, user and project and is reachable only from the gateway.
- A type evolves additively. A breaking change, including a change of scope, is a new type name with a version suffix.
- The conformance kit `producer-kit/` (at the top level, so that a change to it is a code change in CI) holds valid and invalid sample envelopes with a manifest. A test of the event-stream application crate runs every sample through the real envelope parser, so the documentation and the code cannot drift apart. Producer repositories run the same samples in their own CI.

## Consequences

A producer has one place to read and one kit to run. A type cannot reach a deployment's `EVENT_TYPES` or the contract without a registry entry, and the gateway can read the same file. The service still validates only the envelope, not `data` against its schema, so producers validate `data` themselves. The rejection log names the offset and a fixed reason but no producer; a counter per type is left to the metrics work of issue #21. The registry is a file of this repository, so a new type is a pull request here, which is also where the owner and scope are reviewed.

Alternatives rejected: validating `data` in the service (cost on the hot read path and a second source of rejections without a producer to tell), a schema registry service (a new component for one file), and one type per version in a single name (it hides a breaking change).
