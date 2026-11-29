# 0024. Scoped subscriptions

Planning decisions: issue 16 and the requirements FR-1 to FR-11 and NFR-1 to NFR-6 of `specs/16-scoped-subscriptions/prd.md`, with the assumptions A1 to A5 of its `research.md`. It replaces the section "No subscriber authorization" of `docs/streaming-protocol.md`, which said that every subscriber of a type receives every event of that type, and it leaves [ADR 0017](0017-at-least-once-with-client-side-deduplication.md) and [ADR 0021](0021-graphql-subscriptions-over-server-sent-events.md) in force.

## Context

A node reads the whole topic and delivers each event to its subscribers of the event's type ([ADR 0013](0013-every-node-reads-kafka-directly.md)). A subscription was identified by its types alone, so an event for one user reached every subscriber of its type, and producers could write nothing meant for one user or one project. user-service #526 (PR 549) produces account notifications with the owner's user id and keeps them behind a kill switch until this decision ships.

The frontend subscribes for a user and a project. The API gateway and its IAM decide whether it may, then proxy the request to the service. The deployment is Kubernetes without AWS, and rate limiting is the gateway's job.

## Decision

1. **Two optional members.** An envelope may carry `userId` and `projectId`, each a UUID string in the 36-character hyphenated form in lower case. A subscription may carry the same two members, as the query parameters `userId` and `projectId` of `GET /api/events/stream` and `GET /api/events/ws` and as the members of the argument `scope` (`EventScopeInput { userId, projectId }`) of the GraphQL field `events`. The scope of a connection is fixed when it opens.
2. **One matching rule.** A subscription receives an event of a subscribed type when, for each member the event carries, the subscription holds the same member. A global event (no members) reaches every subscription. An event of a user reaches the subscriptions for that user; of a project, the subscriptions for that project; of both, only the subscriptions that hold both. A subscription without a scope receives global events only. The rule lives in the domain value object `Scope::admits`, and no layer repeats it.
3. **Every path applies the rule.** The live path (the hub), the window read, the Kafka page, the rest of a page and a queued frame all check it, so a resume with `Last-Event-ID` never replays another scope's event.
4. **The hub indexes by scope.** The queues of a type are kept in `everyone`, `users`, `projects` and `pairs` maps, so an event reads only the queues that can admit it and encodes a frame only when one does. The cost of a delivery follows the number of matching subscribers, not the number of subscribers of the type.
5. **Invalid scope never widens.** A malformed member on a record rejects the record (the reasons `invalid userId` and `invalid projectId`, counted in `rejectedRecords`); `null`, numbers, upper case and the other UUID forms are malformed. A malformed member on a request is the 422 problem (or the GraphQL error `VALIDATION_FAILED`) with one violation per faulty member and the code `format`. The checks run in the order types, scope, cursor.
6. **Trust the gateway.** The service verifies no token and no permission. The gateway authorizes the scope of every subscription request before it proxies it, and the pods are reachable only from the gateway (a NetworkPolicy of the Helm chart, outside this repository). The service documents the requirement in `SECURITY.md` and in the protocol document.

## Consequences

The event object gains the members `userId` and `projectId` after `data` when the envelope carried them; an event without them has the bytes it had before. The OpenAPI and GraphQL documents gain the parameters and the optional argument `scope`, which is not a breaking change: they are optional.

A subscriber that names no scope stops receiving events that carry one. That is the intended default: until a producer writes scoped events, nothing changes; once it does, only a subscription that names the scope receives them. A client that reconnects names its scope again.

An event with both ids does not reach a subscription for the user alone. A producer that wants a user's subscription to see an event writes it with the `userId` only; the producer contract of #22 states which ids each event type carries.

A client that reaches the service without passing the gateway can name any scope. That is accepted: authentication belongs to the gateway, and the NetworkPolicy makes the gateway the only way in.

Alternatives rejected: delivering an event to a subscription that holds any one of the event's members (an event for a user in a project would reach every subscription of that project, and a project subscription would learn about a user's events); verifying a token in the service (a second authorization system next to the gateway's IAM, and a dependency on the identity service); filtering by a scan of every subscriber of the type (linear in the number of subscribers per event); keeping an unscoped subscription able to receive scoped events (a leak whenever a client forgets its scope).
