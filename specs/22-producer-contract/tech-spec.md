# Tech-spec: producer contract and event type registry (issue 22)

## Scale

QUICK. The change adds documents, two JSON data files and one test module, and edits two documents. It changes no production code, no contract snapshot, no crate and no dependency, so the FULL chain (brief, PRD, architecture, epics, readiness) would only restate the issue. The bmalph workspace `_bmad/` is not installed in this checkout either, so `bmalph implement` is not available; implementation was done directly and each step is verified through make.

## Change

1. `docs/producer-contract.md`: the one page for producers (record, envelope, ids, scope, size, types, versioning, privacy, delivery, rejection, conformance, the `user.account.*` decision).
2. `docs/event-types.json`: the registry, seven `user.account.*` types of user-service.
3. `docs/conformance/invalid-envelopes.json`: record values the service skips, with their reasons.
4. `crates/notification/event-stream/application/tests/integration/producer_contract.rs`: validates the registry and runs every sample through `parse_event`.
5. `docs/streaming-protocol.md`, `docs/operations.md`, `docs/README.md`: point to the contract.

## Acceptance criteria

- Given the contract page, when a producer author reads it, then format, ids, scope, size, types, ordering and privacy are answered on that page.
- Given a registry that breaks a rule (bad name, duplicate, schema-refused sample), when the `producer_contract` test runs, then it fails.
- Given every registered sample wrapped in an envelope, when `parse_event` reads it, then it is accepted; given every invalid envelope of the kit, then it is refused for the named reason.
- Given `streaming-protocol.md` and `operations.md`, when a reader looks for a producer rule, then they link to the contract and do not repeat it.

## Decisions

- The size limit is on the whole record value (`parse_event` checks `value.len()` before parsing).
- The registry is JSON, not YAML: the test reads it with `serde_json`, which the crate already uses, so no dependency is added.
- All seven user-service types are renamed `user.account.*` (two collide with internal domain event names, and one topic has one namespace).
- `crm.broadcast` is not registered: no schema for it exists in this repository.
