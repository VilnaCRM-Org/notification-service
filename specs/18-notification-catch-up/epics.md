---
stepsCompleted: [autonomous-create-epics-stories]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/18
  - specs/18-notification-catch-up/prd.md
  - specs/18-notification-catch-up/architecture.md
date: 2026-12-05
author: bmad-autonomous-planning (create-epics-stories stage, plan iteration 1)
---

# Epics and Stories: per-user notification catch-up (issue #18)

This file cuts `architecture.md` into stories and adds no component. `FR-<n>` and `NFR-<n>` are the requirements of `prd.md`; `D<n>` are the decisions of `architecture.md`. The stories build on the merged #17 history (commit 8bdadf6): the Valkey store, its scripts, the REST and GraphQL operations, the consumer group and the streams stay as built unless a story changes them.

**How the stories run.** A story is ready when the stories of its `Depends on` line are done. Stories that share a wave run only the DB-free targets of `## Constraints` part (b). A serialized verify step after each wave runs `make.integration_tests`, `make.tests_with_coverage` and `make.e2e_tests`, which start the Valkey Cluster and the brokers through `ensure-deps`; `make.setup_test_db` and `make.sqlx_prepare` read `not available: capability absent` and are skipped and reported. Each story is committed on its own through the hooks as `<type>(#18): story N.M <title>`. Each story is sized for one implementation session of a Sonnet agent: it names the files it owns, its tests and its gates.

**Rules for every story.**

- Every story carries its own tests to the repository bar: 100 % line and function coverage of its code, both sides of every bound, every error branch asserted, every awaited call of a test inside `tokio::time::timeout`, paused tokio time wherever a timer is involved.
- No `#[allow]`, `#[mutants::skip]`, `#[coverage(off)]`, coverage or mutation exclusion, lowered bar or protected edit. No story edits `architecture.toml`, `deny.toml`, `tests/CLI/bats/`, `.claude/settings.json`, `.config/nextest.toml`, `tests/Load/utils/thresholdsBuilder.js` or a budget of `tests/Load/config.json.dist`; if a gate seems to need it, the story stops with an escalation that names the line.
- Tests against Valkey use a fresh random owner each and never flush or scan the cluster. A test that needs the clock uses the `Clock` port; a test that needs a random epoch passes a fixed one.
- A story that changes a route, a GraphQL type or a description regenerates both contract snapshots in its own commit (`make.generate_openapi_spec`, `make.generate_graphql_spec`) and runs `make.openapi_diff` and `make.graphql_diff`, which must report no unapproved breaking change.
- A story that changes `workspace.dsl` keeps `make.validate_architecture_model` passing. A file that the template sync would restore and a story edits stays on `.templatesyncignore`.
- A story never logs, labels or returns a cursor, an epoch, an owner id or a parameter value outside the answer to its owner (NFR-4).

**Waves.**

| Wave | Stories |
| --- | --- |
| 1 | 1.1, 2.1, 4.1 |
| 2 | 2.2 |
| 3 | 2.3 |
| 4 | 2.4 |
| 5 | 2.5, 3.1 |
| 6 | 3.2, 4.2 |
| 7 | 4.3 |
| 8 | 4.4 |
| 9 | 5.1, 5.2, 5.3 |
| 10 | 6.1 |

> Assumption: wave 1 stories touch disjoint files (1.1 the ADR files; 2.1 the history domain crate and `tests/support/src/history`; 4.1 the event-stream crates and `tests/support/src/catch_up`). Wave 5: 2.5 owns `consume.rs`, the group source and the service history supervisor; 3.1 owns the history application REST and GraphQL files. Wave 6: 3.2 owns the state route, the ETag code and `crates/service/src/http/origin.rs`; 4.2 owns the service adapter, settings and metrics wiring. Wave 9: 5.1 owns `features/` and `tests/e2e`, 5.2 `tests/Load`, 5.3 `docs/`, `workspace.dsl` and the guidance files. Where two stories of one wave need the same file, the lower id owns it and the other waits for it.

## Epic 1: Decision

### Story 1.1: ADR 0031 records the arrival cursor

As a maintainer, I want the catch-up decisions recorded, so that reviewers know why the cursor is in arrival order, how it is checked, and what the stream boundary guarantees.

**Acceptance Criteria:**

- **Given** the next free number is 0031, **When** `docs/adr/0031-notification-catch-up-uses-an-arrival-cursor.md` is written, **Then** it states D1 (two orders, late events), D2 (the arrival number as the larger of the counter plus one and the ingest time, and why that survives a failover), D4 (epoch, validation against the owner's keys, one 410 text, no secret, no token check), D7 (the retention floor), D8 (replay up to the node position then live, the wait for the consumer) and D12 (the digest and its `ETag`), with the alternatives rejected: a cursor in score space (loses late events), the Kafka offset as the cursor (global, tied to a topic, the problem of the issue), a plain counter (repeats after a failover), a signed cursor (needs a secret to rotate) and a dedupe set on the stream (needs the consumer's progress anyway).
- **Given** ADR 0025 and ADR 0030, **When** the ADR is read, **Then** it says that it amends ADR 0025 with the opt-in parameter `notificationCursor` and ADR 0030 with the two keys `s` and `n` and the progress key, and that the trust model of ADR 0025 is unchanged (the gateway authorizes, the service filters).
- **Given** `docs/adr/README.md`, **When** the row for 0031 is added and the rows of 0025 and 0030 name the amendment, **Then** `make.docs_check` passes and no link is broken.

**Depends on:** none

## Epic 2: The arrival cursor in the store

### Story 2.1: Domain model, ports and fakes of the catch-up

As the history, I want the value objects and the port methods of the catch-up and a faithful in-memory fake, so that every later story builds on one model and tests it without a cluster.

**Acceptance Criteria:**

- **Given** `history-domain`, **When** `Epoch` (a `u64` shown as 16 lower-case hex digits), `Arrival` (a `u64` below 2^53), `SyncCursor` (epoch and arrival, text `n1.<epoch>.<arrival>`), `CatchUpStart` (`Origin` or `After(SyncCursor)`) and `Digest` (epoch, newest, floor, revision, unread, last change) are added, **Then** `SyncCursor::parse` accepts exactly the grammar `^(0|n1\.[0-9a-f]{16}\.[0-9]{1,16})$` (`0` is `Origin`), refuses upper-case hex, 15 and 17 hex digits, a missing part, an arrival at 2^53, a sign, a blank and the empty text, and `Display` round-trips every accepted value, proved by unit tests on both sides of each bound and a property test.
- **Given** `NotificationRepository`, **When** it gains `catch_up(owner, start, since, limit) -> CatchUpOutcome` (`Page` with the items oldest first, `more`, `resume`, `retention_gap` and the digest, or `CursorUnknown`), `digest(owner) -> Digest` and `locate(owner, id) -> Option<SyncCursor>`, and `list` returns a `Listing` of the rows and the digest, **Then** the doc comment of the port states rules 7 to 10 (catch-up is arrival order, tombstones are skipped, a cursor of another epoch is unknown, `f` is the highest removed live arrival) and every existing call site compiles.
- **Given** the port `HistoryProgress` (`record(up_to)` and `processed() -> Option<u64>`), **When** it is declared with the contract "the mark never falls", **Then** it is dyn-compatible and has a doc comment with the failure rule (`HistoryError::Unavailable` only).
- **Given** `InvalidValue`, **When** the cases `AfterCursor`, `Since` and `CursorConflict` are added with fixed texts and their field names `after`, `since` and the later of the two, **Then** `field()` and `Display` are tested and no text holds a value.
- **Given** the in-memory fake of `tests/support/src/history`, **When** it implements D1, D2, D5, D7 and D12 (arrival numbers from the fake clock with the max rule, an epoch it is given, tombstones skipped, `since` by `occurredAt`, the floor, the revision, `CursorUnknown` for another epoch, an absent epoch and a number above the newest), **Then** its own tests prove a late event is returned by `after` after a newer one, the origin returns everything oldest first, a page walk of 100 items with `limit=7` yields each once, the floor rises on a cap trim and not on a tombstone, and the digest changes on store, mark, delete and expiry and not on a duplicate or a repeated mark.

**Depends on:** none

### Story 2.2: Kafka id on the notification and the position of the consumer

As the history, I want each stored notification to know the Kafka id of its record and the consumer to know how far it committed, so that a stream can replay with true wire ids and can tell when the store has seen everything the node has read.

**Acceptance Criteria:**

- **Given** `SourceRecord`, **When** it carries the offset of its record and the group source fills it, **Then** a unit test over fake fetches shows the offsets of a batch in order, and `Debug` still shows the size only.
- **Given** `EventSource`, **When** `position()` is added (the id bound below which every record is committed: the committed offset, the offset after the last commit, or the consumer position while idle, so transaction markers are passed), **Then** the group source answers it from its progress record, a poll without a commit does not move it, a commit moves it to the end of the batch, and a failed session keeps the last known value; the cases are tested without a broker.
- **Given** `Notification`, **When** it gains `event_id` (the Kafka id, `offset + 1`, optional) set by the envelope reader of the history from the offset of the record, **Then** the store use case passes it to the repository unchanged and a replay of a batch keeps the first id.
- **Given** the body codec, **When** version 2 appends the event id and version 1 still decodes with none, **Then** the property test round-trips every notification with and without an id, a truncated body, an unknown version and an id above `u64` are decode errors, and a version 1 body written by the #17 codec in a fixture decodes.
- **Given** the live cluster, **When** a batch with offsets is stored and read back, **Then** the id is returned by the page and by the list, and a body of version 1 stored before the change is listed with no id.

**Depends on:** 2.1

### Story 2.3: Arrival number, epoch, floor and revision in the scripts

As the history, I want the ingest and the prelude to maintain the arrival order, the epoch, the retention floor and the revision on the owner's one slot, so that every later read is a single script call.

**Acceptance Criteria:**

- **Given** the keys, **When** `OwnerKeys` returns six keys (`z`, `b`, `u`, `w`, `s`, `n`) and every script takes them in `KEYS` with the epoch candidate in `ARGV`, **Then** all six hash to one slot (tested with `CLUSTER KEYSLOT`), all six carry the `PEXPIRE` of the ingest, and the `CROSSSLOT` proof test of #17 passes over six keys with its failing control kept.
- **Given** an ingest of one owner, **When** notifications are stored, **Then** each stored one gets `arrival = max(n + 1, now)`, a duplicate, an expired and an over-cap one get none and leave `n` unchanged, the first ingest creates the epoch from `ARGV`, and the same batch replayed changes neither `s` nor `n`.
- **Given** two tasks that ingest for one owner at the same time through two seeds, **When** 200 notifications are stored, **Then** the 200 arrival numbers are distinct and, read by arrival, are in the order of the stored calls.
- **Given** the field `n` was reset to a smaller value by hand (a failover that lost writes) and the clock is later than the old numbers, **When** a notification is stored, **Then** its number is at least the clock and above every earlier number.
- **Given** the trim of the cap, the prune of the TTL and a tombstone, **When** each removes a live notification, **Then** `s` loses the id, `f` becomes the highest removed arrival, a removed tombstone leaves `f` as it was, and a notification trimmed in its own call is `OverCap` and consumes no number.
- **Given** a mark that flips a notification, a mark-all that clears at least one, a delete that matches, and an ingest that stores, **When** each runs, **Then** `r` rises by one and `t` takes the clock for the three user actions; a repeated mark, an empty mark-all and a duplicate leave `r` as it was.
- **Given** keys written by the #17 scripts (`z`, `b`, `u`, `w` and no `s` or `n`), **When** any script runs, **Then** the prelude creates the epoch, gives the members arrival numbers in score order from the clock upwards with `f` 0, and the page, count and mark results of #17 are unchanged (a fixture test).

**Depends on:** 2.1, 2.2

### Story 2.4: Catch-up, digest, locate and progress scripts and the repository

As the history, I want the read scripts and the repository methods of the catch-up, so that every operation is one script on one slot and returns the answer, the cursor and the digest together.

**Acceptance Criteria:**

- **Given** a catch-up from the origin and from a known cursor, **When** the owner holds 100 notifications with tombstones among them and `limit=7`, **Then** the pages are oldest arrival first, each live notification appears once across pages, tombstones never appear, `more` is true on every page but the last, `resume` is the cursor of the last item (or the given cursor on an empty page, or the newest cursor at the origin), and the whole walk is one script call per page.
- **Given** the cursor of another owner, a forged epoch, a number above `n`, keys that expired and a cursor of the old epoch after the owner's keys expired and were written again, **When** `catch_up` runs, **Then** each is `CursorUnknown` and the returned values are identical for the five cases.
- **Given** `since`, **When** it is combined with the origin, with a cursor and with an empty result, **Then** only notifications with `occurredAt` at or after it are returned in arrival order, one that is older than the stream's memory window is included, a time in the future gives an empty page, and the continuation with the same `since` and the last cursor is exact.
- **Given** a late event (its `occurredAt` older than a notification already stored), **When** it is stored after a client read up to the newer one, **Then** `catch_up` after that client's cursor returns it, and `list` still shows it in score order.
- **Given** the retention, **When** the cap, the TTL and a client cursor interact, **Then** `retention_gap` is true when `f` is above the cursor, false at the origin, false when only tombstones were removed, and with `since` also true when `since` is older than the TTL cutoff or at or below the trim watermark, each case a test.
- **Given** `digest`, **When** it runs after a store, a mark, a delete, an expiry and a trim, **Then** it differs from the digest before in each case, equals it after a duplicate and a repeated mark, is the all-zero digest for an owner with no keys, and `list` returns the digest of its own call with its page.
- **Given** `locate`, **When** it is asked for a stored id, a tombstone, an unknown id and another owner's id, **Then** it returns the cursor of the stored one and none for the other three.
- **Given** `ValkeyProgress`, **When** `record` is called with 10, 7 and 12 and `processed` is read, **Then** the mark is 12 (a script keeps the maximum), the key expires after the refresh times three, a missing key reads none, and an unreachable cluster is `Unavailable` within the command timeout; the key is `nh:{progress}` and no command touches another key.

**Depends on:** 2.3

### Story 2.5: The consumer reports its progress

As an operator, I want the consumer to publish how far it committed, so that streams can tell when the store has seen everything their node has read.

**Acceptance Criteria:**

- **Given** `HISTORY_PROGRESS_REFRESH` (default `5s`, 1 s to 60 s), **When** the setting is loaded, **Then** both sides of each bound are tested, a value outside is an invalid configuration naming the variable, `service check-config` validates it, and `docs/environment.md` has its row.
- **Given** the consumer round, **When** a batch is stored and committed, **Then** `HistoryProgress::record` is called with `EventSource::position()` after the commit and never before, a failed store or commit records nothing, and a failed `record` never fails the round or the commit (a counted warning with a fixed text).
- **Given** an idle consumer, **When** paused time advances by the refresh, **Then** the loop records the current position without a poll result, once per refresh, and a record failure is retried at the next refresh.
- **Given** the supervisor of the history, **When** the consumer is restarted after a death, **Then** it records its position again at its first round, and the paused-time test of the supervisor still passes.
- **Given** an idle topic whose last offsets are transaction markers, **When** the consumer position and the tail position are compared in a test over fakes that report markers, **Then** the recorded mark reaches the tail position, and the story records in its commit message what the krafka client reports for the position past a marker (the finding that D9 names as a risk).

**Depends on:** 2.4

## Epic 3: REST and GraphQL

### Story 3.1: `after` and `since` on the list, with the cursor to store

As a CRM frontend, I want to ask for the notifications after my cursor or after a time, so that I get exactly what I missed and the cursor to store.

**Acceptance Criteria:**

- **Given** the use case `CatchUpNotifications` over the store, **When** `GET /api/notifications` receives `after`, `since` or both, **Then** the checks run in the order of D6 (the query string 400, one violation on the first faulty of `userId`, `cursor`, `limit`, `after`, `since`, then `conflict` on the later of `after` and `since` when `cursor` is present, then the store 503 and 410), and each violation never echoes a value.
- **Given** a client that holds notifications 1 to 5 with the cursor of 5 and 4 more were stored by any node, **When** it calls `after=<cursor of 5>`, **Then** the answer holds exactly 6 to 9 oldest first with `resumeCursor` the cursor of 9, `nextCursor` null and `retentionGap` false; with `limit=2` the pages are 6 and 7, then 8 and 9, and `nextCursor` of the first page is the cursor of 7.
- **Given** `since=<time>` and `since` with `after`, **When** the owner holds notifications older and newer than the time, **Then** only those at or after it are returned in arrival order, `retentionGap` follows D7, and a `since` that is not an RFC 3339 time in UTC is the 422 `format` violation on `since`.
- **Given** a cursor of another owner, a forged one and one from expired keys, **When** the three are sent as `after`, **Then** each is the 410 problem with the type `/problems/cursor-unknown` and one text, the three bodies are equal byte for byte, and a malformed cursor is the 422 violation `format` on `after`.
- **Given** a list request with none of the new parameters, **When** it is answered, **Then** the items, the order, `nextCursor` and every status are those of #17 and the only additions are `resumeCursor` (the newest cursor of the owner read with the page, null for an owner with none), `retentionGap` false and `syncCursor` on each item.
- **Given** GraphQL `notifications(userId, cursor, limit, after, since)` with nullable `after` and `since`, **When** the same table of cases of the REST tests runs through it, **Then** items, `nextCursor`, `resumeCursor`, `retentionGap` and the refusals (`VALIDATION_FAILED`, `CURSOR_UNKNOWN`, `SERVICE_UNAVAILABLE`) are equal to the REST answers member by member, proved by one parity test over the shared table.
- **Given** the history disabled, **When** `after` is sent, **Then** the answer is the 503 problem of #17 after the input checks; `make.generate_openapi_spec` and `make.generate_graphql_spec` regenerate the snapshots and `make.openapi_diff` and `make.graphql_diff` report no breaking change.

**Depends on:** 2.4

### Story 3.2: The state digest, `ETag` and `304`

As a CRM frontend, I want a cheap "anything new?" check, so that I never re-download the list to find out that nothing changed.

**Acceptance Criteria:**

- **Given** `GET /api/notifications/state?userId=`, **When** it is called, **Then** it answers 200 with `etag`, `newestCursor`, `unread` and `lastChangeAt`, the header `ETag` equal to `etag`, and `Cache-Control: private, no-cache`; a missing or malformed `userId` is the 422 problem of the other routes and a disabled history the 503.
- **Given** the current tag in `If-None-Match`, **When** the state route and the list route are called, **Then** both answer 304 with no body and the `ETag` header; a stale tag, a garbage value, an empty value and a tag of another owner answer 200; a list of tags, a weak tag and `*` are matched by weak comparison; the parser is unit-tested on each of those inputs.
- **Given** a digest read, **When** a notification is stored, one is marked read, one is deleted, mark-all clears an unread and a notification expires or is trimmed, **Then** the next `ETag` differs in each case, and a replayed duplicate, a repeated mark and an empty mark-all leave it equal (integration test against the cluster).
- **Given** a list request whose `after` carries an epoch other than the owner's, **When** its `If-None-Match` equals the current tag, **Then** the answer is not 304 and is the 410 problem; a 304 never hides a refusal.
- **Given** the list route, **When** it answers 200, **Then** its `ETag` is the digest read by the same script call as its page, so the tag and the body agree even under concurrent writes (a test that stores between two reads).
- **Given** GraphQL `notificationState(userId, ifNoneMatch)`, **When** `ifNoneMatch` equals the current tag, differs, or is absent, **Then** `unchanged` is true, false and false, the other members equal the REST body, and the parity test of story 3.1 covers it.
- **Given** the CORS layer of `crates/service/src/http/origin.rs`, **When** a preflight asks for `if-none-match` and a response carries `ETag`, **Then** the header is allowed in the request and listed in `access-control-expose-headers`, and the existing origin tests still pass.
- **Given** the new route and query, **When** the snapshots are regenerated, **Then** the diffs are additive and `make.openapi_diff` and `make.graphql_diff` report no breaking change.

**Depends on:** 3.1

## Epic 4: Stream resume

### Story 4.1: The port and the catch-up feed

As the event stream, I want a feed in front of the subscription that replays the owner's missed notifications and then goes live, so that every transport can resume from a per-user cursor with one piece of logic.

**Acceptance Criteria:**

- **Given** `event-stream-domain`, **When** the port `OwnerNotifications` (`keeps`, `processed_up_to`, `replay`, `locate`), the opaque `CatchUpCursor` (grammar `^(0|n1\.[0-9a-f]{16}\.[0-9]{1,16})$`, no owner logic), `Replay` (`Unknown` or `Page` with the replayed events, `more`, `resume` and `retention_gap`), `ReplayedEvent` and `NotificationsError` are added, **Then** the port is dyn-compatible, its doc comment states the rules of D8 to D10, and `CatchUpCursor::parse` is tested on both sides of every bound.
- **Given** the feed over a fake `OwnerNotifications` and a fake `Subscription`, **When** the progress mark is below `P` and rises, **Then** nothing is written until `W >= P`, the replay then starts, and when `CATCH_UP_STORE_WAIT` passes first (paused time) the feed ends without a frame and counts `store_behind`; a store error ends it and counts `unavailable`.
- **Given** the replay of three pages with items whose Kafka ids are below, at and above `P`, **When** the feed writes them, **Then** it writes only ids at or below `P`, stops paging at the first id above `P`, writes the frames in arrival order with strictly increasing wire ids, and the `CatchUp` signal follows the last replayed frame with `retentionGap` and the resume cursor of the replay.
- **Given** a notification that the fake store inserts after the first replay page, **When** its Kafka id is above `P`, **Then** it is written once by the live phase with its cursor, and when it is at or below `P` it is written once by the replay; a frame at or below the floor is dropped and counted `floor_dropped`.
- **Given** a live event of a kept type whose scope names the stream's owner, **When** the mark reaches its wire id before `CATCH_UP_CURSOR_WAIT`, **Then** its frame is built for this connection with `"cursor":"<cursor>"` before the closing brace and the object stays valid compact JSON in the test; when the wait passes, or `locate` finds nothing or fails, the shared frame is written unchanged and `absent` or `timeout` is counted; an event of another type, another user or no user never waits.
- **Given** an unknown cursor, **When** the replay answers `Unknown`, **Then** the feed yields the `reset` signal and ends, and a feed without a cursor is not constructed (a stream without `notificationCursor` uses the subscription directly); the replayed frame carries `data` equal to the stored parameters and `occurredAt` with millisecond precision in UTC.
- **Given** the settings types `StoreWait` (100 ms to 30 s) and `CursorWait` (0 to 2 s, 0 reads once without waiting) of the feed, **When** they are built, **Then** both sides of each bound are tested and a value outside is a typed error that names the variable `CATCH_UP_STORE_WAIT` or `CATCH_UP_CURSOR_WAIT` and never the value.
- **Given** the fake of `OwnerNotifications` in `tests/support/src/catch_up`, **When** it is used by the feed tests, **Then** it can insert between pages, hold the mark back, fail and answer `Unknown`, and its own tests prove each switch.

**Depends on:** none

### Story 4.2: The adapter between the contexts, settings and metrics

As an operator, I want the stream to read the history store through the composition root, so that the two contexts stay apart and the waits are configurable.

**Acceptance Criteria:**

- **Given** `crates/service/src/catch_up.rs`, **When** it implements `OwnerNotifications` over `NotificationRepository`, `HistoryProgress` and the allow-list of `HISTORY_EVENT_TYPES`, **Then** `keeps` is true for exactly the stored types, `processed_up_to` reads the mark (a missing mark is 0), `replay` turns the history page into replayed events with the Kafka id as the wire id and drops notifications that have no id, `CursorUnknown` becomes `Replay::Unknown`, and each mapping is unit-tested without a cluster.
- **Given** `CATCH_UP_STORE_WAIT` (default `3s`, 100 ms to 30 s) and `CATCH_UP_CURSOR_WAIT` (default `250ms`, 0 to 2 s), **When** `serve` loads its settings, **Then** both sides of each bound are tested, an invalid value exits with status 2 naming the variable and never the value, `service check-config` validates them, and `docs/environment.md` has one row each.
- **Given** the metrics of D14, **When** they are registered with the history metrics, **Then** the names and the fixed label values appear in the exposition, a unit test asserts no label holds an owner, a cursor or a parameter, and the existing exposition tests pass.
- **Given** the cached mark, **When** 200 waiters ask while the mark is behind, **Then** the store is read at most once per 50 ms (paused time), and a read failure wakes the waiters with the error.
- **Given** `VALKEY_URLS` unset, **When** the node starts, **Then** no adapter is built, `serve` runs as before, and the catch-up state of the request is "disabled" for stories 4.3 and 4.4.
- **Given** the integration test over the real cluster and the consumer, **When** a record is produced and stored, **Then** `locate` returns the stored cursor and the mark reaches the Kafka id of the record within the refresh.

**Depends on:** 2.5, 3.1, 4.1

### Story 4.3: SSE and WebSocket resume

As a CRM frontend, I want to open the SSE or WebSocket stream with my notification cursor, so that I receive what I missed and then the live notifications, each once.

**Acceptance Criteria:**

- **Given** `GET /api/events/stream` and `GET /api/events/ws`, **When** `notificationCursor` is present, **Then** the checks run as in "Answers before a stream opens" (types, scope, the Kafka cursor carriers, then `notificationCursor`): a malformed value is the 422 violation `format` on `notificationCursor`, a missing `userId` the violation `required` on `userId`, the value `0` and a well-formed cursor are accepted, and a request without the parameter takes the old path with no change.
- **Given** the history disabled, **When** a request names `notificationCursor`, **Then** it is the 503 problem `the notification catch-up is unavailable` before the stream opens.
- **Given** an owner who holds notifications 1 to 5 with the cursor of 5 and 4 more stored, **When** the stream opens with that cursor, **Then** it writes exactly 6 to 9 in order with their cursors and their Kafka ids as the SSE `id` and the WebSocket `id`, then the `CatchUp` signal with status `live`, then live events; it writes none of 1 to 5.
- **Given** a notification produced while the replay runs, **When** it falls below, at or above `P`, **Then** the client receives it exactly once in each case (an integration test with a store that inserts between pages and a run on the real cluster with brokers).
- **Given** an unknown cursor, **When** the stream opens, **Then** SSE writes `event: CatchUp` with `{"status":"reset"}` and ends, WebSocket writes `{"catchUp":{"status":"reset"}}` and closes with 1000, and no frame of an owner is written.
- **Given** a consumer that is behind for longer than `CATCH_UP_STORE_WAIT` and a store that is down, **When** the stream opens, **Then** SSE ends without a frame and WebSocket closes with 1011, a plain stream on the same node still delivers, and `GET /api/health` is ready.
- **Given** a catch-up stream and a plain stream of the same owner, **When** a live notification is produced, **Then** the plain stream's frame is byte for byte what #16 writes and the catch-up stream's frame is the same with the `cursor` member; the stream counts as one subscriber and takes no replay permit.
- **Given** the contract snapshots, **When** the parameter is added to both routes, **Then** both snapshots are regenerated and `make.openapi_diff` reports no breaking change.

**Depends on:** 4.2

### Story 4.4: GraphQL subscription resume

As a CRM frontend, I want the GraphQL subscription `events` to resume from my notification cursor like the other transports, so that every transport behaves the same.

**Acceptance Criteria:**

- **Given** the subscription `events`, **When** the nullable argument `notificationCursor` is declared and sent, **Then** it is validated after the types, the scope and the cursor of the stream, a malformed value or a missing `userId` is the `VALIDATION_FAILED` error result of an accepted stream with no subscriber registered, and an absent argument takes the old path.
- **Given** the table of cases of story 4.3 (exactly the missed notifications once, the boundary at `P`, a notification created during the replay), **When** it runs through the GraphQL subscription over SSE, **Then** the events and their `cursor` members equal those of the SSE route, and the event objects are the same compact objects.
- **Given** an unknown cursor, **When** the subscription starts, **Then** it yields one error result with the code `CURSOR_UNKNOWN` and the text of the 410 problem, then `complete`; a consumer that is behind or a store that is down ends the response without `complete`, as a failed replay does.
- **Given** the history disabled, **When** the argument is sent, **Then** the error result is `SERVICE_UNAVAILABLE` with the text of the 503 problem.
- **Given** the schema, **When** the argument is added, **Then** the GraphQL snapshot is regenerated and `make.graphql_diff` reports no breaking change.

**Depends on:** 4.3

## Epic 5: Proof and documentation

### Story 5.1: End-to-end scenarios against the cluster

As a reviewer, I want the acceptance criteria shown through HTTP, SSE and GraphQL against the real cluster and brokers, so that the issue is proven end to end.

**Acceptance Criteria:**

- **Given** `features/notification_catch_up.feature` and the steps of `tests/e2e`, **When** notifications 1 to 5 are produced and read, 4 more are produced while the client is away, and the client calls `after` with the cursor of 5 on each of two nodes, **Then** it receives exactly 6 to 9 once, oldest first (AC1).
- **Given** a stream opened with that cursor, **When** a notification is produced while the replay runs, **Then** the client sees each of 6 to 10 exactly once (AC2).
- **Given** `since` with a time before the stream's memory window and notifications older than `EVENT_WINDOW_MAX_EVENTS` events, **When** the client calls it, **Then** every stored notification at or after the time is returned (AC3).
- **Given** another user's cursor and a forged one, **When** they are sent as `after`, **Then** both give the 410 problem with equal bodies, and on a stream both give the `reset` signal (AC4).
- **Given** the state route, **When** the current `ETag` is sent, **Then** the answer is 304 with no body, and after a new notification, a mark and a delete the next `ETag` differs (AC5).
- **Given** a node with `HISTORY_CAP=10` and a client whose cursor lies below what the cap kept, **When** it calls `after`, **Then** the answer has `retentionGap` true and lists what remains, and `since` older than `HISTORY_TTL` has it true (AC6).
- **Given** the same cursor and the same time, **When** REST and GraphQL are called, **Then** the two answers are equal (AC7); a late notification whose `occurredAt` is older than one the client holds is returned by the next `after`.
- **Given** owners whose slots lie on different masters, **When** the scenarios run for each, **Then** all pass.

**Depends on:** 3.2, 4.4

### Story 5.2: The smoke load scenario measures the new operations

As an operator, I want the catch-up operations measured under the smoke budget, so that a regression of their latency fails the load job.

**Acceptance Criteria:**

- **Given** `tests/Load/scripts/history.js`, **When** the operations `rest_catch_up`, `rest_state`, `rest_state_not_modified`, `gql_catch_up` and `gql_state` are added to its list with their own `op` tags, **Then** each has the p99 threshold of the profile (the budget in `tests/Load/config.json.dist` is read, never changed) and the correctness threshold of the others, and the script lints (`make.ci_static_analysis` load-script lint).
- **Given** the read owner, **When** an iteration runs, **Then** it reads the state, repeats the call with `If-None-Match` and expects 304 with an empty body, calls `after` with the cursor of the last read page and expects the pages of the cursor, and the same through GraphQL, with checks tagged per operation.
- **Given** the stack of `make.smoke_load_tests`, **When** it runs, **Then** every new operation passes its threshold and no protected threshold file changes.

**Depends on:** 3.2

### Story 5.3: Documentation, model and guidance

As a reader, I want the feature documented as built, so that a client author can implement the algorithm and an operator can run it.

**Acceptance Criteria:**

- **Given** `docs/streaming-protocol.md`, **When** the section "Catching up a notification client" is added with the algorithm, **Then** it states: store the last `resumeCursor` or `cursor`; on reconnect call `after` or open the stream with `notificationCursor`; with no cursor use `since`, or list once and take `resumeCursor` of the first page; on `410` or `retentionGap` list from scratch; check the digest with `If-None-Match` before a list; close and recreate a browser `EventSource` with the newest cursor instead of relying on its automatic reconnect; the rows for `notificationCursor` in "Opening a stream" and "Answers before a stream opens"; the `cursor` member, the `CatchUp` signal and the frame shape of a replay (stored parameters only).
- **Given** `docs/notification-history.md`, **When** it is revised, **Then** it describes the two orders and late events, the cursor, the retention signal, the digest, the new keys, the progress mark and what degrades when the consumer is behind, with a worked example of AC1.
- **Given** `docs/environment.md`, `docs/operations.md` (the consumer behind, the store down, the wait settings, sizing), `docs/architecture.md`, `docs/requests.http` (the new requests), `README.md` and the ADR index, **When** they are updated, **Then** `make.docs_check` passes and every new variable and metric is named.
- **Given** `workspace.dsl`, **When** the relationship "reads the owner's notifications for the catch-up of a stream" from the composition root to the Valkey Cluster and the port are added, **Then** `make.validate_architecture_model` passes.
- **Given** the repository guidance (`CLAUDE.md`, `AGENTS.md`) and the two history skills edited in #17, **When** a sentence names the cursor, the digest or the stream parameter, **Then** it is correct and `make.docs_check` passes; a sentence that says clients resume only with `Last-Event-ID` is corrected.

**Depends on:** 3.2, 4.4

## Epic 6: Verification

### Story 6.1: Serialized verify step

As the maintainer, I want the whole tree verified once, so that the change is proven as one.

**Acceptance Criteria:**

- **Given** every other story is done, **When** the DB-backed targets run one at a time (`make.integration_tests`, `make.tests_with_coverage`, `make.e2e_tests`) with the Valkey clusters and the brokers, **Then** each passes with 100 % line and function coverage, and `make.setup_test_db` and `make.sqlx_prepare` are reported as not available.
- **Given** the whole-tree gates, **When** `make.ci_static_analysis`, `make.ci_contracts`, `make.ci_mutation`, `make.validate_configuration` and `make.smoke_load_tests` run, **Then** all pass, `make.mutation_tests_diff` names no surviving mutant and both contract diffs report no unapproved breaking change.
- **Given** the protected list, **When** the closing check runs against `main`, **Then** no protected file changed, `Cargo.toml` differs only by the feature `v4` of `uuid`, and a fault found here is fixed by a `fix(#18)` commit in the files of the owning story.

**Depends on:** 5.1, 5.2, 5.3
