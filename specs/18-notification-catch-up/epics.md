---
stepsCompleted: [autonomous-create-epics-stories, autonomous-revise-epics-review, autonomous-revise-epics-review-2, autonomous-revise-epics-review-3]
inputDocuments:
  - https://github.com/VilnaCRM-Org/notification-service/issues/18
  - specs/18-notification-catch-up/prd.md
  - specs/18-notification-catch-up/architecture.md
date: 2026-12-05
author: bmad-autonomous-planning (create-epics-stories stage, plan iteration 4)
---

# Epics and Stories: per-user notification catch-up (issue #18)

This file cuts `architecture.md` into stories and adds no component. `FR-<n>` and `NFR-<n>` are the requirements of `prd.md`; `D<n>` are the decisions of `architecture.md`. The stories build on the merged #17 history (commit 8bdadf6): the Valkey store, its scripts, the REST and GraphQL operations, the consumer group and the streams stay as built unless a story changes them.

**How the stories run.** A story is ready when the stories of its `Depends on` line are done. Stories that share a wave run only the DB-free targets of `## Constraints` part (b). A serialized verify step after each wave runs `make.integration_tests`, `make.tests_with_coverage` and `make.e2e_tests`, which start the Valkey Cluster and the brokers through `ensure-deps`; `make.setup_test_db` and `make.sqlx_prepare` read `not available: capability absent` and are skipped and reported. Each story is committed on its own through the hooks as `<type>(#18): story N.M <title>`. Each story is sized for one session of a Sonnet agent: it names the files it owns, its tests and its gates.

**Rules for every story.**

- Every story carries its own tests to the repository bar: 100 % line and function coverage of its code, both sides of every bound, every error branch asserted, every awaited call of a test inside `tokio::time::timeout`, paused tokio time wherever a timer is involved. A port method is added in the story that implements it, with its fake, its adapter and their tests; no story leaves a stub behind.
- No `#[allow]`, `#[mutants::skip]`, `#[coverage(off)]`, coverage or mutation exclusion, lowered bar or protected edit. No story edits `architecture.toml`, `deny.toml`, `tests/CLI/bats/`, `.claude/settings.json`, `.config/nextest.toml`, `tests/Load/utils/thresholdsBuilder.js` or a budget of `tests/Load/config.json.dist`; if a gate seems to need it, the story stops with an escalation that names the line.
- Tests against Valkey use a fresh random owner each and never flush or scan the cluster. A test that needs the clock uses the `Clock` port; a test that needs a random epoch passes a fixed one.
- A story that changes a route, a GraphQL type or a description regenerates both contract snapshots in its own commit (`make.generate_openapi_spec`, `make.generate_graphql_spec`) and runs `make.openapi_diff` and `make.graphql_diff`, which must report no unapproved breaking change.
- A story that changes `workspace.dsl` keeps `make.validate_architecture_model` passing. A file that the template sync would restore and a story edits stays on `.templatesyncignore`.
- A story never logs, labels or returns a cursor, an epoch, an ETag, an owner id or a parameter value outside the answer to its owner (NFR-4).

**Waves.**

| Wave | Stories |
| --- | --- |
| 1 | 1.1, 2.1, 2.10, 4.1, 4.2 |
| 2 | 2.2 |
| 3 | 2.3, 2.8, 4.3 |
| 4 | 2.4, 2.9 |
| 5 | 2.5 |
| 6 | 2.6 |
| 7 | 2.7, 4.4 |
| 8 | 3.1, 4.5 |
| 9 | 3.2, 4.6 |
| 10 | 5.1, 5.2, 5.3 |
| 11 | 6.1 |

> Assumption: wave 1 stories touch disjoint files (1.1 the ADR files; 2.1 the history domain value objects; 2.10 the matcher in `shared-domain`; 4.1 the event-stream domain port and `tests/support/src/catch_up`; 4.2 the event-stream subscription and settings). Wave 2: 2.2 owns the history domain and application source and the group source. Wave 3: 4.3 owns the feed, 2.3 owns `script.rs`, `key.rs` and `repository.rs`, 2.8 owns a new `progress.rs` and its port. Wave 4: 2.4 continues `script.rs` after 2.3, 2.9 owns `consume.rs` and the history supervisor of the service. Wave 7: 2.7 owns the digest code, 4.4 owns `crates/service/src/catch_up.rs`, settings and metrics wiring. Wave 8: 3.1 owns the history application REST and GraphQL files, 4.5 owns the SSE and WebSocket files of the event stream. Wave 9: 3.2 owns the state route, the ETag code and `crates/service/src/http/origin.rs`, 4.6 owns the GraphQL subscription. Wave 10: 5.1 owns `features/` and `tests/e2e`, 5.2 `tests/Load`, 5.3 `docs/`, `workspace.dsl` and the guidance files. Where two stories of one wave need the same file, the lower id owns it and the other waits for it; two stories of one wave that both change a contract regenerate the snapshots after the other's commit has landed, never by hand-merging.

## Epic 1: Decision

### Story 1.1: ADR 0031 records the arrival cursor

As a maintainer, I want the catch-up decisions recorded, so that reviewers know why the cursor is in arrival order, how it is checked, and what the stream boundary and the single partition mean for it.

**Acceptance Criteria:**

- **Given** the next free number is 0031, **When** `docs/adr/0031-notification-catch-up-uses-an-arrival-cursor.md` is written, **Then** it states D1 (two orders, late events), D2 (the Kafka id as the arrival key, why it is strictly increasing per owner and survives a failover, the out-of-order guard), D4 (epoch, validation against the owner's keys, one 409 text, no secret, no token check), D7 (the retention floor), D8 (replay up to `min(W, P)` then the resumed subscription), D9 (the progress mark) D12 (the digest on the state route only), the rule for notifications without a key (never returned by a cursor, a gap while they live) and the status `behind` (a store that is behind is not an unknown cursor), with the alternatives rejected: a cursor in score space (loses late events), a counter in the ingest script (needs a clock floor against a failover and a store lookup for every live frame), a signed cursor (needs a secret to rotate), a dedupe set on the stream (needs the consumer's progress anyway) and a `304` on the list route (its page depends on parameters the digest does not cover).
- **Given** ADR 0015 and ADR 0029, **When** the ADR is read, **Then** it states that the cursor, the boundary `P` of the stream and the progress mark `W` are positions in one log and depend on the single partition guard of ADR 0015, and what ADR 0029 would have to do: key the producer by `userId` so one owner stays on one partition, carry the partition in the cursor, and make the progress mark and the boundary vectors of one position per partition.
- **Given** ADR 0025 and ADR 0030, **When** the ADR is read, **Then** it says that it amends ADR 0025 with the opt-in parameter `notificationCursor` and ADR 0030 with the keys `s`, `k` and `n` and the progress key, and that the trust model of ADR 0025 is unchanged (the gateway authorizes, the service filters).
- **Given** `docs/adr/README.md`, **When** the row for 0031 is added and the rows of 0025 and 0030 name the amendment, **Then** `make.docs_check` passes and no link is broken.

**Depends on:** none

## Epic 2: The arrival cursor in the store

### Story 2.1: The cursor value objects

As the history, I want the cursor types and their grammar, so that every later story builds on one checked model.

**Acceptance Criteria:**

- **Given** `history-domain`, **When** `Epoch` (a `u64` shown as 16 lower-case hex digits), `SyncCursor` (epoch and key, text `n1.<epoch>.<key>`) and `CatchUpStart` (`Origin` or `After(SyncCursor)`) are added, **Then** `SyncCursor::parse` accepts exactly the grammar `^(0|n1\.[0-9a-f]{16}\.[0-9]{1,16})$` (`0` is `Origin`), refuses upper-case hex, 15 and 17 hex digits, a missing part, a key of 17 digits or at 2^53, a sign, a blank and the empty text, and `Display` round-trips every accepted value, proved by unit tests on both sides of each bound and a property test.
- **Given** `InvalidValue`, **When** the cases `AfterCursor`, `Since` and `CursorConflict` are added with fixed texts and the field names `after`, `since` and the later of the two, **Then** `field()` and `Display` are tested and no text holds a value.
- **Given** `Epoch::random` over a source of bytes that the adapter supplies, **When** it is built from fixed bytes, **Then** it is deterministic in tests and never zero.

**Depends on:** none

### Story 2.2: Kafka id and project on the notification, position of the consumer

As the history, I want each notification to carry the Kafka id and the `projectId` of its record and the consumer to know how far it committed, so that later stories can store them and report progress.

**Acceptance Criteria:**

- **Given** `SourceRecord`, **When** it carries the offset of its record and the group source fills it, **Then** a unit test over fake fetches shows the offsets of a batch in order, and `Debug` still shows the size only.
- **Given** `EventSource`, **When** `position()` is added with the definition "the committed offset while a polled batch is not yet committed; after a poll that returned no records and left no batch pending, the consumer position, which passes markers and aborted records; it never exceeds the end of the last committed batch while a batch is pending", **Then** the group source answers it from its progress record and the cases are tested without a broker: an uncommitted batch does not move it, an empty poll that passed markers moves it to the tail, a commit moves it to the end of the batch, it never exceeds the end of the last committed batch while a batch is pending, and a failed session keeps the last known value.
- **Given** `Notification`, **When** it gains `event_id` (the Kafka id, `offset + 1`, optional) and `project_id` (the optional `projectId` of the envelope, under the scope id grammar), set by the envelope reader from the record and its offset, **Then** the store use case passes both to the repository unchanged, a replay of a batch keeps the first values, and `Debug` of a notification still shows no owner, no project and no parameter.
- **Given** the envelope reader of the history, **When** an envelope has a valid `projectId`, none, or an invalid one, **Then** the notification carries it, carries none, or the record is skipped as invalid exactly as the existing scope rule of the reader says, each case a test.

**Depends on:** 2.1

### Story 2.3: Keys, epoch and ingest of the arrival index

As the history, I want the ingest to keep the arrival index, the project metadata and the epoch on the owner's one slot, so that every later read is a single script call.

**Acceptance Criteria:**

- **Given** the keys, **When** `OwnerKeys` returns seven keys (`z`, `b`, `u`, `w`, `s`, `k`, `n`) and every script takes them in `KEYS` with the epoch candidate in `ARGV`, **Then** all seven hash to one slot (tested with `CLUSTER KEYSLOT`), every key a script creates gets a `PEXPIRE` (the six like #17, `n` max(7 days, `HISTORY_TTL` + 1 day)), and the `CROSSSLOT` proof test of #17 passes over seven keys with its failing control kept.
- **Given** the body of a notification, **When** the ingest stores it, **Then** the body is codec version 1 byte for byte as before (a test compares it with the #17 encoding), the key of the record goes to `s` as the score, the `projectId` goes to `k` only when there is one, and `h` of `n` becomes the highest key stored.
- **Given** an ingest of one owner, **When** notifications are stored, **Then** a duplicate, an expired and an over-cap notification change neither `s` nor `h`, the first ingest creates the epoch from `ARGV`, the same batch replayed changes nothing, and `r` rises by one for an ingest that stored something.
- **Given** two tasks that ingest for one owner at the same time through two seeds with increasing keys, **When** 200 notifications are stored, **Then** `s` holds 200 distinct scores in the order of the stored calls.
- **Given** `n` expired while `s` is alive, **When** any script runs, **Then** a new epoch is created, a cursor of the old epoch is unknown (asserted through the port in story 2.6), and the prelude sets `f = max(f, h)` when `s` does not exist while `h` does.

**Depends on:** 2.1, 2.2

### Story 2.4: Floor and revision on every removal and change

As the history, I want the prune, the trim, the mark and the delete to keep the floor and the revision, so that retention and the digest are exact.

**Acceptance Criteria:**

- **Given** the cap trim, the TTL prune and a tombstone, **When** each removes a notification, **Then** `s` and `k` lose the id, `f` becomes the highest removed key of a live notification, `r` rises by one for each removal of a live entry, a read one included, and removing a tombstone leaves `f` and `r` as they were; a notification trimmed in its own call is `OverCap` and changes nothing in `s`.
- **Given** a read notification whose key is at or below `f`, **When** it expires, **Then** `r` rises and the digest read by the later story 2.7 changes (asserted here on `n` directly).
- **Given** a mark that flips a notification, a mark-all that clears at least one, a delete that matches and an ingest that stores, **When** each runs, **Then** `r` rises by one; a repeated mark, an empty mark-all and a duplicate leave `r` as it was.
- **Given** the other keys expired while `n` is alive, **When** any script runs, **Then** the page, count and mark results of #17 are unchanged.

**Depends on:** 2.3

### Story 2.5: Reconcile, notifications without a key and the out-of-order guard

As an operator of a rolling deploy, I want every script to reconcile the index with the sorted set and to guard the order of keys, so that old and new pods can run side by side and an overlapping consumer cannot hide a notification.

**Acceptance Criteria:**

- **Given** keys written by the unchanged #17 scripts (`z`, `b`, `u`, `w`, no `s`, `k` or `n`), **When** any script runs, **Then** the epoch is created, the members of `z` are added to `s` with score 0 (notifications without a key), the results of #17 are unchanged, and a fixture test uses the real #17 script text.
- **Given** the epoch exists, **When** the #17 ingest script adds a member to `z`, **Then** the next script call adds it to `s` with score 0 and raises `r` by one, and `f` and `h` stay as they were.
- **Given** the epoch exists, **When** the #17 prune or trim removes a member of `z`, **Then** the next call removes it from `s` and `k`, raises `f` to its key (a member with score 0 raises `r` only) and `r` by one; a swap (one member removed and one added) of equal cardinality is reconciled as both.
- **Given** keys mutated by the #17 scripts after the epoch exists, **When** a script of this change reads them, **Then** every case above yields a consistent page, count and digest, an old pod's `mark` and `delete` (which touch `u` and `b` only) change nothing the reconcile needs, and an old pod that trims a tombstone gives a conservative gap (the test asserts it and the documentation of 5.3 names it).
- **Given** the ingest of a key below `h` for an owner (an overlapping consumer), **When** it stores the notification, **Then** it is stored and listed, `f` becomes `h + 1`, `r` rises by one, and `after` with any cursor at or below `h` reports `retentionGap`; a key above `h` raises neither.
- **Given** the reconcile on an owner at the cap, **When** a script runs, **Then** it compares at most the cap of members of each set, and its cost is measured by story 5.2 on an owner at the cap; no setting is added.

**Depends on:** 2.4

### Story 2.6: Catch-up read: `after`, `since` and the retention gap

As the history, I want one script and one port method that read the owner's notifications after a cursor, so that REST, GraphQL and the stream share one answer.

**Acceptance Criteria:**

- **Given** the port method `catch_up(owner, start, since, limit, ensure_epoch) -> CatchUpOutcome` (`Page` with the items oldest first, each with its key and stored `projectId`, `more`, `retention_gap`, the epoch, or `CursorUnknown`), **When** it is implemented by the script, the repository and the in-memory fake together, **Then** the doc comment of the port states the rules (arrival order, tombstones skipped, a notification without a key never returned, another epoch is unknown, `f` is the highest removed live key), and every existing call site compiles.
- **Given** a catch-up from the origin and from a known cursor, **When** the owner holds 100 notifications with tombstones among them and `limit=7`, **Then** the pages are oldest key first, each live notification with a key appears once across pages, `more` is true on every page but the last, and the walk is one script call per page.
- **Given** an owner that holds notifications without a key, **When** `catch_up` runs from the origin or from a cursor, **Then** none of them is returned and `retention_gap` is true; once they have aged out or been deleted it is false again; `since` without `after` lists them first on its first page and its continuation does not, with `retention_gap` true.
- **Given** the cursor of another owner, a forged epoch and a cursor of an old epoch after the owner's `n` expired and was written again, **When** `catch_up` runs, **Then** each is `CursorUnknown`, the returned values are identical for the cases, a key above `h` with the right epoch is accepted and returns what is stored after it, and `ensure_epoch` creates the epoch of an owner with none and returns it.
- **Given** `since`, **When** it is combined with the origin, with a cursor and with an empty result, **Then** only notifications with `occurredAt` at or after it are returned in arrival order, one older than the memory window of the stream is included, a time in the future gives an empty page, and the continuation with the same `since` and the last cursor is exact.
- **Given** a late event (its `occurredAt` older than a notification already stored), **When** it is stored after a client read up to the newer one, **Then** `catch_up` after that client's cursor returns it, and `list` still shows it in score order.
- **Given** the retention, **When** the cap, the TTL and a cursor interact, **Then** `retention_gap` is true when `f` is above the cursor, false at the origin when nothing without a key lives, false when only tombstones were removed, and with `since` also true when `since` is older than the TTL cutoff or at or below the trim watermark, each case a test.

**Depends on:** 2.5

### Story 2.7: The digest and the snapshot cursor of the list

As the history, I want the digest and the newest cursor read in one script call with the page, so that the state route and the list agree.

**Acceptance Criteria:**

- **Given** the port method `digest(owner) -> Digest` (epoch, `h`, `f`, `r`, unread) and `list` returning a `Listing` of its rows and the newest cursor read in the same call, **When** they are implemented by the scripts, the repository and the fake together, **Then** every call site compiles, the digest of an owner with no epoch is the all-zero digest, and the newest cursor is null for such an owner.
- **Given** a store, a mark, a delete, a mark-all, an expiry of a read notification whose key is at or below `f`, a trim and a reconcile removal or addition, **When** `digest` runs after each, **Then** it differs from the digest before in every case (the expiry of the read item is the case that a digest built from the unread count and `f` alone would miss), and equals it after a duplicate, a repeated mark and an empty mark-all.
- **Given** a list page and a store that runs between two reads, **When** the page is read, **Then** its newest cursor equals the one the digest of the same moment reports (one script call).
- **Given** the cluster, **When** the digest and the page run for an owner, **Then** each is one round trip on one slot.

**Depends on:** 2.6

### Story 2.8: The progress mark in Valkey

As the history, I want the consumer's committed position stored where every node can read it, so that a stream can tell what the store has seen.

**Acceptance Criteria:**

- **Given** the port `HistoryProgress` (`record(up_to)` and `processed() -> Option<u64>`), **When** `ValkeyProgress` implements it with the key `nh:{progress:<group>}` and a script that keeps the maximum, **Then** `record` of 10, 7 and 12 reads back 12, the key expires after three times the refresh, a missing key reads none, an unreachable cluster is `Unavailable` within the command timeout, no command touches another key, and two groups never share a key.
- **Given** `HISTORY_PROGRESS_REFRESH` (default `1s`, 100 ms to 10 s), **When** the setting is loaded, **Then** both sides of each bound are tested, a value outside is an invalid configuration naming the variable, `service check-config` validates it, and `docs/environment.md` has its row.
- **Given** the in-memory fake of the port, **When** it is used by other stories, **Then** it keeps the maximum, can be held back, and can fail, each proved by its own tests.

**Depends on:** 2.2

### Story 2.9: The consumer records its progress

As an operator, I want the consumer to publish how far it committed, so that streams can tell when the store has seen everything their node has read.

**Acceptance Criteria:**

- **Given** the consumer round, **When** a round ends, also one whose poll was empty, **Then** `HistoryProgress::record` is called with `EventSource::position()` alone (no maximum with another value) after the commit and never before it, a failed store or commit records nothing, and a failed `record` never fails the round or the commit (a counted warning with a fixed text).
- **Given** rounds that follow each other faster than 100 ms, **When** paused time advances, **Then** at most one write is made per 100 ms, the last value wins, and an unchanged value is rewritten once per `HISTORY_PROGRESS_REFRESH`.
- **Given** the supervisor of the history, **When** the consumer is restarted after a death, **Then** it records its position again at its first round, and the paused-time test of the supervisor still passes.
- **Given** the krafka client and the test producer, **When** the story starts, **Then** it first verifies that a transactional producer can be built against the real brokers; if it cannot, the story stops with an escalation that names what is missing and does not fall back to fakes for the marker test.
- **Given** the real brokers and a transactional producer, **When** a transaction is committed and then aborted so that the last offsets of the topic are markers and an aborted record, and the consumer is idle, **Then** the recorded mark reaches the position the tail reports, and the commit message of the story records what the krafka client reports for the position past a marker.

**Depends on:** 2.8, 2.2

### Story 2.10: The view matcher

As the event stream and the history, I want one matcher of the view, so that a replay and a REST catch-up select exactly what live delivery would have.

**Acceptance Criteria:**

- **Given** the pure function `matches(view, event_type, event_project)` in `shared-domain`, **When** it is tested on one table, **Then** exactly the cases the scope table of `docs/streaming-protocol.md` delivers live are selected: another type is dropped; an event stored with a `projectId` is selected for a view with the same `projectId` and dropped for a user-only view and for another project; an event with no `projectId` is selected for every view of the owner, with or without a project; a view with no `types` selects nothing for a WebSocket and every type for REST; a view `all` (REST and GraphQL with neither `projectId` nor `withoutProject`) selects every stored notification of the view's types, project-scoped ones included, and a stream's view is never `all`; one test per row.
- **Given** `make.architecture`, **When** the matcher is placed in `shared-domain`, which `event-stream-domain` and `history-application` already depend on, **Then** no edge is added that `architecture.toml` forbids; if the check refuses an edge, the story moves a tested copy of the matcher into the history application, tested on the same table in `tests/support`, and never edits `architecture.toml`.

**Depends on:** none

## Epic 3: REST and GraphQL

### Story 3.1: `after` and `since` on the list, with the cursor to store

As a CRM frontend, I want to ask for the notifications after my cursor or after a time, so that I get exactly what I missed and the cursor to store.

**Acceptance Criteria:**

- **Given** the use case `CatchUpNotifications` over the store, **When** `GET /api/notifications` receives `after`, `since` or both, **Then** the checks run in the order of D6 (the query string 400, one violation on the first faulty of `userId`, `cursor`, `limit`, `after`, `since`, `types`, `projectId`, `withoutProject`, then `conflict` on the later of `after` and `since` when `cursor` is present, then the store 503 and 409), and each violation never echoes a value.
- **Given** a client that holds notifications 1 to 5 with the cursor of 5 and 4 more were stored by any node, **When** it calls `after=<cursor of 5>`, **Then** the answer holds exactly 6 to 9 oldest first with `resumeCursor` the cursor of 9, `nextCursor` null and `retentionGap` false; with `limit=2` the pages are 6 and 7, then 8 and 9, and `nextCursor` of the first page is the cursor of 7.
- **Given** `since=<time>` and `since` with `after`, **When** the owner holds notifications older and newer than the time, **Then** only those at or after it are returned in arrival order, `retentionGap` follows D7, and a `since` that is not an RFC 3339 time in UTC is the 422 `format` violation on `since`.
- **Given** a cursor of another owner, a forged one and one from expired keys, **When** the three are sent as `after`, **Then** each is the 409 problem (changed to 409 per user decision 2026-12-06 (Schemathesis); Schemathesis flags a 410 as a rejected schema-valid request) with the type `/problems/cursor-unknown` and one text, the three bodies are equal byte for byte, and a malformed cursor is the 422 violation `format` on `after`.
- **Given** `types` and `projectId` in catch-up mode, **When** the owner holds notifications of several types and projects, **Then** the answer holds exactly those the matcher of story 2.10 selects for that view (one test per row of its table), absent `types` means every stored type, absent `projectId` means every project (the view `all`), `withoutProject=true` selects the user-only view of a stream without `projectId`, `projectId` together with `withoutProject` is the 409 violation `conflict`, `types`, `projectId` or `withoutProject` without `after` or `since` is the 409 violation `conflict` (409 instead of 422: changed to 409 per user decision 2026-12-06 (Schemathesis); the problem body is unchanged, its title is `Conflict`), a malformed value is the 422 violation `format`, and a page that filters out a whole chunk returns `resumeCursor` equal to the cursor of the last examined item and continues from it; `since` with neither parameter returns project-scoped notifications, and `withoutProject=true` reproduces the view of the stream.
- **Given** the cursor of a notification delivered by a stream of a view, **When** it is used as `after` with the same view on REST and on GraphQL, **Then** the answer is exactly the matching notifications not yet seen, and the two transports are equal (the parity table gains these cases).
- **Given** a list request with none of the new parameters, **When** it is answered, **Then** the items, the order, `nextCursor` and every status are those of #17 and the only additions are `resumeCursor`, `retentionGap` false and `syncCursor` on each item that has a key; the list answer carries no `ETag` header and ignores `If-None-Match`.
- **Given** GraphQL `notifications(userId, cursor, limit, after, since, types, projectId, withoutProject)` with nullable `after`, `since`, `types`, `projectId` and `withoutProject`, **When** the same table of cases of the REST tests runs through it, **Then** items, `nextCursor`, `resumeCursor`, `retentionGap` and the refusals (`VALIDATION_FAILED`, `CURSOR_UNKNOWN`, `SERVICE_UNAVAILABLE`) are equal to the REST answers member by member, proved by one parity test over the shared table.
- **Given** the history disabled, **When** `after` is sent, **Then** the answer is the 503 problem of #17 after the input checks; the snapshots are regenerated and `make.openapi_diff` and `make.graphql_diff` report no breaking change.

**Depends on:** 2.6, 2.7, 2.10

### Story 3.2: The state route, the digest `ETag` and `304`

As a CRM frontend, I want a cheap "anything new?" check, so that I never re-download the list to find out that nothing changed.

**Acceptance Criteria:**

- **Given** `GET /api/notifications/state?userId=`, **When** it is called, **Then** it answers 200 with `etag`, `newestCursor` and `unread`, the header `ETag` equal to `etag`, and `Cache-Control: private, no-cache`; a missing or malformed `userId` is the 422 problem of the other routes and a disabled history the 503.
- **Given** the current tag in `If-None-Match`, **When** the state route is called, **Then** it answers 304 with no body and the `ETag` header; a stale tag, a garbage value, an empty value and a tag of another owner answer 200; a list of tags, a weak tag and `*` are matched by weak comparison; the parser is unit-tested on each of those inputs.
- **Given** a digest read, **When** a notification is stored, one is marked read, one is deleted, mark-all clears an unread, a read notification at or below the floor expires, and a notification is trimmed, **Then** the next `ETag` differs in each case, and a replayed duplicate, a repeated mark and an empty mark-all leave it equal (integration test against the cluster).
- **Given** GraphQL `notificationState(userId, ifNoneMatch)`, **When** `ifNoneMatch` equals the current tag, differs, or is absent, **Then** `unchanged` is true, false and false, the other members equal the REST body, and the parity test of story 3.1 covers it.
- **Given** the CORS layer of `crates/service/src/http/origin.rs`, **When** a preflight asks for `if-none-match` and a response carries `ETag`, **Then** the header is allowed in the request and listed in `access-control-expose-headers`, and the existing origin tests still pass.
- **Given** logs and metrics, **When** the state route runs, **Then** no log entry holds an ETag and the snapshots are regenerated with additive diffs only.

**Depends on:** 3.1

## Epic 4: Stream resume

### Story 4.1: The port and the cursor

As the event stream, I want a port to the owner's stored notifications and an opaque cursor, so that a replay can read the store without the stream importing the history.

**Acceptance Criteria:**

- **Given** `event-stream-domain`, **When** the port `OwnerNotifications` (`keeps`, `processed_up_to`, `replay`), the opaque `CatchUpCursor` (grammar `^(0|n1\.[0-9a-f]{16}\.[0-9]{1,16})$`, no owner logic), `Replay` (`Unknown` or `Page` with the replayed events, `more`, `retention_gap` and the epoch), `ReplayedEvent` (wire id, envelope id, type, `occurredAt`, parameters, optional `projectId`, cursor) and `NotificationsError` are added, **Then** the port is dyn-compatible, its doc comment states the rules of D8 to D11 (a missing mark is behind, a notification without a key is never replayed), and `CatchUpCursor::parse` is tested on both sides of every bound.
- **Given** the fake of `OwnerNotifications` in `tests/support/src/catch_up`, **When** it is used by the feed tests, **Then** it can insert between pages, hold the mark back, leave it missing, fail and answer `Unknown`, and its own tests prove each switch.

**Depends on:** none

### Story 4.2: `Subscription::rewind` and the store wait

As the event stream, I want to move a registered subscription to a chosen resume point and to bound the wait for the store, so that the feed can resume live delivery from the right point.

**Acceptance Criteria:**

- **Given** `Subscription::rewind(cursor)`, **When** it is called with a cursor at or below the hub position, **Then** the floor becomes the cursor and the next step resumes through the existing path (window, then Kafka under the permits, then the queue), and the existing tests of floors and strictly increasing ids pass unchanged.
- **Given** a cursor that needs Kafka and no replay permit is free, **When** `rewind` is called, **Then** it returns the typed error `NoReplayPermit` and leaves the subscription where it was, and `rewind(P)` (the hub position) always succeeds and moves the subscription to live.
- **Given** the settings type `StoreWait` (100 ms to 30 s), **When** it is built, **Then** both sides of each bound are tested and a value outside is a typed error that names `CATCH_UP_STORE_WAIT` and never the value.

**Depends on:** none

### Story 4.3: The feed

As the event stream, I want a feed in front of the subscription that replays and then resumes the live subscription from the right point, so that every transport can resume from a per-user cursor with one piece of logic.

**Acceptance Criteria:**

- **Given** the feed over the fake `OwnerNotifications`, **When** the mark is below `P` and rises, **Then** nothing is written until `W >= P`, `B = P`, the replay starts, and the `CatchUp` signal follows the last replayed frame with `retentionGap` and the cursor of the last replayed notification, or the given cursor when nothing was replayed (the floor `L` never raises it).
- **Given** a mark that stays below `P` until `CATCH_UP_STORE_WAIT` passes (paused time), **When** `W` is at or above the window floor, **Then** the feed replays up to `W`, calls `rewind(W)`, and the window delivers `(W, P]` once each in the test, counted `live`.
- **Given** a missing mark, **When** the wait passes, **Then** the feed writes `CatchUp` with status `behind` and the given cursor, does not replay, does not end, and a live notification of the owner is then written without a `cursor` member (counted `behind`); the same holds when `W` is below the window floor.
- **Given** a replay that finishes after the window floor passed `B` and `rewind` returns `NoReplayPermit`, **When** the feed handles it, **Then** it calls `rewind(P)`, writes `CatchUp` with status `behind` and the cursor of the last replayed notification (or the given one), and goes on live without cursors; a store error ends the stream without a frame and counts `unavailable`.
- **Given** the replay of three pages with keys below, at and above `B`, **When** the feed writes them, **Then** it writes only keys at or below `B`, stops paging at the first key above `B`, writes the frames in arrival order with strictly increasing wire ids, and a key at or below the starting floor `L` of the connection is written like any other (the replay ignores `L`, so a reconnect repeats at worst and never loses a notification; `floor_dropped` stays registered and is 0).
- **Given** a notification that the fake store inserts after the first replay page, **When** its key is above `B`, **Then** it is written once by the live subscription, and when it is at or below `B` it is written once by the replay.
- **Given** a live event of a kept type whose scope names the stream's owner on a stream that is not behind, **When** it is written, **Then** its frame is built for this connection with `"cursor":"n1.<epoch>.<id>"` before the closing brace, from its own id and the epoch the first replay returned, the object stays valid compact JSON, and nothing waits for the store; an event of another type, another user or no user is the shared frame unchanged.
- **Given** an unknown cursor, **When** the replay answers `Unknown`, **Then** the feed yields the `reset` signal and ends (the only case that does); a replayed frame carries `data` equal to the stored parameters and `occurredAt` with millisecond precision in UTC.
- **Given** the matching table of story 2.10, **When** the feed replays for a view with other types, a project-scoped notification on a user-only stream, another project, its own project, no project on a project stream, and a WebSocket opened without `types`, **Then** exactly the rows that live delivery selects are written.

**Depends on:** 2.10, 4.1, 4.2

### Story 4.4: The adapter between the contexts, settings and metrics

As an operator, I want the stream to read the history store through the composition root, so that the two contexts stay apart and the wait is configurable.

**Acceptance Criteria:**

- **Given** `crates/service/src/catch_up.rs`, **When** it implements `OwnerNotifications` over `NotificationRepository`, `HistoryProgress` and the allow-list of `HISTORY_EVENT_TYPES`, **Then** `keeps` is true for exactly the stored types, `processed_up_to` reads the mark (a missing mark is reported as missing, not as 0), `replay` calls `catch_up` with `ensure_epoch`, applies `matches` with the stored `projectId`, pages until the limit or the end, never returns a notification without a key, and turns `CursorUnknown` into `Replay::Unknown`; each mapping is unit-tested without a cluster.
- **Given** `CATCH_UP_STORE_WAIT` (default `3s`, 100 ms to 30 s) and `HISTORY_PROGRESS_REFRESH`, **When** `serve` loads its settings and `service check-config` runs, **Then** both sides of each bound are tested, an invalid value exits with status 2 naming the variable and never the value, a `CATCH_UP_STORE_WAIT` that is not above `HISTORY_PROGRESS_REFRESH` is refused naming `CATCH_UP_STORE_WAIT`, and `docs/environment.md` has a row each.
- **Given** the three metrics of D14, **When** they are registered with the history metrics, **Then** the names and the fixed label values (the stream outcomes `live`, `behind`, `reset`, `unavailable`) appear in the exposition, a unit test asserts no label holds an owner, a cursor or a parameter, and the existing exposition tests pass.
- **Given** the cached mark, **When** 200 waiters ask while the mark is behind, **Then** the store is read at most once per 50 ms (paused time), and a read failure wakes the waiters with the error.
- **Given** `VALKEY_URLS` unset, **When** the node starts, **Then** no adapter is built, `serve` runs as before, and the catch-up state of a request is "disabled" for stories 4.5 and 4.6.
- **Given** the real cluster and brokers with a consumer group of two members, **When** the active member is stopped so that the other takes the partition and a producer keeps writing, **Then** every record is stored once, the keys of each owner are in increasing order or the floor is raised for it, and the mark reaches the last id; real-broker tests assert exactly-once only.

**Depends on:** 2.6, 2.9, 4.3

### Story 4.5: SSE and WebSocket resume

As a CRM frontend, I want to open the SSE or WebSocket stream with my notification cursor, so that I receive what I missed and then the live notifications, each once.

**Acceptance Criteria:**

- **Given** `GET /api/events/stream` and `GET /api/events/ws`, **When** `notificationCursor` is present, **Then** the checks run as in "Answers before a stream opens" (types, scope, the Kafka cursor carriers, then `notificationCursor`): a malformed value is the 422 violation `format` on `notificationCursor`, a missing `userId` beside a well-formed value the 409 violation `required` on `userId` (changed to 409 per user decision 2026-12-06 (Schemathesis)), the value `0` and a well-formed cursor are accepted, and a request without the parameter takes the old path with no change.
- **Given** the history disabled, **When** a request names `notificationCursor`, **Then** it is the 503 problem `the notification catch-up is unavailable` before the stream opens.
- **Given** an owner who holds notifications 1 to 5 with the cursor of 5 and 4 more stored, **When** the stream opens with that cursor and types that include the type, **Then** it writes exactly 6 to 9 in order with their cursors and their Kafka ids as the SSE `id` and the WebSocket `id`, then the `CatchUp` signal with status `live` and the cursor of 9, then live events; it writes none of 1 to 5.
- **Given** the matching table (another type, a project-scoped notification on a user-only stream, another project, its own project, no project on a project stream, a WebSocket without `types`), **When** the stream opens, **Then** the replay writes what live delivery would and nothing else, proved on the fake feed.
- **Given** a stream opened with the same URL and a `Last-Event-ID` header equal to the id of 7, **When** the replay would write 6 to 9, **Then** it writes 6 to 9 (the id never limits the replay; the repeats of 6 and 7 are removed by the envelope `id`), signals `live` with the cursor of 9, and a malformed `Last-Event-ID` is the 400 problem as before.
- **Given** a catch-up connection that was behind, went live, wrote the live frames 1001 to 1003 and dropped, **When** the client reconnects with the stale `notificationCursor` and `lastEventId` 1003 (WebSocket) or the `Last-Event-ID` header (SSE), and the store is up to date, **Then** the missed notifications of (cursor, 1003] are all written, then the signal `live` with `retentionGap` false and the cursor of the last replayed one, then live frames above 1003 (QA-R5-1, tested on the feed, the SSE handler and the WebSocket pump).
- **Given** a catch-up connection of the types `order.paid` and `user.created` with `lastEventId` 1000 below `B` = 1006, a store that keeps `order.paid` (keys 1001, 1004, 1006), and the events 1002 and 1005 of the type `user.created` and 1003 an unscoped `order.paid`, **When** the stream opens, **Then** it writes the replayed 1001, 1004 and 1006, the signal `live` with the cursor of 1006, goes live after `B`, and does not write 1002, 1003 and 1005: the guarantee of a catch-up connection covers the stored notifications only (review 8, the documented limit; tested on the SSE handler and a real WebSocket).
- **Given** a notification produced while the replay runs, **When** it falls below, at or above `B` (deterministic cases on the fake store that inserts between pages), **Then** the client receives it exactly once; a run on the real cluster and brokers asserts exactly-once only.
- **Given** an unknown cursor, **When** the stream opens, **Then** SSE writes `event: CatchUp` with `{"status":"reset"}` and ends, WebSocket writes `{"catchUp":{"status":"reset"}}` and closes with 1000, and no frame of an owner is written.
- **Given** a store that has no mark or a mark below the window floor, **When** the stream opens, **Then** SSE and WebSocket write `{"status":"behind","cursor":"<the given cursor>"}` and keep delivering live notifications without a `cursor` member, and the stream stays open.
- **Given** a stream that signalled `behind`, skipped events or changed its view, **When** it writes the next SSE frames, **Then** they have no `id:` line (the `Last-Event-ID` of a browser stays at the last frame written in order), and a stream that is complete keeps the `id:` line of every frame; the OpenAPI frame schema does not require `id`.
- **Given** a store that is down, **When** the stream opens, **Then** SSE ends without a frame and WebSocket closes with 1011 while a plain stream on the same node still delivers and `GET /api/health` is ready.
- **Given** a catch-up stream and a plain stream of the same owner, **When** a live notification is produced, **Then** the plain stream's frame is byte for byte what #16 writes and the catch-up stream's frame is the same with the `cursor` member.
- **Given** the contract snapshots, **When** the parameter is added to both routes, **Then** both snapshots are regenerated and `make.openapi_diff` reports only the approved `oneOf` change of the 200 body (label `approved-breaking-change`); `SseFrame.id` no longer `required` is approved with it and oasdiff does not report it.

**Depends on:** 4.4

### Story 4.6: GraphQL subscription resume

As a CRM frontend, I want the GraphQL subscription `events` to resume from my notification cursor like the other transports, so that every transport behaves the same.

**Acceptance Criteria:**

- **Given** the subscription `events`, **When** the nullable argument `notificationCursor` is declared and sent, **Then** it is validated after the types, the scope and the cursor of the stream, a malformed value or a missing `userId` is the `VALIDATION_FAILED` error result of an accepted stream with no subscriber registered, and an absent argument takes the old path.
- **Given** the table of cases of story 4.5 (exactly the missed notifications once, the matching cases, `Last-Event-ID` that never limits the replay, the boundary at `B`, a notification created during the replay), **When** it runs through the GraphQL subscription over SSE, **Then** the events and their `cursor` members equal those of the SSE route, and the event objects are the same compact objects.
- **Given** an unknown cursor, **When** the subscription starts, **Then** it yields one error result with the code `CURSOR_UNKNOWN` and the text of the 409 problem, then `complete`; a store that is down ends the response without `complete`, as a failed replay does.
- **Given** a store that is behind, **When** the subscription starts, **Then** it yields a schema-valid `Event` result whose `type` is `CatchUp` (never an event type, as on SSE), whose `data` is `{"status":"behind","cursor":"<the last replayed cursor, or the given one when nothing was replayed>"}` and whose `id` is the wire id of the last frame written, or the decimal of `L`, or `"0"` when nothing was written, then the live events without `cursor`, and does not complete; the description of `Event` names the case, the snapshot diff is additive, and the test validates the result against the schema.
- **Given** a complete replay, **When** the subscription goes live, **Then** it yields one `Event` result whose `type` is `CatchUp` and whose `data` is `{"status":"live","retentionGap":<bool>,"cursor":"<the last replayed cursor, or the given one>"}` (a subscription without `notificationCursor` gets none), and a subscription that reconnects with the `Event.id` of a live result written after `behind` (the `Last-Event-ID` header) still receives every notification after its stale cursor, then the signal `live` with `retentionGap` false (QA-R5-1, tested on the POST form).
- **Given** the history disabled, **When** the argument is sent, **Then** the error result is `SERVICE_UNAVAILABLE` with the text of the 503 problem.
- **Given** the schema, **When** the argument is added, **Then** the GraphQL snapshot is regenerated and `make.graphql_diff` reports no breaking change.

**Depends on:** 4.5

## Epic 5: Proof and documentation

### Story 5.1: End-to-end scenarios against the cluster

As a reviewer, I want the acceptance criteria shown through HTTP, SSE and GraphQL against the real cluster and brokers, so that the issue is proven end to end.

**Acceptance Criteria:**

- **Given** `tests/e2e/world.rs`, **When** the world is extended to start a second node of the service against the same topic and the same cluster (its own port, its own settings, the same group), **Then** a step can send a request to either node, and the existing scenarios still run with one node.
- **Given** `features/notification_catch_up.feature` and the steps of `tests/e2e`, **When** notifications 1 to 5 are produced and read, 4 more are produced while the client is away, and the client calls `after` with the cursor of 5 on each of the two nodes, **Then** it receives exactly 6 to 9 once, oldest first (AC1).
- **Given** a stream opened with that cursor, **When** a notification is produced while the replay runs, **Then** every one of 6 to 10 arrives once and none twice (AC2).
- **Given** `since` with a time before the stream's memory window and more notifications than `EVENT_WINDOW_MAX_EVENTS` events ago, **When** the client calls it, **Then** every stored notification at or after the time is returned (AC3).
- **Given** another user's cursor and a forged one, **When** they are sent as `after`, **Then** both give the 409 problem with equal bodies, and on a stream both give the `reset` signal (AC4).
- **Given** the state route, **When** the current `ETag` is sent, **Then** the answer is 304 with no body, and after a new notification, a mark and a delete the next `ETag` differs (AC5).
- **Given** a node with `HISTORY_CAP=10` and a client whose cursor lies below what the cap kept, **When** it calls `after`, **Then** the answer has `retentionGap` true and lists what remains, and `since` older than `HISTORY_TTL` has it true (AC6).
- **Given** the same cursor and the same time, **When** REST and GraphQL are called, **Then** the two answers are equal (AC7); a late notification whose `occurredAt` is older than one the client holds is returned by the next `after`.
- **Given** a stream opened with a view (types, project) and a cursor read from it, **When** REST and GraphQL `after` are called with the same cursor and the same view, **Then** each returns exactly the matching notifications not yet seen.
- **Given** owners whose slots lie on different masters, **When** the scenarios run for each, **Then** all pass.

**Depends on:** 3.2, 4.6

### Story 5.2: The smoke load scenario measures the new operations

As an operator, I want the catch-up operations measured under the smoke budget, so that a regression of their latency fails the load job.

**Acceptance Criteria:**

- **Given** `tests/Load/scripts/history.js`, **When** the operations `rest_catch_up`, `rest_state`, `rest_state_not_modified`, `gql_catch_up` and `gql_state` are added to its list with their own `op` tags, **Then** each has the p99 threshold of the profile (the budget in `tests/Load/config.json.dist` is read, never changed) and the correctness threshold of the others, and the script lints (`make.ci_static_analysis` load-script lint).
- **Given** the read owner, **When** an iteration runs, **Then** it reads the state, repeats the call with `If-None-Match` and expects 304 with an empty body, calls `after` with the cursor of the last read page and expects the pages of the cursor, and the same through GraphQL, with checks tagged per operation; the existing page and count operations stay within their budget with the reconcile of story 2.5, measured on an owner at `HISTORY_CAP` (a seeded owner with the cap of notifications and one `after` and one `list` call per iteration); no setting is added for the reconcile.
- **Given** the stack of `make.smoke_load_tests`, **When** it runs, **Then** every new operation passes its threshold and no protected threshold file changes.

**Depends on:** 3.2

### Story 5.3: Documentation, model and guidance

As a reader, I want the feature documented as built, so that a client author can implement the algorithm and an operator can run it.

**Acceptance Criteria:**

- **Given** `docs/streaming-protocol.md`, **When** the section "Catching up a notification client" is added with the algorithm, **Then** it states: store the last `resumeCursor` or `cursor`; on reconnect call `after` or open the stream with `notificationCursor`; with no cursor use `since`, or list once and take `resumeCursor` of the first page; on the signal `behind` (on GraphQL an `Event` of type `CatchUp`) keep the cursor, remove repeats by envelope id and retry the catch-up with back-off; on `409` or `retentionGap` list from scratch (`retentionGap` is also true while notifications stored by an old pod without a key live, until HISTORY_TTL has passed) (a `since` older than the TTL cutoff normally reports a gap); check the state route with `If-None-Match` before a list; a cursor is valid for one view (`types`, `projectId`), the same on REST and on the stream, so a client that changes it lists from scratch; on REST an absent `projectId` means every project, and to reuse the cursor of a stream opened without `projectId` the client sends `withoutProject=true` and the same `types`; on WebSocket the `cursor` member stops after the first subscribe or unsubscribe command on the connection; a reconnect of a catch-up connection on any transport (a browser `EventSource`, a WebSocket `lastEventId`, a GraphQL `Event.id`) replays every notification after the stale cursor whatever id the client sends, so it may repeat and never loses; plus the rows for `notificationCursor` in "Opening a stream" and "Answers before a stream opens", the `cursor` member, the `CatchUp` signal and the frame shape of a replay (stored parameters only).
- **Given** `docs/notification-history.md`, **When** it is revised, **Then** it describes the two orders and late events, the cursor, the retention signal, the digest on the state route only, the new keys, the progress mark (and that an operator offset reset needs the key deleted), the rolling deploy rule for notifications stored without a key (never returned by `after` or a stream, a gap while they live) and the conservative gap from an old pod that trims a tombstone, and a worked example of AC1.
- **Given** `docs/environment.md`, `docs/operations.md` (clients re-list on every reconnect for up to HISTORY_TTL after the rollout, the consumer behind, the store down, the wait settings, sizing), `docs/architecture.md`, `docs/requests.http` (the new requests), `README.md` and the ADR index, **When** they are updated, **Then** `make.docs_check` passes and every new variable and metric is named.
- **Given** `workspace.dsl`, **When** the relationship "reads the owner's notifications for the catch-up of a stream" from the composition root to the Valkey Cluster and the port are added, **Then** `make.validate_architecture_model` passes.
- **Given** the repository guidance (`CLAUDE.md`, `AGENTS.md`) and the two history skills edited in #17, **When** a sentence names the cursor, the digest or the stream parameter, **Then** it is correct and `make.docs_check` passes; a sentence that says clients resume only with `Last-Event-ID` is corrected.

**Depends on:** 3.2, 4.6

## Epic 6: Verification

### Story 6.1: Serialized verify step

As the maintainer, I want the whole tree verified once, so that the change is proven as one.

**Acceptance Criteria:**

- **Given** every other story is done, **When** the DB-backed targets run one at a time (`make.integration_tests`, `make.tests_with_coverage`, `make.e2e_tests`) with the Valkey clusters and the brokers, **Then** each passes with 100 % line and function coverage, and `make.setup_test_db` and `make.sqlx_prepare` are reported as not available.
- **Given** the whole-tree gates, **When** `make.ci_static_analysis`, `make.ci_contracts`, `make.ci_mutation`, `make.validate_configuration` and `make.smoke_load_tests` run, **Then** all pass, `make.mutation_tests_diff` names no surviving mutant and both contract diffs report no unapproved breaking change.
- **Given** the protected list, **When** the closing check runs against `main`, **Then** no protected file changed, `Cargo.toml` differs only by the feature `v4` of `uuid`, and a fault found here is fixed by a `fix(#18)` commit in the files of the owning story.

**Depends on:** 5.1, 5.2, 5.3
