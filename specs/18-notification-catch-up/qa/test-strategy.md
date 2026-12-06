# Test strategy: notification catch-up (issue #18)

Scope: branch `feat/18-notification-catch-up`, rounds 1 to 7 of the QA pass (the heads are `082682e`, `3b3d65f`, `58b73c9`, `a4d2ac0`, `fb423ea`, `47aa064` and `87b52b4`; each round of the [QA report](qa-report.md) names its own), against the plan in `prd.md` (FR-1 to FR-25, NFR-1 to NFR-14), `architecture.md` (D1 to D19) and the acceptance criteria of `epics.md` (AC1 to AC7 of the issue). Companion documents: [test plan](test-plan.md), [test cases](test-cases.md), [QA report](qa-report.md).

## Quality risks the strategy targets

| Risk | Why it matters | Requirements |
| --- | --- | --- |
| A notification is lost or delivered twice between the replay and the live phase | the issue's core promise (AC1, AC2) | FR-13, FR-15, FR-21, NFR-12 |
| A cursor leaks another owner's data, or the refusal tells owners apart | U2: no token check, so the cursor check is the only owner boundary | FR-2, FR-6, NFR-4 |
| A scope or type view leaks: a stream or `after` call returns what live delivery would not | D11 one matcher | FR-3, FR-13, D11 |
| A rolling deploy with #17 pods corrupts the index, loses a key or leaves keys without expiry | U5, D19 | FR-20, NFR-14 |
| The digest misses a visible change (stale 304) or changes on a no-op (wasted polls) | AC5 | FR-10, FR-11, FR-12 |
| A store or Kafka fault stops a node, fails health, hangs a stream, or turns `behind` into `reset` | U1, NFR-1 | FR-15, NFR-1 |
| REST and GraphQL drift apart | AC7 | FR-8, FR-11 |
| An existing client breaks | U5 | FR-18, NFR-7 |
| Configuration that cannot work is accepted | D13 | FR-25 |
| Private values in logs, labels or problem texts | NFR-4 | NFR-4, FR-25 |

## Levels and what each proves

1. **Unit** (`make -o ensure-deps unit-tests`, 4 636 tests): grammars (cursor, tag, `since`), the matcher table, the feed state machine of `event-stream-application` (`http::catch_up`), the socket pump, the use cases `CatchUpNotifications` and `NotificationState`, the DTOs, the settings and `check-config`, the CORS layer. In-memory fakes in `tests/support`.
2. **Integration** (`make -o ensure-deps integration-tests`, 365 tests): the Lua scripts against the real Valkey Cluster of the f17 stack (index, epoch, floor, revision, reconcile with the verbatim #17 scripts in `legacy.rs`, CROSSSLOT proof, progress mark), the Kafka position on an idle transactional topic, the service runtime with two group members.
3. **End to end** (`make -o ensure-deps e2e-tests`, 90 scenarios): `features/notification_catch_up.feature` drives AC1 to AC7 and the view scenario on two nodes and on each master of the cluster through HTTP, SSE and GraphQL.
4. **Manual, against running nodes** (this QA pass): two new nodes (`target/debug/service` at the head of the round, `082682e` in round 1) in one consumer group, a node with the history disabled, and a pod built from the #17 commit `8bdadf6` for the rolling deploy; driven with `curl`, a Node WebSocket client and Python scripts. Every case without automated coverage is executed here, plus black-box repeats of the critical automated cases and exploratory charters.
5. **Static and contract** (spot checks): `helm lint`/`helm unittest`/`helm template` of the chart, the OpenAPI and GraphQL snapshots under `.github/`, `docs-check`, `openapi-diff`, `graphql-diff`, `architecture`.

## Techniques

- Equivalence classes and boundaries for every new input: `after` (origin, valid, other owner, forged epoch, key above the highest, key at 2^53 - 1 and 2^53, 16 and 17 digits, upper-case hex), `since` (UTC `Z`, `+00:00`, other offsets, date only, 1969, year 10000, future, exactly `occurredAt`, 1 ms after), `limit` (0, 1, 100, 101), `types` (0, 1, 100, 101, repeated, empty), `withoutProject` (`true`, `false`, other), the durations of `CATCH_UP_STORE_WAIT` and `HISTORY_PROGRESS_REFRESH` (99 ms, 100 ms, equal, 1 ms above, 30 s, 31 s, 10 s, 11 s, blank, text).
- State transitions of the stream feed: wait → replay → live; wait → behind; replay → reset; replay → behind (no permit); a WebSocket command in each phase.
- Decision table of the digest: ingest, duplicate, mark, repeated mark, mark-all with and without effect, delete, repeated delete, trim, prune, reconcile.
- Differential testing: REST against GraphQL for the same arguments; SSE against WebSocket against the GraphQL subscription; stream replay against REST `after` with the same view; node A against node B.
- Fault injection with the real stack: `docker pause` of all Valkey masters, of one master, of the Kafka broker; a loop that deletes the progress mark; a burst of 4 000 to 8 000 records to create consumer lag.
- Mixed-version test: a #17 pod and a new pod in one consumer group on one Valkey Cluster.
- Privacy scan: debug logs of a node after the whole manual run grepped for owner ids, cursors, epochs and tags.
- Exploratory charters: paging with a filtering view, an owner first seen by a stream, header against parameter floors, 40 parallel catch-up streams plus 40 REST calls.

## Entry and exit criteria

Entry: the branch builds; the f17 compose stack (Kafka, Kafka TLS, three Valkey masters) is healthy; no protected file is changed by QA.

Exit: every FR and NFR maps to at least one executed case; the three automated suites pass; every case without automated coverage was executed by hand with recorded evidence; every defect is reproduced with a command and has a severity. Blockers and majors block the merge; minors are fixed or accepted by the owner.

## Out of scope for this pass

Load (`smoke-load-tests` starts a second compose project, which this pass must not do), coverage and mutation gates (run by the review rounds), the seven-day epoch expiry in real time (covered by integration tests with controlled clocks), and a real Kubernetes rollout (replaced by the mixed-version test above).
