# QA report: notification catch-up (issue #18), round QA-R1

Item: branch `feat/18-notification-catch-up` at `082682e`. Date: 2026-12-05. Plan: [test-plan.md](test-plan.md); cases: [test-cases.md](test-cases.md).

Raw evidence (scripts, per-check results, logs): `/tmp/claude-0/-home-user/00a46455-edcd-5d05-bdac-1e5ecf464010/scratchpad/qa18/` — `results-final.tsv` holds one line per check (238 checks), `unit.log`, `int.log`, `e2e.log` the suites, `A.log` the debug log of node A used for the privacy scan, `checkconfig.txt`, `helm.log`, `g-*.log` the gates.

## Summary

| | Count |
| --- | --- |
| Test cases in `test-cases.md` | 140 |
| with automated coverage | 104 (of which 18 automated-only, `AUTO-*`) |
| manual only (no automated test), all executed | 36 (28 planned + 8 exploratory) |
| executed by hand (manual-only and black-box repeats of automated cases) | 119 |
| passed by hand | 117 |
| failed by hand | 2 (TC-REST-18, TC-SSE-07b, one defect QA-1) |
| individual checks recorded by the scripts | 238 (236 pass, 2 fail) |

| Automated suite (through make, against the running f17 stack) | Result |
| --- | --- |
| `make -o ensure-deps unit-tests` | 4 636 tests passed, 0 skipped; documentation tests passed (`EXIT 0`) |
| `make -o ensure-deps integration-tests` | 365 tests passed, 0 skipped (`EXIT 0`) |
| `make -o ensure-deps e2e-tests` | 90 scenarios (90 passed), 748 steps (748 passed), `notification_catch_up.feature` included (`EXIT 0`) |

| Gate spot check | Result |
| --- | --- |
| `make docs-check` | exit 0 |
| `make validate-contract-snapshots` | exit 0 |
| `make openapi-diff` | exit 0: `1 changes: 0 error, 1 warning` (`response-property-pattern-changed` on `nextCursor`, additive: the catch-up mode returns an `n1.` cursor) |
| `make graphql-diff` | not executed: `npm error code SELF_SIGNED_CERT_IN_CHAIN` fetching `@graphql-inspector/cli` (environment) |
| `make architecture` | exit 0 |
| `make validate-helm-chart` | `helm lint --strict` (4 values files) and `helm unittest` (7 suites) pass; the `kubeconform` step could not download the Strimzi CRD schemas (`x509: certificate signed by unknown authority`, environment) |
| Protected files against `8bdadf6` | none changed except `Cargo.toml`, whose only change is `features = ["std", "v4"]` on `uuid` (as planned, NFR-8) |

## Defects

| Id | Severity | Req | Title |
| --- | --- | --- | --- |
| QA-1 | minor | FR-2, FR-17, NFR-7 | A cursor key from 2^53 to 9 999 999 999 999 999 matches the published pattern but is refused with a `format` violation whose text it satisfies |

### QA-1 (minor): the published cursor grammar admits keys the service refuses

- **Requirement:** FR-2 and D4 state the grammar `^(0|n1\.[0-9a-f]{16}\.[0-9]{1,16})$`; NFR-7 requires the contract to describe the API. The code bounds the key at 2^53 - 1 on purpose (`MAX_SYNC_KEY`, `MAX_CATCH_UP_KEY`, unit-tested), but neither the OpenAPI pattern, the GraphQL descriptions, the docs nor the violation message state the bound.
- **Reproduction** (node at `082682e`, any owner `o` with an epoch `e`):
  ```sh
  curl -s "localhost:8191/api/notifications?userId=$o&after=n1.$e.9007199254740991"   # 200, empty page
  curl -s "localhost:8191/api/notifications?userId=$o&after=n1.$e.9007199254740992"   # 422
  curl -s "localhost:8191/api/events/stream?types=order.paid&userId=$o&notificationCursor=n1.$e.9999999999999999"  # 422
  ```
  Observed for the second call: `{"type":"/problems/validation-failed",...,"violations":[{"propertyPath":"after","message":"An after cursor must be 0 or n1.<16 hexadecimal digits>.<key>.","code":"format"}]}`; the third: the same with `propertyPath` `notificationCursor` and `A notification cursor must be 0 or n1.<16 hexadecimal digits>.<key>.`.
- **Expected:** the published contract and the message describe what the service accepts: either the bound (key at most 9 007 199 254 740 991) is part of the documented grammar, or such a key is accepted like any key above the highest stored (TC-REST-09).
- **Actual:** `.github/openapi-spec/spec.yaml` lines 315, 451, 942, 1825 and 1876 publish `[0-9]{1,16}` with no bound; a client or a generated validator that trusts the pattern sends a value the service refuses, and the message names a grammar the value matches.
- **Impact:** low. The service never emits such a key (a Kafka offset that large is out of reach), so only forged or corrupted cursors hit it; but the contract is not exact, and a contract-fuzzing client gets a 422 for a pattern-valid value.
- **Suspected location:** `crates/notification/history/application/src/http/dto.rs:98` (`AFTER_PATTERN`) and `:598`, `:678`, `:687`; `crates/notification/event-stream/application/src/http/dto.rs:413` (`NOTIFICATION_CURSOR_PATTERN`); messages at `crates/notification/history/domain/src/error.rs:52` and `crates/notification/event-stream/domain/src/error.rs:43`; the bound at `crates/notification/history/domain/src/value_object/sync_cursor.rs:10` and `crates/notification/event-stream/domain/src/value_object/catch_up_cursor.rs:8`.
- **Suggested fix:** keep the bound and document it: add "the key is at most 9007199254740991" to the parameter descriptions of `after`, `notificationCursor` and the cursor members (OpenAPI and GraphQL), to the two violation messages (for example `... .<key up to 9007199254740991>.`), to `docs/notification-history.md` ("The cursor") and to row 6a of `docs/streaming-protocol.md`; regenerate the contract snapshots through make. A regex cannot express the numeric bound exactly, so the description carries it (the #17 `cursor` already says "ASCII digits of a number up to 9007199254740991"). Alternatively accept any 16-digit key and clamp it to `MAX_SYNC_KEY`, which a cursor "above the highest stored" already allows.

## Observations (not defects of #18)

- **O-1 (pre-existing, #17):** the CORS preflight answers `access-control-allow-methods: GET,POST`, so a browser on an allowed origin cannot send the `PUT .../read` or `DELETE` of the history cross-origin. Observed with `curl -X OPTIONS ... -H 'Access-Control-Request-Method: GET'` on node A. Not in the scope of #18 (FR-24 only asks for `if-none-match` and `etag`, which pass).
- **O-2:** the chart renders `history.catchUpStoreWait=3s` with `history.progressRefresh=5s`, and `31s`, without an error; the pod then exits with status 2. This is the documented behaviour (comment in `values.yaml`) and matches how the chart treats the other bounds (`history.ttl=500h` renders too).
- **O-3:** in catch-up mode, when the view filters out the owner's last entries, `resumeCursor` is the cursor of the last examined entry, beyond the last item (TC-EXP-09). This follows D6 and lets the next call skip the filtered entries; FR-9's wording ("the cursor of its last item") is the simpler case.
- **O-4:** a WebSocket command sent at the moment of the upgrade arrives after a fast single-page replay has already been written (the frames precede it on the wire), so it applies to nothing; with the stream held in its store wait the command applies as documented (TC-WS-07). This is the documented "takes effect for every frame not yet written", not a defect.
- **O-5:** with Kafka paused, `GET /api/health` answers 500 `dependency-unavailable` (`event_stream`) as in #16; no catch-up dependency is added to it (TC-FI-12).

## Results per case

Format: id — verdict — command or script — observed excerpt. Scripts are in the evidence directory; `B` is node A (`localhost:8191`) unless stated.

### 1. REST and GraphQL catch-up

| Id | Verdict | Evidence |
| --- | --- | --- |
| TC-REST-01 | pass | `t_rest.py`: list page `"syncCursor": "n1.b38f7e261aa74a64.80426"` on items, `resumeCursor` `n1.b38f7e261aa74a64.80426`, `retentionGap` false |
| TC-REST-02 | pass | `after=0&limit=100`: five ids oldest first, keys 80422..80426 strictly increasing, `('n1.b38f7e261aa74a64.80426', None)` as `resumeCursor`/`nextCursor` |
| TC-REST-03 | pass | `limit=2`: `(3 pages, all five ids)`; page 1 `nextCursor` `n1.b38f7e261aa74a64.80423` = its last `syncCursor` |
| TC-REST-04 | pass | `after=<80423>`: the three later ids |
| TC-REST-05 | pass | `(200, [], 'n1.b38f7e261aa74a64.80426', None, False)` |
| TC-REST-06 | pass | `limit` 0 → 422, 101 → 422, 100 → 200, 1 → 200 |
| TC-REST-07 | pass | ten malformed values each `(422, 'after', 'format')` |
| TC-REST-08 | pass | `(410, 410, 410, True, True)` byte-equal; body `{"type":"/problems/cursor-unknown","title":"The cursor is unknown.","status":410,"detail":"The cursor does not belong to this user or is no longer valid; list the notifications from scratch."}`, no owner id or epoch |
| TC-REST-09 | pass | `after=n1.<e>.9007199254740991` → `{'items': [], 'nextCursor': None, 'resumeCursor': 'n1.b38f7e261aa74a64.9007199254740991', 'retentionGap': False}` |
| TC-REST-10 | pass | future `since` → `(200, [])`; `now-1h` → five ids oldest first; `+00:00` → 200 |
| TC-REST-11 | pass | `+01:00`, date only, `yesterday`, no zone, year 10000, 1969 → each `(422, 'since')` |
| TC-REST-12 | pass | `since=1970-01-01T00:00:00Z` → `(200, True, 5)` |
| TC-REST-13 | pass | `after`+`since` → the three later ids |
| TC-REST-14 | pass | six combinations → `(422, 'after'/'since'/'types'/'projectId'/'withoutProject'/'withoutProject', 'conflict')` |
| TC-REST-15 | pass | `projectId=p1` → ids n0, n1, n2, n4; `withoutProject=true` → n0, n2, n4; `types=user.created` → `(200, [])` with `resumeCursor` `...80426`; bad type → `(422, 'types')`; `withoutProject=false` → 5; `=yes` → 422 |
| TC-REST-16 | pass | `after=0&after=0` → 400 |
| TC-REST-17 | pass | no `userId` → 422 |
| TC-REST-18 | **fail (QA-1)** | `after=n1.<e>.9007199254740992` → `422 ... "propertyPath":"after","message":"An after cursor must be 0 or n1.<16 hexadecimal digits>.<key>.","code":"format"` |
| TC-REST-19 | pass (automated) | `int.log`: `catch_up::a_late_event_is_caught_up_after_the_cursor_and_the_list_keeps_the_score_order` PASS; `e2e.log` AC7 scenario passed |
| TC-PAR-01 | pass | six shapes REST = GraphQL → `True` each |
| TC-PAR-02 | pass | `('CURSOR_UNKNOWN', 'The cursor does not belong to this user or is no longer valid; list the notifications from scratch.')` |
| TC-PAR-03 | pass | GraphQL malformed `after` → `VALIDATION_FAILED` `after`/`format`; `projectId` without `after` → `VALIDATION_FAILED` `projectId`, "The view parameters need after or since and cannot be comb..." |

### 2. State digest and CORS

| Id | Verdict | Evidence |
| --- | --- | --- |
| TC-ST-01 | pass | `t_state.py`: `(200, '"d1.0.0.0.0.0"', None, 0, '"d1.0.0.0.0.0"')`, `private, no-cache`, `EXISTS nh:{s}:n` → 0 |
| TC-ST-02 | pass | tag `"d1.84ba850220624a8d.80431.0.1.2"`, body = header, `newestCursor` `n1.84ba850220624a8d.80431` = list `resumeCursor`; list `ETag` None, list with `If-None-Match` → 200 |
| TC-ST-03 | pass | `(304, '')`, 304 headers keep `etag` and `cache-control: private, no-cache` |
| TC-ST-04 | pass | weak 304, `*` 304, list 304, zero tag 200, unquoted 200, empty 200, list with weak 304 |
| TC-ST-05 | pass | same envelope id produced again → 304 on the old tag |
| TC-ST-06 | pass | `PUT /{id}/read` → `(True, 1)`; repeated → 304 |
| TC-ST-07 | pass | mark-all `(204, True, 0)`; repeated → 304 |
| TC-ST-08 | pass | delete `(204, True)`; repeated `(404, 304)` |
| TC-ST-08b | pass (automated) | `int.log`: `digest::a_trim_changes_the_digest`, `digest::the_expiry_of_a_read_notification_at_or_below_the_floor_changes_the_digest`, `digest::a_reconcile_addition_and_a_reconcile_removal_change_the_digest` PASS |
| TC-ST-09 | pass | GraphQL `('"d1.9bf58463a827456a.80435.0.4.0"', 'n1.9bf58463a827456a.80435', 0, False)` = REST; current → `unchanged` true; weak → true; stale → false |
| TC-ST-10 | pass | 422, 422, 400 |
| TC-ST-11 | pass | node B tag `"d1.9bf58463a827456a.80435.0.4.0"` = node A |
| TC-CORS-01 | pass | preflight: `access-control-allow-headers: content-type,last-event-id,if-none-match`, `access-control-allow-origin: https://app.example.com`; GET: `etag` + `access-control-expose-headers: etag`; other origin: no allow-origin; node B: no CORS headers |

### 3. Streams

| Id | Verdict | Evidence |
| --- | --- | --- |
| TC-SSE-01 | pass | `t_sse.py`: `id: 80443` … `"cursor":"n1.cedfd8e991d9484e.80443"}` (last member), `data` `{"amount":0,"orderId":"o0"}` (stored parameters, `secret` dropped); `event: CatchUp` / `data: {"status":"live","retentionGap":false,"cursor":"n1.cedfd8e991d9484e.80446"}` with no `id`; live `id: 80448` with `"cursor":"n1.cedfd8e991d9484e.80448"` and whole `data`; ids increasing |
| TC-SSE-02 | pass | `projectId=p1` → e0, e1, e3, live; never e2 |
| TC-SSE-03 | pass | cursor of e0 → e3, live |
| TC-SSE-04 | pass | REST with the stream's view → the same two ids |
| TC-SSE-05 | pass | `Last-Event-ID: 80443` → e3, live only; `lastEventId=80448` → no frame, signal cursor `n1.cedfd8e991d9484e.80448` |
| TC-SSE-06 | pass | `'event: CatchUp\ndata: {"status":"reset"}\n\n'`, response ended; forged epoch the same |
| TC-SSE-07 | pass | four malformed values → `(422, 'notificationCursor', 'format')` |
| TC-SSE-07b | **fail (QA-1)** | `notificationCursor=n1.<e>.9999999999999999` → `422 ... "propertyPath":"notificationCursor"` |
| TC-SSE-08 | pass | `(422, 'userId', 'required')`; `(422, 'types')`; 400; 400 |
| TC-SSE-09 | pass | plain stream `(False, 0, 1)`: no `"cursor"`, no `CatchUp`, the live frame delivered |
| TC-WS-01 | pass | `t_ws2.py`: replay ids = REST `after=0&withoutProject=true&types=...`; `{'catchUp': {'status': 'live', 'retentionGap': False, 'cursor': 'n1.cedfd8e991d9484e.80454'}}`; ids are strings; each frame's cursor = `n1.<epoch>.<id>` |
| TC-WS-02 | pass | `[('OPEN', ''), ('MSG', {'catchUp': {'status': 'reset'}}), ('CLOSE', '1000 ')]` |
| TC-WS-03 | pass | `[{'catchUp': {'status': 'live', 'retentionGap': False, 'cursor': '0'}}]`, nothing replayed |
| TC-WS-04 | pass | `(422, 'notificationCursor')`, `(422, 'userId')` before the upgrade |
| TC-WS-05 | pass | after `subscribe task.assigned`: live frame `('b3c3d59c-...', None)` (no cursor) |
| TC-WS-06 | pass | `lastEventId=80443` → every frame above it only |
| TC-WS-07 | pass | `t_ws3.py`: consumer lag 681 at open, `unsubscribe order.paid` sent at 68 ms → only `MSG {"catchUp":{"status":"live","retentionGap":false,"cursor":"0"}}` |
| TC-GQS-01 | pass | `event: next` / `id: 80443` / `{"data":{"events":{"id":"80443",...,"cursor":"n1.cedfd8e991d9484e.80443"}}}` |
| TC-GQS-02 | pass | `{"message":"The cursor does not belong to this user or is no longer valid; list the notifications from scratch.",...,"extensions":{"code":"CURSOR_UNKNOWN"}}` then `event: complete` |
| TC-GQS-03 | pass | `VALIDATION_FAILED`, `notificationCursor`, `format`, then `complete` |
| TC-GQS-04 | pass | `VALIDATION_FAILED`, `userId`, `required` |

### 4. Failure injection, concurrency, retention

| Id | Verdict | Evidence |
| --- | --- | --- |
| TC-FI-01 | pass | `t_behind.py` (loop `DEL nh:{progress:qa18-g}` on master 2): `data: {"status":"behind","cursor":"n1.cedfd8e991d9484e.80443"}`, then `id: 90479` live frame without `cursor`; stream still open at 8 s |
| TC-FI-02 | pass | `[{'catchUp': {'status': 'behind', 'cursor': 'n1.cedfd8e991d9484e.80443'}}]` |
| TC-FI-03 | pass | `{"data":{"events":{"id":"0","type":"CatchUp","data":{"status":"behind","cursor":"n1.cedfd8e991d9484e.80443"}}}}` |
| TC-FI-04 | pass | health 204 during the loop |
| TC-FI-05 | pass | after the loop stopped and the mark was back (`90480`): status `live` |
| TC-FI-06 | pass | `t_down.py` (three masters paused): `(200, True, [])`, response ended after 1.0 s with no frame |
| TC-FI-07 | pass | `[('OPEN', ''), ('CLOSE', '1011 ')]` |
| TC-FI-08 | pass | REST `after` and state → 503 `{"detail":"The notification history is unavailable."}` |
| TC-FI-09 | pass | health 204 |
| TC-FI-10 | pass | plain stream opened during the outage delivered the live frame |
| TC-FI-11 | pass | after unpause: `live` |
| TC-FI-12 | pass | `t_kafka.py` (broker paused): after 8 s `data: {"status":"behind","cursor":"n1.cedfd8e991d9484e.80443"}`; REST `after` 200; health 500 `Event stream is not ready` (unchanged #16, O-5); recovery `live` within 1 s of unpause |
| TC-FI-13 | pass | owner's master paused: REST 503 in 1.01 s, state 503 in 1.00 s, catch-up SSE ended without a frame in 1.01 s |
| TC-CON-01 | pass | `t_lag.py`: lag 841 at open; nodes A, B and a second A stream each wrote the 8 ids once, increasing, with cursors: `('order.paid','90988'), ('CatchUp',None,'live'), ('order.paid','91989'), … ('order.paid','97994')` |
| TC-CON-02 | pass | 40 SSE + 40 REST: `1 1 True` (one distinct sequence each, equal) |
| TC-RET-01 | pass | `t_cap.py`: after a delete `(False, 1)` |
| TC-RET-02 | pass | after 102 more: `(200, True, 100)`; the walk returned at most 100 |
| TC-RET-03 | pass | newest cursor: no gap; `after=0`: no gap |
| TC-RET-05 | pass | 100 frames, `[{'status': 'live', 'retentionGap': True, 'cursor': 'n1.877eb9d84db14c12.98619'}]` |

### 5. Rolling deploy with a #17 pod (`8bdadf6`)

| Id | Verdict | Evidence |
| --- | --- | --- |
| TC-ROLL-01 | pass | `t_roll1.py` on the #17 pod: list `(200, 5)`, `{"unread":5}` |
| TC-ROLL-02 | pass | three stored by the #17 pod; `EXISTS nh:{r}:s`, `nh:{r}:n` → `('0', '0')` |
| TC-ROLL-03 | pass | `t_roll2.py` on node A: `(3, [None, None, None])`; list `resumeCursor` `n1.e31c28dece974df2.0`, gap false |
| TC-ROLL-04 | pass | `(200, [], True)` |
| TC-ROLL-05 | pass | `(3, True)` |
| TC-ROLL-06 | pass | `PTTL` s 86 399 785, n 604 799 343 (`k` absent: the #17 pod stores no project) |
| TC-ROLL-07 | pass | `([], True)`, signal `{'status': 'live', 'retentionGap': True, 'cursor': '0'}` |
| TC-ROLL-08 | pass | #17 mark (204) changed the tag seen by node A |
| TC-ROLL-09 | pass | #17 delete of the read one (204): `"d1.e31c28dece974df2.0.0.3.2" -> "d1.e31c28dece974df2.0.0.3.2"`, as documented |
| TC-ROLL-10 | pass (automated) | `int.log`: `valkey::the_prune_of_17_is_reconciled_with_the_floor_and_the_revision`, `valkey::a_swap_by_the_trim_of_17_is_reconciled_as_a_removal_and_an_addition`, `valkey::a_tombstone_that_a_pod_of_17_trims_is_a_conservative_gap` PASS |

### 6. Configuration, Helm, metrics, history disabled

| Id | Verdict | Evidence |
| --- | --- | --- |
| TC-CFG-01 | pass | `checkconfig.txt`: `CATCH_UP_STORE_WAIT: must be longer than HISTORY_PROGRESS_REFRESH, so that the progress mark can move while a catch-up stream waits for it`, `exit=2` |
| TC-CFG-02 | pass | `1001ms`/`1s` and `200ms`/`100ms` → `configuration OK`, `exit=0` |
| TC-CFG-03 | pass | `99ms` → `must be a duration from 100ms to 30s` exit 2; `30s` exit 0; `31s` exit 2; `100ms`/`100ms` exit 2 |
| TC-CFG-04 | pass | refresh `99ms`, `11s` → `must be a duration from 100ms to 10s` exit 2; `10s` with wait `11s` exit 0 |
| TC-CFG-05 | pass | refresh `3s` → the rule, exit 2 |
| TC-CFG-06 | pass | `abc123secret` → `CATCH_UP_STORE_WAIT: must be a duration from 100ms to 30s`, value not echoed |
| TC-CFG-07 | pass | blank → exit 2, as `HISTORY_TTL=` and `STREAM_KEEP_ALIVE=` |
| TC-HELM-01 | pass | `helm.log`: `1 chart(s) linted, 0 chart(s) failed` ×4; ` PASS  configmap tests/configmap_test.yaml` |
| TC-HELM-02 | pass | `helm template` (pinned image): `CATCH_UP_STORE_WAIT: "7s"`, `HISTORY_PROGRESS_REFRESH: "2s"` |
| TC-HELM-03 | pass | `3sec` → `Error: values don't meet the specifications of the schema(s)` |
| TC-HELM-04 | pass | `Error: ... config.CATCH_UP_STORE_WAIT is set by the chart from its own values (see values.yaml); remove it from config` |
| TC-HELM-05 | pass | minimal values: nothing rendered |
| TC-HELM-06 | pass | renders 3 s/5 s and 31 s (O-2) |
| TC-MET-01 | pass | `requests_total{mode="after",outcome="retention_gap"}` rose in `t_cap.py` |
| TC-MET-02/03 | pass | `streams_total{outcome="behind"}` rose by at least 3; `{outcome="unavailable"}` rose |
| TC-MET-04 | pass | 15 series, label sets exactly those of D14 |
| TC-MET-05 | pass | after the SSE block: `frames_total{kind="replayed"}` 10, `{kind="floor_dropped"}` 4 |
| TC-DIS-01 | pass | node C: `(503, 'the notification catch-up is unavailable')` |
| TC-DIS-02 | pass | malformed → 422 first |
| TC-DIS-03 | pass | WebSocket → 503 with the same detail before the upgrade |
| TC-DIS-04 | pass | `{"message":"the notification catch-up is unavailable",...,"extensions":{"code":"SERVICE_UNAVAILABLE"}}`, `complete` |
| TC-DIS-05 | pass | plain stream 200 |
| TC-DIS-06/07 | pass | state and `after` → 503 `The notification history is unavailable.`; no `catch_up` series in `/metrics` |

### 7. Security and privacy

| Id | Verdict | Evidence |
| --- | --- | --- |
| TC-SEC-01 | pass | node A at `debug`, 437 log lines after re-running the REST, SSE and state blocks: owner ids, cursors, `n1.<epoch>` and `d1.` tags → `({}, set(), set())` |
| TC-SEC-02 | pass | `o2` with `projectId=p1`: REST and stream replay share no id with `o` |
| TC-SEC-03 | pass | `Origin: https://evil.example.com` → 403, also with a malformed cursor |
| TC-SEC-04 | pass | `after=n1.secretvalue.1&since=zz` → 422 without `secretvalue`; stream the same |

### 8. Automated-only cases

AUTO-01 to AUTO-13: pass (each named test passed in `unit.log`, `int.log` or `e2e.log`). AUTO-14: `make architecture` exit 0. AUTO-16: `validate-contract-snapshots` and `openapi-diff` pass, `graphql-diff` not executed (npm registry TLS). AUTO-18: pass (protected-file check above). AUTO-15 (coverage, mutants) and AUTO-17 (smoke load) not executed, see below.

### 9. Documentation and contract

| Id | Verdict | Evidence |
| --- | --- | --- |
| TC-DOC-01 | pass with QA-1 | every observed shape matched: `CatchUp` table and WebSocket frames (`docs/streaming-protocol.md` 142, 247-249), rows 6a/6b, the client algorithm (226-236), the 410 text and the state route (`docs/notification-history.md` 95-105), the mark lifetime (`docs/environment.md` 54: observed `PTTL` 2 219 ms under a 3 s expiry with 1 s refresh), the metrics table (`docs/operations.md` 423-425), ADR 0031 and its index row; `make docs-check` exit 0. The undocumented key bound is QA-1 |
| TC-DOC-02 | pass with QA-1 | OpenAPI: state route `If-None-Match`, `ETag`, `Cache-Control`, 304; list `after`, `since`, `types`, `projectId`, `withoutProject`, 410; streams `notificationCursor`. GraphQL: `notificationState(ifNoneMatch, userId)`, the new nullable arguments, `syncCursor`, `resumeCursor`, `retentionGap: Boolean!` |

### 10. Exploratory

| Id | Verdict | Evidence |
| --- | --- | --- |
| TC-EXP-01 | pass | unknown cursor with `since` → 410 |
| TC-EXP-02 | pass | `after=0` for a new owner → `(200, [], '0', '0')` (no key created); `since=1970...` → `resumeCursor` null, `retentionGap` true (documented TTL-cutoff gap) |
| TC-EXP-03 | pass | a stream creates the epoch (`PTTL` n 604 798 288), signal `live` with `0`; its first live frame `n1.7c851935e5234d08.98646` equals the stored `syncCursor`, and REST `after` with it → 200 empty |
| TC-EXP-04 | pass | header `Last-Event-ID` 80424 over `lastEventId` 80422 → only `80426` written |
| TC-EXP-05/06 | pass | `projectId=p1&withoutProject=false` → 200; repeated type counts once; 101 types → `(422, 'max_items')`; empty → 422 |
| TC-EXP-07 | pass | `since` = `occurredAt` includes it; 1 ms later excludes it; four fraction digits accepted |
| TC-EXP-08 | pass | list `resumeCursor` as `notificationCursor` → nothing replayed, `live` |
| TC-EXP-09 | pass | 3 user-only then 60 in `p2`, `withoutProject=true&limit=3` → 3 items, `nextCursor` null, `resumeCursor` past the filtered tail (O-3); continuing → empty; `limit=2` pages 2 + 1 |

## Not executed, and why

- `make smoke-load-tests` (NFR-9, AUTO-17): it starts its own compose project (`with-load-test-stack.sh`), and this pass must not start a second stack.
- Coverage and mutation gates (NFR-5, AUTO-15): owned by the verification story and the review rounds; not part of a QA execution pass.
- `make graphql-diff`: the tool download from the npm registry fails TLS verification through the proxy (`SELF_SIGNED_CERT_IN_CHAIN`). The GraphQL snapshot was inspected by hand (TC-DOC-02) and `validate-contract-snapshots` passed.
- The `kubeconform` step of `validate-helm-chart`: the schema download fails TLS verification; lint, unit tests and the manual `helm template` cases ran.
- The seven-day epoch expiry and the TTL prune in real time: covered by integration tests with a controlled clock (AUTO-03, AUTO-12).
- A #17 pod trimming keyed entries in the live stack: which group member consumes is not controllable; covered by `legacy.rs`-based integration tests (TC-ROLL-10).

## Clean-up

All nodes started for this pass (A, B, C, the #17 pod) were stopped; no service process is left. Every `docker pause` was undone; the loop that deleted the progress mark was killed inside `f17-valkey-host-2-1`. The f17 compose stack (`f17-kafka-1`, `f17-kafka-tls-1`, `f17-valkey-host-{1,2,3}-1`) is up and healthy. QA files are left uncommitted under `specs/18-notification-catch-up/qa/`.

QA-R1: defects=1 (blockers=0 majors=0 minors=1)

## QA-1 resolution

Fixed in commit 4796392 (`fix(#18): publish the 2^53-1 limit of the cursor key`). The limit of 9007199254740991 stays; the REST and GraphQL descriptions, both violation messages (`after` and `notificationCursor`), the contract snapshots, `docs/notification-history.md` and `docs/streaming-protocol.md` (row 6a) now state it. Tests refuse 9007199254740992 with the new message and accept 9007199254740991 on REST, SSE and WebSocket. TC-REST-18 and TC-SSE-07b pass against the new text.
