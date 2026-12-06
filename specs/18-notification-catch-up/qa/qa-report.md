# QA report: notification catch-up (issue #18), round QA-R1

Item: branch `feat/18-notification-catch-up` at `082682e`. Date: 2026-12-05. Plan: [test-plan.md](test-plan.md); cases: [test-cases.md](test-cases.md).

Raw evidence (scripts, per-check results, logs): the local QA run logs — `results-final.tsv` holds one line per check (238 checks), `unit.log`, `int.log`, `e2e.log` the suites, `A.log` the debug log of node A used for the privacy scan, `checkconfig.txt`, `helm.log`, `g-*.log` the gates.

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
| TC-REST-08 | pass (superseded 2026-12-06 by 04fe768: 409) | `(410, 410, 410, True, True)` byte-equal; body `{"type":"/problems/cursor-unknown","title":"The cursor is unknown.","status":410,"detail":"The cursor does not belong to this user or is no longer valid; list the notifications from scratch."}`, no owner id or epoch |
| TC-REST-09 | pass | `after=n1.<e>.9007199254740991` → `{'items': [], 'nextCursor': None, 'resumeCursor': 'n1.b38f7e261aa74a64.9007199254740991', 'retentionGap': False}` |
| TC-REST-10 | pass | future `since` → `(200, [])`; `now-1h` → five ids oldest first; `+00:00` → 200 |
| TC-REST-11 | pass | `+01:00`, date only, `yesterday`, no zone, year 10000, 1969 → each `(422, 'since')` |
| TC-REST-12 | pass | `since=1970-01-01T00:00:00Z` → `(200, True, 5)` |
| TC-REST-13 | pass | `after`+`since` → the three later ids |
| TC-REST-14 | pass (superseded 2026-12-06 by 04fe768: 409, title `Conflict`) | six combinations → `(422, 'after'/'since'/'types'/'projectId'/'withoutProject'/'withoutProject', 'conflict')` |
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
| TC-SSE-08 | pass (superseded 2026-12-06 by 04fe768: 409) | `(422, 'userId', 'required')`; `(422, 'types')`; 400; 400 |
| TC-SSE-09 | pass | plain stream `(False, 0, 1)`: no `"cursor"`, no `CatchUp`, the live frame delivered |
| TC-WS-01 | pass | `t_ws2.py`: replay ids = REST `after=0&withoutProject=true&types=...`; `{'catchUp': {'status': 'live', 'retentionGap': False, 'cursor': 'n1.cedfd8e991d9484e.80454'}}`; ids are strings; each frame's cursor = `n1.<epoch>.<id>` |
| TC-WS-02 | pass | `[('OPEN', ''), ('MSG', {'catchUp': {'status': 'reset'}}), ('CLOSE', '1000 ')]` |
| TC-WS-03 | pass | `[{'catchUp': {'status': 'live', 'retentionGap': False, 'cursor': '0'}}]`, nothing replayed |
| TC-WS-04 | pass (superseded 2026-12-06 by 04fe768: 409) | `(422, 'notificationCursor')`, `(422, 'userId')` before the upgrade |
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
| TC-DOC-01 | pass with QA-1 (superseded 2026-12-06 by 04fe768: 409) | every observed shape matched: `CatchUp` table and WebSocket frames (`docs/streaming-protocol.md` 142, 247-249), rows 6a/6b, the client algorithm (226-236), the 410 text and the state route (`docs/notification-history.md` 95-105), the mark lifetime (`docs/environment.md` 54: observed `PTTL` 2 219 ms under a 3 s expiry with 1 s refresh), the metrics table (`docs/operations.md` 423-425), ADR 0031 and its index row; `make docs-check` exit 0. The undocumented key bound is QA-1 |
| TC-DOC-02 | pass with QA-1 (superseded 2026-12-06 by 04fe768: 409) | OpenAPI: state route `If-None-Match`, `ETag`, `Cache-Control`, 304; list `after`, `since`, `types`, `projectId`, `withoutProject`, 410; streams `notificationCursor`. GraphQL: `notificationState(ifNoneMatch, userId)`, the new nullable arguments, `syncCursor`, `resumeCursor`, `retentionGap: Boolean!` |

### 10. Exploratory

| Id | Verdict | Evidence |
| --- | --- | --- |
| TC-EXP-01 | pass | unknown cursor with `since` → 410 (superseded 2026-12-06 by 04fe768: 409) |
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

## Round 2 (QA-R2)

Item: branch `feat/18-notification-catch-up` at `3b3d65f` (QA-1 fix `4796392`). Date: 2026-12-05. The service binary was rebuilt at `3b3d65f` in the existing `target/` (`cargo build --bin service`, incremental). Nodes A (`localhost:8191`) and B (`localhost:8192`) ran against the f17 stack, as in round 1. Raw evidence: the local QA run logs — `results.tsv` (one line per check, 232 checks), `t_qa1.py` and `t_x1.py` to `t_x6.py` (the round-2 scripts), `t_*.out` (the round-1 script re-runs), `unit.log`, `int.log`, `e2e.log`, `g-snap.log`, `g-docs.log`.

### Summary of round 2

| | Count |
| --- | --- |
| checks recorded | 232 |
| passed | 227 |
| failed | 4 (two defects: QA-2 ×2, QA-3 ×2) |
| failed by a known race, re-run decisively and passed | 1 (TC-WS-07 in `t_ws2.py`, see below) |
| QA-1 re-test checks | 16, all pass |
| round-1 script checks re-run (`t_rest.py`, `t_sse.py`, `t_ws2.py`, `t_ws3.py`, `t_state.py`) | 123: 122 pass, 1 the TC-WS-07 race |
| exploratory checks (new cases X1 to X6) | 93: 89 pass, 4 fail |

| Automated suite (through make, against the running f17 stack) | Result |
| --- | --- |
| `make -o ensure-deps unit-tests` | 4 638 tests run, 4 638 passed, 0 skipped (2 more than round 1: the boundary tests of `4796392`); documentation tests passed; `EXIT 0` |
| `make -o ensure-deps integration-tests` | 365 tests run, 365 passed, 0 skipped; `EXIT 0` |
| `make -o ensure-deps e2e-tests` | 12 features, 90 scenarios (90 passed), 748 steps (748 passed); `EXIT 0` |
| `make -o ensure-deps validate-contract-snapshots` | exit 0; the exported snapshots equal the committed ones (`git status` clean afterwards) |
| `make -o ensure-deps docs-check` | exit 0 |

### QA-1 re-test

Owner `qa18-r-b8617703`, epoch `b38f7e261aa74a64` (script `t_qa1.py`). New messages: `An after cursor must be 0 or n1.<16 hexadecimal digits>.<key>, the key at most 9007199254740991.` and `A notification cursor must be 0 or n1.<16 hexadecimal digits>.<key>, the key at most 9007199254740991.`

| Surface | Key 9007199254740991 | Keys 9007199254740992 and 9999999999999999 | Verdict |
| --- | --- | --- | --- |
| REST `GET /api/notifications?after=` | 200, `items` `[]`, `resumeCursor` `n1.b38f7e261aa74a64.9007199254740991`, `retentionGap` false | 422, `propertyPath` `after`, `code` `format`, the new message | pass |
| SSE `GET /api/events/stream?notificationCursor=` | 200, `event: CatchUp` `{"status":"live","retentionGap":false,"cursor":"n1.b38f7e261aa74a64.9007199254740991"}` | 422, `propertyPath` `notificationCursor`, `code` `format`, the new message | pass |
| WebSocket `GET /api/events/ws?notificationCursor=` | 101, `{"catchUp":{"status":"live","retentionGap":false,"cursor":"n1.b38f7e261aa74a64.9007199254740991"}}` | 422 before the upgrade, same violation and message | pass |
| GraphQL `notifications(after:)` | `resumeCursor` `n1.b38f7e261aa74a64.9007199254740991` | `VALIDATION_FAILED`, violation `after`/`format`, the new message | pass |
| GraphQL `events(notificationCursor:)` over graphql-sse GET | stream held open, keep-alive `:` only, no error (round 1: no `live` result on GraphQL then; since review 5 the `live` signal is a `CatchUp` event, see `docs/streaming-protocol.md`) | `event: next` with `VALIDATION_FAILED`, `notificationCursor`, `format`, the new message, then `event: complete` | pass |

Contract and docs: the bound 9007199254740991 is stated in the OpenAPI descriptions of `notificationCursor` (both stream routes, `spec.yaml` 311, 447), of `after` (938) and in the 422 description of the list (1029); in the GraphQL descriptions of `notifications` and `events` (`spec` 106, 114); in `docs/notification-history.md` 95 ("The cursor") and `docs/streaming-protocol.md` row 6a (93). The wording differs slightly between places ("a key of at most", "the key at most") but the number and its meaning agree everywhere. The response-side patterns of `syncCursor`, `nextCursor` and `resumeCursor` (`spec.yaml` 1825, 1876, 1886) still say `[0-9]{1,16}` without the bound; they describe values the service emits, so this is acceptable. ADR 0031 (line 13) gives the grammar without the bound; FR-23 does not ask for it. **QA-1: closed.**

### Regression re-runs of the round-1 scripts

| Script | Checks | Result |
| --- | --- | --- |
| `t_rest.py` (TC-REST-01 to 17, TC-PAR-01 to 03: cursor grammar, conflicts, views, REST = GraphQL) | 62 | all pass; TC-REST-09 with key 9007199254740991 → 200 |
| `t_sse.py` (TC-SSE-01 to 09) | 24 | all pass |
| `t_ws2.py` (TC-WS-01, 06, 07) | 4 | 3 pass; TC-WS-07 got the four replayed frames before the `unsubscribe` arrived: the replay was already written (O-4 of round 1, the command applies only to frames not yet written) |
| `t_ws3.py` (TC-WS-07 with the store wait held: lag 605 at open) | 1 | pass: `OPEN`, `SEND unsubscribe` at 61 ms, only `{"catchUp":{"status":"live","retentionGap":false,"cursor":"0"}}` |
| `t_state.py` (TC-ST-01 to 11) | 32 | all pass, node B digest = node A |

### Exploratory cases (new in round 2)

| Id | Case | Verdict | Evidence |
| --- | --- | --- | --- |
| X1-01 | `after`+`since`+`types=order.paid,task.assigned`+`withoutProject=true` together (12 entries, 3 types, 2 projects) | pass | the 2 expected ids; GraphQL with the same arguments returns the identical page (X1-01b) |
| X1-02 | `since`+`types`+`projectId=p1`, walked with `limit=1` via `nextCursor` and the same `since` | pass | 3 pages, the 3 expected ids, once each |
| X1-03 | `limit` 1, 100 (200), 101, 0, -1, `1.0`, `%201` (422 `range`) in `since` mode | pass | `01` and `+1` are accepted as 1 (O-8) |
| X1-04 | `since` `9999-12-31T23:59:59.999Z` → 200 empty; `1970-01-01T00:00:00Z` → 12; `1969-12-31T23:59:59.999Z` and `0000-...` → 422; nine fraction digits, ten fraction digits, `+00:00`, `23:59:60Z` → 200; `-00:00`, `... Z` → 422 | pass except one | **fail (QA-2):** `2026-12-05t22:33:35.621z` → 422 `since`/`format` |
| X1-05 | `types` encodings: `%2C` = literal comma (identical page); duplicates count once; empty, lone, leading, trailing and double comma → 422 `required`; upper case, trailing space → 422 `pattern`; `crm.broadcast` (not a history type) and an unknown well-formed type → 200 empty | pass | GraphQL `types: []` → `VALIDATION_FAILED` `required`; duplicates → same 4 items |
| X1-06 | cursor key 0, `0000000000000001`, zero-padded middle key | pass | 200 with 12, 12 and 6 items; `resumeCursor` canonical |
| X2-00 | GraphQL `since: "2026-12-05t00:00:00z"` | **fail (QA-2)** | `VALIDATION_FAILED`, `since`, `format` (parity with REST holds) |
| X2-01 | 30 entries walked with `limit=4`; after each page the next two unseen entries are deleted and the third marked read, and one already-seen entry is deleted | pass | the 20 survivors once, in arrival order, none of the 10 deleted; `after=0` afterwards: survivors minus the deleted-behind one, the 4 marked ones `read: true`, order unchanged |
| X2-02 | 5 new arrivals produced between page 2 and 3 of a `limit=3` walk | pass | the 10 originals, then the 5 new, once |
| X2-03 | `If-None-Match` lists on `/state`: `"x", T`, `T, "x"`, `"x",T`, `W/"x", W/T`, `W/T`, `"x", *`, ` T `, `T,`, `,T`, `"x",,T` → 304; `"a","b"`, lower-case `w/T`, unterminated tag, `"D1..."`, `T T` (no comma) → 200 | pass | 15 checks |
| X2-04 | GraphQL `ifNoneMatch` `"x", T`, `W/T`, `*` → `unchanged: true`; `"x"` → false | pass | parity with REST |
| X2-05 | two `If-None-Match` header lines, `"x"` then the current tag | **fail (QA-3)** | 200 with the body; the reverse order → 304 |
| X3-01..07 | the owner's hash `nh:{o}:n` deleted while a catch-up SSE stream is open, then a live event | pass | the ingest creates a new epoch (`90a1fd0a80f04ad5` → `c199f61b23f745ad`); the open stream's live frame still carries the old epoch (`n1.90a1fd0a80f04ad5.108905`, O-7); the old cursor → 410 (now 409); `after=0` → all 3 entries with new-epoch cursors, old keys kept; a new-epoch cursor of the first entry → the other two; `newestCursor` of `/state` = `resumeCursor` of `after=0`; the ETag changed. A second `DEL` followed only by a read: the read creates a third epoch, the previous one → 410, the stream with the fresh `resumeCursor` → `live` |
| X4-01..03 | reconnect storm: 60 concurrent SSE reconnects, half with `Last-Event-ID` below the cursor, half above it, one live event during the storm | pass | all 200; one distinct frame sequence per variant; no frame at or below the floor; the live event written once per stream after `CatchUp live` |
| X4-04..08 | live frames on a catch-up stream: `crm.broadcast` for the user, a broadcast without `userId`, `load.test` (none a history type) → no `cursor`; a stored `order.paid` → cursor | pass | an `order.paid` older than `HISTORY_TTL` (not stored) carries a cursor (O-6); `after` with it returns the later stored one |
| X5-01..03 | GraphQL subscription `events(notificationCursor)` over graphql-sse POST (JSON body) and GET (`EventSource` form) | pass | replay of the user-only view, then the live event, every result with `cursor` `n1.<epoch>.<id>`; unknown cursor → `CURSOR_UNKNOWN` then `complete`; `lastEventId` above the cursor is the floor |
| X5-04 | `graphql-transport-ws` and `graphql-ws` upgrade on `/api/graphql` | pass | 400 problem (`missing field query`); no WebSocket transport is offered for GraphQL (documented: graphql-sse only), no 101, no 5xx |
| X6-01/02 | `Last-Event-ID` / `lastEventId` 9007199254740991, 9007199254740992, 18446744073709551615 beside a valid `notificationCursor` (SSE header, SSE parameter, WebSocket) | pass | the `CatchUp` cursor is always reusable: the floor itself when it is at most 2^53-1 (`n1.<e>.9007199254740991`), the given cursor when the floor is above the bound; REST `after` with it → 200, the stream → 200 |

### Defects found in round 2

| Id | Severity | Req | Title |
| --- | --- | --- | --- |
| QA-2 | minor | FR-4, FR-8, NFR-7 | `since` refuses an RFC 3339 time with lower-case `t` and `z`, which the published `format: date-time` admits |
| QA-3 | minor | FR-10, FR-24 | `If-None-Match` sent as several header lines: only the first line is compared |

#### QA-2 (minor): lower-case `t` / `z` in `since` is refused

- **Requirement:** FR-4 says `since` is "an RFC 3339 time in UTC"; the OpenAPI parameter is `type: string, format: date-time` (`spec.yaml` 944-950). RFC 3339 §5.6 (note under the ABNF) allows `t` and `z` in lower case; a specification may restrict them to upper case, but neither the contract, the docs (`docs/notification-history.md` 97) nor the violation message does so. NFR-7 asks the contract to describe the API.
- **Reproduction** (node at `3b3d65f`, any owner `o` with notifications):
  ```sh
  curl -s "localhost:8191/api/notifications?userId=$o&since=2026-12-05T22:33:35.621Z"   # 200, 12 items
  curl -s "localhost:8191/api/notifications?userId=$o&since=2026-12-05t22:33:35.621z"   # 422
  ```
  GraphQL `notifications(userId: $o, since: "2026-12-05t00:00:00z")` → `VALIDATION_FAILED` with the same violation.
- **Expected:** the lower-case form is accepted like the upper-case one, or the contract says that `T` and `Z` must be upper case.
- **Actual:** 422 `{"propertyPath":"since","message":"A since time must be an RFC 3339 time in UTC.","code":"format"}` — the message names a grammar the value satisfies (the same pattern as QA-1).
- **Impact:** low. Clients normally emit upper case (`toISOString()`), but a generated client or a validator that trusts `format: date-time` may send lower case and gets a 422 whose text it satisfies.
- **Suspected location:** `since_of` at `crates/notification/history/application/src/http/dto.rs:305` reuses `OccurredAt::parse` (`crates/notification/history/domain/src/value_object/occurred_at.rs:48-52`, `strip_suffix('Z')`, and the separator table at :14, `(10, b'T')`), which is deliberately strict for the envelope's `occurredAt` (#17); message at `crates/notification/history/domain/src/error.rs:57`.
- **Suggested fix:** keep `OccurredAt::parse` strict for the envelope; in `since_of`, accept the RFC 3339 lower-case letters by upper-casing the character at index 10 and a trailing `z` before parsing (only those two positions), with unit tests for `t`/`z`; or keep the refusal and state it: "an RFC 3339 time in UTC with upper-case `T` and `Z`" in the `since` description (REST and GraphQL), the violation message and `docs/notification-history.md`, then regenerate the snapshots through make.

#### QA-3 (minor): only the first `If-None-Match` header line is used

- **Requirement:** FR-10 (304 when `If-None-Match` holds the current digest); the parameter text says "one tag, a list of tags, a weak tag or `*`" (`crates/notification/history/application/src/http/dto.rs:39`). RFC 9110 §5.3: a list-based field sent as several field lines is equivalent to one line with the values joined by commas, and intermediaries may split or join them.
- **Reproduction** (node at `3b3d65f`, owner `o` with current tag `T`, e.g. `"d1.bcf5e26b5dcf43da.108783.0.1.12"`):
  ```sh
  curl -s -o /dev/null -w '%{http_code}' -H 'If-None-Match: "x"' -H "If-None-Match: $T" "localhost:8191/api/notifications/state?userId=$o"   # 200
  curl -s -o /dev/null -w '%{http_code}' -H "If-None-Match: \"x\", $T"              "localhost:8191/api/notifications/state?userId=$o"   # 304
  curl -s -o /dev/null -w '%{http_code}' -H "If-None-Match: $T" -H 'If-None-Match: "x"' "localhost:8191/api/notifications/state?userId=$o"   # 304
  ```
- **Expected:** 304 in all three cases.
- **Actual:** 200 with the full body when the matching tag is on a second header line.
- **Impact:** low. Browsers send one line; a proxy or gateway that splits the list makes the client miss the cheap 304 (a full answer instead, so no wrong data, only lost savings).
- **Suspected location:** `crates/notification/history/application/src/http/handler.rs:274-276`: `headers.get(IF_NONE_MATCH)` returns the first value only.
- **Suggested fix:** read every line, e.g. `headers.get_all(IF_NONE_MATCH).iter().filter_map(|v| v.to_str().ok()).collect::<Vec<_>>().join(",")`, and pass that to `matches_tag` (or test each line with `any`); add a handler test with two header lines.

### Observations (round 2, not defects)

- **O-6:** on a catch-up stream, a live frame of a history type whose event is not stored (here `occurredAt` older than `HISTORY_TTL`) still carries a cursor. The cursor is a position in arrival order, so `after` with it is correct (it returned the later stored notification); FR-14 builds the live cursor from the frame id.
- **O-7:** when the owner's hash `n` disappears while a catch-up stream is open, the stream keeps writing cursors of the old epoch; the client's next `after` gets 410 (409 since 2026-12-06) and lists from scratch. Safe (no silent loss) and consistent with `docs/notification-history.md` 134; in normal operation every write refreshes `n`.
- **O-8 (pre-existing, #17 list parsing):** `limit=01` and `limit=+1` are accepted as 1.
- **O-9:** a floor (`Last-Event-ID`) above the cursor key bound leaves the `CatchUp` cursor at the given cursor, while a floor at most 2^53-1 moves it to the floor; both cursors are accepted again by REST and the stream.
- **O-10:** GraphQL subscriptions are served over graphql-sse only (POST and GET); a graphql-ws or graphql-transport-ws upgrade is a 400, as documented. "Both transports" was therefore tested as graphql-sse POST and GET.

### Not executed in round 2, and why

- `make smoke-load-tests`, coverage and mutation gates, `graphql-diff`, `kubeconform`: as in round 1 (a second compose stack, owned by the verification story, npm and schema downloads failing TLS through the proxy). `validate-contract-snapshots` was run instead for the snapshots.
- Helm, configuration, failure-injection, retention and rolling-deploy cases of round 1: not re-run; `4796392` changes only descriptions, messages, docs, snapshots and tests, and the automated suites cover them.

### Clean-up of round 2

Nodes A and B (started for this round) were stopped before the integration and e2e suites; no service process of this round is left. No `docker pause` or Valkey loop was used; the keys deleted on purpose belong to the test owners `qa18-ep-*` only. The f17 stack is up. This section is left uncommitted.

QA-R2: defects=2 (blockers=0 majors=0 minors=2)

### QA-2/QA-3 resolution

Fix commit `2121538` (`fix(#18): accept a lower-case t and z in since and read every If-None-Match line`) closes both defects.

- **QA-2:** `since_of` makes a lower-case `t` and `z` upper case before `OccurredAt::parse`; the envelope parser is not loosened. Tests: unit cases in `http/dto/tests.rs` (lower-case equals upper-case; non-RFC values still `Since`) and a REST = GraphQL parity test in `parity.rs` for `2026-12-01t10:00:00z`.
- **QA-3:** the state route reads every `If-None-Match` line with `get_all` and joins them with commas; a line that is not header text still makes the header no match (200). Tests in `state_routes.rs`: two lines `"x"` then the current tag give 304 (also in the other order), two stale lines give 200, a binary line gives 200.

Gates: lint-code, complexity, architecture, format-check, docs-check, `mutation-tests-diff base_ref=HEAD` (6 mutants: 4 caught, 2 unviable, 0 missed, 0 timeout); on the final tree unit-tests (4 649), integration-tests (365), e2e-tests (90 scenarios), tests-with-coverage, validate-contract-snapshots and openapi-diff pass.

## Round 3 (QA-R3)

Item: branch `feat/18-notification-catch-up` at `58b73c9` (QA-2/QA-3 fix `2121538`). Date: 2026-12-05. The service binary was rebuilt at `58b73c9` in the existing `target/` (`cargo build --bin service`, incremental, no new target directory). Nodes A (`localhost:8191`, group `qa18-A`) and B (`localhost:8192`, group `qa18-B`) ran against the f17 stack, as in rounds 1 and 2. Raw evidence: the local QA run logs — `results.tsv` (the new round-3 checks, 206 rows), `results-regression.tsv` (the re-runs of the round-1/2 scripts), `t_r3a.py` (QA-2/QA-3 re-test and the strict envelope), `t_r3ws.py` and `t_r3ws_raw.py` (WebSocket commands against the `CatchUp` signal), `t_r3x.py` (state headers, methods, GraphQL `ifNoneMatch`, query-string abuse, metric cardinality), `t_x5r.py` (X5-01 timing re-run), `t_*.out`, `unit.log`, `int.log`, `e2e.log`.

### Summary of round 3

| | Count |
| --- | --- |
| new checks recorded (`results.tsv`) | 206: 205 pass, 1 fail of the harness (X5-01r with a 4 s window, see below) |
| QA-2 / QA-3 re-test and strict envelope | 60, all pass |
| round-1/2 scripts re-run (`t_rest`, `t_sse`, `t_ws2`, `t_ws3`, `t_state`, `t_x1`..`t_x6`, `t_x2b`) | 215 recorded + 1 manual (`t_ws3`): 213 pass, 3 fail, none a defect (see "Regression re-runs") |
| exploratory checks (new in round 3) | 146: 145 pass, 1 harness timing |
| new defects | 0 |

| Automated suite (through make, against the running f17 stack, nodes A and B stopped first) | Result |
| --- | --- |
| `make -o ensure-deps unit-tests` | 4 649 tests run, 4 649 passed, 0 skipped (11 more than round 2: the tests of `2121538`); documentation tests passed; `EXIT 0` |
| `make -o ensure-deps integration-tests` | 365 tests run, 365 passed, 0 skipped; `EXIT 0` |
| `make -o ensure-deps e2e-tests` | 12 features, 90 scenarios (90 passed), 748 steps (748 passed); `EXIT 0` |

### QA-2 re-test (`since` with a lower-case `t` / `z`)

Owner `qa18-r3qa2-*`, 6 `order.paid` entries 10 s apart; `since` = the time of entry 2 plus 5 s, so entries 3 to 5 are expected (script `t_r3a.py`).

| Value of `since` | REST `GET /api/notifications?since=` | GraphQL `notifications(since:)` |
| --- | --- | --- |
| `...T...Z` (control), `...t...Z`, `...T...z`, `...t...z` | 200, the same 3 ids, in arrival order | the same 3 ids; `resumeCursor` equal to REST in all four |
| `...t...+00:00`, `...t...` with nine fraction digits and `z` | 200, the same 3 ids | — |
| `2026-12-05tt10:00:00z`, `2026-12-05z10:00:00Z`, `...00t`, `...00zz`, `...+00:00z`, `2026-12-05 10:00:00z`, no offset, `t`, `z`, empty, a trailing NUL, a Cyrillic `т` | 422, `propertyPath` `since`, `code` `format` | `VALIDATION_FAILED` on `since` |

The fix upper-cases every `t` and `z` of the value (`dto.rs:307`, `text.replace('t', "T").replace('z', "Z")`), not only the two RFC positions; since the grammar has no other letter, every misplaced letter is still refused (rows above). **Strict envelope path unchanged:** four `order.paid` envelopes for owner `qa18-r3env-*` with `occurredAt` `...t...z`, `...t...Z`, `...T...z` and `...T...Z`: `notification_records_rejected_total{reason="invalid_occurred_at"}` rose by exactly 3 and only the upper-case envelope is stored (`after=0` lists its id only). **QA-2: closed.**

### QA-3 re-test (several `If-None-Match` lines)

Owner `qa18-r3qa3-*`, tag `T` = `"d1.1422722a5c794c5f.108961.0.1.2"`; every case on node A and node B (curl with several `-H` lines).

| Header lines | A | B |
| --- | --- | --- |
| `"x"` then `T` | 304 | 304 |
| `T` then `"x"` | 304 | 304 |
| `"x"` then `"y"` | 200 | 200 |
| `"a"`, `"b", "c"`, `T` (three lines, a list inside one) | 304 | 304 |
| `"a"` then `W/T` | 304 | 304 |
| `"a"` then `*` | 304 | 304 |
| an empty line then `T` | 304 | 304 |
| `T` split across two lines | 200 | 200 |
| a line with obs-text (`"é"`, Latin-1) then `T` | 200 (documented in the fix: a line that is not header text makes no match) | — |

GraphQL `ifNoneMatch` `"x", T` and `"x",T` → `unchanged: true`, `"x"` → false (parity). **QA-3: closed.**

### Regression re-runs of the round-1/2 scripts

| Script | Checks | Result |
| --- | --- | --- |
| `t_rest.py` | 62 | all pass |
| `t_sse.py` | 24 | all pass |
| `t_ws2.py` | 4 | 3 pass; TC-WS-07 again got the replay before the `unsubscribe` arrived (the known race O-4 of round 1, as in round 2) |
| `t_ws3.py` (TC-WS-07 with the store wait held) | 1 | pass: lag 937 at open, `SEND unsubscribe` at 61 ms, only `{"catchUp":{"status":"live","retentionGap":false,"cursor":"0"}}` |
| `t_state.py` | 32 | all pass, node B digest = node A |
| `t_x1.py` | 35 | all pass |
| `t_x2.py` | 24 | 23 pass: X2-00 (GraphQL lower-case `since`) and X2-05 (two header lines) now pass; X2-01 fails by a flaw of this first version of the script (it deletes `ids[len(seen)]`, which after the first deletions is an entry already seen, while its expectation drops it as "ahead"); round 2 replaced the case with `t_x2b.py` |
| `t_x2b.py` (X2-01 corrected) | 2 | pass |
| `t_x3.py`, `t_x4.py`, `t_x6.py` | 9, 8, 7 | all pass |
| `t_x5.py` | 10 | 9 pass; X5-01 GET missed the live event inside its 4 s window. Re-run (`t_x5r.py`): 12 runs, GET and POST with 4 s and 8 s windows: every 8 s run got the live event (6/6), two 4 s POST runs missed it, and the missed event was in the replay of the next run (the frame count grew by 2). `kafka-console-producer` takes 1.98–2.19 s to start (measured), so an event produced at 2 s arrives at about 4 s, the end of the window: harness timing, not a loss |

### Exploratory cases (new in round 3)

| Id | Case | Verdict | Evidence |
| --- | --- | --- | --- |
| R3-ST-01 | `If-None-Match: *` on a known owner and on an unknown owner (zero digest) | pass | 304 both; the zero tag of one unknown owner also matches another unknown owner (same state) |
| R3-ST-02 | empty value, only spaces, `W/*` | pass | 200 with the body |
| R3-ST-03 | mixed weak and strong: `W/"x", T` and `"x", W/T` | pass | 304 |
| R3-ST-04 | `W/ T` (space after `W/`), tag without quotes, `"x"T` (no comma), comma inside a quoted tag | pass | 200 |
| R3-ST-05 | whitespace: tab separators, leading tab | pass | 304 |
| R3-ST-06 | the tag of another owner alone / followed by the own tag | pass | 200 / 304 |
| R3-ST-07 | very long: 1 000 tags with `T` last (14 KB), 8 KB and 64 KB values with `T` last | pass | 304 in 6–8 ms |
| R3-ST-08 | 200 KB and 1 MB values | pass | refused by the HTTP server (431 / connection refused), no 5xx, the node keeps serving |
| R3-ST-09 | 50 header lines with `T` last / 120 header lines | pass | 304 / bare 431 (more than 100 header fields, the documented limit of the HTTP server, `streaming-protocol.md` 100) |
| R3-ST-10 | `If-Match` and `If-Modified-Since` only | pass | 200 (ignored) |
| R3-ST-11 | `garbage, *` | pass (O-11) | 304 |
| R3-ST-12 | `HEAD /api/notifications/state` without and with the current tag | pass | 200 with `ETag`, `Cache-Control: private, no-cache`, `Content-Length: 102`, no body / 304 with `ETag` |
| R3-ST-13 | `OPTIONS`, `POST`, `PUT`, `DELETE`, `PATCH`; a CORS preflight from a foreign origin (no `CORS_ALLOWED_ORIGINS`) | pass | 405 problem with `Allow: GET,HEAD` in every case; `DELETE` does not reach the delete-by-id route |
| R3-ST-14 | `/state/`, `/STATE`, `/state;x`; no `userId`, unknown parameter, `after=0`, `userId=bad id` | pass | 404 for the paths; 422, 200, 200, 422; no 5xx |
| R3-GQL-01 | `notificationState(ifNoneMatch:)` null variable, literal `null`, omitted, `""`, `garbage`, spaces, 10 KB, control characters, `é`, another owner's tag | pass | `unchanged: false`, no error |
| R3-GQL-02 | `ifNoneMatch` `W/T`; 30 KB and 60 KB of tags with `T` last | pass | `unchanged: true` |
| R3-GQL-03 | 70 KB and 100 KB values | pass | 413 problem (`HTTP_MAX_BODY_BYTES`, documented row 2) |
| R3-GQL-04 | `ifNoneMatch: 5`, `ifNoneMatch: ["a"]`, `userId: null`, `userId: "a b"` | pass | GraphQL argument-type errors; `VALIDATION_FAILED` for the bad `userId`; HTTP 200, no 5xx |
| R3-Q-01 | `types` with 100 / 101 names; a name of 128 / 129 characters; 101 distinct names each twice; 100 distinct names ×5 | pass | 200 / 422 `max_items`; 200 / 422 `length`; 422; 200 |
| R3-Q-02 | `types` with `%ZZ`, `%00`, `%C3%A9`, `%252C` (double-encoded comma), 1 000 commas, 60 KB of one repeated name | pass | 422 `pattern` ×4, 422 `required`, 200 (duplicates count once, as in X1-05) |
| R3-Q-03 | repeated `types=` or `since=` parameters | pass | 400 problem (documented: "A repeated parameter is a 400 problem", `notification-history.md` 77) |
| R3-Q-04 | `since` of 10 KB, with an unencoded `+` (a space), with `%00`; `since[]=`; 1 000 fraction digits; `%2B00:00` | pass | 422 `format` ×3; 200 (unknown parameter ignored); 200 (RFC 3339 `time-secfrac` is `1*DIGIT`); 200 |
| R3-Q-05 | request target above 65 534 bytes | pass | bare 414 (documented) |
| R3-Q-06 | GraphQL parity: 101 names, a NUL in a type, `since` of 10 KB, `since` with NUL | pass | `VALIDATION_FAILED` each |
| R3-WS-01 | WebSocket command sent 0 to 40 ms after `OPEN` (10 delays × `unsubscribe order.paid` / `subscribe task.assigned`), 100 stored entries | pass | each time the whole replay (100 frames, all with `cursor`) was written before the command, the signal `live` carried the cursor of the last replayed frame; one signal, last; no duplicate; arrival order |
| R3-WS-02 | the command pipelined in the same TCP write as the handshake (before the replay), raw socket client, 4 runs | pass | `unsubscribe order.paid`: only the 25 `user.created` frames, none with `cursor`, signal `{"status":"live","retentionGap":false,"cursor":"0"}` (the given cursor); `subscribe task.assigned`: 100 frames, none with `cursor`, no `task.assigned` replayed, signal cursor `"0"` (`streaming-protocol.md` 142) |
| R3-WS-03 | the command while the client does not read (receive buffer 1–8 KB, 0.3–1.0 s pause, entries with 256-character `orderId`) | pass, but mid-replay not reached (O-12) | the server had already handed the whole replay to the kernel (`/proc/net/tcp` server `tx_queue` 40 403 bytes), so every frame carried its cursor and the signal the last cursor |
| R3-WS-04 | command after `live` (`subscribe task.assigned`, `unsubscribe user.created`), then three live events | pass | one signal only (the replay cursor); live frames of the kept and added types, none with `cursor`; no `user.created` after its unsubscribe; control without command: live frames carry `cursor` |
| R3-WS-05 | a no-op `subscribe` of a held type, `{"action":"jump"}`, `hello`, `subscribe ["Bad Type"]` at 0 ms | pass | replay intact with cursors, one signal; error frames `{"error":"invalid command"}` / `{"error":"invalid event type name"}`; connection stays open |
| R3-CARD-01 | 150 rounds of random `userId`, `types`, `after` cursors, `If-None-Match` tags, bad types and unknown paths on REST and GraphQL; 30 catch-up SSE streams with random types and owners; 80 envelopes with random unknown types, scoped and unscoped | pass | `/metrics` of node A: 88 series before and after, no new series; node B: no new series (`event_type` stays bounded by `(other)`, no label carries an owner, type, cursor or path) |

### Defects found in round 3

None.

### Observations (round 3, not defects)

- **O-11:** `*` is accepted as a member of a list (`garbage, *`, also `"x", *` in round 2) and answers 304. RFC 9110 §13.1.2 has `*` only as the whole field value; a client that sends `*` in a list asked for "any representation", so the 304 is harmless. `crates/notification/history/application/src/state.rs:53-55` (`candidate == "*"` for every list member). Optional: honour `*` only when it is the whole (trimmed) value.
- **O-12:** a WebSocket command in the middle of a replay cannot be reached from a client on loopback: the replay of the cap (100 entries, at most about 40 KB with the largest parameters) fits the server's socket send buffer, so it is written before any command is read. Command before the replay (R3-WS-02, and `t_ws3.py` during the store wait) and after `live` (R3-WS-04) were tested end to end; mid-replay is covered by unit tests: `crates/notification/event-stream/application/src/http/socket/tests.rs:1360` and `:1469`, `crates/notification/event-stream/application/src/http/catch_up/tests.rs:743` and `:759`.
- **O-13:** the QA-2 fix upper-cases every `t` and `z` of `since`, not only the separator and the suffix (`dto.rs:307`). No value that is not RFC 3339 is accepted by it (R3-QA2 refusals above); noted for the reader of the code.
- **O-14:** the round-1 script `t_x2.py` X2-01 and the 4 s window of `t_x5.py` X5-01 are harness flaws (above); `t_x2b.py` and `t_x5r.py` supersede them.

### Not executed in round 3, and why

- Mid-replay WebSocket command end to end: not reachable from a black-box client (O-12); covered by the unit tests named there.
- `make smoke-load-tests`, coverage and mutation gates, `graphql-diff`, `openapi-diff`, `kubeconform`: not run by this round (a second compose stack, owned by the verification story; npm and schema downloads fail TLS through the proxy). `2121538` was gated by its author with `mutation-tests-diff`, `tests-with-coverage`, `validate-contract-snapshots` and `openapi-diff` (QA-2/QA-3 resolution above); not repeated.
- CI results on PR #52 (head `ff70146`, checked 2026-12-05): `GraphQL breaking changes`, `Smoke load tests`, `Tests and coverage`, `End-to-end tests`, `Contract snapshots` and `OpenAPI lint` passed, so the gates that this round could not run locally ran there. `Schemathesis` failed on ST202 cases (a combination of parameters answered 422, an unknown cursor 410) and `OpenAPI breaking changes` failed. The user decided on 2026-12-06 that the refused combinations and the unknown cursor answer 409 instead of 422 and 410 (same problem bodies, title `Conflict`; GraphQL keeps its codes), which clears the Schemathesis cases (see the dated note at the end of this report). The CI job `OpenAPI breaking changes` fails because the SSE response schema is now a `oneOf` (event frame | CatchUp frame); the user approved it and the label `approved-breaking-change` is on the PR, so the failure is expected and approved. The four mutation shards were still running at that time.
- Helm, configuration, failure injection, retention and rolling-deploy cases of round 1: not re-run; `2121538` touches only `since_of`, the `If-None-Match` reading of the state route and their tests.

### Clean-up of round 3

Nodes A and B (started for this round) were stopped before the integration and e2e suites; no node, WebSocket client or curl stream of this round is left. A service on port 18181 with the group `qa18-st` (started at 23:22 from this worktree, not by this round) was left untouched. While this section was written, another process began uncommitted edits in this worktree to `crates/notification/event-stream/application/src/http/dto.rs` and `handler.rs` (a `CatchUp` SSE frame schema; first modified 23:26:03 UTC, after the e2e suite finished at 23:24:40, and `git status` was clean at the start of the round), so every result above is of `58b73c9` unchanged; QA did not touch those files. Only test owners `qa18-r3*`, `qa18-card-*` and the random owners of R3-CARD were written. The f17 stack is up.

QA-R3: defects=0 (blockers=0 majors=0 minors=0)

### Note of 2026-12-06: statuses changed to 409

The rows above record what each round observed. Since the user decision of 2026-12-06 (Schemathesis), the `conflict` violations of `GET /api/notifications`, the `required` violation `userId` with a well-formed `notificationCursor` on the SSE and WebSocket routes, and the unknown cursor (`/problems/cursor-unknown`) answer 409 with the title `Conflict` where the rows say 422 or 410; the `type`, `detail` and `violations` of the bodies and the GraphQL codes are unchanged, `status` is 409 and `title` is `Conflict`, and single-parameter `format`, `range`, `length` and `pattern` violations stay 422.

## Round 4 (QA-R4)

Item: branch `feat/18-notification-catch-up` at `a4d2ac0` (the 409 change is `04fe768`; `a4d2ac0` only adds deadlines to the feed tests). Date: 2026-12-06. Binary rebuilt at `a4d2ac0` (`cargo build --bin service`).

Nodes, all against the f17 stack:
- A (`localhost:8191`) and B (`localhost:8192`) in one group `qa18-A`. From the rolling-deploy block on, A ran with `CORS_ALLOWED_ORIGINS=https://app.example.com` and `LOG_LEVEL=debug`.
- C (`localhost:8194`) with `VALKEY_URLS=`.
- The #17 pod (`8bdadf6`, `localhost:8193`) in group `qa18-A`.

Raw evidence (scripts, per-check results, gate logs, the CI table of the head) is in the local QA run logs of round 4; it is not kept in the repository. The numbers below are the record.

### Summary of round 4
| | Count |
|---|---|
| checks recorded (last verdict per check) | 595: 584 pass, 1 fail (R4-1), 9 harness rows superseded by a corrected re-check, 1 not run locally (AUTO-17, green in CI) |
| cases of test-cases.md re-executed | all 140, plus 26 new cases for the 409 change (TC-REST-20..25, TC-PAR-04/05, TC-SSE-10..13, TC-WS-08, TC-GQS-05, TC-CORS-02, TC-DIS-08, TC-MET-06, TC-EXP-10) |
| new defects | 1 minor (documentation) |

| Suite and gate (make, `-o ensure-deps`) | Result |
|---|---|
| unit-tests | 4 679 run, 4 679 passed; doc tests passed |
| integration-tests | 365 run, 365 passed |
| e2e-tests | 12 features, 94 scenarios, 780 steps, all passed |
| tests-with-coverage | 5 044 tests; lines 100%, functions 100% |
| mutation-tests-diff base_ref=b9828b5 | 12 mutants: 7 caught, 5 unviable, 0 missed |
| format-check, lint-code, lint-rustdoc, complexity, architecture, docs-check, validate-configuration, validate-invariants, secrets-scan, validate-architecture-model, validate-manifest, check-security, unused-dependencies, check-requirements, check-event-types, validate-contract-snapshots, validate-openapi-spec | pass |
| openapi-diff | exit 2 on the approved `oneOf` of the SSE response only |
| schemathesis-validate (node A) | 589/589 passed |
| lint-yaml, lint-prettier, lint-load-tests, graphql-diff, kubeconform | not conclusive: downloads fail TLS through the sandbox proxy |
| CI on a4d2ac0 | every check green, including Schemathesis, OpenAPI and GraphQL breaking changes, 4 mutation shards, smoke load tests, crate isolation, Helm on kind, image scan |

### The 409 change, end to end
| Case | Observed |
|---|---|
| TC-REST-14: the six refused combinations | each 409 `application/problem+json`, title `Conflict`, type `/problems/validation-failed`, one violation `conflict` on `after`, `since`, `types`, `projectId`, `withoutProject`, `withoutProject` |
| TC-REST-20: 409 against 422 bodies | the same members and the same detail `The request failed validation.` |
| TC-REST-21: a single-parameter fault beside a conflict (8 combinations), or a missing `userId` | 422 on the faulty parameter, never 409 |
| TC-REST-08 and 23: unknown `after` (another owner, forged epoch, unseen owner, with `limit`, `since` or a view) | 409, six bodies byte-equal, `/problems/cursor-unknown`, title `Conflict`, fixed detail, no `violations` and no owner data; `HEAD` 409 with no body |
| TC-REST-22: unknown cursor plus a conflict; plus bad `types` | 409 validation body (no store read); 422 |
| TC-REST-24: unknown cursor with every master paused | 503 history unavailable. A conflict stays 409. After unpause the cursor is 409 again |
| TC-REST-25: 60 parallel requests on A and B | 409 with one body (unknown); 409 with one body (conflict); 200 empty (newest cursor) |
| TC-SSE-08 and 10: cursor without `userId`; with `projectId` but no `userId` | 409, title `Conflict`, `userId`/`required` "userId is required with notificationCursor", cursor not echoed; 409 |
| TC-SSE-11: malformed cursor without `userId` (SSE and WS) | 422 with two violations (`notificationCursor`/`format`, `userId`/`required`) |
| TC-SSE-12: beside bad `Last-Event-ID`, bad `types`, bad `projectId`; repeated cursor; `userId=` empty; `HEAD` | 400; 422; 422; 400; 422 `length`; 409 with no body |
| TC-SSE-13 and TC-DIS-08: store down; node C | 409 before the 503 on SSE and WS; a list conflict on node C is 409 |
| TC-WS-04 and 08: upgrade headers / plain GET / allowed Origin / disallowed Origin / real client | 409 / 409 / 409 / 403 / never `OPEN` |
| TC-PAR-05 | SSE and WS 409 bodies byte-equal |
| TC-PAR-02/03/04: GraphQL conflicts and unknown cursor | HTTP 200, `VALIDATION_FAILED` with the REST 409 violation; `CURSOR_UNKNOWN` with the REST detail |
| TC-GQS-04/05: subscription cursor without `userId`; malformed cursor without `userId` | HTTP 200, `VALIDATION_FAILED` then `complete` (one or two violations) |
| TC-CORS-02 | a 409 carries `access-control-allow-origin` for the allowed origin |
| TC-MET-06 | `requests_total{mode="after",outcome="cursor_unknown"}` +1; conflicts and 422s are not counted (unchanged) |
| R4-X boundaries | see the list below |
| Schemathesis (`--checks all`, examples and coverage) | 589/589; no ST202 case left |

R4-X boundary results:
- `withoutProject=TRUE`: 422. A repeated `withoutProject`: 400.
- `withoutProject=false&projectId=p1`: 409 in list mode, 200 with `after`.
- `types` with `projectId`: 409 on `types`, in either order.
- `cursor`+`after`+`since`: 409, violation on `since`.
- `cursor=` empty: 422 `format`. `limit=101` beside a conflict: 422 `limit`.
- `%6Frder.paid` is decoded, so 409. `TYPES=` and `types[]=` are ignored (200).
- GraphQL parity holds.

### Re-execution of rounds 1-3
| Script or case | Checks | Observed |
|---|---|---|
| `t_rest` | 62 | pass |
| `t_sse` | 24 | pass |
| `t_ws` | 10 | pass |
| `t_ws2`, `t_ws3` | | pass (TC-WS-07 via `t_ws3`) |
| `t_state` | 32 | pass; node B digest equals node A |
| `t_behind` | 7 | pass |
| `t_down` | 8 | stream ends after 1.0 s with no frame; WS 1011; REST and state 503; health 204; plain stream delivers |
| TC-FI-13 (frozen master of the slot) | | REST, state and SSE end in 1.01 s |
| `t_kafka` | | `behind`; REST 200; health 500 as in #16; `live` after unpause |
| `t_lag` | 6 | pass |
| `t_cap` | 7 | pass |
| TC-CON-02 | | 40 SSE + 40 REST give one sequence |
| `t_roll1`, `t_roll2` | 13 | pass; ROLL-09 digest unchanged, as documented |
| TC-CFG-01..07 | | as expected; the value is never echoed |
| Helm | | lint ×4, unittest 95/95, `helm template` HELM-02..06 |
| TC-DIS-01..07 | | pass |
| TC-SEC-01 | | 4 741 debug lines: no owner id, cursor, epoch or `d1.` tag |
| TC-REST-19 (late event) | | REST and GraphQL pass |
| TC-EXP-09 | | pass |
| `t_qa1`, `t_x1`..`t_x6`, `t_x2b`, `t_x5r`, `t_r3a`, `t_r3ws`, `t_r3ws_raw`, `t_r3x` | | pass |

Everything passes apart from the harness rows below, each of which passes when re-checked.

### Defects found in round 4
| Id | Severity | Title | Location |
|---|---|---|---|
| R4-1 | minor | notification-history.md says `cursor` with `after`/`since` "is the 422 violation `conflict`"; the service answers 409, and line 99, OpenAPI, requests.http and ADR 0031 say 409 | `docs/notification-history.md:97` |

### Observations (not defects)
- **O-15:** Row 6a of `docs/streaming-protocol.md:93` says "one entry in `violations`". Its own text, and the observed answer, add a second entry when `userId` is missing beside a malformed cursor.
- **O-16:** The 409 of `GET /api/notifications` in the OpenAPI snapshot has only the conflict example. The cursor-unknown body (no `violations`) is described only in prose.
- **O-17:** `notification_catch_up_requests_total` counts `cursor_unknown` but no refused request (422 or 409 conflict). This was not changed by 04fe768.
- **O-18:** These are flaws in the QA scripts, not in the service:
  - **H-1:** the round-1 `DEL` loop in `t_behind` raced the start of `docker exec`. It now runs detached as `valkey-cli -r -1 -i 0.001` with a 3.5 s warm-up and key `nh:{progress:qa18-A}`. The GraphQL case can still race about 1 run in 10.
  - **H-2:** the `t_ws` expectation predated an extra frame; it now comes from REST.
  - **H-3:** the TC-WS-07 race O-4; `t_ws3` is the definitive check.
  - **H-4:** 4 s windows were too short for X4-01 and X5-01r. With 8 s windows: 8/8 and 6/6.
  - **H-5:** TC-FI-12c expected 204/503, but #16 answers 500.
  - **H-6:** node A answers the OPTIONS preflight because it has CORS set; node B answers 405 as before. Two round-3 rows also re-checked with their corrected expectations.

### Not executed, and why
- **Not run locally, green in CI:** smoke-load-tests, build-prod-image, image-scan, check-crate-isolation, bats. Reasons: a second compose stack, a release image and long builds on about 12 GB of free disk.
- **Environment, green in CI:** lint-yaml, lint-prettier, lint-load-tests, graphql-diff, kubeconform. The downloads fail TLS through the proxy.
- **Mutation:** the whole-branch run was scoped locally to b9828b5..a4d2ac0; the CI shards are green.

### Clean-up
- Nodes A, B, C and the #17 pod are stopped.
- The Valkey `DEL` and `MONITOR` processes inside the containers were killed, and every paused container was unpaused.
- `target/llvm-cov-target` (8.5 GB) was removed. `target/mutants.diff` was restored. `mutants.out/` holds the scoped run and is git-ignored.
- `git status` is clean at a4d2ac0; no tracked file was edited.
- dockerd was down at the start of the round. I started it, which brought the f17 stack back up. **Both are left running for the other sessions**; this is the one background process I did not stop.

QA-R4: defects=1 (blockers=0 majors=0 minors=1)

Resolution after round 4 (review 5 and the FR/NFR gate, same branch): R4-1 is fixed in `docs/notification-history.md` (409, title `Conflict`, on the later of the two); O-15 is fixed in row 6a of `docs/streaming-protocol.md` ("two when `userId` is also missing"); O-16 is fixed with the cursor-unknown example on the 409 response of `GET /api/notifications` in the OpenAPI snapshot. The round 1-3 rows above that say 410 or 422 for these cases are history: the 409 decision of 2026-12-06 supersedes them.

## Round 5 (QA-R5)

**Head:** fb423ea. **Changes under test:**
- R5-1: no SSE `id:` line after `behind`, a skip or a view change, on the SSE route and the GraphQL GET form.
- R5-2: the GraphQL `live` signal is now an `Event` of type `CatchUp`.
- The k6 catch-up hold and the two OpenAPI 409 examples.

**Environment:**
- The f17 compose stack (Kafka plus a three-node Valkey Cluster). Debug-build nodes in group `qa18-A`:
  - a default node;
  - a cap node (`SUBSCRIBER_BUFFER=4`, `EVENT_REPLAY_MAX_EVENTS=5`);
  - a log-start node (window of 5 events / 2 MiB);
  - the round-4 nodes A, B and C.
- **Client:** Node 22's built-in WHATWG `EventSource` (undici). It reconnects by itself with `Last-Event-ID`, and in page mode it reconnects with `lastEventId`, like the documented page.
- **Connection drops:** a TCP proxy that kills or pauses sockets, and SIGKILL plus restart of a node.

### Cases
| Area | Checks | Pass | Fail |
|---|---|---|---|
| R5-1 `behind`, then drop and reconnect (SSE, GraphQL GET) | 23 | 23 | 0 |
| R5-1 cap skip (SSE, GraphQL GET) | 14 | 14 | 0 |
| R5-1 log-start skip (SSE, GraphQL GET) | 14 | 14 | 0 |
| R5-1 node restart, reconnect without loss or repeat (SSE, GraphQL GET) | 4 | 4 | 0 |
| R5-2 GraphQL `live` CatchUp (POST, GET; gap; no cursor; ids) | 22 | 22 | 0 |
| `behind` then reconnect with the documented `lastEventId` (GraphQL POST, WebSocket) | 2 | 0 | 2 |
| Regression of rounds 1-4 (SSE, WS, GQS, REST, state, behind, cap, 409 suite) | 271 | 268 | 3 (harness) |
| **Total** | **350** | **345** | **5** |

**R5-1 findings:**
- On the SSE route and in the GraphQL GET form:
  - the live frames after `behind`, a cap skip or a log-start skip have no `id:` line and no cursor;
  - `lastEventId` stays at the last frame written in order;
  - after a dropped socket or a node restart, every notification in (cursor, P1] arrived, repeats included, and none was lost.
- In the contiguous case ids keep moving, and a reconnect with the held `Last-Event-ID` and the stale cursor replays nothing.

**R5-2 findings:**
- In POST and GET the `live` signal arrives after the replay as `CatchUp` `{"status":"live","retentionGap":false,"cursor":<last replayed>}`.
- After a trim past `HISTORY_CAP` it carries `retentionGap` true, as REST `after=` reports.
- Its block has no `id:` line. Its `Event.id` is the id of the last event written, `"0"`, or the `Last-Event-ID` floor.
- A subscription without `notificationCursor` gets no `CatchUp`.
- On every event block the `id:` line equals `Event.id`.

**Regression:** the 3 failures are harness rows: the TC-WS-07 race (t_ws3 matches round 4), the R4-X row on `since` accepted in round 4, and fixture drift in TC-CON-02. TC-GQS-01 now expects one `CatchUp` `live` result (R5-2).

### Gates
- validate-contract-snapshots: pass.
- validate-openapi-spec: pass.
- openapi-diff: exit 2, only the approved `response-body-wrapped-in-one-of`.
- schemathesis-validate against a local node: 589/589.
- unit-tests: 4689/4689.
- integration-tests: 365/365.
- e2e-tests: 94 scenarios, 780 steps.
- tests-with-coverage: 5054 tests, lines and functions 100%.
- mutation-tests-diff `base_ref=a4d2ac0`: 14 mutants, 8 caught, 6 unviable, 0 missed.

### Defects
**QA-R5-1 (Major):** after `behind` or a skip, a WebSocket or GraphQL POST catch-up client that reconnects with its last id loses the missed notifications.
- The fix of R5-1 removes only the SSE `id:` line. The WebSocket frame `id` and the GraphQL `Event.id` still carry the ids of live frames written after `behind` or a skip.
- The documented clients (WebSocket: `lastEventId` = id of the last frame; graphql-sse, urql, Apollo: `Last-Event-ID` or `lastEventId` = `Event.id`) reconnect with that id and the stale `notificationCursor`. The floor then drops every missed notification.
- The `live` signal reports `retentionGap:false` with a cursor at the floor (`signal_cursor` = `max(top, floor)`), so the loss is silent.
- **Reproduced at fb423ea** with the GraphQL POST form and the WebSocket route: three notifications lost.
- "Reconnecting a GraphQL subscription" in `docs/streaming-protocol.md` still says the `id:` line "is also `Event.id`".
- **Fix options:**
  - let `notificationCursor` win over the floor in the store replay (repeats are removed by the envelope id);
  - or mark non-resumable ids on WebSocket and GraphQL too;
  - or at least document which id these clients may resume from after `behind`, a skip or a view change.

**Status:** open; it blocks the delivery guarantee for WebSocket and GraphQL POST catch-up clients. Every other R5-1 and R5-2 behaviour passed.

### QA-R5 behaviour coverage

The R5-1 and R5-2 behaviours of this round are covered by automated tests as well as by the live results above:
- the missing `id:` line after `behind` or a skip, and the GraphQL GET `id:` rule: TC-SSE-14 and `ESA/http/catch_up/tests.rs::live_frames_carry_no_cursor_after_the_subscription_capped_its_replay` (and the log-start twin);
- the GraphQL `live` signal as a `CatchUp` event: TC-GQS-01 and TC-GQS-06;
- the reconnect of every transport after `behind`: TC-SSE-15, TC-WS-09 and TC-GQS-07 (added with the fix below).

Resolution after round 5 (review 6, the FR/NFR gate and the same branch): QA-R5-1 is fixed by commit 0f6ff7c (`fix(#18): a catch-up reconnect replays every key after its cursor on every transport`), covered by the tests `a_client_that_reconnects_with_the_id_of_a_live_frame_written_after_behind_loses_nothing` (WebSocket), `a_client_that_reconnects_with_the_event_id_of_a_live_event_written_after_behind_loses_nothing` (GraphQL POST), `a_reconnect_with_the_last_event_id_of_a_stream_that_was_behind_and_went_live_loses_nothing` (SSE), `a_reconnect_with_the_id_of_a_live_frame_written_after_behind_still_receives_what_it_never_wrote` (feed), the contiguous cases `a_contiguous_reconnect_repeats_the_notifications_after_the_cursor_and_loses_none` (WebSocket and GraphQL) and `last_event_id_does_not_drop_a_notification_after_the_cursor_from_the_replay` (SSE), and the feed tests of the replay and of the signal cursor (`the_replay_ignores_the_floor_and_writes_every_key_after_the_cursor` and the tests next to it). The replay of the store ignores the floor, the signal cursor is the last replayed one, and the live part starts after the bound, so a reconnect may repeat a notification and never loses one on SSE, WebSocket and GraphQL. The tests were red before the fix. `docs/streaming-protocol.md`, ADR 0031, D10, D11, FR-15, FR-16, FR-21 and the stories 4.4 to 4.6 are updated; the SSE frame schema no longer requires `id` (R6-2), and the k6 scenario fails a run in which no stream goes live (R6-3).

## Round 6 (QA-R6)

**Head:** 47aa064. **Changes under test (fb423ea..47aa064):**
- With `notificationCursor`, the store replay ignores the `Last-Event-ID` or `lastEventId` floor and writes every key after the cursor. Live delivery starts at rewind(B).
- The `live` signal cursor is the last replayed cursor, or the given cursor when nothing was replayed.
- `SseFrame.id` is optional in OpenAPI.
- k6 `history`: the counters `history_catch_up_stream_live` and `history_catch_up_stream_behind`, and the threshold `count>0`.

**Environment:**
- The f17 compose stack. Debug nodes built at 47aa064, all in group `qa18-A`:
  - A, `:8191`, with CORS for the rerun;
  - B, `:8192`;
  - C, `:8194`, with the history disabled;
  - E, `:8291`, the default node;
  - F, `:8292`, `SUBSCRIBER_BUFFER=4`, `EVENT_REPLAY_MAX_EVENTS=5`;
  - G, `:8293`, `SUBSCRIBER_BUFFER=4` and a window of 5 events / 2 MiB, plus Kafka delete-records;
  - the #17 pod, `:8193`, for the rolling-deploy scripts.
- **Clients:**
  - SSE and GraphQL GET: Node 22's built-in `EventSource`. It reconnects by itself with `Last-Event-ID` and the stale URL cursor. In page mode it reconnects with `lastEventId`.
  - WebSocket and GraphQL POST: a reconnecting client written to the documented rules, sending the id of the last frame or `Event.id`. It runs with two cursor policies:
    - `stale`: it always sends the start cursor;
    - `track`: it sends the last cursor it saw in a frame or in the `live` signal.
- **Connection drops:** a TCP proxy that kills or pauses sockets, and SIGKILL plus restart of a node.

### Cases
| Area | Checks | Pass | Fail |
|---|---|---|---|
| QA-R5-1 re-run (`t_r5other`): `behind`, then reconnect with the last id (GraphQL POST, WebSocket) | 2 | 2 | 0 |
| `behind`, then drop and reconnect (SSE, GET, WS, POST, WS-track, POST-track) | 53 | 53 | 0 |
| Cap skip on node F (6 client variants) | 53 | 53 | 0 |
| Log-start skip on node G (6 client variants) | 53 | 53 | 0 |
| SIGKILL and restart of node E (6 client variants) | 47 | 47 | 0 |
| Contiguous reconnect (6 client variants) | 47 | 47 | 0 |
| Regression, rounds 1-5 (36 scripts) | 649 | 630 | 19 (12 by design under D10, 7 harness or environment) |
| **Total** | **904** | **885** | **19** |

**Every scenario × transport cell checks these properties:**
- Nothing is lost: every owner notification in (C0, end] arrives.
- Nothing is duplicated inside one connection.
- `Event.id` strictly increases inside a connection.
- Repeats across connections all share one envelope id and one content, so a client can remove them by the envelope `id`.
- `behind` carries the given cursor.
- `live` carries the cursor of the last replayed frame, or the given cursor, with `retentionGap:false`.
- Each connection has exactly one signal.
- Replayed frames carry cursors.
- After a skip, no frame on connection 1 carries a cursor past a hole (checked on 12 cap and log-start runs).

**Repeats across connections** (repeated frames / owner frames):

| Scenario | SSE | GET | WS | POST | WS-track | POST-track |
|---|---|---|---|---|---|---|
| `behind` | 3/10 | 3/10 | 3/10 | 3/10 | 3/10 | 3/10 |
| Cap skip | 8/19 | 6/17 | 6/17 | 6/17 | 1/12 | 3/14 |
| Log-start skip | 7/18 | 7/18 | 7/18 | 7/18 | 1/12 | 1/12 |
| Restart | 4/12 | 4/12 | 4/12 | 4/12 | 0/8 | 0/8 |
| Contiguous | 4/9 | 4/9 | 4/9 | 4/9 | 0/5 | 0/5 |

**Findings:**
- QA-R5-1 is fixed. After `behind`, the WebSocket and GraphQL POST clients that reconnect with their last frame id now receive `miss0..2` again.
- The reconnect after a cap skip, a log-start skip or a restart replays every skipped or missed notification on all four transports.
- The `live` cursor equals the last replayed cursor. The `Last-Event-ID` floor no longer raises it: TC-SSE-05b gives `...153404`, the last replayed key, not `max(last, L)`.
- After a trim, `retentionGap` is still true (R5-2-*-09/10/11 pass).

**Regression:**
- **By design under D10 (12):** the floor checks TC-SSE-05, TC-SSE-05b, TC-WS-06 ×2, TC-EXP-04 and X4-03; TC-MET-05 (`floor_dropped` no longer rises); R5-1-BEH-SSE/GQL-10 and R5-1-RST-SSE/GQL-02 (the contiguous and restart reconnects now repeat 9 and 7 frames); R5-2-GET-07 (frames at or below `Last-Event-ID` are replayed).
- **Harness or environment (7):**
  - R3-GQL and R3-Q: uncorrected round-3 rows; the corrected rows pass.
  - R4-X, TC-WS-07 and TC-FI-12c: same as round 4 or round 5.
  - X5-01r: the 4 s window, same as round 4.
  - TC-ROLL-07: in a group of mixed versions the #17 pod owned the partition and does not advance the progress mark. The bound was therefore below the 3 events, and they came through the live path with cursors. The behaviour is the same as at fb423ea, because the floor is 0.
- **Rerun and passed:** the CORS rows (node A restarted with CORS) and the TC-REST rows (fixture `s_p0` rerun first). The t_down rows passed 8/8 on rerun; the Valkey pause in the first run did not take effect.

### Gates (`make -o ensure-deps`)
- validate-contract-snapshots: pass.
- validate-openapi-spec: pass.
- openapi-diff: exit 2, the same as round 5: only the approved `response-body-wrapped-in-one-of`, plus the `nextCursor` pattern warning.
- schemathesis-validate against node A: 589/589.
- unit-tests: 4697/4697.
- integration-tests: 365/365.
- e2e-tests: 94 scenarios, 780 steps.
- tests-with-coverage: 5062 tests, lines and functions 100%.
- mutation-tests-diff `base_ref=fb423ea`: 9 mutants, 5 caught, 4 unviable, 0 missed.
- **k6 `history` smoke:** a local node with `HISTORY_EVENT_TYPES=load.test:owner` in its own group, the load-test publisher loop run inside the f17 Kafka container, and the pinned `grafana/k6:2.3.0` image with `--network host`.
  - No threshold was crossed.
  - `history_catch_up_stream_live` = 6 and `history_catch_up_stream_behind` = 0.
  - 3492 checks passed, 0 failed.

### Defects
**QA-R6-1 (Minor, contract and docs):** the cursor is still described as a hard floor, with no catch-up exception.
- **Where:**
  - In OpenAPI, the description of `GET /api/events/stream` says "after the cursor of `Last-Event-ID` or `lastEventId`".
  - In OpenAPI, the `lastEventId` and `Last-Event-ID` parameters of the SSE and WS routes say "the stream first delivers the retained events ... above it".
  - The GraphQL SDL description of `events` says "with lastEventId or the Last-Event-ID header, every retained event after that id comes first".
  - `docs/streaming-protocol.md` §"Events, ids and cursors" says "the stream then delivers ids greater than the cursor only", and its "with no gap and no duplicate between the phases" has no exception either.
- **Reproduce:** run R5-2-GET-07, or `GET /api/events/stream?types=order.paid&userId=<o>&notificationCursor=<c1>` with `Last-Event-ID: <key of the last stored notification>`.
- **Observed:** frames 172781, 172782 and 172784 are written with `Last-Event-ID: 172784`.
- **Expected per those texts:** no frame at or below 172784.
- **Fix:** state there that `notificationCursor` takes precedence for the store replay. Only the catch-up section (§"The phases of a stream") says so today.

**QA-R6-2 (Minor, design note):** each automatic reconnect of an `EventSource` repeats the whole history after the cursor in its URL.
- The SSE route and the GraphQL GET form reconnect by themselves with the URL they were created with, so they send the original `notificationCursor`. Each automatic reconnect therefore re-replays everything after the page's start cursor: up to `HISTORY_CAP` (100) frames and a full store replay per reconnect, and per client in a mass reconnect.
- Measured here: 3 to 8 repeats per reconnect. A client that tracks its cursor (WS-track, POST-track) had 0 to 3.
- No loss. The repeats are removable by the envelope `id`, as documented.
- **Suggestion:** have the documented page client close and recreate its `EventSource` with its newest cursor after an error, or document the cost. The browser client example is in `docs/streaming-protocol.md` §"Reconnecting".

**Status:** no Blocker and no Major. QA-R5-1 is closed.

**Evidence:** local QA run logs of this round (not committed); every count in the tables above comes from them.

### Resolution after round 6 (review 7, the same branch)

- **QA-R6-1 (contract and docs): fixed by 77c9b65** (`docs(#18): qualify the cursor text of the contract and the protocol for a catch-up connection`).
  - The `lastEventId` and `Last-Event-ID` descriptions of the SSE and WebSocket routes, the description of `GET /api/events/stream` and of the WebSocket route, the `SseFrame.id` text and the GraphQL `events` and `Event` descriptions carry the catch-up exception.
  - `docs/streaming-protocol.md` has it in "Cursor", "Opening a stream", "Delivery guarantee" (with the dedupe memory sized back to the `notificationCursor`) and "The cursor of a GraphQL subscription".
  - The OpenAPI and GraphQL snapshots are regenerated, and the GraphQL change is description-only.
- **QA-R6-2 (design note): documented in 77c9b65.** The page client of `docs/streaming-protocol.md` closes its `EventSource` on `error` and creates a new one with its newest cursor. The text states the cost of the automatic reconnect: a replay of everything after the URL cursor, up to `HISTORY_CAP` frames, per reconnect and per client.
- **R7-1 (a real loss for mixed-type catch-up connections): superseded.** eb4005e (`fix(#18): a catch-up connection with a floor below the replay bound resumes the events the store does not keep`) was reverted, and the limit is documented instead (review 8).
  - **Why it was reverted.** Review 8 found that resuming the live part at a floor `L` below the replay bound `B` writes ids below the last replayed id, so a reconnect with the last id loses, without a signal, the non-stored events of `(L, B]` that were not yet written (finding 1). The drop predicate also dropped owner events of a kept type that the history had refused (finding 2), a rewind to `L` could trip the cap or the log-start skip and strip the cursors of the whole connection (finding 3), and the no-permit fallback to `B` dropped them silently (finding 4).
  - **Behaviour now.** As at 47aa064: the live part starts after `B`, which review 7 and QA round 6 found loss-free for stored notifications. The guarantee of a catch-up connection covers the stored notifications only; the events at or below `B` that the history does not keep are not replayed, and a client that needs them uses a separate stream without `notificationCursor`. Documented in `docs/streaming-protocol.md`, ADR 0031, D8, D10, FR-21, NFR-12, the `lastEventId` texts of the contract and the GraphQL `events` description.
  - **Review 8 findings 5 and 6.** The route descriptions carry the catch-up qualifier, and `lastEventId=0` is documented as no floor.
  - **Tests.** The R7-1 tests were removed with the revert. TC-SSE-16 and TC-WS-10 now pin the limit (a mixed-type connection with an id below the bound: the stored notifications all delivered, the live part after the bound, the non-stored events of `(L, B]` not replayed).
  - **QA-R7** was stopped while the code was being reverted; it was run again on the reverted head 87b52b4 and is recorded as round 7 below.
- **R7-2 to R7-6** (the same text in other places, the `Event` description, the `floor_dropped` code docs, the stale test-strategy line; the rewind change for a high floor (R7-6) still applies at the reverted head, which resumes at `rewind(B)`, so the live frames in `(B, L]` may repeat; it is documented again in D8 and in the protocol): documented in 77c9b65 and in the spec commit that follows it.

**Status after the fixes:** QA-R6-1 and QA-R6-2 are closed; R7-1 is superseded by the documented limit (review 8); no defect of round 6 is open.

## Round 7 (QA-R7)

**Head:** 87b52b4. The binary was rebuilt at 87b52b4 (`cargo build --bin service`).

**Changes under test (47aa064..87b52b4):**
- The non-test code diff is description text only: OpenAPI, SDL and metric doc strings. The catch-up code is the same as at 47aa064.
- New documentation: on a catch-up connection, only stored notifications are replayed; the non-stored events at or below the replay boundary B are not.
- Two new tests pin that limit:
  - `catch_up::a_mixed_type_connection_with_an_id_below_the_bound_...`;
  - `ws::a_mixed_type_connection_with_an_id_below_the_bound_...`.
- New in the docs: the `connectCatchUp` page recipe, the answer to QA-R6-2.

**Environment:** the f17 compose stack. Debug nodes at 87b52b4, all in group `qa18-A`:
- A, `:8191`, with `CORS_ALLOWED_ORIGINS=https://app.example.com`;
- B, `:8192`;
- C, `:8194`, with `VALKEY_URLS=`;
- E, `:8291`;
- F, `:8292`, with `SUBSCRIBER_BUFFER=4` and `EVENT_REPLAY_MAX_EVENTS=5`;
- G, `:8293`, with `SUBSCRIBER_BUFFER=4` and a 5-event / 2 MiB window;
- the #17 pod on `:8193` for the rolling-deploy scripts;
- H, `:8295`, for k6: `HISTORY_EVENT_TYPES=load.test:owner`, in its own group.

The clients and the drop methods are the same as in round 6. New in this round:
- a literal Node 22 implementation of the `connectCatchUp` recipe (`recipe.mjs`);
- a mixed-type limit script (`t_r7lim.py`).

### Cases
| Area | Checks | Pass | Fail |
|---|---|---|---|
| QA-R5-1 re-run (`t_r5other`, GraphQL POST and WS after `behind`) | 2 | 2 | 0 |
| `behind`, then drop and reconnect (SSE, GET, WS, POST, WS-track, POST-track) | 53 | 53 | 0 |
| Cap skip on node F (6 variants) | 53 | 53 | 0 |
| Log-start skip on node G (6 variants) | 53 | 53 | 0 |
| SIGKILL and restart of node E (6 variants) | 47 | 47 | 0 |
| Contiguous reconnect (6 variants) | 47 | 47 | 0 |
| Documented limit, mixed types, live on SSE and WS, with the workaround | 32 | 30 | 2 (harness) |
| `connectCatchUp` recipe followed literally (5 scenarios, plus `behind` without a drop) | 40 | 38 | 2 (1 harness, 1 QA-R7-1) |
| Regression, rounds 1-5 (36 scripts) | 640 | 615 | 25 (12 by design under D10, 13 harness or environment) |
| **Total** | **967** | **938** | **29** |

**Matrix (255 checks: 0 loss, 0 in-connection duplicates).** The cells check the same properties as round 6:
- nothing is lost;
- there is no duplicate in a connection;
- `Event.id` strictly increases;
- repeats across connections are removable by the envelope id;
- the `behind` and `live` cursors are correct, and each connection has exactly one signal;
- replayed frames carry cursors;
- no cursor appears past a hole (`chk_cursor`: 12 runs, bad 0).

Two cells failed on the first run and passed when re-run:
- R6-BEHIND-POST-TRACK-01: the precondition was not met, because the progress-key delete loop did not make connection 1 `behind`.
- R6-RESTART-SSE-02/07: E was the active history consumer, so killing it let the progress mark lapse and the reconnect got `behind`. A `behind` connection replays nothing (by design). The `EventSource` page of the harness does not retry the catch-up as rule 4 asks.

**Repeats across connections** (repeated frames / owner frames):

| Scenario | SSE | GET | WS | POST | WS-track | POST-track | Recipe (new) |
|---|---|---|---|---|---|---|---|
| `behind` | 3/10 | 3/10 | 3/10 | 3/10 | 3/10 | 3/10 | 3/10 |
| Cap skip | 8/19 | 7/18 | 8/19 | 7/18 | 1/12 | 2/13 | 3/14 |
| Log-start skip | 8/19 | 7/18 | 8/19 | 7/18 | 1/12 | 1/12 | 1/12 |
| Restart | 4/12 | 4/12 | 4/12 | 4/12 | 0/8 | 0/8 | 3/11 |
| Contiguous | 4/9 | 4/9 | 4/9 | 4/9 | 0/5 | 0/5 | 0/5 |

The recipe brings the SSE repeats close to the cursor-tracking clients, so QA-R6-2 is addressed.

**Documented limit (`t_r7lim.py`, node B):**
- **Setup:** `types=order.paid,crm.broadcast`, where `order.paid` is a history type. Connection 1 ends at L.
- **While the client is away:**
  - S1, S2, S3: stored notifications;
  - N1: `crm.broadcast` for the owner;
  - N2: `order.paid` with no `userId`;
  - N3: `crm.broadcast` with no `userId`;
  - N5: `order.paid` for the owner with an `occurredAt` of 2 days ago, which the history refuses.
- **Reconnect** with `lastEventId=L` (L < B), with the tracked cursor and with the stale cursor. On both SSE and WS:
  - every stored notification after the cursor is replayed once, in order;
  - one `live` signal carries the cursor of the last replayed notification;
  - the live part starts above the bound (every live id > `position`);
  - N1, N2, N3 and N5 are not replayed.
- **Workaround:** a plain stream without `notificationCursor` and with `lastEventId=L`.
  - With `types=order.paid,crm.broadcast` it gets S1, N1, N2, N3, N5, S2 and S3 in id order.
  - With `types=crm.broadcast` only, it gets N1 and N3. N2 and N5 are of a kept type, so this stream does not get them (see QA-R7-4).
- **Harness rows (2):** R7-LIM-SSE/WS-03stale. The expected list left out P1track. It was stored during the earlier track run, so the stale reconnect replays it correctly.

**Regression:**
- **By design under D10 (12, the same as round 6):** TC-SSE-05, TC-SSE-05b, TC-WS-06 ×2, TC-MET-05, X4-03, TC-EXP-04, R5-1-BEH-SSE-10, R5-1-BEH-GQL-10, R5-1-RST-SSE-02, R5-1-RST-GQL-02, R5-2-GET-07.
- **Harness or environment (13):**
  - Same as round 6: R4-X, R3-GQL, R3-Q, TC-WS-07, X5-01r, TC-FI-12c.
  - R3-ST OPTIONS ×2: node A ran with CORS from the start, so the CORS layer answers OPTIONS with 200. The foreign origin gets no `Access-Control-Allow-Origin`, and node B, without CORS, gives the expected 405.
  - TC-ROLL-01/02b/03/04/07: a new pod owned the partition in the mixed group. `nh` index keys exist, so the old-pod-writer precondition was not met. TC-ROLL-01 also counts 6 items, because `s_p0` now runs before `t_rest`.
- **Re-run and passed:**
  - R5-1-BEH-SSE-01..03: the `behind` precondition was not met on the first run.
  - R5-2-GET-08: timing within the 5 s window; it passed 2 of 2 re-runs.

### Gates (`make -o ensure-deps`)
- validate-contract-snapshots: pass.
- validate-openapi-spec: pass.
- openapi-diff: exit 2, the same as rounds 5 and 6: only the approved `response-body-wrapped-in-one-of`, plus the `nextCursor` pattern warning.
- schemathesis-validate against node A: 589/589.
- unit-tests: 4698/4698. That is +1, the new `catch_up` test.
- integration-tests: 366/366. That is +1, the new `ws` test.
- e2e-tests: 12 features, 94 scenarios, 780 steps.
- tests-with-coverage: 5064 tests, lines and functions 100%.
- mutation-tests-diff `base_ref=47aa064`, run after `target/llvm-cov-target` was removed: "No mutants to filter". The diff is description strings and tests only.
- **k6 `history` smoke:** node H, the publisher loop in `f17-kafka-1`, and `grafana/k6:2.3.0` with `--network host`.
  - No threshold was crossed.
  - 3489 checks passed, 0 failed.
  - `history_catch_up_stream_live` = 6 and `history_catch_up_stream_behind` = 0.
  - `dropped_iterations` = 0.

### Docs review: following the recipes literally
- In every measured drop scenario, no stored notification was lost by the recipe page (`connectCatchUp`), the WS client (stale and track), the graphql-sse-style POST client (stale) or the urql-style POST client (track).
- The one gap is QA-R7-1: after a `behind` signal the recipe page never shows the notifications it missed until a later error happens to reconnect it. They stay in the store, and the kept cursor replays them on that next connection, so they are delayed, not lost.

### Defects
**QA-R7-1 (Minor, docs): the `connectCatchUp` recipe does not retry the catch-up after `behind`.**
- **Where:** `docs/streaming-protocol.md` §Reconnecting, the `CatchUp` listener of `connectCatchUp`. It handles `reset` and the cursor, and nothing else.
- **Reproduce:** `t_r7stay.py`.
  1. Store miss0..2 after C0.
  2. Delete the progress key for 1.5 s.
  3. Open the recipe page with C0; it gets `behind`.
  4. Let the mark recover and publish live0..1.
  5. Wait 30 s.
- **Observed:** one connection that got only live0 and live1. miss0..2 are never shown.
- **Expected:** rule 4 of §Catching up a notification client says: "retry the catch-up with back-off".
- **Fix:** on `status === 'behind'`, close the source and call `connectCatchUp` after the growing delay. The cursor is already kept.

**QA-R7-2 (Minor, contract text): the `Last-Event-ID` text says the id is "the floor of the live part".**
- **Where:**
  - the new `CURSOR_HEADER_TEXT` in `crates/notification/event-stream/application/src/http/dto.rs`, about line 488;
  - the two `Last-Event-ID` parameters in `.github/openapi-spec/spec.yaml`.
- **Problem:** on a catch-up connection that goes `live`, `resume()` rewinds to the replay bound and does not look at the floor (`http/catch_up.rs:537`). Only `behind()` applies it (`catch_up.rs:564`). The protocol doc says the same: "The id only matters when the stream is `behind`". The `lastEventId` text says "the live part starts after the replay boundary".
- **Effect:** with L above B (the history or the node is behind the id the client holds), the live part writes frames at or below L. These are repeats, not loss.
- **Fix:** say "after `behind`, the floor of the live part".
- Found by code review; not reproduced live.

**QA-R7-3 (Minor, docs): the general guarantees do not mention the limit.**
- **Where:**
  - §Delivery guarantee, "At least once": "Every retained event of the subscription's types with an id above the cursor is delivered...";
  - §Events, ids and cursors, the Cursor paragraph;
  - §The cursor of a GraphQL subscription: "receives every retained event of its types with an id above `c` ... with no gap".
- **Problem:** the catch-up exceptions there mention only repeats or ids at or below the cursor. None says that non-stored events at or below B are not delivered. This is the same class as QA-R6-1.
- **Fix:** add a pointer to "The limit of a catch-up connection".

**QA-R7-4 (Trivial, docs): the wording of the workaround.**
- **Where:** the limit paragraph says "opens a second stream of those types without `notificationCursor`".
- **Problem:** "those types" reads as the non-history types. Measured: a second stream of `crm.broadcast` alone misses N2 and N5, which are `order.paid` events (a kept type) without a user, or refused by the history. The same paragraph lists both kinds as not replayed.
- **Fix:** say the second stream holds every type of the view, the kept types included, and the client removes repeats by the envelope id.

**QA-R7-5 (Trivial, docs hardening): `connectCatchUp`'s `onerror` has no guard.**
- **Observed:** Node 22's undici `EventSource` fires `error` twice for a failed connect: with `readyState` 0, then 2 after `close()`. Each call schedules a reconnect, so during the E restart the recipe opened 4 parallel sources, and post0 arrived 4 times.
  - Seen in R7-RESTART-RECIPE-04, recorded as harness.
  - Nothing was lost.
  - Browsers fire `error` once by the spec.
- **Fix:** `source.onerror = null` (or a flag) before the reconnect is scheduled, as the minimal client guards with `readyState`.

**Status:** no Blocker and no Major, and no service defect. The catch-up behaviour at 87b52b4 matches round 6: 0 loss and 0 in-connection duplicates on 255 checks. QA-R6-1 is fixed in OpenAPI and the SDL (see QA-R7-2 and QA-R7-3 for what remains). QA-R6-2 is addressed by the recipe (see QA-R7-1).

**Resolution of the round-7 defects (documentation and contract text only, no runtime change):**
- **QA-R7-1:** the `connectCatchUp` recipe closes the source on `behind` and connects again after the growing delay, keeping its cursor. The final re-verification found that `onopen` reset `attempt` before the `behind` signal, so the delay did not grow (F1); the recipe now resets `attempt` in the `CatchUp` listener on `live` only. The fixed recipe, copied verbatim from `docs/streaming-protocol.md` into a Node 22.23.5 script (`--experimental-eventsource`) and run for 30 s against a mock SSE server (`scratchpad/qa18/r8/`), gave these connection gaps (the gap of a `behind` answer includes the 300 ms the mock waits before the signal):
  - (a) always `behind`: 6 connections, gaps 1.31, 1.55, 2.32, 5.36 and 8.82 s, so the waits grow; `attempt` 6 at the end; the server counted 6 requests for 6 sources.
  - (b) `behind` three times, then `live`: 4 connections, gaps 1.26, 1.80 and 3.71 s, each retry sent the newest cursor and `lastEventId`; `attempt` went 1, 2, 3 and was reset to 0 on `live`, and the 4th connection stayed open for the rest of the run (no 5th request).
  - (c) the connection fails before any answer: 6 connections, gaps 0.68, 1.93, 2.16, 5.24 and 11.48 s, so the waits grow; the server counted 6 requests for 6 sources, so no parallel connections.
- **QA-R7-2:** the `Last-Event-ID`, `lastEventId`, SDL `events` and `SseFrame.id` texts say that the id is a floor of the live part only when the stream is `behind`, and that the live part repeats `(B, L]` when the id is above the bound; the snapshots are regenerated.
- **QA-R7-3:** the At-least-once bullet, the Cursor paragraph and the GraphQL cursor section point to "The limit of a catch-up connection".
- **QA-R7-4:** the workaround stream holds every type of the view, the kept types included, and the client removes repeats by the envelope `id`.
- **QA-R7-5:** the recipe clears `onerror` before it schedules a reconnect.
