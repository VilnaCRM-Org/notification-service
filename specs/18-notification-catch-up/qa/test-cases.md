# Test cases: notification catch-up (issue #18)

Each case names its requirement, its preconditions, its steps, the expected result and the automated test that covers it, or "manual" when none does. Every case marked manual, and the critical automated ones, were executed by hand ([qa-report.md](qa-report.md)). Environment and owners: [test-plan.md](test-plan.md).

Path abbreviations for the automated tests:

| Prefix | Path |
| --- | --- |
| `ESA/` | `crates/notification/event-stream/application/src/` |
| `ESD/` | `crates/notification/event-stream/domain/src/` |
| `HA/` | `crates/notification/history/application/src/` |
| `HD/` | `crates/notification/history/domain/src/` |
| `HI-it/` | `crates/notification/history/infrastructure/tests/integration/` |
| `SVC/` | `crates/service/src/` |
| `SVC-it/` | `crates/service/tests/integration/` |
| `E2E/` | `features/notification_catch_up.feature` (scenario title) |

Common preconditions (P0): nodes A and B of the plan are up in one group, the history consumer has no lag, the owner `o` holds five `order.paid` notifications `n0..n4` with `n1` in project `p1` and `n3` in project `p2`; owner `o2` holds one.

## 1. REST and GraphQL catch-up (`after`, `since`, view)

| Id | Req | Preconditions | Steps | Expected | Automated |
| --- | --- | --- | --- | --- | --- |
| TC-REST-01 | FR-9, FR-18, D6 | P0 | `GET /api/notifications?userId=o` (list mode) | 200; `resumeCursor` matches `n1.<16 hex>.<key>` and equals the newest cursor; `retentionGap` false; every item has `syncCursor`; #17 members unchanged | `HI-it/catch_up.rs::the_list_names_the_arrival_key_of_each_keyed_notification_and_none_for_the_others`; `HA/http/dto/tests.rs::a_page_carries_the_resume_cursor_the_gap_and_the_cursor_of_each_item` |
| TC-REST-02 | FR-1, FR-3, FR-9 | P0 | `after=0&limit=100` | `n0..n4` oldest first; keys strictly increase; `nextCursor` null; `resumeCursor` = `syncCursor` of `n4` | `HA/catch_up/tests.rs::what_arrived_after_the_cursor_is_returned_oldest_first_with_the_cursor_to_store`; `HA/catch_up/tests.rs::the_origin_returns_every_notification_with_a_key_and_none_without` |
| TC-REST-03 | FR-3 | P0 | `after=0&limit=2`, follow `nextCursor` | three pages, union = `n0..n4`, no repeat; `nextCursor` of a page = `syncCursor` of its last item | `HA/catch_up/tests.rs::pages_of_two_are_six_and_seven_then_eight_and_nine_and_the_first_names_the_next`; `HA/catch_up/tests.rs::a_page_that_holds_exactly_the_limit_has_no_next_page` |
| TC-REST-04 | FR-3, AC1 | P0 | `after=<syncCursor of n1>` | `n2, n3, n4` only | `E2E/A client that was away reads exactly what it missed, oldest first, on either node (AC1)` |
| TC-REST-05 | FR-9 | P0 | `after=<newest>` | 200, empty, `resumeCursor` = the given cursor, `nextCursor` null, no gap | `HA/catch_up/tests.rs::an_empty_page_after_the_newest_cursor_resumes_from_the_given_cursor` |
| TC-REST-06 | FR-3 | P0 | `after=0&limit=` 0, 1, 100, 101 | 422, 200, 200, 422 | manual (the limit grammar of #17 is unit-tested; its use with `after` is not) |
| TC-REST-07 | FR-2, D4 | P0 | `after=` 15 hex digits, upper-case hex, 17-digit key, `00`, `n2.`, empty key, `-1`, empty, ` 0`, `1x` | each 422 with one violation `after`/`format` | `HD/value_object/sync_cursor/tests.rs::agrees_with_the_regular_expression_on_any_text`; `HD/value_object/catch_up_start/tests.rs::zero_is_the_origin` |
| TC-REST-08 | FR-6, AC4, U2 | P0 | `after=<o's cursor>` as `o2`; a forged epoch as `o`; `o`'s cursor as an owner that never existed | each 409, three bodies byte-equal, type `/problems/cursor-unknown`, title `Conflict`, the fixed detail; no owner id or epoch in the body | `HI-it/catch_up.rs::a_cursor_of_another_owner_a_forged_one_and_an_old_epoch_are_unknown_alike`; `HA/http/handler/tests.rs::an_unknown_cursor_is_the_409_problem_and_a_violation_never_echoes_a_catch_up_value`; `E2E/Another user's cursor and a forged one are refused alike, on REST and on a stream (AC4)` |
| TC-REST-09 | D4 | P0 | `after=n1.<epoch>.9007199254740991` (above the highest key) | 200, empty, `resumeCursor` = given | `HI-it/catch_up.rs::a_key_above_the_highest_stored_is_accepted_and_returns_what_is_stored_after_it` |
| TC-REST-10 | FR-4, AC3 | P0 | `since=` now + 1 h; now - 1 h; `...+00:00` | empty; `n0..n4` oldest first; 200 | `HI-it/catch_up.rs::since_keeps_events_at_or_after_it_with_any_start_and_a_future_time_is_empty`; `E2E/A time older than the memory window of the stream still returns every stored notification (AC3)` |
| TC-REST-11 | FR-4 | P0 | `since=` `+01:00` offset, date only, `yesterday`, no zone, year 10000, 1969 | each 422 on `since` | manual |
| TC-REST-12 | FR-7, D7 | P0 | `since=1970-01-01T00:00:00Z` | 200, all five listed, `retentionGap` true (older than the TTL cutoff) | `HI-it/catch_up.rs::since_reports_a_gap_below_the_cutoff_and_at_or_below_the_trim_watermark` |
| TC-REST-13 | FR-4 | P0 | `after=<n1>&since=<now-1h>` | `n2, n3, n4` | `HA/catch_up/tests.rs::since_with_after_narrows_the_catch_up` |
| TC-REST-14 | D6 | P0 | `cursor`+`after`; `cursor`+`since`; `types`, `projectId`, `withoutProject` alone; `projectId`+`withoutProject=true` | each 409 (title `Conflict`, type `/problems/validation-failed`, one violation `conflict`; was 422 before the user decision of 2026-12-06) on `after`, `since`, `types`, `projectId`, `withoutProject`, `withoutProject` | `HA/http/dto/tests.rs::a_fault_of_a_parameter_comes_before_any_conflict` (order); `HA/http/handler/tests.rs::a_conflict_between_valid_parameters_is_the_409_problem_of_the_validation_body` (status, title, body); the parity table; `E2E/Parameters that are refused together answer the 409 problem, on REST and on a stream` |
| TC-REST-15 | FR-3, D11 | P0 | `after=0` with `projectId=p1`; `withoutProject=true`; `types=user.created`; `types=Bad%20Type`; `withoutProject=false`; `withoutProject=yes` | `n0,n1,n2,n4`; `n0,n2,n4`; empty with `resumeCursor` = last examined; 422 `types`; all five; 422 | `HA/catch_up/tests.rs::the_view_selects_what_live_delivery_would_have_delivered`; `HA/catch_up/tests.rs::a_view_that_selects_nothing_still_moves_the_cursor_to_the_last_examined_item`; `HA/http/dto/tests.rs::without_project_false_is_the_same_as_an_absent_one` |
| TC-REST-16 | D6 | P0 | `after=0&after=0` | 400 | `HA/http/handler/tests.rs::a_repeated_catch_up_parameter_is_the_400_problem` |
| TC-REST-17 | D6 | none | `after=0` without `userId` | 422 on `userId` | manual |
| TC-REST-18 | FR-2, NFR-7 | P0 | `after=n1.<epoch>.9007199254740992` and `...9999999999999999` (16 digits, match the published pattern `^(0\|n1\.[0-9a-f]{16}\.[0-9]{1,16})$`) | accepted like any key above the highest (200, empty) or the published contract states the bound | manual (the bound itself: `HD/value_object/sync_cursor/tests.rs::a_key_of_two_to_the_53_is_refused_and_the_one_below_is_not`) |
| TC-REST-19 | FR-5, U4, D1 | owner with a cursor | produce a notification whose `occurredAt` is older than the newest one the client holds; `after=<cursor>` | the late notification is returned; the list keeps score order | `HI-it/catch_up.rs::a_late_event_is_caught_up_after_the_cursor_and_the_list_keeps_the_score_order`; `HA/catch_up/tests.rs::a_late_event_with_an_older_time_arrives_after_the_cursor_and_is_caught_up`; `E2E/REST and GraphQL answer alike for the same cursor and the same time, and a late notification is returned (AC7)` |
| TC-REST-20 | D6, NFR-7 | P0 | `types=order.paid` without `after`/`since`; `after=zz` | the 409 and the 422 bodies have the same members (`type`, `title`, `status`, `detail`, `violations`), `application/problem+json`; the 409 has `title` `Conflict`, `status` 409, `type` `/problems/validation-failed` | `HA/http/handler/tests.rs::a_conflict_between_valid_parameters_is_the_409_problem_of_the_validation_body` |
| TC-REST-21 | D6 | P0 | a single-parameter fault beside a conflict: `cursor=1&after=zz`, `types=Bad%20Type`, `projectId=bad%20id`, `withoutProject=yes`, `cursor=1&since=yesterday`, `limit=0&types=order.paid`, `projectId=p1&withoutProject=maybe`, `types=&after=0`; `types=order.paid` without `userId` | each 422 on the faulty parameter, never 409 | `HA/http/dto/tests.rs::a_fault_of_a_parameter_comes_before_any_conflict` |
| TC-REST-22 | FR-6, D6 | P0 | an unknown `after` with `projectId=p1&withoutProject=true`; with `cursor=1`; with `types=Bad` | 409 validation body `conflict` (`withoutProject`; `after`), not `/problems/cursor-unknown`; 422 `types` | manual |
| TC-REST-23 | FR-6, AC4 | P0 | an unknown `after` alone, with `limit=1`, with `since`, with a view, a forged epoch for `o`, an owner never seen; the same with `HEAD` | 409 `application/problem+json`, the six bodies byte-equal, members `type`, `title` `Conflict`, `status`, `detail` and no `violations`; `HEAD` 409 without a body | manual |
| TC-REST-24 | FR-6, NFR-1 | Valkey masters paused | an unknown `after`; a conflict | 503 `The notification history is unavailable.` (the history is read before the cursor is judged); the conflict stays 409 (no store read); after recovery the unknown cursor is 409 again | manual |
| TC-REST-25 | FR-6, D6 | P0 | 60 parallel requests on nodes A and B: unknown cursor, a conflict, a valid newest cursor | 409 one body, 409 one body, 200 empty | manual |
| TC-PAR-01 | FR-8, AC7 | P0 | same arguments on REST and GraphQL `notifications`: `after=0&limit=2`, mid cursor, `since`, `projectId=p1`, `withoutProject`, list mode | identical `items` (id, `syncCursor`), `nextCursor`, `resumeCursor`, `retentionGap` | `E2E/REST and GraphQL answer alike for the same cursor and the same time, and a late notification is returned (AC7)`; `E2E/A cursor read from a stream with a view returns, on REST and GraphQL, what matches that view and was not seen` |
| TC-PAR-02 | FR-6, FR-8 | P0 | GraphQL `notifications(after: <o's cursor>, userId: o2)` | error code `CURSOR_UNKNOWN`, message = the REST detail | `ESA/graphql/subscription/tests/catch_up.rs::the_behind_data_and_the_error_are_the_texts_of_the_other_transports`; `E2E/...(AC4)` |
| TC-PAR-03 | FR-8, D6 | P0 | GraphQL with a malformed `after`; with `projectId` and no `after` | HTTP 200, `VALIDATION_FAILED` with the same violation (`after`/`format`, `projectId`/`conflict`) as REST, where REST answers 422 and 409 | manual |
| TC-PAR-04 | FR-6, FR-8 | P0 | GraphQL `notifications` with each conflict of TC-REST-14; with an unknown `after` | HTTP 200 (never 409); `VALIDATION_FAILED` with the violation REST answers with 409; `CURSOR_UNKNOWN` with the REST detail | `HA/parity.rs` (the parity table); manual |
| TC-PAR-05 | FR-17 | | SSE and WebSocket handshake with `notificationCursor=0` and no `userId` | the two 409 bodies are byte-equal | `ESA/http/handler/tests/catch_up.rs::a_notification_cursor_without_a_user_is_the_409_problem_on_the_user` |

## 2. State digest, `If-None-Match`, CORS

| Id | Req | Preconditions | Steps | Expected | Automated |
| --- | --- | --- | --- | --- | --- |
| TC-ST-01 | FR-10, D12 | fresh owner `s` | `GET /api/notifications/state?userId=s` | 200, `etag` and header `"d1.0.0.0.0.0"`, `newestCursor` null, `unread` 0, `Cache-Control: private, no-cache`; the read creates no key | `HI-it/digest.rs::an_owner_without_an_epoch_has_the_all_zero_digest_and_no_newest_cursor`; `HA/state/tests.rs::an_owner_without_an_epoch_has_the_all_zero_tag_and_no_newest_cursor` |
| TC-ST-02 | FR-10, D12 | ingest two for `s` | state; list | tag changes, matches `"d1.<16 hex>.<h>.<f>.<r>.<unread>"`, body `etag` = header; `newestCursor` = list `resumeCursor`; list carries no `ETag` and ignores `If-None-Match` | `HI-it/digest.rs::the_newest_cursor_of_a_page_is_the_one_the_digest_of_the_same_moment_reports`; `HA/state/tests.rs::the_tag_holds_the_epoch_the_high_key_the_floor_the_revision_and_the_unread_count` |
| TC-ST-03 | FR-10, AC5 | TC-ST-02 | `If-None-Match: <tag>` | 304, empty body, `ETag` header kept | `SVC-it/catch_up_stream.rs::the_state_route_answers_304_for_the_current_tag_and_a_new_tag_after_a_notification`; `E2E/The state route answers 304 for the current tag and the tag follows every change (AC5)` |
| TC-ST-04 | D12 | TC-ST-02 | `If-None-Match`: weak tag, `*`, a list with the tag, the zero tag, the tag unquoted, empty, a list with the weak tag | 304, 304, 304, 200, 200, 200, 304 | `HA/state/tests.rs::the_answer_is_unchanged_only_when_the_header_holds_the_current_tag` |
| TC-ST-05 | FR-12 | TC-ST-02 | produce a record with the same envelope id again | tag unchanged (304) | `HI-it/valkey.rs::a_replayed_batch_changes_nothing_and_the_revision_rises_once_per_storing_ingest` |
| TC-ST-06 | FR-12 | TC-ST-02 | `PUT /api/notifications/{id}/read`, twice | first changes the tag and `unread`; second keeps it | `HI-it/digest.rs::every_change_a_client_can_see_changes_the_digest_and_a_no_op_does_not` |
| TC-ST-07 | FR-12 | unread left | `POST mark-all-read`, twice | first changes the tag, `unread` 0; second keeps it | as TC-ST-06 |
| TC-ST-08 | FR-12 | | `DELETE` a notification, twice | 204 changes the tag; 404 keeps it | as TC-ST-06 |
| TC-ST-08b | FR-12 | | cap trim, TTL prune, reconcile removal of a live (also read) entry | tag changes | `HI-it/digest.rs::a_trim_changes_the_digest`; `HI-it/digest.rs::the_expiry_of_a_read_notification_at_or_below_the_floor_changes_the_digest`; `HI-it/digest.rs::a_reconcile_addition_and_a_reconcile_removal_change_the_digest` |
| TC-ST-09 | FR-11, AC7 | | GraphQL `notificationState(userId, ifNoneMatch)` with none, the current tag, the weak tag, a stale tag | same `etag`, `newestCursor`, `unread` as REST; `unchanged` false, true, true, false | manual |
| TC-ST-10 | FR-10 | | state without `userId`; `userId=bad id`; `userId` twice | 422, 422, 400 | manual |
| TC-ST-11 | FR-10, NFR-2 | | the same owner's state on node B | same tag as node A | manual |
| TC-CORS-01 | FR-24 | node A with `CORS_ALLOWED_ORIGINS` | preflight `Access-Control-Request-Headers: if-none-match` from the allowed origin; GET from it; GET from another origin; node without the setting | `if-none-match` allowed; `access-control-expose-headers: etag` and allow-origin; no allow-origin for the other origin; no CORS headers | `SVC/http/origin/tests.rs::a_preflight_may_ask_for_if_none_match_and_a_response_exposes_etag`; `SVC/http/origin/tests.rs::a_listed_origin_gets_the_cors_headers_and_another_does_not` |
| TC-CORS-02 | FR-24 | node A with `CORS_ALLOWED_ORIGINS` | a request answered 409, from the allowed origin | the 409 carries `access-control-allow-origin` | manual |

## 3. Streams: SSE, WebSocket, GraphQL subscription

| Id | Req | Preconditions | Steps | Expected | Automated |
| --- | --- | --- | --- | --- | --- |
| TC-SSE-01 | FR-13, FR-14, FR-16, D8, D11 | owner `e` with `e0..e3` (`e1` in `p1`, `e2` in `p2`) | `GET /api/events/stream?types=order.paid,user.created&userId=e&notificationCursor=0`; produce a live one after 2.5 s | replay `e0, e3` (user-only view) with their key as `id` and `cursor` as the last member, stored parameters only; then `event: CatchUp` without `id`, `data {"status":"live","retentionGap":false,"cursor":<e3>}`; then the live frame with `cursor` `n1.<epoch>.<its id>` and its whole `data`; ids strictly increase | `ESA/http/handler/tests/catch_up.rs::the_stream_writes_the_missed_notifications_the_signal_then_the_live_ones_with_cursors`; `ESA/http/catch_up/tests.rs::a_replayed_frame_carries_the_stored_parameters_and_its_cursor`; `SVC-it/catch_up_stream.rs::a_stream_with_the_cursor_of_an_absence_delivers_each_notification_once_the_signal_and_the_live_ones` |
| TC-SSE-02 | FR-13, D11 | TC-SSE-01 | same with `projectId=p1` | `e0, e1, e3` and the live one; never `e2` | `ESA/http/catch_up/tests.rs::the_replay_writes_exactly_the_rows_that_live_delivery_selects`; `SVC/catch_up/tests.rs::a_replay_selects_the_view_and_writes_each_event_as_the_frame_needs_it` |
| TC-SSE-03 | FR-13 | TC-SSE-01 | `notificationCursor=<e0>` | only later matches | `ESA/http/catch_up/tests.rs::the_replay_writes_keys_at_or_below_the_bound_and_stops_at_the_first_key_above_it` |
| TC-SSE-04 | FR-13, D6 | TC-SSE-03 | REST `after=<e0>&withoutProject=true&types=order.paid,user.created` | the same items as the stream replayed | `E2E/A cursor read from a stream with a view returns, on REST and GraphQL, what matches that view and was not seen` |
| TC-SSE-05 | FR-21, D10 | TC-SSE-01 | `Last-Event-ID: <key of e0>`; `lastEventId=<id of the live one>` | the replay ignores the floor: every notification after the cursor is written (repeats are removed by the envelope `id`), the signal cursor is the last replayed one, or the given one when nothing was replayed (review 6, R6-1); a floor below the replay bound does not move the live part, which starts after the bound: the documented limit of TC-SSE-16 (review 8) | `ESA/http/handler/tests/catch_up.rs::last_event_id_does_not_drop_a_notification_after_the_cursor_from_the_replay`; `ESA/http/catch_up/tests.rs::the_replay_ignores_the_floor_and_writes_every_key_after_the_cursor`; `ESA/http/catch_up/tests.rs::a_floor_above_every_replayed_key_still_replays_them_and_signals_the_last_one`; `ESA/http/catch_up/tests.rs::nothing_replayed_signals_the_given_cursor_whatever_the_floor_is`; `ESA/http/catch_up/tests.rs::a_floor_inside_the_replay_repeats_the_keys_below_it_and_goes_live_after_the_bound` (a floor at the bound: the live part starts after it) |
| TC-SSE-06 | FR-16 | | cursor of `e` for another owner; forged epoch | `event: CatchUp`, `data {"status":"reset"}`, response ends | `ESA/http/handler/tests/catch_up.rs::an_unknown_cursor_writes_the_reset_signal_and_ends_the_stream` |
| TC-SSE-07 | FR-17 | | `notificationCursor=` `n1.zz.1`, `abc`, `n1.<16>.9007199254740992`, empty | 422 `notificationCursor`/`format`, value not echoed | `ESA/http/handler/tests/catch_up.rs::a_malformed_notification_cursor_is_the_422_problem_on_both_routes`; `ESD/value_object/catch_up_cursor/tests.rs::agrees_with_the_grammar_on_any_text` |
| TC-SSE-07b | FR-17, NFR-7 | | `notificationCursor=n1.<epoch>.9999999999999999` (matches the published pattern) | accepted, or the contract states the bound | manual |
| TC-SSE-08 | FR-17 | | cursor without `userId`; bad `types` with bad cursor; bad `Last-Event-ID` with bad cursor; cursor twice | 409 `userId`/`required`, title `Conflict` (was 422 before 2026-12-06); 422 `types`; 400; 400 | `ESA/http/handler/tests/catch_up.rs::a_notification_cursor_without_a_user_is_the_409_problem_on_the_user`; `ESA/http/handler/tests/catch_up.rs::the_types_the_scope_and_the_kafka_cursor_are_checked_before_the_notification_cursor` |
| TC-SSE-09 | FR-18, NFR-1 | | plain stream without `notificationCursor`, a live event | frames of #16, no `cursor`, no `CatchUp` | `ESA/http/handler/tests/catch_up.rs::a_catch_up_stream_and_a_plain_stream_get_the_same_frame_but_for_the_cursor` |
| TC-SSE-10 | FR-17, NFR-4 | | `notificationCursor=0` and `n1.<epoch>.<key>` without `userId`; with `projectId=p1` and no `userId`; with `userId=` (empty) | 409, title `Conflict`, one violation `userId`/`required` `userId is required with notificationCursor`, the cursor not echoed; 409; 422 `userId`/`length` | manual |
| TC-SSE-11 | FR-17 | | malformed `notificationCursor` without `userId` (SSE and WebSocket handshake) | 422 with two violations, `notificationCursor`/`format` and `userId`/`required` | manual |
| TC-SSE-12 | FR-17 | | cursor without `userId` beside a bad `Last-Event-ID` / `lastEventId`; beside bad `types`; beside a bad `projectId`; the cursor twice; `HEAD` | 400; 422 `types`; 422; 400; 409 without a body | `ESA/http/handler/tests/catch_up.rs::the_types_the_scope_and_the_kafka_cursor_are_checked_before_the_notification_cursor` |
| TC-SSE-13 | FR-17 | the store down; node C | cursor without `userId` on SSE and WebSocket | 409 before the 503 of the store or of the disabled history | manual |
| TC-SSE-14 | FR-13, FR-14 | the store behind (no progress mark), then caught up | open the stream with a cursor, let live frames pass, reconnect with the same URL and the `Last-Event-ID` the browser holds | the live frames of the first connection carry no `id:` line, the browser holds no id, and the second connection replays every notification after the cursor (review 5, R5-1) | `ESA/http/handler/tests/catch_up.rs::a_browser_that_reconnects_after_a_stream_that_was_behind_receives_what_it_never_got`; `ESA/http/catch_up/tests.rs::a_reconnect_after_a_stream_that_was_behind_still_receives_what_it_never_wrote` |
| TC-SSE-15 | FR-13, FR-21, D10, QA-R5-1 | the store behind, then caught up | the SSE route: live frames 1001 to 1003 after `behind`, drop, reconnect with the cursor and `Last-Event-ID: 1003` | the second connection writes 3 to 9 and 1001 to 1003, then `live` with `retentionGap` false and the cursor of 1003; a frame written after `behind` matches the frame schema of the contract without `id` (review 6, R6-1, R6-2) | `ESA/http/handler/tests/catch_up.rs::a_reconnect_with_the_last_event_id_of_a_stream_that_was_behind_and_went_live_loses_nothing`; `ESA/http/handler/tests/catch_up.rs::a_frame_without_an_id_line_matches_the_frame_schema_of_the_contract` |
| TC-SSE-16 | FR-21, D8, NFR-12, review 8 | the store up to date; events 1001 to 1006 of `order.paid` (stored for `u1`: 1001, 1004, 1006), 1002 `user.created` of `u1`, 1003 an unscoped `order.paid`, 1005 an unscoped `user.created`; `user.created` is not kept | `types=order.paid,user.created&userId=u1&notificationCursor=0` with `Last-Event-ID: 1000` (below the replay bound 1006) | the documented limit: the replay writes the stored notifications 1001, 1004 and 1006, then the `live` signal with the cursor of 1006, then the live part starts after the bound (the next live event, 1007, has its cursor); the non-stored events of (1000, 1006], 1002, 1003 and 1005, are not replayed; a client that needs them uses a stream without `notificationCursor` (review 7, R7-1, superseded by review 8) | `ESA/http/handler/tests/catch_up.rs::a_mixed_type_connection_with_an_id_below_the_bound_replays_the_stored_notifications_and_goes_live_after_it` (the feed test `ESA/http/catch_up/tests.rs::a_floor_inside_the_replay_repeats_the_keys_below_it_and_goes_live_after_the_bound` has stored keys only and supports the floor rule, not the limit) |
| TC-WS-01 | FR-13, FR-14 | TC-SSE-01 | `/api/events/ws?types=...&userId=e&notificationCursor=0` | replay = REST `after=0` with the stream's view; `{"catchUp":{"status":"live",...}}`; string ids; every frame with its cursor | `ESA/http/socket/tests.rs::a_connection_that_catches_up_writes_the_replay_the_signal_then_live_frames_with_cursors` |
| TC-WS-02 | FR-16 | | unknown cursor | `{"catchUp":{"status":"reset"}}` then close 1000 | `ESA/http/socket/tests.rs::an_unknown_cursor_writes_the_reset_signal_and_closes_with_1000` |
| TC-WS-03 | D11 | | WebSocket without `types`, `notificationCursor=0` | nothing replayed; `live` signal with cursor `0` | manual |
| TC-WS-04 | FR-17 | | malformed cursor; cursor without `userId` | 422; 409 (was 422 before 2026-12-06), both before the upgrade | `ESA/http/handler/tests/catch_up.rs::a_malformed_notification_cursor_is_the_422_problem_on_both_routes`; `ESA/http/handler/tests/catch_up.rs::a_notification_cursor_without_a_user_is_the_409_problem_on_the_user` |
| TC-WS-08 | FR-17, FR-24 | | cursor without `userId`: with the upgrade headers; as a plain GET; with a disallowed `Origin`; with the allowed `Origin`; from a real WebSocket client | 409; 409 (before the upgrade check); 403; 409; the client never gets `OPEN` | manual |
| TC-WS-05 | D10 | live catch-up socket | send `subscribe`; produce a live event | the later live frame carries no `cursor` | `ESA/http/socket/tests.rs::the_first_command_stops_the_cursors_of_the_live_frames` |
| TC-WS-06 | FR-21 | | `lastEventId=<key of e0>` beside the cursor | the replay still writes every notification after the cursor (repeats are removed by the envelope `id`); the live part starts after the bound whatever the id is, see TC-WS-10 | `ESA/http/socket/tests.rs::a_contiguous_reconnect_repeats_the_notifications_after_the_cursor_and_loses_none` |
| TC-WS-09 | FR-13, FR-14, FR-21, D10, QA-R5-1 | the store behind (no progress mark), then caught up | open a catch-up socket with a cursor, let live frames 1001 to 1003 pass, drop it and reconnect with the same cursor and `lastEventId=1003` | the live frames carry their ids; the second connection writes every notification after the cursor (6 to 9) and then 1001 to 1003, and the `live` signal has `retentionGap` false and the cursor of the last replayed one (review 6, R6-1) | `ESA/http/socket/tests.rs::a_client_that_reconnects_with_the_id_of_a_live_frame_written_after_behind_loses_nothing`; `ESA/http/catch_up/tests.rs::a_reconnect_with_the_id_of_a_live_frame_written_after_behind_still_receives_what_it_never_wrote` |
| TC-WS-10 | FR-21, D8, NFR-12, review 8 | the events of TC-SSE-16 on a real node | the socket `?types=order.paid,user.created&userId=u1&notificationCursor=0&lastEventId=900` (node start 900, bound 906) | the documented limit: the replay writes the stored notifications 901, 904 and 906, then the `catchUp` signal `live`, then the live part starts after the bound (907 arrives); 902, 903 and 905 are not replayed; the `catchUp` signal has the status `live` and the cursor of 906 | `crates/notification/event-stream/application/tests/integration/ws.rs::a_mixed_type_connection_with_an_id_below_the_bound_replays_the_stored_notifications_and_goes_live_after_it` |
| TC-WS-07 | FR-13, FR-14, D10, R2-1/R3-1 | consumer lag created with a burst | open a catch-up socket and send `unsubscribe order.paid` while the stream waits for the store | no `order.paid` frame; `live` signal carries the given cursor | `ESA/http/socket/tests.rs::a_command_during_the_batch_of_a_single_page_replay_signals_the_given_cursor`; `ESA/http/catch_up/tests.rs::an_unsubscribe_during_the_replay_signals_live_with_the_given_cursor` |
| TC-GQS-01 | FR-13, FR-14 | | `POST /api/graphql`, `Accept: text/event-stream`, `events(types, userId, notificationCursor: "0")` | `next` results with `cursor` in `data`, then the `CatchUp` event with status `live`, `retentionGap` and the cursor (review 5, R5-2) | `ESA/graphql/subscription/tests/catch_up.rs::the_missed_notifications_come_first_with_their_cursors_then_the_live_events`; `ESA/graphql/subscription/tests/catch_up.rs::the_signal_live_is_a_catch_up_event_with_the_retention_gap_and_the_cursor`; `SVC-it/catch_up_stream.rs::a_graphql_subscription_with_a_notification_cursor_resumes_then_ends_with_complete_on_an_unknown_one` |
| TC-GQS-02 | FR-16 | | unknown cursor | error result `CURSOR_UNKNOWN` (REST text), then `complete` | `ESA/graphql/subscription/tests/catch_up.rs::an_unknown_cursor_is_the_error_result_cursor_unknown_then_the_stream_ends_with_complete` |
| TC-GQS-03 | FR-17 | | malformed cursor | `VALIDATION_FAILED` `notificationCursor`/`format`, `complete` | `ESA/graphql/subscription/tests/catch_up.rs::a_malformed_cursor_is_the_validation_error_of_an_accepted_stream_with_no_subscriber` |
| TC-GQS-04 | FR-17 | | cursor without `userId` | `VALIDATION_FAILED` `userId`/`required` | `ESA/graphql/subscription/tests/catch_up.rs::a_cursor_without_a_user_is_the_validation_error_on_the_user` |
| TC-GQS-05 | FR-17 | | subscription with a malformed cursor and no `userId` | HTTP 200, one `VALIDATION_FAILED` result with `notificationCursor`/`format` and `userId`/`required`, then `complete` | manual |
| TC-GQS-07 | FR-13, FR-14, FR-21, D10, QA-R5-1 | the store behind, then caught up | `POST /api/graphql` with `notificationCursor`: let the `Event.id` 1001 to 1003 pass after `behind`, drop, reconnect with the same cursor and `Last-Event-ID: 1003`; and a contiguous reconnect with the id 8 | every notification after the cursor is written again, then `CatchUp` `live` with `retentionGap` false and the last replayed cursor; nothing is lost (review 6, R6-1) | `ESA/graphql/subscription/tests/catch_up.rs::a_client_that_reconnects_with_the_event_id_of_a_live_event_written_after_behind_loses_nothing`; `ESA/graphql/subscription/tests/catch_up.rs::a_contiguous_reconnect_repeats_the_notifications_after_the_cursor_and_loses_none` |
| TC-GQS-06 | FR-16 | the replay hit a retention gap | `events(notificationCursor:)` | after the replayed events an `Event` of the type `CatchUp` with `{"status":"live","retentionGap":true,"cursor":..}` (review 5, R5-2) | `ESA/graphql/subscription/tests/catch_up.rs::the_signal_live_carries_the_retention_gap_of_the_replay_and_the_id_of_the_last_event`; `SVC-it/catch_up_stream.rs::a_graphql_subscription_with_a_notification_cursor_resumes_then_ends_with_complete_on_an_unknown_one` |

## 4. Failure injection, concurrency and the retention signal

| Id | Req | Preconditions | Steps | Expected | Automated |
| --- | --- | --- | --- | --- | --- |
| TC-FI-01 | FR-15, D8 | a loop deletes `nh:{progress:qa18-g}` every 10 ms | SSE catch-up with a cursor; produce a live event after 4.5 s | after `CATCH_UP_STORE_WAIT`: `CatchUp` `{"status":"behind","cursor":<given>}`; no replay; the stream stays open; the live frame has no `cursor` | `ESA/http/catch_up/tests.rs::a_missing_mark_is_behind_without_a_replay_and_the_live_frames_carry_no_cursor`; `ESA/http/handler/tests/catch_up.rs::a_store_that_is_behind_signals_it_and_the_stream_goes_on_without_cursors` |
| TC-FI-02 | FR-15 | as TC-FI-01 | WebSocket catch-up | `{"catchUp":{"status":"behind","cursor":<given>}}` | `ESA/http/socket/tests.rs::a_store_that_is_behind_signals_it_and_goes_on_live_without_cursors` |
| TC-FI-03 | FR-15, D11 | as TC-FI-01 | GraphQL subscription catch-up | an `Event` with `type` `CatchUp`, `id` `"0"`, `data {"status":"behind","cursor":<given>}` | `ESA/graphql/subscription/tests/catch_up.rs::a_store_that_is_behind_is_a_catch_up_event_with_the_given_cursor_then_the_live_events`; `ESA/graphql/subscription/tests/catch_up.rs::the_id_of_a_catch_up_event_is_0_when_nothing_was_written_and_no_floor_is_given` |
| TC-FI-04 | NFR-1 | as TC-FI-01 | `GET /api/health` | 204 | manual |
| TC-FI-05 | FR-15 | loop stopped | the same catch-up again | `live` | manual |
| TC-FI-06 | FR-15, NFR-1 | all three Valkey masters paused | SSE catch-up | response ends without a frame | `ESA/http/handler/tests/catch_up.rs::a_store_that_is_down_ends_the_stream_without_a_frame_while_a_plain_stream_delivers` |
| TC-FI-07 | FR-15 | as TC-FI-06 | WebSocket catch-up | close 1011, no frame | `ESA/http/catch_up/tests.rs::a_store_that_cannot_be_read_ends_the_stream_without_a_frame` |
| TC-FI-08 | NFR-1 | as TC-FI-06 | REST `after`; state | 503 `The notification history is unavailable.` | `HA/state/tests.rs::a_store_that_cannot_be_read_is_unavailable`; `HA/catch_up/tests.rs::an_unavailable_store_fails_the_request_and_counts_nothing` |
| TC-FI-09 | NFR-1 | as TC-FI-06 | `GET /api/health` | 204 | manual |
| TC-FI-10 | NFR-1 | as TC-FI-06 | a plain stream open during the outage, a live event | delivered | `ESA/http/handler/tests/catch_up.rs::a_store_that_is_down_ends_the_stream_without_a_frame_while_a_plain_stream_delivers` |
| TC-FI-11 | NFR-1 | masters unpaused | catch-up again | `live` | manual |
| TC-FI-12 | FR-15, NFR-1 | Kafka broker paused 5 s+ | SSE catch-up; REST `after`; health | `behind` (the mark expired), never `reset`; REST 200 from the store; health is the unchanged #16 answer | manual |
| TC-FI-13 | NFR-1, NFR-3 | the master of the owner's slot paused | REST `after`; state; SSE catch-up | 503 within the command timeout (about 1 s); the stream ends without a frame, no hang | manual (slot moves: `HI-it/failover.rs::the_window_of_a_slot_move_with_a_frozen_master_follows_the_command_timeout`) |
| TC-CON-01 | NFR-12, AC2, FR-15 | three notifications stored, cursor taken | produce 8 000 records with 8 for the owner spread through them; while the consumer lags (> 500), open catch-up streams on A, B and A | every stream: each of the 8 exactly once, ids increasing, each with a cursor, `live` signal between replay and live | `ESA/http/catch_up/tests.rs::a_mark_that_stays_below_the_position_ends_the_wait_and_the_window_delivers_the_rest`; `ESA/http/catch_up/tests.rs::a_notification_inserted_after_the_first_page_above_the_bound_is_written_once_by_the_live_path`; `E2E/A stream opened with the cursor delivers every notification once, one produced during the replay too (AC2)` |
| TC-CON-02 | NFR-13, FR-13 | P0 | 40 parallel catch-up SSE streams and 40 REST `after` calls with the same view | all 80 return the same id sequence | manual (the shared mark read: `SVC/catch_up/tests.rs::two_hundred_waiters_cost_one_read_of_the_store`) |
| TC-RET-01 | FR-7, D7 | owner with three, cursor of the first | delete the second (tombstone); `after=<first>` | `retentionGap` false | `HI-it/valkey.rs::trimming_a_tombstone_leaves_the_floor_and_the_revision_as_they_were`; `HI-it/catch_up.rs::the_retention_gap_follows_the_floor_the_origin_and_the_tombstones` |
| TC-RET-02 | FR-7, AC6, NFR-3 | TC-RET-01 | produce 102 more (cap 100 trims the oldest); `after=<first>` | `retentionGap` true, 100 items still listed; total never above the cap | `HI-it/valkey.rs::the_cap_trim_removes_the_entry_from_s_and_k_raises_the_floor_and_the_revision`; `E2E/A cursor below what the cap kept, and a time older than the TTL, report a retention gap (AC6)` |
| TC-RET-03 | FR-7 | TC-RET-02 | `after=<newest>`; `after=0` | no gap; no gap (every live one has a key) | `HI-it/catch_up.rs::the_retention_gap_follows_the_floor_the_origin_and_the_tombstones` |
| TC-RET-05 | FR-7, FR-16, NFR-3 | TC-RET-02 | SSE catch-up with the first cursor | at most 100 frames; `live` signal with `retentionGap` true | `ESA/http/catch_up/tests.rs::the_retention_gap_of_any_page_is_in_the_live_signal` |

## 5. Rolling deploy with #17 pods

| Id | Req | Preconditions | Steps | Expected | Automated |
| --- | --- | --- | --- | --- | --- |
| TC-ROLL-01 | NFR-14, D19 | new nodes stopped; #17 pod in the group | list and unread count of an owner written by new pods, on the #17 pod | 200, the five notifications, the count | `HI-it/valkey.rs::the_page_the_count_and_the_mark_are_those_of_17_when_only_the_meta_hash_lives` |
| TC-ROLL-02 | FR-20 | #17 pod alone consumes | produce three for a fresh owner `r` (one in `p1`) | stored; no `s` or `n` key | `HI-it/valkey.rs::keys_written_by_the_scripts_of_17_get_an_epoch_and_score_0_in_the_arrival_set` |
| TC-ROLL-03 | FR-20, D5 | new node A joins | list `r` on A | three items, `syncCursor` null | `HI-it/catch_up.rs::the_list_names_the_arrival_key_of_each_keyed_notification_and_none_for_the_others` |
| TC-ROLL-04 | FR-20, FR-7 | | `after=0` for `r` | empty, `retentionGap` true | `HI-it/catch_up.rs::notifications_without_a_key_are_never_returned_after_a_start_and_set_the_gap` |
| TC-ROLL-05 | FR-4, FR-20 | | `since=1970...` for `r` | the three listed, gap true | `HI-it/catch_up.rs::since_without_a_start_lists_the_notifications_without_a_key_first_and_the_continuation_does_not` |
| TC-ROLL-06 | FR-20, D3 (review M1) | after the reconciling read | `PTTL` of `nh:{r}:s` and `nh:{r}:n` | both positive (`s` about the TTL, `n` about seven days) | `HI-it/valkey.rs::the_arrival_set_that_a_read_creates_for_an_owner_of_17_has_an_expiry`; `HI-it/valkey.rs::a_read_that_reconciles_gives_the_arrival_keys_and_the_projects_an_expiry` |
| TC-ROLL-07 | FR-20, FR-13 | | SSE catch-up `notificationCursor=0&projectId=p1` for `r` | nothing replayed; `live` with `retentionGap` true, cursor `0` | `HI-it/catch_up.rs::notifications_without_a_key_are_never_returned_after_a_start_and_set_the_gap` |
| TC-ROLL-08 | FR-12, D19 | | #17 pod marks one read; state on A | tag changes | `HI-it/valkey.rs::a_mark_or_a_delete_of_17_leaves_nothing_for_the_reconcile_to_change` |
| TC-ROLL-09 | FR-12, D19 (review m6) | | #17 pod deletes that read notification; state on A | tag unchanged, as documented (conservative gap note in `docs/notification-history.md` and `docs/operations.md`) | manual |
| TC-ROLL-10 | FR-20, D19 | | #17 trim, prune and swap; #17 trims a tombstone | floor and revision raised; spurious but conservative gap | `HI-it/valkey.rs::the_prune_of_17_is_reconciled_with_the_floor_and_the_revision`; `HI-it/valkey.rs::a_swap_by_the_trim_of_17_is_reconciled_as_a_removal_and_an_addition`; `HI-it/valkey.rs::a_tombstone_that_a_pod_of_17_trims_is_a_conservative_gap` |

## 6. Configuration, Helm, metrics, history disabled

| Id | Req | Preconditions | Steps | Expected | Automated |
| --- | --- | --- | --- | --- | --- |
| TC-CFG-01 | FR-25, D13 | | `CATCH_UP_STORE_WAIT=1s HISTORY_PROGRESS_REFRESH=1s service check-config` | exit 2, names `CATCH_UP_STORE_WAIT` and the rule | `SVC/config/tests.rs::the_store_wait_defaults_to_three_seconds_above_the_default_refresh` |
| TC-CFG-02 | FR-25 | | wait 1 001 ms, refresh 1 s; wait 200 ms, refresh 100 ms | exit 0 | `SVC/config/tests.rs::a_store_wait_a_millisecond_above_the_refresh_is_accepted` |
| TC-CFG-03 | FR-25 | | wait 99 ms; 30 s; 31 s; 100 ms with refresh 100 ms | 2; 0; 2; 2 | manual |
| TC-CFG-04 | FR-25 | | refresh 99 ms; 11 s; 10 s with wait 11 s | 2; 2; 0 | `HA/settings/tests.rs::the_default_progress_refresh_is_one_second` (default); bounds: manual |
| TC-CFG-05 | FR-25 | | refresh 3 s with the default wait | exit 2 | manual |
| TC-CFG-06 | NFR-4 | | `CATCH_UP_STORE_WAIT=abc123secret` | exit 2, value not echoed | `SVC/config/tests.rs::an_invalid_store_wait_never_echoes_its_value` |
| TC-CFG-07 | FR-25 | | `CATCH_UP_STORE_WAIT=` (blank) | exit 2, like the other durations | manual |
| TC-HELM-01 | FR-25 | | `make validate-helm-chart` (lint and unittest parts) | pass | `deploy/helm/notification-service/tests/configmap_test.yaml` (HISTORY_PROGRESS_REFRESH, CATCH_UP_STORE_WAIT) |
| TC-HELM-02 | FR-25 | | `helm template` with `history.catchUpStoreWait=7s`, `history.progressRefresh=2s` | ConfigMap holds both | `configmap_test.yaml` |
| TC-HELM-03 | FR-25 | | `history.catchUpStoreWait=3sec` | schema error | manual |
| TC-HELM-04 | FR-25 | | `config.CATCH_UP_STORE_WAIT=7s` | refused by the chart | `configmap_test.yaml` (refuses ... in config) |
| TC-HELM-05 | FR-25 | | minimal values (history off) with `catchUpStoreWait` | not rendered | manual |
| TC-HELM-06 | FR-25 | | 3 s / 5 s and 31 s | rendered; the values comment says the service refuses to start (same as `HISTORY_TTL` bounds) | manual |
| TC-MET-01 | FR-25, D14 | | catch-up requests by mode and outcome | `notification_catch_up_requests_total{mode,outcome}` rises | `HA/http/handler/tests.rs::the_list_and_the_catch_up_are_counted_by_mode_and_result`; `HA/catch_up/tests.rs::the_request_is_counted_by_mode_and_result` |
| TC-MET-02/03 | FR-25 | TC-FI-01, TC-FI-06 | streams | `..._streams_total{outcome="behind"}` and `{outcome="unavailable"}` rise | `ESA/http/catch_up/tests.rs::a_replay_that_fails_ends_the_stream_without_a_frame_and_counts_unavailable` |
| TC-MET-04 | FR-25, NFR-4 | | scrape `/metrics` | exactly the 15 series of D14, fixed label values only | `SVC/bootstrap/tests/metrics.rs::every_family_the_route_serves_is_in_the_table_of_the_runbook` |
| TC-MET-05 | FR-25 | TC-SSE-05 | replays with a floor | `..._frames_total{kind="replayed"}` rises and `{kind="floor_dropped"}` stays 0: the series is registered for the stable `kind` label and never emitted (the replay no longer drops at the floor, review 6; its code docs say so since review 7, R7-4) | `ESA/http/catch_up/tests.rs::the_replay_ignores_the_floor_and_writes_every_key_after_the_cursor` |
| TC-MET-06 | FR-25 | | an unknown `after`; a conflict; a malformed `after` | `notification_catch_up_requests_total{mode="after",outcome="cursor_unknown"}` rises by one; a 409 conflict and a 422 are not counted | manual |
| TC-DIS-01 | FR-17 | node C, `VALKEY_URLS=` | SSE with `notificationCursor=0` | 503 `the notification catch-up is unavailable` | `ESA/http/handler/tests/catch_up.rs::a_node_without_a_history_answers_the_503_problem_before_a_stream_opens` |
| TC-DIS-02 | FR-17 | node C | malformed cursor | 422 before the 503 | manual |
| TC-DIS-03 | FR-17 | node C | WebSocket catch-up | 503 before the upgrade | as TC-DIS-01 |
| TC-DIS-04 | FR-17 | node C | GraphQL subscription catch-up | error `SERVICE_UNAVAILABLE`, `complete` | `ESA/graphql/subscription/tests/catch_up.rs::a_disabled_history_is_the_503_error_result_before_a_subscriber_registers` |
| TC-DIS-05 | FR-18 | node C | plain stream | unchanged | `ESA/http/handler/tests/catch_up.rs::a_plain_request_of_a_node_without_a_history_is_unchanged` |
| TC-DIS-06/07 | FR-10 | node C | state route; `after` | 503 history unavailable; no catch-up series in `/metrics` | manual |
| TC-DIS-08 | FR-17, D6 | node C | SSE and WebSocket with a cursor and no `userId`; a list conflict | 409, 409, 409 (parameters are judged before the history) | manual |

## 7. Security and privacy

| Id | Req | Preconditions | Steps | Expected | Automated |
| --- | --- | --- | --- | --- | --- |
| TC-SEC-01 | NFR-4 | node A at `LOG_LEVEL=debug` after the REST, SSE and state blocks | grep the log for owner ids, cursors, epochs, `d1.` tags | no match | manual (`ESD/value_object/catch_up_cursor/tests.rs::debug_prints_neither_the_cursor_nor_the_epoch`; `HD/value_object/sync_cursor/tests.rs::debug_does_not_print_the_epoch_or_the_key`) |
| TC-SEC-02 | U2, D11 | P0 | owner `o2` with `projectId=p1`: REST `after=0` and a stream replay | none of `o`'s notifications | `HA/catch_up/tests.rs::keys_of_the_owner_only_are_walked` |
| TC-SEC-03 | FR-24 | node A | WebSocket catch-up from a disallowed `Origin`, valid and malformed cursor | 403 before anything | `SVC/http/origin/tests.rs::a_handshake_passes_only_from_a_listed_origin` |
| TC-SEC-04 | NFR-4 | | 422 on `after`/`since` and on `notificationCursor` with a marker value | the value is not echoed | `HA/http/handler/tests.rs::an_unknown_cursor_is_the_409_problem_and_a_violation_never_echoes_a_catch_up_value` |

## 8. Automated-only cases (not repeated by hand)

| Id | Req | What | Automated |
| --- | --- | --- | --- |
| AUTO-01 | FR-1 | a duplicate keeps its key; concurrent ingest stores each key once | `HI-it/valkey.rs::a_replayed_batch_changes_nothing_and_the_revision_rises_once_per_storing_ingest`; `HI-it/valkey.rs::two_tasks_that_ingest_for_one_owner_leave_every_stored_key_in_s_exactly_once` |
| AUTO-02 | NFR-10, D2 | an out-of-order key (overlapping member) raises the floor | `HI-it/valkey.rs::a_key_below_the_highest_stored_is_stored_and_moves_the_floor_above_it`; `HI-it/valkey.rs::a_batch_that_is_out_of_order_in_itself_moves_the_floor_too`; `SVC-it/history_group.rs::two_members_of_the_group_store_each_record_once_across_the_loss_of_the_active_one` |
| AUTO-03 | D3 | an expired meta hash gives a new epoch; a gone arrival set sets the floor | `HI-it/valkey.rs::a_meta_hash_that_expired_while_the_arrival_set_lives_gets_a_new_epoch`; `HI-it/valkey.rs::the_floor_takes_the_highest_key_when_the_arrival_set_is_gone_and_the_meta_hash_lives` |
| AUTO-04 | FR-19, D9 | the progress writer: coalescing, refresh, idle position past markers, expiry outlives a round | `HA/consume/tests.rs::an_unchanged_position_is_rewritten_once_per_refresh`; `HI-it/group.rs::the_position_of_an_idle_consumer_passes_the_markers_and_an_aborted_record_to_the_tail`; `HI-it/valkey.rs::the_progress_mark_outlives_one_idle_round_of_the_consumer` |
| AUTO-05 | NFR-2, D18 | seven keys in one slot; CROSSSLOT control; every script on every node; the progress key | `HI-it/valkey.rs::the_seven_keys_of_an_owner_share_one_slot`; `HI-it/valkey.rs::a_command_over_the_keys_of_two_slots_fails_with_crossslot`; `HI-it/valkey.rs::every_operation_runs_on_every_node_without_a_crossslot_error`; `HI-it/valkey.rs::the_progress_mark_is_written_and_read_on_every_node_without_a_crossslot_error` |
| AUTO-06 | NFR-3 | one script call per page; the digest one call | `HI-it/catch_up.rs::a_walk_of_100_notifications_with_tombstones_is_one_script_call_per_page`; `HI-it/digest.rs::the_digest_and_the_page_are_one_call_each` |
| AUTO-07 | D10 (review M2) | a view change during a multi-page replay | `ESA/http/socket/tests.rs::an_unsubscribe_during_a_multi_page_replay_leaves_no_frame_of_the_type_and_no_cursor`; `ESA/http/catch_up/tests.rs::a_view_that_changes_during_a_replay_filters_and_uncursors_the_frames_still_to_come` |
| AUTO-08 | FR-15, D8 | no replay permit after the window moved; with a view change | `ESA/http/catch_up/tests.rs::a_replay_that_needs_kafka_after_the_window_moved_on_without_a_permit_is_behind`; `ESA/http/catch_up/tests.rs::a_view_change_and_a_missing_permit_signal_behind_with_the_given_cursor` |
| AUTO-09 | FR-13, NFR-12 (review m1, R2-2, R3-2) | the replay cap and skips | `ESA/http/catch_up/tests.rs::a_bound_below_what_the_capped_replay_reaches_is_behind`; `ESA/http/catch_up/tests.rs::live_frames_carry_no_cursor_after_the_subscription_capped_its_replay`; `ESA/http/catch_up/tests.rs::live_frames_carry_no_cursor_after_the_log_start_moved_the_floor_of_the_subscription` |
| AUTO-10 | FR-15 | a mark below the window floor | `ESA/http/catch_up/tests.rs::a_mark_below_the_window_floor_is_behind_too` |
| AUTO-11 | FR-3 | refused bodies do not stick a walk | `HI-it/catch_up.rs::a_body_that_does_not_read_back_is_left_out_and_counted`; `HA/catch_up/tests.rs::a_chunk_whose_bodies_were_all_refused_still_moves_the_walk_on` |
| AUTO-12 | FR-7 | TTL expiry raises the floor | `HI-it/catch_up.rs::the_expiry_of_a_live_notification_raises_the_floor` |
| AUTO-13 | AC1 to AC7 | each master of the cluster | `E2E/The catch-up works for owners on each master of the cluster` |
| AUTO-14 | NFR-6 | layer and context boundaries | `make architecture` (spot-checked in this pass) |
| AUTO-15 | NFR-5 | coverage, mutants, clippy, complexity | CI gates of the review rounds (not repeated here) |
| AUTO-16 | NFR-7 | additive contract change | `make openapi-diff`, `make graphql-diff`, `make validate-contract-snapshots` (spot-checked) |
| AUTO-17 | NFR-9 | smoke load scenario `history` | `make smoke-load-tests` (not executed: it starts a second compose project) |
| AUTO-18 | NFR-8 | no protected file changed | closing check of story 6.1 |

## 9. Documentation and contract accuracy

| Id | Req | Steps | Expected | Automated |
| --- | --- | --- | --- | --- |
| TC-DOC-01 | FR-22, FR-23 | compare `docs/streaming-protocol.md` (client algorithm, row 6a/6b, `CatchUp` table), `docs/notification-history.md`, `docs/environment.md`, `docs/operations.md` metrics table and ADR 0031 with the observed behaviour | every observed shape, text, status and bound is documented as observed | `make docs-check` (links and form only); content: manual |
| TC-DOC-02 | NFR-7, FR-8 | inspect `.github/openapi-spec/spec.yaml` and `.github/graphql-spec/spec` | state route with `If-None-Match`, `ETag`, 304; list with `after`, `since`, `types`, `projectId`, `withoutProject`, 409 (conflict and `/problems/cursor-unknown`), no 410; streams with `notificationCursor` and 409 on SSE and WebSocket; GraphQL `notificationState`, the new arguments and members | `make validate-contract-snapshots` |
| TC-DOC-03 | FR-13, FR-21, QA-R7-1, QA-R7-5 | the `connectCatchUp` recipe of `docs/streaming-protocol.md` implemented literally (Node 22 `EventSource`) | a `behind` signal without a drop; a failed connect during a node restart | on `behind` the source is closed and the recipe connects again after the growing delay with its cursor, so the missed notifications arrive; `error` schedules one reconnect only (one source, no parallel sources) | manual (qa-report, QA-R7-1 resolution: the fixed recipe run in Node 22 against a mock, `qa18/r8`: `behind` forever gaps 1.3 to 8.8 s, `behind` three times then `live` stays connected with the back-off reset, failed connects gaps 0.7 to 11.5 s with one source at a time) |
| TC-DOC-04 | FR-21, NFR-12, QA-R7-2, QA-R7-3, QA-R7-4 | the texts of `Last-Event-ID`, `lastEventId`, the `events` description, `SseFrame.id` and the guarantee paragraphs of `docs/streaming-protocol.md` | read against `catch_up.rs` (`rewind(B)`, floor only in `behind()`) | the id is a floor only while the stream is `behind`; when it is above the bound the live part repeats `(B, L]`; ids on one connection strictly increase; every guarantee paragraph points to the limit; the workaround stream holds every type of the view | manual (the documented limit measured by `t_r7lim.py`, round 7) |

## 10. Exploratory charters

| Id | Charter | Result location |
| --- | --- | --- |
| TC-EXP-01 | an unknown cursor together with `since` (409 since 2026-12-06) | qa-report |
| TC-EXP-02 | `after=0` and `since` for an owner with nothing | qa-report |
| TC-EXP-03 | an owner first seen by a stream: epoch creation and the cursor of its first live frame on REST | qa-report |
| TC-EXP-04 | `Last-Event-ID` header against `lastEventId` parameter as the floor of the live frames of a stream that is behind, (round 6: by design under D10, the replay ignores it; an id below the replay bound does not move the live part, which starts after the bound: the documented limit of TC-SSE-16, review 8); the id `0` sets no floor | qa-report |
| TC-EXP-05/06 | `withoutProject=false` with `projectId`; repeated, 101 and empty `types` on REST | qa-report |
| TC-EXP-07 | `since` exactly at `occurredAt` and 1 ms after | qa-report |
| TC-EXP-08 | a list-mode `resumeCursor` used as `notificationCursor` | qa-report |
| TC-EXP-09 | paging with a view that filters out the tail of the owner's entries | qa-report |
| TC-EXP-10 | the 409 answers across transports, nodes, methods and failure states: boundaries, malformed values, concurrency (R4-X) | qa-report |

## Requirement coverage matrix

| Req | Cases |
| --- | --- |
| FR-1 | TC-REST-02, AUTO-01 |
| FR-2 | TC-REST-07, TC-REST-18 |
| FR-3 | TC-REST-02..06, TC-REST-15, TC-REST-20, TC-REST-21, TC-EXP-09, TC-EXP-10 |
| FR-4 | TC-REST-10, TC-REST-11, TC-REST-13, TC-ROLL-05, TC-EXP-07 |
| FR-5 | TC-REST-19 |
| FR-6 | TC-REST-08, TC-REST-22..25, TC-PAR-02, TC-PAR-04, TC-EXP-01 |
| FR-7 | TC-REST-12, TC-RET-01..05, TC-ROLL-04, AUTO-12 |
| FR-8 | TC-PAR-01..04 |
| FR-9 | TC-REST-01, TC-REST-02, TC-REST-05 |
| FR-10 | TC-ST-01..04, TC-ST-10, TC-ST-11 |
| FR-11 | TC-ST-09 |
| FR-12 | TC-ST-05..08b, TC-ROLL-08, TC-ROLL-09 |
| FR-13 | TC-SSE-01..04, TC-SSE-14, TC-SSE-15, TC-WS-01, TC-WS-07, TC-WS-09, TC-GQS-01, TC-GQS-07, TC-CON-01 |
| FR-14 | TC-SSE-01, TC-SSE-14, TC-WS-01, TC-WS-05, TC-WS-09, TC-GQS-01, TC-GQS-07 |
| FR-15 | TC-FI-01..13, TC-CON-01, AUTO-08, AUTO-10 |
| FR-16 | TC-SSE-01, TC-SSE-06, TC-WS-02, TC-GQS-02, TC-GQS-06, TC-RET-05 |
| FR-17 | TC-SSE-07, TC-SSE-07b, TC-SSE-08, TC-SSE-10..13, TC-WS-04, TC-WS-08, TC-PAR-05, TC-GQS-03..05, TC-DIS-01..04, TC-DIS-08 |
| FR-18 | TC-REST-01, TC-SSE-09, TC-DIS-05 |
| FR-19 | AUTO-04 |
| FR-20 | TC-ROLL-02..07, TC-ROLL-10 |
| FR-21 | TC-SSE-05, TC-SSE-15, TC-SSE-16, TC-WS-06, TC-WS-09, TC-WS-10, TC-GQS-07, TC-EXP-04, TC-DOC-03, TC-DOC-04 |
| FR-22, FR-23 | TC-DOC-01 |
| FR-24 | TC-CORS-01, TC-CORS-02, TC-SEC-03, TC-WS-08 |
| FR-25 | TC-CFG-01..07, TC-HELM-01..06, TC-MET-01..06 |
| NFR-1 | TC-SSE-09, TC-FI-04, TC-FI-06..13 |
| NFR-2 | TC-ST-11, AUTO-05 |
| NFR-3 | TC-RET-02, TC-RET-05, TC-FI-13, AUTO-06 |
| NFR-4 | TC-REST-08, TC-CFG-06, TC-MET-04, TC-SEC-01, TC-SEC-04 |
| NFR-5 | AUTO-15 |
| NFR-6 | AUTO-14 |
| NFR-7 | TC-REST-18, TC-REST-20, TC-SSE-07b, TC-DOC-02, AUTO-16 |
| NFR-8 | AUTO-18 |
| NFR-9 | AUTO-17 |
| NFR-10 | AUTO-02 |
| NFR-11 | TC-SEC-02 (the service filters by `userId` only and adds no limiter or token check; nothing in the run needed AWS) |
| NFR-12 | TC-CON-01, TC-SSE-05, TC-SSE-16, AUTO-09 |
| NFR-13 | TC-CON-02 |
| NFR-14 | TC-ROLL-01, TC-ROLL-08 |
