//! The streaming routes with a `notificationCursor`: the checks, the replay, the signals and the
//! 503 of a disabled history.

use super::*;
use crate::http::catch_up::{CatchUpRequest, CatchUpState};
use crate::http::test_node::{Node as TestNode, REPLAY};
use crate::settings::StoreWait;
use test_support::catch_up::metrics::RecordingCatchUpMetrics;
use test_support::catch_up::{FakeNotification, FakeOwnerNotifications};

const EPOCH: &str = "0123456789abcdef";
const DISABLED: &str = "the notification catch-up is unavailable";

fn cursor_of(key: u64) -> String {
    format!("n1.{EPOCH}.{key}")
}

/// A node at `position` whose history is the fake store `store`, which keeps `order.paid` and
/// whose mark is at `position`.
fn catching(position: u64, store: &FakeOwnerNotifications) -> Node {
    store.keep(&["order.paid"]);
    store.set_mark(Some(Cursor::new(position)));
    let mut node = ready(position);
    node.state.catch_up = Some(CatchUpState {
        store: Arc::new(store.clone()),
        wait: StoreWait::new(Duration::from_millis(200)).unwrap(),
        metrics: Arc::new(RecordingCatchUpMetrics::new()),
    });
    node
}

fn stream_uri(cursor: &str) -> String {
    format!("/events/stream?types=order.paid&userId=u1&notificationCursor={cursor}")
}

/// The blocks of the stream that arrived, read until `count` of them were read.
async fn blocks(body: &mut Body, count: usize) -> Vec<String> {
    let mut text = String::new();
    let mut found: Vec<String> = Vec::new();
    while found.len() < count {
        let next = chunk(body).await.expect("the stream stays open");
        text.push_str(&next);
        found = text
            .split_terminator("\n\n")
            .map(|block| format!("{block}\n\n"))
            .collect();
    }
    found
}

fn data_of(block: &str) -> Value {
    let line = block
        .lines()
        .find_map(|line| line.strip_prefix("data: "))
        .expect("a data line");
    serde_json::from_str(line).unwrap()
}

fn id_of(block: &str) -> Option<&str> {
    block.lines().find_map(|line| line.strip_prefix("id: "))
}

fn store_of(keys: impl IntoIterator<Item = u64>) -> FakeOwnerNotifications {
    let store = FakeOwnerNotifications::new();
    for key in keys {
        store.insert(FakeNotification::new(key, "order.paid"));
    }
    store
}

#[tokio::test(start_paused = true)]
async fn the_stream_writes_the_missed_notifications_the_signal_then_the_live_ones_with_cursors() {
    let store = store_of(1..=9);
    let node = catching(1_000, &store);

    let (head, mut body) = open(node.state.clone(), get(&stream_uri(&cursor_of(5)))).await;
    let replayed = blocks(&mut body, 5).await;
    node.pass(&scoped(1_001, "order.paid", Some("u1"), None));
    let live = blocks(&mut body, 1).await;

    assert_eq!(head.status, StatusCode::OK);
    let ids: Vec<Option<&str>> = replayed.iter().map(|block| id_of(block)).collect();
    assert_eq!(ids, [Some("6"), Some("7"), Some("8"), Some("9"), None]);
    for (block, key) in replayed.iter().zip(6..=9) {
        assert_eq!(data_of(block)["cursor"], cursor_of(key));
    }
    assert!(replayed[4].starts_with("event: CatchUp\n"));
    assert_eq!(
        data_of(&replayed[4]),
        json!({"status": "live", "retentionGap": false, "cursor": cursor_of(9)})
    );
    assert_eq!(id_of(&live[0]), Some("1001"));
    assert_eq!(data_of(&live[0])["cursor"], cursor_of(1_001));
}

#[tokio::test(start_paused = true)]
async fn the_origin_replays_every_stored_notification() {
    let store = store_of(1..=2);
    let node = catching(1_000, &store);

    let (_head, mut body) = open(node.state.clone(), get(&stream_uri("0"))).await;
    let written = blocks(&mut body, 3).await;

    let ids: Vec<Option<&str>> = written.iter().map(|block| id_of(block)).collect();
    assert_eq!(ids, [Some("1"), Some("2"), None]);
}

#[tokio::test(start_paused = true)]
async fn last_event_id_does_not_drop_a_notification_after_the_cursor_from_the_replay() {
    // A contiguous reconnect: the browser holds the cursor 5 and the id 7. The replay repeats 6
    // and 7, which the envelope id removes, writes 8 and 9 and signals the last key it wrote.
    let store = store_of(6..=9);
    let node = catching(1_000, &store);
    let uri = stream_uri(&cursor_of(5));

    let (_head, mut body) = open(node.state.clone(), get_after(&uri, "7")).await;
    let written = blocks(&mut body, 5).await;

    let ids: Vec<Option<&str>> = written.iter().map(|block| id_of(block)).collect();
    assert_eq!(ids, [Some("6"), Some("7"), Some("8"), Some("9"), None]);
    assert_eq!(data_of(&written[4])["status"], "live");
    assert_eq!(data_of(&written[4])["retentionGap"], false);
    assert_eq!(data_of(&written[4])["cursor"], cursor_of(9));
}

// The events 1_001 to 1_006 of a node at 1_000, of which 1_001, 1_004 and 1_006 are stored
// notifications of `u1`: the others are an event of another type for the owner (1_002), an
// unscoped event of a kept type (1_003) and an unscoped event of the other type (1_005).
fn mixed_events(node: &Node, store: &FakeOwnerNotifications) {
    node.pass(&scoped(1_001, "order.paid", Some("u1"), None));
    node.pass(&scoped(1_002, "user.created", Some("u1"), None));
    node.pass(&scoped(1_003, "order.paid", None, None));
    node.pass(&scoped(1_004, "order.paid", Some("u1"), None));
    node.pass(&scoped(1_005, "user.created", None, None));
    node.pass(&scoped(1_006, "order.paid", Some("u1"), None));
    for key in [1_001, 1_004, 1_006] {
        store.insert(FakeNotification::new(key, "order.paid"));
    }
    store.set_mark(Some(Cursor::new(1_006)));
}

#[tokio::test(start_paused = true)]
async fn a_last_event_id_below_the_replay_bound_delivers_the_events_that_are_not_stored_notifications()
 {
    // R7-1: the stream has two types, `user.created` is not kept by the store. The browser holds
    // the id 1_000 only: the replay writes the stored notifications 1_001, 1_004 and 1_006, and
    // the live part, which resumes after the id, writes 1_002, 1_003 and 1_005 and none of the
    // notifications again.
    let store = store_of([]);
    let node = catching(1_000, &store);
    mixed_events(&node, &store);
    let uri = "/events/stream?types=order.paid,user.created&userId=u1&notificationCursor=0";

    let (_head, mut body) = open(node.state.clone(), get_after(uri, "1000")).await;
    let written = blocks(&mut body, 7).await;
    node.pass(&scoped(1_007, "order.paid", Some("u1"), None));
    let next = blocks(&mut body, 1).await;

    let ids: Vec<Option<&str>> = written.iter().map(|block| id_of(block)).collect();
    assert_eq!(
        ids,
        [
            Some("1001"),
            Some("1004"),
            Some("1006"),
            None,
            Some("1002"),
            Some("1003"),
            Some("1005"),
        ]
    );
    assert_eq!(data_of(&written[3])["status"], "live");
    assert_eq!(data_of(&written[3])["cursor"], cursor_of(1_006));
    assert_eq!(id_of(&next[0]), Some("1007"));
    assert_eq!(data_of(&next[0])["cursor"], cursor_of(1_007));
}

#[tokio::test(start_paused = true)]
async fn a_last_event_id_below_the_window_follows_the_rules_of_a_resume_and_writes_no_notification_twice()
 {
    // The id 500 is below the window of the node and the empty topic cannot serve the resume: as
    // for a stream without a notification cursor the stream ends. The stored notifications were
    // written once by the replay, before the signal, and the client resumes from the cursor of
    // the signal.
    let store = store_of([]);
    let node = catching(1_000, &store);
    mixed_events(&node, &store);
    let uri = "/events/stream?types=order.paid,user.created&userId=u1&notificationCursor=0";

    let (_head, mut body) = open(node.state.clone(), get_after(uri, "500")).await;
    let written = blocks(&mut body, 4).await;

    let ids: Vec<Option<&str>> = written.iter().map(|block| id_of(block)).collect();
    assert_eq!(ids, [Some("1001"), Some("1004"), Some("1006"), None]);
    assert_eq!(data_of(&written[3])["cursor"], cursor_of(1_006));
    assert_eq!(chunk(&mut body).await, None);
}

#[tokio::test(start_paused = true)]
async fn a_malformed_last_event_id_is_still_the_400_problem() {
    let node = catching(1_000, &store_of([]));

    let reply = send_request(
        node.state.clone(),
        get_after(&stream_uri("0"), "not-a-number"),
    )
    .await;

    assert_eq!(reply.status, StatusCode::BAD_REQUEST);
    assert_eq!(node.hub.subscriber_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn an_unknown_cursor_writes_the_reset_signal_and_ends_the_stream() {
    let store = store_of(1..=3);
    store.set_unknown(true);
    let node = catching(1_000, &store);

    let (_head, mut body) = open(node.state.clone(), get(&stream_uri(&cursor_of(2)))).await;
    let first = chunk(&mut body).await.unwrap();

    assert_eq!(first, "event: CatchUp\ndata: {\"status\":\"reset\"}\n\n");
    assert_eq!(chunk(&mut body).await, None);
    assert_eq!(node.hub.subscriber_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_store_that_is_behind_signals_it_and_the_stream_goes_on_without_cursors() {
    let store = store_of(1..=3);
    let node = catching(1_000, &store);
    store.set_mark(None);

    let (_head, mut body) = open(node.state.clone(), get(&stream_uri(&cursor_of(2)))).await;
    let (signal, ()) = tokio::join!(blocks(&mut body, 1), async {
        tokio::time::advance(Duration::from_millis(250)).await;
    });
    node.pass(&scoped(1_001, "order.paid", Some("u1"), None));
    let live = blocks(&mut body, 1).await;

    assert_eq!(
        data_of(&signal[0]),
        json!({"status": "behind", "cursor": cursor_of(2)})
    );
    assert_eq!(id_of(&live[0]), None, "no id line moves the browser's id");
    assert!(data_of(&live[0]).get("cursor").is_none());
}

#[tokio::test(start_paused = true)]
async fn a_frame_without_an_id_line_matches_the_frame_schema_of_the_contract() {
    let store = store_of([]);
    let node = catching(1_000, &store);
    store.set_mark(None);
    let (_head, mut body) = open(node.state.clone(), get(&stream_uri(&cursor_of(2)))).await;
    let (_signal, ()) = tokio::join!(blocks(&mut body, 1), async {
        tokio::time::advance(Duration::from_millis(250)).await;
    });
    node.pass(&scoped(1_001, "order.paid", Some("u1"), None));
    let live = blocks(&mut body, 1).await;

    let fields = frame_fields(&live[0]);

    assert!(fields.get("id").is_none());
    assert_eq!(fields["event"], "order.paid");
    let document = document();
    for schema in ["SseFrame", "SseStreamFrame"] {
        assert!(
            json_schema::admits(
                &document,
                &json!({"$ref": format!("#/components/schemas/{schema}")}),
                &fields
            ),
            "{schema}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_browser_that_reconnects_after_a_stream_that_was_behind_receives_what_it_never_got() {
    let store = store_of(3..=9);
    let node = catching(1_000, &store);
    store.set_mark(None);
    let uri = stream_uri(&cursor_of(2));

    // Connection 1: the store is behind, the stream goes live and writes frames above 1_000.
    let (_head, mut first) = open(node.state.clone(), get(&uri)).await;
    let (signal, ()) = tokio::join!(blocks(&mut first, 1), async {
        tokio::time::advance(Duration::from_millis(250)).await;
    });
    node.pass(&scoped(1_001, "order.paid", Some("u1"), None));
    node.pass(&scoped(1_002, "order.paid", Some("u1"), None));
    let live = blocks(&mut first, 2).await;
    let held: Option<&str> = live.iter().rev().find_map(|block| id_of(block));
    assert_eq!(data_of(&signal[0])["status"], "behind");
    assert_eq!(held, None, "the Last-Event-ID of the browser did not move");
    drop(first);

    // Connection 2: the browser repeats the URL and sends the Last-Event-ID it holds, if any; the
    // store has caught up.
    store.set_mark(Some(Cursor::new(1_002)));
    let request = held.map_or_else(|| get(&uri), |id| get_after(&uri, id));
    let (_head, mut second) = open(node.state.clone(), request).await;
    let written = blocks(&mut second, 8).await;

    let ids: Vec<Option<&str>> = written.iter().map(|block| id_of(block)).collect();
    assert_eq!(
        ids,
        [
            Some("3"),
            Some("4"),
            Some("5"),
            Some("6"),
            Some("7"),
            Some("8"),
            Some("9"),
            None
        ]
    );
    assert_eq!(data_of(&written[7])["status"], "live");
}

#[tokio::test(start_paused = true)]
async fn a_reconnect_with_the_last_event_id_of_a_stream_that_was_behind_and_went_live_loses_nothing()
 {
    // QA-R5-1 on the SSE route: whatever Last-Event-ID the client sends, the stale cursor wins.
    let store = store_of(3..=9);
    let node = catching(1_000, &store);
    store.set_mark(None);
    let uri = stream_uri(&cursor_of(2));
    let (_head, mut first) = open(node.state.clone(), get(&uri)).await;
    let (_signal, ()) = tokio::join!(blocks(&mut first, 1), async {
        tokio::time::advance(Duration::from_millis(250)).await;
    });
    for id in 1_001..=1_003 {
        node.pass(&scoped(id, "order.paid", Some("u1"), None));
    }
    let _live = blocks(&mut first, 3).await;
    drop(first);
    for key in 1_001..=1_003 {
        store.insert(FakeNotification::new(key, "order.paid"));
    }
    store.set_mark(Some(Cursor::new(1_003)));

    let (_head, mut second) = open(node.state.clone(), get_after(&uri, "1003")).await;
    let written = blocks(&mut second, 11).await;

    let ids: Vec<Option<&str>> = written.iter().map(|block| id_of(block)).collect();
    let expected: Vec<Option<&str>> = ["3", "4", "5", "6", "7", "8", "9", "1001", "1002", "1003"]
        .into_iter()
        .map(Some)
        .chain([None])
        .collect();
    assert_eq!(ids, expected);
    assert_eq!(data_of(&written[10])["retentionGap"], false);
    assert_eq!(data_of(&written[10])["cursor"], cursor_of(1_003));
}

#[tokio::test(start_paused = true)]
async fn a_store_that_is_down_ends_the_stream_without_a_frame_while_a_plain_stream_delivers() {
    let store = store_of(1..=3);
    let node = catching(1_000, &store);
    store.set_failing(true);

    let (head, mut body) = open(node.state.clone(), get(&stream_uri("0"))).await;
    let ended = chunk(&mut body).await;
    let (_plain_head, mut plain) = open(
        node.state.clone(),
        get("/events/stream?types=order.paid&userId=u1"),
    )
    .await;
    node.pass(&scoped(1_001, "order.paid", Some("u1"), None));

    assert_eq!(head.status, StatusCode::OK);
    assert_eq!(ended, None);
    assert_eq!(id_of(&chunk(&mut plain).await.unwrap()), Some("1001"));
}

#[tokio::test(start_paused = true)]
async fn a_catch_up_stream_and_a_plain_stream_get_the_same_frame_but_for_the_cursor() {
    let store = store_of([]);
    let node = catching(1_000, &store);
    let (_head, mut catching_up) = open(node.state.clone(), get(&stream_uri("0"))).await;
    let (_plain_head, mut plain) = open(
        node.state.clone(),
        get("/events/stream?types=order.paid&userId=u1"),
    )
    .await;
    blocks(&mut catching_up, 1).await;

    node.pass(&scoped(1_001, "order.paid", Some("u1"), None));
    let with_cursor = blocks(&mut catching_up, 1).await;
    let without = chunk(&mut plain).await.unwrap();

    assert_eq!(without, frame_of(1_001, "order.paid", Some("u1")));
    let mut expected = data_of(&without);
    expected["cursor"] = json!(cursor_of(1_001));
    assert_eq!(data_of(&with_cursor[0]), expected);
}

fn frame_of(id: u64, event_type: &str, user: Option<&str>) -> String {
    let event = scoped(id, event_type, user, None);
    String::from_utf8(Frame::encode(&event).sse().to_vec()).unwrap()
}

#[rstest]
#[case::malformed("x", "notificationCursor", "format")]
#[case::decimal("5", "notificationCursor", "format")]
#[case::empty("", "notificationCursor", "format")]
#[tokio::test(start_paused = true)]
async fn a_malformed_notification_cursor_is_the_422_problem_on_both_routes(
    #[case] value: &str,
    #[case] path: &str,
    #[case] code: &str,
) {
    let node = catching(1_000, &store_of([]));
    let stream = format!("/events/stream?types=a&userId=u1&notificationCursor={value}");
    let socket = format!("/events/ws?types=a&userId=u1&notificationCursor={value}");

    for reply in [
        send(node.state.clone(), &stream).await,
        send_request(node.state.clone(), handshake(&socket)).await,
    ] {
        assert_eq!(reply.status, StatusCode::UNPROCESSABLE_ENTITY);
        let violations = reply.json()["violations"].clone();
        assert_eq!(violations[0]["propertyPath"], path);
        assert_eq!(violations[0]["code"], code);
    }
    assert_eq!(node.hub.subscriber_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn the_largest_notification_key_is_two_to_the_53_minus_one_and_the_refusal_states_it() {
    let node = catching(1_000, &store_of([]));
    let largest = cursor_of(9_007_199_254_740_991);
    let above = cursor_of(9_007_199_254_740_992);

    let (accepted, _body) = open(node.state.clone(), get(&stream_uri(&largest))).await;
    let stream = send(
        node.state.clone(),
        &format!("/events/stream?types=a&userId=u1&notificationCursor={above}"),
    )
    .await;
    let socket = send_request(
        node.state.clone(),
        handshake(&format!(
            "/events/ws?types=a&userId=u1&notificationCursor={above}"
        )),
    )
    .await;

    assert_eq!(accepted.status, StatusCode::OK);
    for reply in [stream, socket] {
        assert_eq!(reply.status, StatusCode::UNPROCESSABLE_ENTITY);
        let violation = &reply.json()["violations"][0];
        assert_eq!(violation["propertyPath"], "notificationCursor");
        assert_eq!(violation["code"], "format");
        assert_eq!(
            violation["message"],
            "A notification cursor must be 0 or n1.<16 hexadecimal digits>.<key>, the key at most 9007199254740991."
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_notification_cursor_without_a_user_is_the_409_problem_on_the_user() {
    let node = catching(1_000, &store_of([]));

    let stream = send(
        node.state.clone(),
        "/events/stream?types=a&notificationCursor=0",
    )
    .await;
    let socket = send_request(
        node.state.clone(),
        handshake("/events/ws?types=a&notificationCursor=0"),
    )
    .await;

    for reply in [stream, socket] {
        assert_eq!(reply.status, StatusCode::CONFLICT);
        assert_eq!(reply.json()["title"], "Conflict");
        assert_eq!(reply.json()["type"], "/problems/validation-failed");
        assert_eq!(reply.json()["violations"][0]["propertyPath"], "userId");
        assert_eq!(reply.json()["violations"][0]["code"], "required");
    }
}

#[tokio::test(start_paused = true)]
async fn the_types_the_scope_and_the_kafka_cursor_are_checked_before_the_notification_cursor() {
    let node = catching(1_000, &store_of([]));

    let types = send(
        node.state.clone(),
        "/events/stream?types=&userId=u1&notificationCursor=x",
    )
    .await;
    let scope = send(
        node.state.clone(),
        "/events/stream?types=a&userId=%20&notificationCursor=x",
    )
    .await;
    let kafka = send(
        node.state.clone(),
        "/events/stream?types=a&userId=u1&lastEventId=x&notificationCursor=x",
    )
    .await;

    assert_eq!(types.json()["violations"][0]["propertyPath"], "types");
    assert_eq!(scope.json()["violations"][0]["propertyPath"], "userId");
    assert_eq!(scope.json()["violations"][0]["code"], "pattern");
    assert_eq!(kafka.status, StatusCode::BAD_REQUEST);
}

#[rstest]
#[case::sse("/events/stream?types=a&userId=u1&notificationCursor=0", false)]
#[case::ws("/events/ws?types=a&userId=u1&notificationCursor=0", true)]
#[tokio::test(start_paused = true)]
async fn a_node_without_a_history_answers_the_503_problem_before_a_stream_opens(
    #[case] uri: &str,
    #[case] upgrade: bool,
) {
    let node = ready(1_000);
    let request = if upgrade { handshake(uri) } else { get(uri) };

    let reply = send_request(node.state.clone(), request).await;

    assert_eq!(reply.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(reply.content_type, PROBLEM);
    assert_eq!(reply.json()["detail"], DISABLED);
    assert_eq!(node.hub.subscriber_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_plain_request_of_a_node_without_a_history_is_unchanged() {
    let node = ready(1_000);

    let (head, _body) = open(
        node.state.clone(),
        get("/events/stream?types=order.paid&userId=u1"),
    )
    .await;

    assert_eq!(head.status, StatusCode::OK);
}

#[tokio::test(start_paused = true)]
async fn a_node_that_cannot_take_the_subscription_answers_its_503_after_the_history_check() {
    let store = store_of([]);
    let mut node = refusing(1, Life::Unstarted);
    node.state.catch_up = catching(1_000, &store).state.catch_up;

    let reply = send(node.state.clone(), &stream_uri("0")).await;

    assert_eq!(reply.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_ne!(reply.json()["detail"], DISABLED);
}

#[tokio::test(start_paused = true)]
async fn a_valid_websocket_catch_up_request_that_cannot_be_upgraded_frees_its_slot() {
    let store = store_of([]);
    let node = catching(1_000, &store);

    let reply = send_request(
        node.state.clone(),
        handshake("/events/ws?types=order.paid&userId=u1&notificationCursor=0"),
    )
    .await;

    assert_eq!(reply.status, StatusCode::UPGRADE_REQUIRED);
    assert_eq!(node.hub.subscriber_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_frame_of_32_kib_or_more_of_a_catch_up_stream_is_a_chunk_of_its_own() {
    let store = store_of([]);
    let node = catching(1_000, &store);
    let (_head, mut body) = open(node.state.clone(), get(&stream_uri("0"))).await;
    blocks(&mut body, 1).await;
    let big = format!(r#"{{"pad":"{}"}}"#, "x".repeat(MAX_CHUNK_BYTES));
    node.pass(&StoredEvent {
        scope: scope(Some("u1"), None),
        ..stored_event(1_001, "order.paid", &big)
    });
    node.pass(&scoped(1_002, "order.paid", Some("u1"), None));

    let first = chunk(&mut body).await.unwrap();

    assert!(first.starts_with("id: 1001\n"), "{first}");
    assert!(first.ends_with("\n\n"));
    assert_eq!(first.matches("\n\n").count(), 1, "one block only");
    assert_eq!(id_of(&chunk(&mut body).await.unwrap()), Some("1002"));
}

#[tokio::test(start_paused = true)]
async fn the_blocks_that_are_ready_after_the_first_are_joined_into_one_chunk() {
    let store = store_of(1..=3);
    let node = catching(1_000, &store);

    let (_head, mut body) = open(node.state.clone(), get(&stream_uri("0"))).await;
    let first = chunk(&mut body).await.unwrap();

    assert_eq!(first.matches("\n\n").count(), 4, "{first}");
}

#[tokio::test(start_paused = true)]
async fn a_replay_that_cannot_read_kafka_ends_a_catch_up_stream_and_logs_replay_failed() {
    let (recorder, _guard) = LogRecorder::install();
    let replay = ScriptedTopicReplay::new();
    replay.push_page(Err(TopicError::Unavailable("the broker is away".into())));
    let store = store_of(1..=150);
    store.keep(&["order.paid"]);
    store.set_mark(Some(Cursor::new(1_005)));
    let node = TestNode::started(
        1_000,
        Arc::new(replay),
        REPLAY,
        HubSettings {
            max_subscribers: 8,
            buffer: 1_000,
        },
        10,
    );
    for id in 1_001..=1_010 {
        node.pass_scoped(id, "order.paid", Some("u1"), None);
    }
    let catch_up = CatchUpState {
        store: Arc::new(store),
        wait: StoreWait::new(Duration::from_millis(200)).unwrap(),
        metrics: Arc::new(RecordingCatchUpMetrics::new()),
    };
    let scope = Scope::new(
        Some(event_stream_domain::ScopeId::new("u1".to_owned()).unwrap()),
        None,
    );
    let subscription = node.open_scoped(&["order.paid"], scope.clone(), None);
    let types: BTreeSet<EventType> = [EventType::new("order.paid".to_owned()).unwrap()].into();
    let request = CatchUpRequest::new(
        scope.user.clone().unwrap(),
        &types,
        &scope,
        event_stream_domain::CatchUpCursor::origin(),
        None,
    );
    let mut feed = catch_up.feed(subscription, request);
    for _ in 0..2 {
        timeout(Duration::from_secs(600), feed.step())
            .await
            .expect("a step must complete");
    }
    for id in 1_011..=1_020 {
        node.pass_scoped(id, "order.paid", Some("u1"), None);
    }
    let mut chunks = 0_usize;

    // The clock is paused: the deadline is virtual and fires once every task is idle, so a stream
    // that never ends fails the test instead of hanging it.
    timeout(Duration::from_secs(600), async {
        let mut state = Some(feed);
        while let Some(feed) = state.take() {
            if let Some((_bytes, next)) = super::super::next_feed_chunk(feed).await {
                chunks += 1;
                state = Some(next);
            }
        }
    })
    .await
    .expect("the stream must end");

    assert!(chunks > 0);
    assert_eq!(lines_of(&recorder, "replay failed").len(), 1);
}

#[tokio::test(start_paused = true)]
async fn the_live_frames_of_a_catch_up_stream_are_joined_up_to_32_kib_and_not_beyond() {
    let store = store_of([]);
    let node = catching(1_000, &store);
    let uri = "/events/stream?types=user.created&userId=u1&notificationCursor=0";
    let (_head, mut body) = open(node.state.clone(), get(uri)).await;
    blocks(&mut body, 1).await;
    for id in 1_001..=1_006 {
        node.pass(&eighth_chunk_event(id));
    }

    let first = chunk(&mut body).await.unwrap();
    let second = chunk(&mut body).await.unwrap();

    assert_eq!(first.len(), MAX_CHUNK_BYTES);
    assert_eq!(second.len(), MAX_CHUNK_BYTES / 2);
}
