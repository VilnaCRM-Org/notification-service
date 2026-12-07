//! The subscription `events` with a `notificationCursor` (story 4.6): the checks, the replay, the
//! results of the signals and the errors of the cases that end the stream.

use std::collections::BTreeSet;

use event_stream_domain::{CatchUpCursor, ScopeId};
use test_support::catch_up::metrics::RecordingCatchUpMetrics;
use test_support::catch_up::{FakeNotification, FakeOwnerNotifications};

use super::*;
use crate::graphql::subscription::{LiveFeed, Source};
use crate::http::catch_up::{CURSOR_UNKNOWN_TEXT, CatchUpRequest, CatchUpState, FeedItem, Signal};
use crate::http::handler::CATCH_UP_UNAVAILABLE;
use crate::settings::StoreWait;

const EPOCH: &str = "0123456789abcdef";

/// A subscription of `order.paid` for `u1` that resumes after `$cursor`.
const RESUME: &str = r#"subscription($cursor: String) { events(types: ["order.paid"], userId: "u1", notificationCursor: $cursor) { id type data } }"#;

fn cursor_of(key: u64) -> String {
    format!("n1.{EPOCH}.{key}")
}

fn resume(cursor: &str) -> Request {
    Request::new(RESUME).variables(Variables::from_json(json!({ "cursor": cursor })))
}

/// The store with the notifications `keys` of `u1`, whose mark is at the hub position.
fn store_of(keys: impl IntoIterator<Item = u64>) -> FakeOwnerNotifications {
    let store = FakeOwnerNotifications::new();
    store.keep(&["order.paid"]);
    store.set_mark(Some(Cursor::new(POSITION)));
    for key in keys {
        store.insert(FakeNotification::new(key, "order.paid"));
    }
    store
}

/// The fixture over the node whose history is `store`, or no history with `None`.
fn catching(store: Option<&FakeOwnerNotifications>) -> Fixture {
    catching_over(store, Arc::new(StaticTopic::empty()))
}

/// The fixture of [`catching`] whose Kafka replays read `replay`.
fn catching_over(store: Option<&FakeOwnerNotifications>, replay: Arc<dyn TopicReplay>) -> Fixture {
    let mut fixture = Fixture::new(Arc::clone(&replay), HUB);
    let mut state = state_of(
        &fixture.node.hub,
        &fixture.node.window,
        &fixture.node.tail,
        replay,
    );
    state.catch_up = store.map(|store| CatchUpState {
        store: Arc::new(store.clone()),
        wait: StoreWait::new(Duration::from_millis(200)).unwrap(),
        metrics: Arc::new(RecordingCatchUpMetrics::new()),
    });
    fixture.schema = stream_schema(state);
    fixture
}

/// The member `data` of the `events` result of `response`.
fn event_of(response: &Value) -> &Value {
    &response["data"]["events"]
}

#[tokio::test(start_paused = true)]
async fn the_missed_notifications_come_first_with_their_cursors_then_the_live_events() {
    let store = store_of(1..=3);
    let fixture = catching(Some(&store));
    let link = StreamLink::new(None);
    let mut responses = fixture.run(resume(&cursor_of(1)), &link);
    assert!(quiet(&mut responses).await);

    link.release();
    let first = next(&mut responses).await.unwrap();
    let second = next(&mut responses).await.unwrap();
    let signal = next(&mut responses).await.unwrap();
    fixture.pass_scoped(1_001, "order.paid", Some("u1"), None);
    let live = next(&mut responses).await.unwrap();

    assert_eq!(event_of(&first)["id"], "2");
    assert_eq!(event_of(&first)["type"], "order.paid");
    assert_eq!(event_of(&first)["data"]["cursor"], cursor_of(2));
    assert_eq!(event_of(&second)["id"], "3");
    assert_eq!(event_of(&second)["data"]["cursor"], cursor_of(3));
    assert_eq!(event_of(&signal)["type"], "CatchUp");
    assert_eq!(event_of(&signal)["id"], "3");
    assert_eq!(
        event_of(&signal)["data"],
        json!({"status": "live", "retentionGap": false, "cursor": cursor_of(3)})
    );
    assert_eq!(event_of(&live)["id"], "1001");
    assert_eq!(event_of(&live)["data"]["cursor"], cursor_of(1_001));
    assert_eq!(link.take_delivered(), Some(sequence(1_001)));
    assert!(!link.completes());
    assert_eq!(fixture.subscribers(), 1);
}

#[tokio::test(start_paused = true)]
async fn the_origin_replays_every_notification_whatever_last_event_id_is() {
    let store = store_of(1..=4);
    let fixture = catching(Some(&store));
    let link = StreamLink::new(Some(header("2")));
    let mut responses = fixture.run(resume("0"), &link);
    assert!(quiet(&mut responses).await);

    link.release();
    let first = next(&mut responses).await.unwrap();
    let second = next(&mut responses).await.unwrap();
    let third = next(&mut responses).await.unwrap();
    let fourth = next(&mut responses).await.unwrap();

    assert_eq!(event_of(&first)["id"], "1");
    assert_eq!(event_of(&second)["id"], "2");
    assert_eq!(event_of(&third)["id"], "3");
    assert_eq!(event_of(&fourth)["id"], "4");
}

#[tokio::test(start_paused = true)]
async fn an_unknown_cursor_is_the_error_result_cursor_unknown_then_the_stream_ends_with_complete() {
    let store = store_of(1..=3);
    store.set_unknown(true);
    let fixture = catching(Some(&store));
    let link = StreamLink::new(None);
    let mut responses = fixture.run(resume(&cursor_of(1)), &link);
    assert!(quiet(&mut responses).await);

    link.release();
    let error = next(&mut responses).await.unwrap();
    let end = next(&mut responses).await;

    assert_eq!(error["errors"][0]["message"], CURSOR_UNKNOWN_TEXT);
    assert_eq!(error["errors"][0]["extensions"]["code"], "CURSOR_UNKNOWN");
    assert_eq!(end, None);
    assert!(link.completes());
    assert_eq!(link.take_delivered(), None);
}

#[tokio::test(start_paused = true)]
async fn a_store_that_is_down_ends_the_stream_without_a_result_and_without_complete() {
    let store = store_of(1..=3);
    store.set_failing(true);
    let fixture = catching(Some(&store));
    let link = StreamLink::new(None);
    let mut responses = fixture.run(resume("0"), &link);
    assert!(quiet(&mut responses).await);

    link.release();

    assert_eq!(next(&mut responses).await, None);
    assert!(!link.completes());
}

#[tokio::test(start_paused = true)]
async fn a_replay_that_cannot_read_kafka_ends_a_catch_up_stream_and_logs_replay_failed() {
    let (recorder, _guard) = LogRecorder::install();
    let replay = ScriptedTopicReplay::new();
    replay.push_page(Err(TopicError::Unavailable("the broker is away".into())));
    let store = store_of([]);
    let fixture = catching_over(Some(&store), Arc::new(replay.clone()));
    let link = StreamLink::new(None);
    let mut responses = fixture.run(resume("0"), &link);
    assert!(quiet(&mut responses).await);
    link.release();
    let live = next(&mut responses).await.unwrap();
    assert_eq!(event_of(&live)["data"]["status"], "live");
    assert!(quiet(&mut responses).await);
    for id in 1_001..=1_300 {
        fixture.pass_scoped(id, "order.paid", Some("u1"), None);
    }

    while next(&mut responses).await.is_some() {}

    assert!(!link.completes());
    assert_eq!(lines_of(&recorder, "replay failed").len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_store_that_is_behind_is_a_catch_up_event_with_the_given_cursor_then_the_live_events() {
    let store = store_of([]);
    store.set_mark(None);
    let fixture = catching(Some(&store));
    let link = StreamLink::new(Some(header("7")));
    let mut responses = fixture.run(resume(&cursor_of(5)), &link);
    assert!(quiet(&mut responses).await);

    link.release();
    let behind = next(&mut responses).await.unwrap();
    fixture.pass_scoped(1_001, "order.paid", Some("u1"), None);
    let live = next(&mut responses).await.unwrap();

    assert_eq!(event_of(&behind)["type"], "CatchUp");
    assert_eq!(event_of(&behind)["id"], "7");
    assert_eq!(
        event_of(&behind)["data"],
        json!({"status": "behind", "cursor": cursor_of(5)})
    );
    assert_eq!(event_of(&live)["id"], "1001");
    assert!(event_of(&live)["data"].get("cursor").is_none());
    assert_eq!(
        link.take_delivered(),
        None,
        "a stream that is behind writes no id line, so the Last-Event-ID of a browser stays"
    );
    assert!(!link.completes());
    assert_eq!(fixture.subscribers(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_client_that_reconnects_with_the_event_id_of_a_live_event_written_after_behind_loses_nothing()
 {
    // QA-R5-1: connection 1 is behind, then writes the live events 1_001 to 1_003 with their
    // `Event.id`; a graphql-sse client resumes with the last one as `Last-Event-ID`.
    let store = store_of(6..=9);
    store.set_mark(None);
    let fixture = catching(Some(&store));
    let first_link = StreamLink::new(None);
    let mut first = fixture.run(resume(&cursor_of(5)), &first_link);
    assert!(quiet(&mut first).await);
    first_link.release();
    let behind = next(&mut first).await.unwrap();
    assert_eq!(event_of(&behind)["data"]["status"], "behind");
    let mut last_id = String::new();
    for id in 1_001..=1_003 {
        fixture.pass_scoped(id, "order.paid", Some("u1"), None);
        let live = next(&mut first).await.unwrap();
        last_id = event_of(&live)["id"].as_str().unwrap().to_owned();
    }
    assert_eq!(last_id, "1003");
    drop(first);

    for key in 1_001..=1_003 {
        store.insert(FakeNotification::new(key, "order.paid"));
    }
    store.set_mark(Some(Cursor::new(1_003)));
    let link = StreamLink::new(Some(header(&last_id)));
    let mut second = fixture.run(resume(&cursor_of(5)), &link);
    assert!(quiet(&mut second).await);
    link.release();
    let mut ids = Vec::new();
    for _ in 0..7 {
        let replayed = next(&mut second).await.unwrap();
        ids.push(event_of(&replayed)["id"].as_str().unwrap().to_owned());
    }
    let signal = next(&mut second).await.unwrap();

    assert_eq!(ids, ["6", "7", "8", "9", "1001", "1002", "1003"]);
    assert_eq!(event_of(&signal)["type"], "CatchUp");
    assert_eq!(
        event_of(&signal)["data"],
        json!({"status": "live", "retentionGap": false, "cursor": cursor_of(1_003)})
    );
}

#[tokio::test(start_paused = true)]
async fn a_contiguous_reconnect_repeats_the_notifications_after_the_cursor_and_loses_none() {
    let store = store_of(6..=9);
    let fixture = catching(Some(&store));
    let link = StreamLink::new(Some(header("8")));
    let mut responses = fixture.run(resume(&cursor_of(5)), &link);
    assert!(quiet(&mut responses).await);

    link.release();
    let mut ids = Vec::new();
    for _ in 0..4 {
        let replayed = next(&mut responses).await.unwrap();
        ids.push(event_of(&replayed)["id"].as_str().unwrap().to_owned());
    }
    let signal = next(&mut responses).await.unwrap();

    assert_eq!(ids, ["6", "7", "8", "9"]);
    assert_eq!(
        event_of(&signal)["data"],
        json!({"status": "live", "retentionGap": false, "cursor": cursor_of(9)})
    );
}

#[tokio::test(start_paused = true)]
async fn the_id_of_a_catch_up_event_is_0_when_nothing_was_written_and_no_floor_is_given() {
    let store = store_of([]);
    store.set_mark(None);
    let fixture = catching(Some(&store));
    let link = StreamLink::new(None);
    let mut responses = fixture.run(resume("0"), &link);
    assert!(quiet(&mut responses).await);

    link.release();
    let behind = next(&mut responses).await.unwrap();

    assert_eq!(event_of(&behind)["id"], "0");
    assert_eq!(link.take_delivered(), None);
}

#[tokio::test(start_paused = true)]
async fn the_id_of_a_catch_up_event_is_the_id_of_the_last_event_written() {
    let store = store_of([]);
    let fixture = catching(Some(&store));
    let link = StreamLink::new(None);
    let subscription = fixture
        .node
        .open_scoped(&["order.paid"], scope(Some("u1"), None), None);
    let request = CatchUpRequest::new(
        ScopeId::new("u1".to_owned()).unwrap(),
        &BTreeSet::new(),
        &scope(Some("u1"), None),
        CatchUpCursor::origin(),
        None,
    );
    let state = fixture.schema.data::<EventStreamState>().unwrap();
    let feed = state.catch_up.as_ref().unwrap().feed(subscription, request);
    let mut live = LiveFeed {
        feed,
        link,
        floor: Cursor::new(3),
        written: Some(sequence(9)),
    };
    let behind = Signal::Behind {
        cursor: CatchUpCursor::origin(),
    };

    let result = live.result_of(FeedItem::Signal(behind)).unwrap();

    assert!(matches!(
        &result.0,
        Source::CatchUp { id, .. } if id == "9"
    ));
}

#[tokio::test(start_paused = true)]
async fn the_signal_live_is_a_catch_up_event_with_the_retention_gap_and_the_cursor() {
    let store = store_of([]);
    let fixture = catching(Some(&store));
    let link = StreamLink::new(None);
    let mut responses = fixture.run(resume("0"), &link);
    assert!(quiet(&mut responses).await);

    link.release();
    let live = next(&mut responses).await.unwrap();

    assert_eq!(event_of(&live)["type"], "CatchUp");
    assert_eq!(event_of(&live)["id"], "0");
    assert_eq!(
        event_of(&live)["data"],
        json!({"status": "live", "retentionGap": false, "cursor": "0"})
    );
    assert_eq!(link.take_delivered(), None);
    assert!(!link.completes());
}

#[tokio::test(start_paused = true)]
async fn the_signal_live_carries_the_retention_gap_of_the_replay_and_the_id_of_the_last_event() {
    let store = store_of(1..=2);
    store.set_retention_gap(true);
    let fixture = catching(Some(&store));
    let link = StreamLink::new(None);
    let mut responses = fixture.run(resume("0"), &link);
    assert!(quiet(&mut responses).await);

    link.release();
    next(&mut responses).await.unwrap();
    next(&mut responses).await.unwrap();
    let live = next(&mut responses).await.unwrap();

    assert_eq!(event_of(&live)["id"], "2");
    assert_eq!(
        event_of(&live)["data"],
        json!({"status": "live", "retentionGap": true, "cursor": cursor_of(2)})
    );
}

#[rstest]
#[case::malformed("forged-value", "notificationCursor", "format")]
#[case::decimal("5", "notificationCursor", "format")]
#[case::empty("", "notificationCursor", "format")]
#[tokio::test(start_paused = true)]
async fn a_malformed_cursor_is_the_validation_error_of_an_accepted_stream_with_no_subscriber(
    #[case] cursor: &str,
    #[case] path: &str,
    #[case] code: &str,
) {
    let (recorder, _guard) = LogRecorder::install();
    let store = store_of(1..=3);
    let fixture = catching(Some(&store));
    let link = StreamLink::new(None);

    let mut responses = fixture.run(resume(cursor), &link);

    let answer = next(&mut responses).await.unwrap();
    let violation = &answer["errors"][0]["extensions"]["violations"][0];
    assert_eq!(
        answer["errors"][0]["extensions"]["code"],
        "VALIDATION_FAILED"
    );
    assert_eq!(violation["propertyPath"], path);
    assert_eq!(violation["code"], code);
    assert_eq!(next(&mut responses).await, None);
    assert_eq!(fixture.subscribers(), 0);
    assert_eq!(link.phase(), StreamPhase::Pending);
    assert_eq!(store.replay_calls(), 0);
    assert_eq!(recorder.lines(), Vec::<LogLine>::new());
    assert!(cursor.len() < 2 || !answer.to_string().contains(cursor));
}

#[tokio::test(start_paused = true)]
async fn a_cursor_without_a_user_is_the_validation_error_on_the_user() {
    let store = store_of(1..=3);
    let fixture = catching(Some(&store));
    let link = StreamLink::new(None);
    let document =
        r#"subscription { events(types: ["order.paid"], notificationCursor: "0") { id } }"#;

    let mut responses = fixture.subscribe(document, &link);

    let answer = next(&mut responses).await.unwrap();
    let violation = &answer["errors"][0]["extensions"]["violations"][0];
    assert_eq!(violation["propertyPath"], "userId");
    assert_eq!(violation["code"], "required");
    assert_eq!(fixture.subscribers(), 0);
}

#[tokio::test(start_paused = true)]
async fn the_types_the_scope_and_the_kafka_cursor_are_checked_before_the_notification_cursor() {
    let store = store_of(1..=3);
    let fixture = catching(Some(&store));
    let faulty = [
        (
            r#"subscription { events(types: ["User.Created"], userId: "u1", notificationCursor: "x") { id } }"#,
            None,
            "types",
        ),
        (
            r#"subscription { events(types: ["a"], userId: "a b", notificationCursor: "x") { id } }"#,
            None,
            "userId",
        ),
        (
            r#"subscription { events(types: ["a"], userId: "u1", lastEventId: "abc", notificationCursor: "x") { id } }"#,
            None,
            "lastEventId",
        ),
        (
            r#"subscription { events(types: ["a"], userId: "u1", notificationCursor: "x") { id } }"#,
            Some("-1"),
            "Last-Event-ID",
        ),
    ];

    for (document, header_value, path) in faulty {
        let link = StreamLink::new(header_value.map(header));
        let mut responses = fixture.subscribe(document, &link);
        let answer = next(&mut responses).await.unwrap();
        let violations = answer["errors"][0]["extensions"]["violations"]
            .as_array()
            .unwrap();
        assert_eq!(violations.len(), 1, "{document}");
        assert_eq!(violations[0]["propertyPath"], path, "{document}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_disabled_history_is_the_503_error_result_before_a_subscriber_registers() {
    let fixture = catching(None);
    let link = StreamLink::new(None);

    let mut responses = fixture.run(resume("0"), &link);

    let answer = next(&mut responses).await.unwrap();
    assert_eq!(answer["errors"][0]["message"], CATCH_UP_UNAVAILABLE);
    assert_eq!(
        answer["errors"][0]["extensions"]["code"],
        "SERVICE_UNAVAILABLE"
    );
    assert_eq!(next(&mut responses).await, None);
    assert_eq!(fixture.subscribers(), 0);
    assert_eq!(link.phase(), StreamPhase::Pending);
}

#[tokio::test(start_paused = true)]
async fn a_subscription_without_the_argument_takes_the_old_path_even_with_a_history() {
    let store = store_of(1..=3);
    let fixture = catching(Some(&store));
    let link = StreamLink::new(None);
    let mut responses = fixture.subscribe(EVENTS, &link);
    assert!(quiet(&mut responses).await);

    link.release();
    fixture.pass(1_001, "a");

    assert_eq!(next(&mut responses).await.unwrap(), result(1_001, "a"));
    assert_eq!(store.replay_calls(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_hub_that_refuses_the_subscriber_is_reported_through_the_link() {
    let store = store_of(1..=3);
    let fixture = catching(Some(&store));
    fixture.node.hub.close();
    let link = StreamLink::new(None);

    let mut responses = fixture.run(resume("0"), &link);

    let answer = next(&mut responses).await.unwrap();
    assert!(answer["errors"][0]["message"].is_string());
    assert_eq!(link.phase(), StreamPhase::Refused(HubError::Closed));
}

#[tokio::test(start_paused = true)]
async fn the_behind_data_and_the_error_are_the_texts_of_the_other_transports() {
    let behind = Signal::Behind {
        cursor: CatchUpCursor::origin(),
    };

    let data = behind.graphql_data();

    assert_eq!(
        serde_json::to_value(&data).unwrap(),
        json!({"status": "behind", "cursor": "0"})
    );
    assert_eq!(
        CURSOR_UNKNOWN_TEXT,
        "The cursor does not belong to this user or is no longer valid; list the notifications from scratch."
    );
}

#[tokio::test(start_paused = true)]
async fn a_revoked_catch_up_subscription_ends_without_another_result_and_without_complete() {
    use event_stream_domain::{CloseWindow, Closure, ClosureTarget, PolicyVersion, PrincipalText};

    use crate::http::hub::StreamCloser as _;
    use crate::http::identity::IamHeaders;

    let store = store_of(1..=2);
    let fixture = catching(Some(&store));
    let mut headers = axum::http::HeaderMap::new();
    headers.insert("x-iam-session", header("sid-1"));
    headers.insert("x-iam-policy-version", header("5"));
    let link = StreamLink::with_iam_headers(None, IamHeaders::of(&headers));
    let mut responses = fixture.run(resume("0"), &link);
    assert!(quiet(&mut responses).await);
    link.release();
    let first = next(&mut responses).await.unwrap();
    let second = next(&mut responses).await.unwrap();
    let signal = next(&mut responses).await.unwrap();

    let ended = fixture.node.hub.close_streams(
        &Closure::new(
            ClosureTarget::Session(PrincipalText::new("sid-1".to_owned()).unwrap()),
            SystemTime::UNIX_EPOCH,
            Some(PolicyVersion::from_i64(6).unwrap()),
        ),
        CloseWindow::new(Duration::from_secs(30), Duration::from_secs(600)),
    );
    fixture.pass_scoped(1_001, "order.paid", Some("u1"), None);

    assert_eq!(event_of(&first)["id"], "1");
    assert_eq!(event_of(&second)["id"], "2");
    assert_eq!(event_of(&signal)["type"], "CatchUp");
    assert_eq!(ended, 1);
    assert_eq!(next(&mut responses).await, None);
    assert!(!link.completes());
}
