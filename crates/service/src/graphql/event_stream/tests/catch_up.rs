//! The event stream of a subscription with a `notificationCursor` (story 4.6): the blocks that
//! each case writes, and `complete` after the error result of an unknown cursor only.

use event_stream_application::StoreWait;
use event_stream_application::http::catch_up::{CURSOR_UNKNOWN_TEXT, CatchUpState};
use history_domain::HistoryError;
use test_support::catch_up::metrics::RecordingCatchUpMetrics;
use test_support::catch_up::{FakeNotification, FakeOwnerNotifications};

use super::*;

fn resume(cursor: &str) -> Request {
    let document = format!(
        r#"subscription {{ events(types: ["order.paid"], userId: "u1", notificationCursor: "{cursor}") {{ id type }} }}"#
    );
    Request::new(document)
}

/// The node whose history is a store with the notifications `keys` of `u1`, its mark at the
/// position of the hub.
fn catching(keys: impl IntoIterator<Item = u64>) -> (Node, FakeOwnerNotifications) {
    let store = FakeOwnerNotifications::new();
    store.keep(&["order.paid"]);
    store.set_mark(Some(Cursor::new(POSITION)));
    for key in keys {
        store.insert(FakeNotification::new(key, "order.paid"));
    }
    let mut node = Node::ready();
    node.state.catch_up = Some(CatchUpState {
        store: Arc::new(store.clone()),
        wait: StoreWait::new(Duration::from_millis(200)).unwrap(),
        metrics: Arc::new(RecordingCatchUpMetrics::new()),
    });
    node.schema = builder().data(node.state.clone()).finish();
    (node, store)
}

#[tokio::test(start_paused = true)]
async fn the_replayed_events_are_next_blocks_with_their_keys_as_ids_and_the_stream_stays_open() {
    let (node, _store) = catching(1..=2);
    let response = node.answer_with(resume("0"), None).await;

    assert_event_stream_head(&response);
    let mut body = response.into_body();
    assert_eq!(chunk(&mut body).await.as_deref(), Some(":\n\n"));
    let replayed = chunk(&mut body).await.unwrap();
    assert!(replayed.starts_with("event: next\nid: 1\n"), "{replayed}");
    assert!(replayed.contains("event: next\nid: 2\n"), "{replayed}");
    assert!(quiet(&mut body).await);
}

#[tokio::test(start_paused = true)]
async fn an_unknown_cursor_is_one_error_result_then_complete_and_the_end() {
    let (node, store) = catching(1..=2);
    store.set_unknown(true);

    let response = node.answer_with(resume("0"), None).await;
    let written = chunks(response).await;

    assert_eq!(written[0], ":\n\n");
    let error = written[1].strip_prefix("event: next\ndata: ").unwrap();
    let error: Value = serde_json::from_str(error.trim_end()).unwrap();
    assert_eq!(error["errors"][0]["message"], CURSOR_UNKNOWN_TEXT);
    assert_eq!(error["errors"][0]["extensions"]["code"], "CURSOR_UNKNOWN");
    assert!(!written[1].contains("\nid: "));
    assert_eq!(written[2..], [COMPLETE.to_owned()]);
    assert_eq!(node.subscribers(), 0);
}

#[tokio::test(start_paused = true)]
async fn the_text_of_an_unknown_cursor_is_the_text_of_the_409_problem_of_the_history() {
    assert_eq!(CURSOR_UNKNOWN_TEXT, HistoryError::CursorUnknown.to_string());
}

#[tokio::test(start_paused = true)]
async fn a_store_that_is_down_ends_the_body_without_a_result_and_without_complete() {
    let (node, store) = catching(1..=2);
    store.set_failing(true);

    let written = chunks(node.answer_with(resume("0"), None).await).await;

    assert_eq!(written, [":\n\n".to_owned()]);
}

#[tokio::test(start_paused = true)]
async fn a_store_that_is_behind_is_one_next_block_without_an_id_line_and_the_stream_stays_open() {
    let (node, store) = catching([]);
    store.set_mark(None);
    let response = node.answer_with(resume("0"), None).await;
    let mut body = response.into_body();

    assert_eq!(chunk(&mut body).await.as_deref(), Some(":\n\n"));
    let behind = chunk(&mut body).await.unwrap();

    assert!(behind.starts_with("event: next\ndata: "), "{behind}");
    assert!(behind.contains(r#""type":"CatchUp""#), "{behind}");
    assert!(!behind.contains("\nid: "), "{behind}");
    assert!(quiet(&mut body).await);
}

#[tokio::test(start_paused = true)]
async fn a_malformed_cursor_and_a_disabled_history_are_single_results_with_complete() {
    let (node, _store) = catching([]);
    let disabled = Node::ready();

    let malformed = chunks(node.answer_with(resume("x"), None).await).await;
    let off = chunks(disabled.answer_with(resume("0"), None).await).await;

    let invalid = single_result(&malformed);
    let unavailable = single_result(&off);
    assert_eq!(
        invalid["errors"][0]["extensions"]["code"],
        "VALIDATION_FAILED"
    );
    assert_eq!(
        unavailable["errors"][0]["extensions"]["code"],
        "SERVICE_UNAVAILABLE"
    );
    assert_eq!(node.subscribers(), 0);
    assert_eq!(disabled.subscribers(), 0);
}
