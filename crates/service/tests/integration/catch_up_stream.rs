//! A stream that names a `notificationCursor`, against the broker and the Valkey Cluster of the
//! stack: the notifications the client missed arrive once, then the signal, then the live ones,
//! each once, with their cursors (decisions D8 and D10). Every owner is fresh.

use std::net::SocketAddr;

use serde_json::{Value, json};

use crate::broker::{TYPE, TestTopic, bootstrap_servers, unique_name};
use crate::client::{
    Block, GraphqlSse, Sse, get, get_with, ids, local, wait_for, wait_for_position,
};
use crate::history_group::wait_for_mark;
use crate::history_runtime::{scoped, wait_for_unread};
use crate::support::{Scratch, serve, valkey_urls};

/// The key a cursor names: the digits after its last dot.
fn key_of(cursor: &Value) -> u64 {
    cursor
        .as_str()
        .and_then(|text| text.rsplit('.').next())
        .and_then(|digits| digits.parse().ok())
        .unwrap()
}

/// Waits until a replay reaches the event `id`: it ends at the lower one of the progress mark of
/// the history, which follows the stored notifications, and the position of the live reader (ADR
/// 0031). Before that the signal comes first and the rest arrives live.
async fn wait_for_replay(address: SocketAddr, group: &str, id: u64) {
    wait_for_mark(group, id).await;
    wait_for_position(address, id).await;
}

#[tokio::test]
async fn a_stream_with_the_cursor_of_an_absence_delivers_each_notification_once_the_signal_and_the_live_ones()
 {
    let urls = valkey_urls();
    let owner = unique_name("owner-catch-up");
    let mut topic = TestTopic::create("catch-up-stream", 1).await;
    let mut counts = TestTopic::create("catch-up-stream-counts", 1).await;
    let group = unique_name("history-group");
    let scratch = Scratch::new();
    let bootstrap = bootstrap_servers();
    let types = format!("{TYPE}:n");
    let server = serve(
        &scratch,
        &[
            ("KAFKA_BOOTSTRAP_SERVERS", bootstrap.as_str()),
            ("KAFKA_TOPIC", topic.name.as_str()),
            // The ids of the events are 1, 2, 3 and so on only without the records of the counts.
            ("UNREAD_COUNT_TOPIC", counts.name.as_str()),
            ("EVENT_TYPES", TYPE),
            ("KAFKA_RETRY_DELAY", "100ms"),
            ("VALKEY_URLS", urls.as_str()),
            ("HISTORY_EVENT_TYPES", types.as_str()),
            ("HISTORY_CONSUMER_GROUP", group.as_str()),
        ],
    );
    let address = local(server.port);
    wait_for(address, "state", &json!("ready")).await;
    topic
        .produce(&[scoped(1, &owner), scoped(2, &owner), scoped(3, &owner)])
        .await;
    wait_for_unread(address, &owner, 3).await;
    wait_for_replay(address, &group, 3).await;
    let query = format!("?types={TYPE}&userId={owner}&notificationCursor=0");

    let mut stream = Sse::open(address, &query, None).await;
    let (replayed, signal) = stream.until_signal().await;
    topic.produce(&[scoped(4, &owner), scoped(5, &owner)]).await;
    let live = stream.events(2).await;
    let cursor = signal["cursor"].clone();
    let resumed_query = format!(
        "?types={TYPE}&userId={owner}&notificationCursor={}",
        cursor.as_str().unwrap()
    );
    wait_for_unread(address, &owner, 5).await;
    wait_for_replay(address, &group, live[1].id).await;
    let mut resumed = Sse::open(address, &resumed_query, None).await;
    let (missed, resumed_signal) = resumed.until_signal().await;
    let listed = get(
        address,
        &format!("/api/notifications?userId={owner}&after=0&limit=100"),
    )
    .await;
    let finished = server.terminate();
    topic.delete().await;
    counts.delete().await;
    drop((topic, counts));

    assert_eq!(ids(&replayed), [1, 2, 3]);
    assert_eq!(signal["status"], "live");
    assert_eq!(signal["retentionGap"], false);
    assert_eq!(key_of(&cursor), 3);
    let live_ids = ids(&live);
    assert_eq!(live_ids, [4, 5]);
    for frame in &live {
        assert_eq!(key_of(&frame.data["cursor"]), frame.id);
    }
    for frame in &replayed {
        assert_eq!(key_of(&frame.data["cursor"]), frame.id);
        assert_eq!(frame.data["data"], json!({"n": frame.id}));
    }
    assert_eq!(
        ids(&missed),
        live_ids,
        "a resume from the cursor repeats nothing"
    );
    assert_eq!(key_of(&resumed_signal["cursor"]), live_ids[1]);
    assert_eq!(listed.status, 200, "{}", listed.body);
    let page: Value = serde_json::from_str(&listed.body).unwrap();
    assert_eq!(page["items"].as_array().unwrap().len(), 5);
    assert_eq!(finished.code, Some(0));
}

/// The value of the header `name` of `head`, whose names are in lower case.
fn header_of(head: &str, name: &str) -> Option<String> {
    head.lines()
        .find_map(|line| line.strip_prefix(&format!("{name}: ")))
        .map(str::to_owned)
}

#[tokio::test]
async fn the_state_route_answers_304_for_the_current_tag_and_a_new_tag_after_a_notification() {
    let urls = valkey_urls();
    let owner = unique_name("owner-state");
    let mut topic = TestTopic::create("state-route", 1).await;
    let group = unique_name("history-group");
    let scratch = Scratch::new();
    let bootstrap = bootstrap_servers();
    let types = format!("{TYPE}:n");
    let server = serve(
        &scratch,
        &[
            ("KAFKA_BOOTSTRAP_SERVERS", bootstrap.as_str()),
            ("KAFKA_TOPIC", topic.name.as_str()),
            ("EVENT_TYPES", TYPE),
            ("KAFKA_RETRY_DELAY", "100ms"),
            ("VALKEY_URLS", urls.as_str()),
            ("HISTORY_EVENT_TYPES", types.as_str()),
            ("HISTORY_CONSUMER_GROUP", group.as_str()),
        ],
    );
    let address = local(server.port);
    wait_for(address, "state", &json!("ready")).await;
    let path = format!("/api/notifications/state?userId={owner}");
    topic.produce(&[scoped(1, &owner)]).await;
    wait_for_unread(address, &owner, 1).await;

    let first = get(address, &path).await;
    let etag = header_of(&first.head, "etag").unwrap();
    let unchanged = get_with(address, &path, "if-none-match", &etag).await;
    topic.produce(&[scoped(2, &owner)]).await;
    wait_for_unread(address, &owner, 2).await;
    let after = get_with(address, &path, "if-none-match", &etag).await;
    let finished = server.terminate();
    topic.delete().await;
    drop(topic);

    assert_eq!(first.status, 200, "{}", first.body);
    let body: Value = serde_json::from_str(&first.body).unwrap();
    assert_eq!(body["etag"], etag.as_str());
    assert_eq!(body["unread"], 1);
    assert_eq!(
        header_of(&first.head, "cache-control").as_deref(),
        Some("private, no-cache")
    );
    assert_eq!(unchanged.status, 304);
    assert_eq!(unchanged.body, "");
    assert_eq!(
        header_of(&unchanged.head, "etag").as_deref(),
        Some(etag.as_str())
    );
    assert_eq!(after.status, 200);
    let changed: Value = serde_json::from_str(&after.body).unwrap();
    assert_ne!(changed["etag"], etag.as_str());
    assert_eq!(changed["unread"], 2);
    assert_eq!(finished.code, Some(0));
}

/// The request of a subscription of [`TYPE`] for `owner` that names `cursor` and selects `id`,
/// `type` and `data`.
fn resume(owner: &str, cursor: &str) -> Value {
    json!({
        "query": format!(
            r#"subscription {{ events(types: ["{TYPE}"], userId: "{owner}", notificationCursor: "{cursor}") {{ id type data }} }}"#
        )
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_graphql_subscription_with_a_notification_cursor_resumes_then_ends_with_complete_on_an_unknown_one()
 {
    let urls = valkey_urls();
    let owner = unique_name("owner-graphql-catch-up");
    let mut topic = TestTopic::create("catch-up-graphql", 1).await;
    let mut counts = TestTopic::create("catch-up-graphql-counts", 1).await;
    let group = unique_name("history-group");
    let scratch = Scratch::new();
    let bootstrap = bootstrap_servers();
    let types = format!("{TYPE}:n");
    let server = serve(
        &scratch,
        &[
            ("KAFKA_BOOTSTRAP_SERVERS", bootstrap.as_str()),
            ("KAFKA_TOPIC", topic.name.as_str()),
            // The ids of the events are 1, 2, 3 and so on only without the records of the counts.
            ("UNREAD_COUNT_TOPIC", counts.name.as_str()),
            ("EVENT_TYPES", TYPE),
            ("KAFKA_RETRY_DELAY", "100ms"),
            ("VALKEY_URLS", urls.as_str()),
            ("HISTORY_EVENT_TYPES", types.as_str()),
            ("HISTORY_CONSUMER_GROUP", group.as_str()),
        ],
    );
    let address = local(server.port);
    wait_for(address, "state", &json!("ready")).await;
    topic
        .produce(&[scoped(1, &owner), scoped(2, &owner), scoped(3, &owner)])
        .await;
    wait_for_unread(address, &owner, 3).await;
    wait_for_replay(address, &group, 3).await;

    let mut stream = GraphqlSse::open(address, &resume(&owner, "0"), None).await;
    let missed = stream.blocks(3).await;
    let signal = stream.blocks(1).await;
    topic.produce(&[scoped(4, &owner)]).await;
    let live = stream.blocks(1).await;
    // The mark expires while the history is busy with event 4 for long, and a stream without a mark
    // answers `behind` instead of looking the cursor up.
    wait_for_replay(address, &group, 4).await;
    let unknown = GraphqlSse::open(address, &resume(&owner, "n1.0000000000000000.1"), None)
        .await
        .rest()
        .await;
    let finished = server.terminate();
    topic.delete().await;
    counts.delete().await;
    drop((topic, counts));

    let events: Vec<Value> = missed
        .iter()
        .chain(&live)
        .map(|block| match block {
            Block::Next { result, .. } => result["data"]["events"].clone(),
            Block::Complete => panic!("{block:?} is not a result"),
        })
        .collect();
    assert_eq!(events.len(), 4);
    for event in &events {
        assert_eq!(event["type"], TYPE);
        assert!(event["data"]["cursor"].is_string(), "{event}");
    }
    assert_eq!(
        events[..3]
            .iter()
            .map(|event| key_of(&event["data"]["cursor"]))
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );
    match &signal[0] {
        Block::Next { result, .. } => {
            let event = &result["data"]["events"];
            assert_eq!(event["type"], "CatchUp");
            assert_eq!(event["data"]["status"], "live");
            assert_eq!(event["data"]["retentionGap"], false);
            assert_eq!(key_of(&event["data"]["cursor"]), 3);
        }
        Block::Complete => panic!("{signal:?}"),
    }
    assert_eq!(unknown.len(), 2, "{unknown:?}");
    match &unknown[0] {
        Block::Next { result, .. } => {
            assert_eq!(result["errors"][0]["extensions"]["code"], "CURSOR_UNKNOWN");
        }
        Block::Complete => panic!("{unknown:?}"),
    }
    assert_eq!(unknown[1], Block::Complete);
    assert_eq!(finished.code, Some(0));
}
