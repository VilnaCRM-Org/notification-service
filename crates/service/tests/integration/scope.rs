//! Scoped subscriptions against the broker of the stack (FR-12, FR-16): served binaries on a topic
//! of one partition of their own deliver an event only to the subscriptions its `userId` and
//! `projectId` reach, on SSE and on the GraphQL subscription, replay with the same filter, count a
//! record whose scope is malformed as rejected without delivering it, and refuse a malformed scope
//! of a subscription: the 422 problem on the SSE and WebSocket routes, the `VALIDATION_FAILED`
//! result of an accepted event stream on the GraphQL subscription, and no subscriber in any case.

use serde_json::{Value, json};

use crate::broker::{TYPE, TestTopic, bootstrap_servers, envelope_id};
use crate::client::{Block, GraphqlSse, Sse, envelope_ids, get, ids, local, status, wait_for};
use crate::support::{Answer, Scratch, Server, serve};

/// The configuration of a served binary on `topic` through `bootstrap`: one event type, short
/// pauses after a failed round and a keep-alive every second, which ends the read that shows that
/// nothing follows the last expected event.
fn variables<'a>(bootstrap: &'a str, topic: &'a str) -> Vec<(&'a str, &'a str)> {
    vec![
        ("KAFKA_BOOTSTRAP_SERVERS", bootstrap),
        ("KAFKA_TOPIC", topic),
        ("EVENT_TYPES", TYPE),
        ("KAFKA_RETRY_DELAY", "100ms"),
        ("STREAM_KEEP_ALIVE", "1s"),
    ]
}

/// A served binary on `topic`, once its event stream is ready.
async fn ready_node(scratch: &Scratch, topic: &str) -> Server {
    let bootstrap = bootstrap_servers();
    let server = serve(scratch, &variables(&bootstrap, topic));
    wait_for(local(server.port), "state", &json!("ready")).await;
    server
}

/// A valid envelope of [`TYPE`] numbered `number` that also holds `members`, for example
/// `"userId":"u1"`; no member when `members` is empty.
fn envelope(number: u64, members: &str) -> Vec<u8> {
    let id = envelope_id(number);
    let extra = if members.is_empty() {
        String::new()
    } else {
        format!(",{members}")
    };
    format!(
        r#"{{"id":"{id}","type":"{TYPE}","occurredAt":"2026-01-01T00:00:00Z","data":{{"n":{number}}}{extra}}}"#
    )
    .into_bytes()
}

/// The query of a subscription of [`TYPE`] with `scope`, for example `&userId=u1`.
fn query(scope: &str) -> String {
    format!("?types={TYPE}{scope}")
}

/// The request of a GraphQL subscription of [`TYPE`] with the arguments `arguments`, for example
/// `userId: "u1"`, that selects `id`, `type` and `data`.
fn subscribe(arguments: &str) -> Value {
    let separator = if arguments.is_empty() { "" } else { ", " };
    json!({
        "query": format!(r#"subscription {{ events(types: ["{TYPE}"]{separator}{arguments}) {{ id type data }} }}"#)
    })
}

/// The event ids of `blocks`, each of which must be a subscription result.
fn event_ids(blocks: &[Block]) -> Vec<u64> {
    blocks
        .iter()
        .map(|block| match block {
            Block::Next { id: Some(id), .. } => *id,
            Block::Next { id: None, .. } | Block::Complete => {
                panic!("{block:?} is not a subscription result")
            }
        })
        .collect()
}

/// Asserts the 422 problem of `answer` with one violation on `property_path`.
fn assert_invalid_scope(answer: &Answer, property_path: &str, code: &str) {
    assert_eq!(answer.status, 422, "{}", answer.body);
    assert!(
        answer
            .head
            .contains("content-type: application/problem+json"),
        "{}",
        answer.head
    );
    assert!(
        !answer.head.contains("text/event-stream"),
        "no stream opens: {}",
        answer.head
    );
    let problem: Value = serde_json::from_str(&answer.body).unwrap();
    assert_eq!(problem["status"], 422, "{problem}");
    let violations = problem["violations"].as_array().unwrap();
    assert_eq!(violations.len(), 1, "{problem}");
    assert_eq!(violations[0]["propertyPath"], property_path, "{problem}");
    assert_eq!(violations[0]["code"], code, "{problem}");
}

/// Asserts that `blocks` are the one single result of a refused subscription, with the
/// `VALIDATION_FAILED` error of one violation on `property_path`, then `complete`.
fn assert_violation(blocks: &[Block], property_path: &str, code: &str) {
    let [Block::Next { id: None, result }, Block::Complete] = blocks else {
        panic!("not one error result and complete: {blocks:?}");
    };
    assert_eq!(result["data"], Value::Null, "{result}");
    let error = &result["errors"][0];
    assert_eq!(error["extensions"]["code"], "VALIDATION_FAILED", "{result}");
    let violations = error["extensions"]["violations"].as_array().unwrap();
    assert_eq!(violations.len(), 1, "{result}");
    assert_eq!(violations[0]["propertyPath"], property_path, "{result}");
    assert_eq!(violations[0]["code"], code, "{result}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_sse_streams_of_one_type_receive_only_the_events_of_their_user() {
    let mut topic = TestTopic::create("scope-sse-users", 1).await;
    let scratch = Scratch::new();
    let server = ready_node(&scratch, &topic.name).await;
    let address = local(server.port);
    let mut first = Sse::open(address, &query("&userId=u1"), None).await;
    let mut second = Sse::open(address, &query("&userId=u2"), None).await;
    let mut unscoped = Sse::open(address, &query(""), None).await;

    topic
        .produce(&[
            envelope(1, r#""userId":"u1""#),
            envelope(2, r#""userId":"u2""#),
            envelope(3, ""),
        ])
        .await;
    let for_first = first.events(2).await;
    let for_second = second.events(2).await;
    let for_unscoped = unscoped.events(1).await;
    let rests = [
        first.keep_alives(1).await,
        second.keep_alives(1).await,
        unscoped.keep_alives(1).await,
    ];
    let finished = server.terminate();
    topic.delete().await;
    drop(topic);

    assert_eq!(ids(&for_first), [1, 3]);
    assert_eq!(envelope_ids(&for_first), [envelope_id(1), envelope_id(3)]);
    assert_eq!(ids(&for_second), [2, 3]);
    assert_eq!(envelope_ids(&for_second), [envelope_id(2), envelope_id(3)]);
    assert_eq!(ids(&for_unscoped), [3]);
    for rest in rests {
        assert!(rest.is_empty(), "nothing follows: {rest:?}");
    }
    assert_eq!(finished.code, Some(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_graphql_subscriptions_of_one_type_receive_only_the_events_of_their_user() {
    let mut topic = TestTopic::create("scope-graphql-users", 1).await;
    let scratch = Scratch::new();
    let server = ready_node(&scratch, &topic.name).await;
    let address = local(server.port);
    let mut first = GraphqlSse::open(address, &subscribe(r#"userId: "u1""#), None).await;
    let mut second = GraphqlSse::open(address, &subscribe(r#"userId: "u2""#), None).await;

    topic
        .produce(&[
            envelope(1, r#""userId":"u1""#),
            envelope(2, r#""userId":"u2""#),
            envelope(3, r#""userId":"u1","projectId":"p1""#),
        ])
        .await;
    let for_first = first.blocks(1).await;
    let for_second = second.blocks(1).await;
    let rests = [first.comments(1).await, second.comments(1).await];
    let finished = server.terminate();
    topic.delete().await;
    drop(topic);

    assert_eq!(event_ids(&for_first), [1]);
    assert_eq!(event_ids(&for_second), [2]);
    for rest in rests {
        assert!(rest.is_empty(), "nothing follows: {rest:?}");
    }
    assert_eq!(finished.code, Some(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_replays_only_the_events_of_the_scope_in_id_order() {
    let mut topic = TestTopic::create("scope-resume", 1).await;
    let scratch = Scratch::new();
    let server = ready_node(&scratch, &topic.name).await;
    let address = local(server.port);
    topic
        .produce(&[
            envelope(1, r#""userId":"u1""#),
            envelope(2, r#""userId":"u2""#),
            envelope(3, r#""userId":"u1""#),
            envelope(4, r#""userId":"u2""#),
            envelope(5, ""),
            envelope(6, r#""userId":"u1""#),
        ])
        .await;
    wait_for(address, "position", &json!("6")).await;

    let mut by_header = Sse::open(address, &query("&userId=u1"), Some(1)).await;
    let mut by_graphql = GraphqlSse::open(address, &subscribe(r#"userId: "u1""#), Some(1)).await;
    topic
        .produce(&[
            envelope(7, r#""userId":"u2""#),
            envelope(8, r#""userId":"u1""#),
        ])
        .await;
    let sse = by_header.events(4).await;
    let graphql = by_graphql.blocks(4).await;
    let finished = server.terminate();
    topic.delete().await;
    drop(topic);

    assert_eq!(ids(&sse), [3, 5, 6, 8]);
    assert_eq!(event_ids(&graphql), [3, 5, 6, 8]);
    assert_eq!(finished.code, Some(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_record_with_a_malformed_scope_is_rejected_and_delivered_to_no_stream() {
    let mut topic = TestTopic::create("scope-rejected", 1).await;
    let scratch = Scratch::new();
    let server = ready_node(&scratch, &topic.name).await;
    let address = local(server.port);
    let before = status(address).await;
    let mut unscoped = Sse::open(address, &query(""), None).await;
    let mut scoped = Sse::open(address, &query("&userId=u1"), None).await;

    topic
        .produce(&[
            envelope(1, r#""userId":"not valid""#),
            envelope(2, r#""projectId":7"#),
            envelope(3, ""),
        ])
        .await;
    let after = wait_for(address, "rejectedRecords", &json!("2")).await;
    let for_unscoped = unscoped.events(1).await;
    let for_scoped = scoped.events(1).await;
    let rests = [unscoped.keep_alives(1).await, scoped.keep_alives(1).await];
    let finished = server.terminate();
    topic.delete().await;
    drop(topic);

    assert_eq!(before["rejectedRecords"], "0", "{before}");
    assert_eq!(after["rejectedRecords"], "2", "{after}");
    assert_eq!(ids(&for_unscoped), [3]);
    assert_eq!(ids(&for_scoped), [3]);
    for rest in rests {
        assert!(rest.is_empty(), "nothing follows: {rest:?}");
    }
    let rejected: Vec<&Value> = finished
        .lines
        .iter()
        .filter(|line| line["message"] == "event record rejected")
        .collect();
    assert_eq!(rejected.len(), 2, "{rejected:?}");
    assert!(
        rejected
            .iter()
            .all(|line| line["reason"] == "invalid scope")
    );
    assert_eq!(finished.code, Some(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_malformed_scope_of_a_subscription_is_refused_and_opens_no_stream() {
    let mut topic = TestTopic::create("scope-invalid", 1).await;
    let scratch = Scratch::new();
    let server = ready_node(&scratch, &topic.name).await;
    let address = local(server.port);

    let sse = get(
        address,
        &format!("/api/events/stream{}", query("&userId=a%20b")),
    )
    .await;
    let ws = get(
        address,
        &format!("/api/events/ws{}", query("&projectId=a%2Fb")),
    )
    .await;
    let graphql = GraphqlSse::open(address, &subscribe(r#"userId: "a b""#), None)
        .await
        .rest()
        .await;
    let graphql_project = GraphqlSse::open(address, &subscribe(r#"projectId: """#), None)
        .await
        .rest()
        .await;
    let ping = get(address, "/ping").await;
    let held = status(address).await;
    let finished = server.terminate();
    topic.delete().await;
    drop(topic);

    assert_invalid_scope(&sse, "userId", "pattern");
    assert_invalid_scope(&ws, "projectId", "pattern");
    assert_violation(&graphql, "userId", "pattern");
    assert_violation(&graphql_project, "projectId", "length");
    assert_eq!((ping.status, ping.body.as_str()), (200, "pong"));
    assert_eq!(held["subscribers"], 0, "{held}");
    assert_eq!(finished.code, Some(0));
}
