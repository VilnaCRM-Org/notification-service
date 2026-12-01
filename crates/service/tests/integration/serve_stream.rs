//! `service serve` as a process against the broker of the stack (FR-17, FR-20, FR-21, NFR-6): a
//! topic that does not exist yet, topics of two and of three partitions, a partition added while
//! the node runs, and a broker outage produced by a
//! forwarder of the test, because stopping the shared broker would break the tests that run in
//! parallel.

use std::time::Duration;

use serde_json::{Value, json};

use crate::broker::{
    Forwarder, TYPE, TestTopic, bootstrap_servers, envelope_id, envelopes, unique_name,
};
use crate::client::{Sse, envelope_ids, get, ids, local, status, subscription, wait_for};
use crate::support::{Answer, Scratch, messages_of, serve};

/// How long a test lets a starting node fail its rounds: about ten rounds with
/// `KAFKA_RETRY_DELAY` 100 ms. A process has no paused time, and that a fault is logged once is
/// only shown over rounds that fail, so the wait is bounded by its fixed length.
const FAILED_ROUNDS: Duration = Duration::from_secs(1);

/// The configuration of a served binary on `topic` through `bootstrap`: one event type, short
/// pauses after a failed round and a keep-alive every second.
fn variables<'a>(bootstrap: &'a str, topic: &'a str) -> Vec<(&'a str, &'a str)> {
    vec![
        ("KAFKA_BOOTSTRAP_SERVERS", bootstrap),
        ("KAFKA_TOPIC", topic),
        ("EVENT_TYPES", TYPE),
        ("KAFKA_RETRY_DELAY", "100ms"),
        ("STREAM_KEEP_ALIVE", "1s"),
    ]
}

/// The path of the route `route` with a subscription of [`TYPE`].
fn route(route: &str) -> String {
    format!("/api/events/{route}{}", subscription(TYPE))
}

/// Polls the status route of the history until its `state` is `state`, within the limit of the
/// tests, and returns the status.
async fn history_status(address: std::net::SocketAddr, state: &str) -> Value {
    let waited = tokio::time::timeout(crate::limit::LIMIT, async {
        loop {
            let answer = get(address, "/api/notifications/status").await;
            assert_eq!(answer.status, 200, "{}", answer.body);
            let body: Value = serde_json::from_str(&answer.body).unwrap();
            if body["state"] == state {
                return body;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    waited.unwrap_or_else(|_elapsed| panic!("the history never became {state}"))
}

/// Asserts the 503 problem of a history that cannot be used.
fn assert_unavailable(answer: &Answer) {
    assert_eq!(answer.status, 503, "{}", answer.body);
    assert!(
        answer
            .head
            .contains("content-type: application/problem+json"),
        "{}",
        answer.head
    );
    let problem: Value = serde_json::from_str(&answer.body).unwrap();
    assert_eq!(
        problem["detail"], "The notification history is unavailable.",
        "{problem}"
    );
}

/// Asserts the 503 problem of a node that is starting.
fn assert_starting(answer: &Answer) {
    assert_eq!(answer.status, 503, "{}", answer.body);
    assert!(
        answer
            .head
            .contains("content-type: application/problem+json"),
        "{}",
        answer.head
    );
    let problem: Value = serde_json::from_str(&answer.body).unwrap();
    assert_eq!(problem["detail"], "the node is starting", "{problem}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_served_binary_waits_for_a_missing_topic_and_becomes_ready_once_it_exists() {
    let scratch = Scratch::new();
    let name = unique_name("serve-missing");
    let bootstrap = bootstrap_servers();
    let mut server = serve(&scratch, &variables(&bootstrap, &name));
    let invalid = server.read_until("event topic invalid").pop().unwrap();
    let address = local(server.port);
    let starting = status(address).await;
    let stream = get(address, &route("stream")).await;
    let socket = get(address, &route("ws")).await;
    tokio::time::sleep(FAILED_ROUNDS).await;

    let mut topic = TestTopic::create_named(name, 1).await;
    let ready_entry = server.read_until("event tail ready").pop().unwrap();
    let ready = wait_for(address, "state", &json!("ready")).await;
    let finished = server.terminate();
    topic.delete().await;
    drop(topic);

    assert_eq!(invalid["level"], "ERROR");
    assert_eq!(invalid["reason"], "topic-not-found");
    assert_eq!(starting["state"], "starting");
    assert_eq!(starting["reason"], "topic-not-found");
    assert_starting(&stream);
    assert_starting(&socket);
    assert_eq!(ready_entry["level"], "INFO");
    assert_eq!(ready_entry["position"], 0);
    assert_eq!(ready["reason"], Value::Null);
    assert_eq!(
        messages_of(&finished.lines, "event topic invalid").len(),
        1,
        "{:?}",
        finished.lines
    );
    assert_eq!(messages_of(&finished.lines, "event tail ready").len(), 1);
    assert_eq!(finished.code, Some(0));
    assert_eq!(finished.stderr, "");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_served_binary_on_a_topic_of_three_partitions_stays_starting() {
    let mut topic = TestTopic::create("serve-partitions", 3).await;
    let name = topic.name.clone();
    let scratch = Scratch::new();
    let bootstrap = bootstrap_servers();
    let mut server = serve(&scratch, &variables(&bootstrap, &topic.name));
    let invalid = server.read_until("event topic invalid").pop().unwrap();
    let address = local(server.port);
    tokio::time::sleep(FAILED_ROUNDS).await;

    let later = status(address).await;
    let stream = get(address, &route("stream")).await;
    let finished = server.terminate();
    topic.delete().await;
    drop(topic);

    assert_eq!(invalid["level"], "ERROR");
    assert_eq!(invalid["reason"], "partition-count");
    assert_eq!(invalid["topic"], name);
    assert_eq!(invalid["partitions"], 3);
    assert_eq!(later["state"], "starting");
    assert_eq!(later["reason"], "partition-count");
    assert_starting(&stream);
    assert_eq!(
        messages_of(&finished.lines, "event topic invalid").len(),
        1,
        "{:?}",
        finished.lines
    );
    assert_eq!(messages_of(&finished.lines, "event tail ready").len(), 0);
    assert_eq!(finished.code, Some(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_served_binary_on_a_topic_of_two_partitions_reports_the_topic_and_the_count_and_stays_starting()
 {
    let mut topic = TestTopic::create("serve-two-partitions", 2).await;
    let name = topic.name.clone();
    let scratch = Scratch::new();
    let bootstrap = bootstrap_servers();
    let mut server = serve(&scratch, &variables(&bootstrap, &topic.name));
    let invalid = server.read_until("event topic invalid").pop().unwrap();
    let address = local(server.port);
    let health = get(address, "/api/health").await;
    let later = status(address).await;
    let finished = server.terminate();
    topic.delete().await;
    drop(topic);

    assert_eq!(invalid["level"], "ERROR");
    assert_eq!(invalid["reason"], "partition-count");
    assert_eq!(invalid["topic"], name);
    assert_eq!(invalid["partitions"], 2);
    assert_eq!(health.status, 500, "{}", health.body);
    assert_eq!(later["state"], "starting");
    assert_eq!(later["reason"], "partition-count");
    assert_eq!(messages_of(&finished.lines, "event tail ready").len(), 0);
    assert_eq!(finished.code, Some(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_ready_binary_fails_its_readiness_when_a_partition_is_added_and_keeps_serving_partition_zero()
 {
    let mut topic = TestTopic::create("serve-grown", 1).await;
    let name = topic.name.clone();
    let scratch = Scratch::new();
    let bootstrap = bootstrap_servers();
    let mut server = serve(&scratch, &variables(&bootstrap, &topic.name));
    let address = local(server.port);
    wait_for(address, "state", &json!("ready")).await;
    let healthy = get(address, "/api/health").await;
    let mut open = Sse::open(address, &subscription(TYPE), None).await;

    topic.add_partitions(2).await;
    // The tail reads the partition count again every 10 seconds and the entry follows at once.
    let invalid = server.read_until("event topic invalid").pop().unwrap();
    let unhealthy = get(address, "/api/health").await;
    topic.produce(&envelopes(1..=2)).await;
    let delivered = open.events(2).await;
    let finished = server.terminate();
    topic.delete().await;
    drop(topic);

    assert_eq!(healthy.status, 204, "{}", healthy.body);
    assert_eq!(invalid["level"], "ERROR");
    assert_eq!(invalid["reason"], "partition-count");
    assert_eq!(invalid["topic"], name);
    assert_eq!(invalid["partitions"], 2);
    assert_eq!(unhealthy.status, 500, "{}", unhealthy.body);
    assert_eq!(envelope_ids(&delivered).len(), 2);
    assert_eq!(finished.code, Some(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_ready_binary_keeps_its_streams_through_a_broker_outage_and_continues_from_its_position()
{
    let mut topic = TestTopic::create("serve-outage", 1).await;
    let mut forwarder = Forwarder::start(&topic).await;
    let scratch = Scratch::new();
    let bootstrap = forwarder.address().to_string();
    let server = serve(&scratch, &variables(&bootstrap, &topic.name));
    let address = local(server.port);
    wait_for(address, "state", &json!("ready")).await;
    let mut open = Sse::open(address, &subscription(TYPE), None).await;
    topic.produce(&envelopes(1..=3)).await;
    let before = open.events(3).await;

    forwarder.stop().await;
    let away = wait_for(address, "brokerReachable", &json!(false)).await;
    let mut joined = Sse::open(address, &subscription(TYPE), None).await;
    // The keep-alive comes a second after the last frame, so both are written during the outage.
    let quiet = open.keep_alives(2).await;
    topic.produce(&envelopes(4..=6)).await;
    forwarder.restart().await;
    let back = wait_for(address, "brokerReachable", &json!(true)).await;
    let after = open.events(3).await;
    let late = joined.events(3).await;
    let rests = [open.keep_alives(1).await, joined.keep_alives(1).await];
    let finished = server.terminate();
    topic.delete().await;
    drop(topic);

    assert_eq!(ids(&before), [1, 2, 3]);
    assert_eq!(away["state"], "ready");
    assert!(quiet.is_empty(), "{quiet:?}");
    assert_eq!(ids(&after), [4, 5, 6], "no id is repeated after the outage");
    let expected: Vec<String> = (4..=6).map(envelope_id).collect();
    assert_eq!(envelope_ids(&after), expected);
    assert_eq!(ids(&late), [4, 5, 6]);
    for rest in rests {
        assert!(rest.is_empty(), "no id follows the last event: {rest:?}");
    }
    assert_eq!(back["state"], "ready");
    let messages = finished.messages();
    let failed = messages
        .iter()
        .position(|message| *message == "event tail failed")
        .expect("the outage is logged");
    let recovered = messages
        .iter()
        .position(|message| *message == "event tail recovered")
        .expect("the recovery is logged");
    assert!(failed < recovered, "{messages:?}");
    assert_eq!(finished.code, Some(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_binary_with_an_unreachable_database_starts_serves_its_health_and_delivers_its_events() {
    let mut topic = TestTopic::create("serve-no-database", 1).await;
    let scratch = Scratch::new();
    let bootstrap = bootstrap_servers();
    let mut all = variables(&bootstrap, &topic.name);
    all.push(("DATABASE_URL", crate::support::DEAD_DATABASE_URL));
    let server = serve(&scratch, &all);
    let address = local(server.port);
    wait_for(address, "state", &json!("ready")).await;
    let mut open = Sse::open(address, &subscription(TYPE), None).await;
    topic.produce(&envelopes(1..=2)).await;

    let health = get(address, "/api/health").await;
    let delivered = open.events(2).await;
    let history = history_status(address, "degraded").await;
    let listed = get(address, "/api/notifications?userId=user-42").await;
    let finished = server.terminate();
    topic.delete().await;
    drop(topic);

    assert_eq!(health.status, 204, "{}", health.body);
    assert_eq!(ids(&delivered), [1, 2]);
    assert_unavailable(&listed);
    assert_eq!(history["state"], "degraded");
    assert_eq!(
        history["databaseReachable"], false,
        "the sweep found the database down"
    );
    assert_eq!(finished.code, Some(0));
    assert_eq!(finished.stderr, "");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_binary_without_a_database_url_starts_serves_its_health_and_delivers_its_events() {
    let mut topic = TestTopic::create("serve-no-database-url", 1).await;
    let scratch = Scratch::new();
    let bootstrap = bootstrap_servers();
    let server = serve(&scratch, &variables(&bootstrap, &topic.name));
    let address = local(server.port);
    wait_for(address, "state", &json!("ready")).await;
    let mut open = Sse::open(address, &subscription(TYPE), None).await;
    topic.produce(&envelopes(1..=2)).await;

    let health = get(address, "/api/health").await;
    let delivered = open.events(2).await;
    let history = history_status(address, "degraded").await;
    let listed = get(address, "/api/notifications?userId=user-42").await;
    let finished = server.terminate();
    topic.delete().await;
    drop(topic);

    assert_eq!(health.status, 204, "{}", health.body);
    assert_eq!(ids(&delivered), [1, 2]);
    assert_unavailable(&listed);
    assert_eq!(
        history,
        json!({"state": "degraded", "databaseReachable": false, "consumerRunning": false}),
        "the history is disabled: no consumer runs"
    );
    assert_eq!(finished.code, Some(0));
    assert_eq!(finished.stderr, "");
}
