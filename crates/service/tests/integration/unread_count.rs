//! The unread count that the history writes is an event like any other (FR-14, D13): its record
//! passes the record rules of the event stream, and the existing scoped path delivers it to the
//! streams of its owner and of nobody else.

use std::sync::Arc;
use std::time::Duration;

use event_stream_application::parse_event;
use event_stream_domain::{Cursor, Offset, ScopeId, TopicProbe as _, TopicTail as _};
use event_stream_infrastructure::{
    KafkaSecurity as StreamSecurity, KafkaSettings as StreamSettings, KafkaTopic,
};
use history_domain::{OwnerId, UnreadCount, UnreadPublisher as _};
use history_infrastructure::UnreadProducer;
use history_infrastructure::kafka::{KafkaSecurity, KafkaSettings};
use serde_json::json;
use shared_infrastructure::clock::SystemClock;
use shared_infrastructure::id::UuidV7Generator;

use crate::broker::{TYPE as STORED, TestTopic, bootstrap_servers, unique_name};
use crate::client::{Frame, Sse, local, wait_for};
use crate::history_runtime::{scoped, wait_for_unread};
use crate::limit::bounded;
use crate::support::{Scratch, serve, valkey_urls};

/// The type of the record that the history writes.
const TYPE: &str = "notification.unread-count";

/// The request time-out of the test clients: generous, so that a call that must succeed does not
/// depend on the speed of the machine.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// The largest record value the service accepts by default (`EVENT_MAX_DATA_BYTES`).
const MAX_BYTES: usize = 65_536;

fn owner(name: &str) -> OwnerId {
    OwnerId::new(name.to_owned()).unwrap()
}

/// The writer of the history on `topic` of the broker of the test stack, with the real clock and
/// real identifiers.
fn producer(topic: &str) -> UnreadProducer {
    let settings = KafkaSettings {
        bootstrap_servers: bootstrap_servers(),
        topic: topic.to_owned(),
        client_id: "service-integration-history".to_owned(),
        security: KafkaSecurity::Plaintext,
        tls_ca_file: None,
        request_timeout: REQUEST_TIMEOUT,
        connect_timeout: Duration::from_secs(5),
        fetch_wait: Duration::from_millis(500),
    };
    UnreadProducer::new(settings, Arc::new(SystemClock), Arc::new(UuidV7Generator))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_record_of_the_publisher_passes_the_record_rules_of_the_event_stream() {
    let mut topic = TestTopic::create("unread-record-rules", 1).await;
    let producer = producer(&topic.name);
    bounded(producer.publish(&owner("owner-a"), UnreadCount::new(7)))
        .await
        .unwrap();
    let readers = KafkaTopic::new(StreamSettings {
        bootstrap_servers: bootstrap_servers(),
        topic: topic.name.clone(),
        client_id: "service-integration-reader".to_owned(),
        security: StreamSecurity::Plaintext,
        tls_ca_file: None,
        request_timeout: REQUEST_TIMEOUT,
        connect_timeout: Duration::from_secs(5),
        fetch_wait: Duration::from_millis(500),
    });
    let mut tail = readers.tail();
    bounded(tail.seek(Cursor::START)).await.unwrap();
    let mut records = Vec::new();
    for _ in 0..40 {
        records = bounded(tail.fetch()).await.unwrap().records;
        if !records.is_empty() {
            break;
        }
    }

    assert_eq!(records.len(), 1);
    let record = &records[0];
    let event = parse_event(Offset::new(0), record.value.as_deref(), MAX_BYTES).unwrap();
    topic.delete().await;
    drop((producer, tail, readers, topic));

    assert_eq!(event.event_type.as_str(), TYPE);
    assert_eq!(
        event.scope.user.as_ref().map(ScopeId::as_str),
        Some("owner-a")
    );
    assert_eq!(event.scope.project, None);
    let object: serde_json::Value = serde_json::from_str(&event.json).unwrap();
    assert_eq!(object["data"], json!({"unread": 7}));
    assert_eq!(object["type"], TYPE);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scoped_subscriber_of_the_owner_receives_the_count_and_the_subscriber_of_another_owner_nothing()
 {
    let mut topic = TestTopic::create("unread-scoped-delivery", 1).await;
    let scratch = Scratch::new();
    let bootstrap = bootstrap_servers();
    let server = serve(
        &scratch,
        &[
            ("KAFKA_BOOTSTRAP_SERVERS", bootstrap.as_str()),
            ("KAFKA_TOPIC", topic.name.as_str()),
            ("EVENT_TYPES", TYPE),
            ("KAFKA_RETRY_DELAY", "100ms"),
            ("STREAM_KEEP_ALIVE", "1s"),
        ],
    );
    wait_for(local(server.port), "state", &json!("ready")).await;
    let address = local(server.port);
    let mut for_a = Sse::open(address, &format!("?types={TYPE}&userId=owner-a"), None).await;
    let mut for_b = Sse::open(address, &format!("?types={TYPE}&userId=owner-b"), None).await;
    let producer = producer(&topic.name);

    bounded(producer.publish(&owner("owner-a"), UnreadCount::new(3)))
        .await
        .unwrap();
    let received = for_a.events(1).await;
    let rest_of_b = for_b.keep_alives(1).await;
    let finished = server.terminate();
    topic.delete().await;
    drop((producer, topic));

    assert_eq!(received.len(), 1);
    assert_eq!(received[0].event, TYPE);
    assert_eq!(received[0].data["data"], json!({"unread": 3}));
    assert!(rest_of_b.is_empty(), "nothing follows: {rest_of_b:?}");
    assert_eq!(finished.code, Some(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn with_a_topic_of_its_own_the_count_is_live_and_a_resumed_stream_gets_the_latest() {
    let mut events = TestTopic::create("unread-own-events", 1).await;
    let mut counts = TestTopic::create("unread-own-counts", 1).await;
    let (owner_a, group) = (unique_name("owner-a"), unique_name("unread-own-group"));
    let scratch = Scratch::new();
    let (bootstrap, urls) = (bootstrap_servers(), valkey_urls());
    let (types, stored) = (format!("{STORED},{TYPE}"), format!("{STORED}:n"));
    let server = serve(
        &scratch,
        &[
            ("KAFKA_BOOTSTRAP_SERVERS", bootstrap.as_str()),
            ("KAFKA_TOPIC", events.name.as_str()),
            ("UNREAD_COUNT_TOPIC", counts.name.as_str()),
            ("EVENT_TYPES", types.as_str()),
            ("KAFKA_RETRY_DELAY", "100ms"),
            ("STREAM_KEEP_ALIVE", "1s"),
            ("VALKEY_URLS", urls.as_str()),
            ("HISTORY_EVENT_TYPES", stored.as_str()),
            ("HISTORY_CONSUMER_GROUP", group.as_str()),
        ],
    );
    let address = local(server.port);
    wait_for(address, "state", &json!("ready")).await;
    let query = format!("?types={STORED},{TYPE}&userId={owner_a}");
    let mut live = Sse::open(address, &query, None).await;

    events.produce(&[scoped(1, &owner_a)]).await;
    let received = live.events(2).await;
    wait_for_unread(address, &owner_a, 1).await;
    let mut resumed = Sse::open(address, &query, Some(0)).await;
    let replayed = resumed.events(2).await;
    let finished = server.terminate();
    let end = bounded(events.readers().probe().watermarks())
        .await
        .unwrap()
        .end;
    events.delete().await;
    counts.delete().await;
    drop((events, counts));

    let seen =
        |frames: &[Frame]| -> Vec<_> { frames.iter().map(|f| (f.id, f.event.clone())).collect() };
    let (event, count) = ((1, STORED.to_owned()), (1, TYPE.to_owned()));
    assert_eq!(seen(&replayed), [event.clone(), count.clone()]);
    assert_eq!(replayed[1].data["data"], json!({"unread": 1}));
    // Two tails race on a live stream: a count that comes first carries the position before the event.
    let live_order = seen(&received);
    if live_order[0].1 == TYPE {
        assert_eq!(live_order, [(0, TYPE.to_owned()), event]);
    } else {
        assert_eq!(live_order, [event, count]);
    }
    let live_count = received.iter().find(|f| f.event == TYPE).unwrap();
    assert_eq!(live_count.data["data"], json!({"unread": 1}));
    assert_eq!(
        end,
        Cursor::new(1),
        "no count is written to the event topic"
    );
    assert_eq!(finished.code, Some(0));
}
