//! The writer of the unread count against the brokers of the test stack.

use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use history_domain::{HistoryError, OwnerId, UnreadCount, UnreadPublisher as _};
use history_infrastructure::UnreadProducer;
use history_infrastructure::kafka::KafkaSettings;
use test_support::clock::SettableClock;
use test_support::id::SequenceUuidGenerator;
use test_support::log::LogRecorder;
use tokio::time::Instant;

use crate::support::{
    BlackHole, Cluster, DEAD_BOOTSTRAP_SERVERS, REQUEST_TIMEOUT, TestTopic, bounded, numbered,
};

fn owner(name: &str) -> OwnerId {
    OwnerId::new(name.to_owned()).unwrap()
}

/// A writer with a clock at 2026-11-14T10:00:00.250Z and ids numbered from 1.
fn producer(settings: KafkaSettings) -> UnreadProducer {
    let at = UNIX_EPOCH
        .checked_add(Duration::new(1_794_650_400, 250_000_000))
        .unwrap();
    UnreadProducer::new(
        settings,
        Arc::new(SettableClock::at(at)),
        Arc::new(SequenceUuidGenerator::starting_at(1)),
    )
}

#[tokio::test]
async fn a_publish_writes_the_envelope_of_the_unread_count_to_the_topic() {
    let topic = TestTopic::create(Cluster::Plain, "publisher-plain").await;
    topic.produce(&numbered("earlier", 1)).await;
    let producer = producer(topic.settings());

    bounded(producer.publish(&owner("owner-a"), UnreadCount::new(3)))
        .await
        .unwrap();
    bounded(producer.publish(&owner("owner-b"), UnreadCount::new(0)))
        .await
        .unwrap();
    let values = topic.read(3).await;

    assert_eq!(
        values,
        [
            "earlier-0",
            r#"{"id":"00000000-0000-7000-8000-000000000001","type":"notification.unread-count","occurredAt":"2026-11-14T10:00:00.250Z","userId":"owner-a","data":{"unread":3}}"#,
            r#"{"id":"00000000-0000-7000-8000-000000000002","type":"notification.unread-count","occurredAt":"2026-11-14T10:00:00.250Z","userId":"owner-b","data":{"unread":0}}"#,
        ]
    );
    drop(producer);
    topic.delete().await;
    drop(topic);
}

#[tokio::test]
async fn a_publish_is_written_over_sasl_ssl_with_scram_and_a_private_ca() {
    let topic = TestTopic::create(Cluster::PrivateCa, "publisher-private-ca").await;
    let producer = producer(topic.settings());

    bounded(producer.publish(&owner("owner-a"), UnreadCount::new(9)))
        .await
        .unwrap();
    let values = topic.read(1).await;

    assert_eq!(values.len(), 1);
    assert!(
        values[0].contains(r#""userId":"owner-a","data":{"unread":9}"#),
        "{values:?}"
    );
    drop(producer);
    topic.delete().await;
    drop(topic);
}

#[tokio::test]
async fn a_broker_that_nothing_listens_on_fails_the_publish_within_the_request_timeout() {
    let (recorder, _guard) = LogRecorder::install();
    let producer = producer(KafkaSettings {
        bootstrap_servers: DEAD_BOOTSTRAP_SERVERS.to_owned(),
        ..Cluster::Plain.settings("notifications")
    });
    let started = Instant::now();

    let result = bounded(producer.publish(&owner("owner-secret"), UnreadCount::new(1))).await;

    assert_eq!(result, Err(HistoryError::Unavailable));
    assert!(
        started.elapsed() < REQUEST_TIMEOUT,
        "{:?}",
        started.elapsed()
    );
    let lines: Vec<_> = recorder
        .lines()
        .into_iter()
        .filter(|line| line.target.starts_with("history_infrastructure"))
        .collect();
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].field("operation"), Some("publish"));
    assert!(!format!("{lines:?}").contains("owner-secret"));
    drop(producer);
}

#[tokio::test]
async fn a_broker_that_accepts_and_never_answers_fails_the_publish_within_the_request_timeout() {
    let hole = BlackHole::start();
    let producer = producer(hole.settings());
    let started = Instant::now();

    let result = bounded(producer.publish(&owner("owner-a"), UnreadCount::new(1))).await;

    assert_eq!(result, Err(HistoryError::Unavailable));
    assert!(
        started.elapsed() < BlackHole::REQUEST_TIMEOUT.saturating_add(Duration::from_secs(1)),
        "{:?}",
        started.elapsed()
    );
    drop(producer);
    drop(hole);
}
