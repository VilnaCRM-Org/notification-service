//! The writer of the unread count against the client's in-memory broker, with paused time.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, UNIX_EPOCH};

use history_domain::{HistoryError, OwnerId, UnreadCount};
use krafka::testing::{ApiKey, Control};
use test_support::clock::SettableClock;
use test_support::id::SequenceUuidGenerator;
use test_support::log::{LogLine, LogRecorder};
use tokio::time::Instant;

use super::*;
use crate::kafka::tests::{
    Broker, PASSWORD, REQUEST_TIMEOUT, TOPIC, bounded_test, credentials, settings,
};
use crate::kafka::{KafkaSecurity, SaslMechanism};

/// 2026-11-14T10:00:00.250Z.
fn noon() -> std::time::SystemTime {
    UNIX_EPOCH
        .checked_add(Duration::new(1_794_650_400, 250_000_000))
        .unwrap()
}

fn owner(name: &str) -> OwnerId {
    OwnerId::new(name.to_owned()).unwrap()
}

/// A writer on `broker` with a clock that a test moves and a sequence of ids.
fn producer_on(broker: &Broker) -> (UnreadProducer, SettableClock) {
    let clock = SettableClock::at(noon());
    let producer = UnreadProducer::on(
        broker.connector(),
        Arc::new(clock.clone()),
        Arc::new(SequenceUuidGenerator::starting_at(1)),
    );
    (producer, clock)
}

/// The values of the records on the topic, as text.
fn written(broker: &Broker) -> Vec<String> {
    broker
        .fake
        .all_records(TOPIC)
        .unwrap()
        .into_iter()
        .map(|record| String::from_utf8(record.value.unwrap().to_vec()).unwrap())
        .collect()
}

/// The warnings of the adapter: the client logs too.
fn failures(recorder: &LogRecorder) -> Vec<LogLine> {
    recorder
        .lines()
        .into_iter()
        .filter(|line| line.target.starts_with("history_infrastructure"))
        .collect()
}

#[test]
fn the_value_is_the_envelope_of_the_unread_count() {
    let value = record_value(
        "00000000-0000-7000-8000-000000000001",
        "2026-11-14T10:00:00.250Z",
        &owner("owner-a"),
        UnreadCount::new(7),
    );

    assert_eq!(
        value,
        r#"{"id":"00000000-0000-7000-8000-000000000001","type":"notification.unread-count","occurredAt":"2026-11-14T10:00:00.250Z","userId":"owner-a","data":{"unread":7}}"#
    );
}

#[test]
fn the_count_is_written_in_full_whatever_its_size() {
    for (count, digits) in [(0, "0"), (u64::MAX, "18446744073709551615")] {
        let value = record_value("i", "t", &owner("o"), UnreadCount::new(count));

        assert!(
            value.ends_with(&format!(r#""data":{{"unread":{digits}}}}}"#)),
            "{value}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_publish_writes_one_scoped_record_keyed_by_the_owner() {
    let broker = Broker::start();
    let (producer, _) = producer_on(&broker);

    bounded_test(producer.publish(&owner("owner-a"), UnreadCount::new(7)))
        .await
        .unwrap();

    assert_eq!(
        written(&broker),
        [
            r#"{"id":"00000000-0000-7000-8000-000000000001","type":"notification.unread-count","occurredAt":"2026-11-14T10:00:00.250Z","userId":"owner-a","data":{"unread":7}}"#
        ]
    );
    let records = broker.fake.all_records(TOPIC).unwrap();
    assert_eq!(records[0].partition, 0);
    assert_eq!(records[0].key.as_deref(), Some(b"owner-a".as_slice()));
    drop(producer);
}

#[tokio::test(start_paused = true)]
async fn every_publish_has_a_fresh_id_and_the_time_of_the_clock() {
    let broker = Broker::start();
    let (producer, clock) = producer_on(&broker);

    bounded_test(producer.publish(&owner("owner-a"), UnreadCount::new(1)))
        .await
        .unwrap();
    clock.set(noon().checked_add(Duration::from_secs(61)).unwrap());
    bounded_test(producer.publish(&owner("owner-b"), UnreadCount::new(0)))
        .await
        .unwrap();

    let values = written(&broker);
    assert_eq!(values.len(), 2);
    assert!(
        values[0].contains(r#""id":"00000000-0000-7000-8000-000000000001""#),
        "{values:?}"
    );
    assert!(
        values[1].contains(r#""id":"00000000-0000-7000-8000-000000000002""#),
        "{values:?}"
    );
    assert!(
        values[0].contains(r#""occurredAt":"2026-11-14T10:00:00.250Z""#),
        "{values:?}"
    );
    assert!(
        values[1].contains(r#""occurredAt":"2026-11-14T10:01:01.250Z""#),
        "{values:?}"
    );
    assert!(
        values[1].contains(r#""userId":"owner-b""#)
            && values[1].ends_with(r#""data":{"unread":0}}"#)
    );
    drop(producer);
}

#[tokio::test(start_paused = true)]
async fn the_writer_connects_once_and_again_after_a_failure() {
    let broker = Broker::start();
    let started = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&started);
    let fake = Arc::clone(&broker.fake);
    let connector = Connector::with_builder(settings(KafkaSecurity::Plaintext), move || {
        counter.fetch_add(1, Ordering::SeqCst);
        fake.kafka()
    });
    let producer = UnreadProducer::on(
        connector,
        Arc::new(SettableClock::at(noon())),
        Arc::new(SequenceUuidGenerator::starting_at(1)),
    );
    assert_eq!(
        started.load(Ordering::SeqCst),
        0,
        "building connects nothing"
    );

    bounded_test(producer.publish(&owner("owner-a"), UnreadCount::new(1)))
        .await
        .unwrap();
    bounded_test(producer.publish(&owner("owner-a"), UnreadCount::new(2)))
        .await
        .unwrap();
    let after_two = started.load(Ordering::SeqCst);
    broker.fake.on_once(ApiKey::Produce, |_| Control::Silence);
    let failed = bounded_test(producer.publish(&owner("owner-a"), UnreadCount::new(3))).await;
    bounded_test(producer.publish(&owner("owner-a"), UnreadCount::new(4)))
        .await
        .unwrap();

    assert_eq!(after_two, 1);
    assert_eq!(failed, Err(HistoryError::Unavailable));
    assert_eq!(started.load(Ordering::SeqCst), 2);
    assert_eq!(
        written(&broker).len(),
        3,
        "the unanswered write is not in the log"
    );
    drop(producer);
}

#[tokio::test(start_paused = true)]
async fn a_broker_that_is_down_fails_the_publish_within_the_request_timeout_and_logs_it() {
    let (recorder, _guard) = LogRecorder::install();
    let broker = Broker::start();
    broker.fake.crash(0);
    let (producer, _) = producer_on(&broker);
    let started = Instant::now();

    let result = bounded_test(producer.publish(&owner("owner-secret"), UnreadCount::new(1))).await;

    assert_eq!(result, Err(HistoryError::Unavailable));
    assert!(started.elapsed() <= REQUEST_TIMEOUT);
    let lines = failures(&recorder);
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].message, "history kafka call failed");
    assert_eq!(lines[0].field("operation"), Some("publish"));
    assert!(!format!("{lines:?}").contains("owner-secret"));
    drop(producer);
}

#[tokio::test(start_paused = true)]
async fn a_write_that_is_never_acknowledged_fails_at_the_request_timeout() {
    let (recorder, _guard) = LogRecorder::install();
    let broker = Broker::start();
    let (producer, _) = producer_on(&broker);
    bounded_test(producer.publish(&owner("owner-a"), UnreadCount::new(1)))
        .await
        .unwrap();
    broker.fake.on(ApiKey::Produce, |_| Control::Silence);
    let started = Instant::now();

    let result = bounded_test(producer.publish(&owner("owner-a"), UnreadCount::new(2))).await;

    assert_eq!(result, Err(HistoryError::Unavailable));
    assert!(started.elapsed() <= REQUEST_TIMEOUT);
    let lines = failures(&recorder);
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].field("operation"), Some("publish"));
    drop(producer);
}

#[tokio::test(start_paused = true)]
async fn credentials_the_broker_refuses_are_named_without_the_password() {
    let (recorder, _guard) = LogRecorder::install();
    let broker = Broker::start();
    broker.fake.require_sasl_plain("reader", "another-pass");
    let security = KafkaSecurity::SaslPlaintext(credentials(SaslMechanism::Plain));
    let producer = UnreadProducer::on(
        broker.connector_with(settings(security)),
        Arc::new(SettableClock::at(noon())),
        Arc::new(SequenceUuidGenerator::starting_at(1)),
    );

    let result = bounded_test(producer.publish(&owner("owner-a"), UnreadCount::new(1))).await;

    assert_eq!(result, Err(HistoryError::Unavailable));
    let lines = failures(&recorder);
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].field("reason"), Some("credentials"));
    assert!(!format!("{lines:?}").contains(PASSWORD));
    assert!(!format!("{producer:?}").contains(PASSWORD));
    drop(producer);
}

#[tokio::test(start_paused = true)]
async fn the_credentials_of_the_settings_log_in_to_a_broker_that_asks_for_them() {
    let broker = Broker::start();
    broker.fake.require_sasl_plain("reader", PASSWORD);
    let security = KafkaSecurity::SaslPlaintext(credentials(SaslMechanism::Plain));
    let producer = UnreadProducer::on(
        broker.connector_with(settings(security)),
        Arc::new(SettableClock::at(noon())),
        Arc::new(SequenceUuidGenerator::starting_at(1)),
    );

    let result = bounded_test(producer.publish(&owner("owner-a"), UnreadCount::new(1))).await;

    assert_eq!(result, Ok(()));
    assert_eq!(written(&broker).len(), 1);
    drop(producer);
}

#[tokio::test(start_paused = true)]
async fn the_debug_output_names_the_type_only() {
    let broker = Broker::start();
    let (producer, _) = producer_on(&broker);

    assert_eq!(format!("{producer:?}"), "UnreadProducer { .. }");
    drop(producer);
}

#[tokio::test(start_paused = true)]
async fn concurrent_writes_with_no_producer_build_exactly_one() {
    let broker = Broker::start();
    let started = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&started);
    let fake = Arc::clone(&broker.fake);
    let connector = Connector::with_builder(settings(KafkaSecurity::Plaintext), move || {
        counter.fetch_add(1, Ordering::SeqCst);
        fake.kafka()
    });
    let producer = UnreadProducer::on(
        connector,
        Arc::new(SettableClock::at(noon())),
        Arc::new(SequenceUuidGenerator::starting_at(1)),
    );
    let (a, b) = (owner("owner-a"), owner("owner-b"));

    let results = bounded_test(async {
        tokio::join!(
            producer.publish(&a, UnreadCount::new(1)),
            producer.publish(&b, UnreadCount::new(2)),
            producer.publish(&a, UnreadCount::new(3)),
            producer.publish(&b, UnreadCount::new(4)),
            producer.publish(&a, UnreadCount::new(5)),
        )
    })
    .await;

    assert_eq!(results, (Ok(()), Ok(()), Ok(()), Ok(()), Ok(())));
    assert_eq!(started.load(Ordering::SeqCst), 1);
    assert_eq!(written(&broker).len(), 5);
    drop(producer);
}

#[tokio::test(start_paused = true)]
async fn a_failure_forgets_only_the_producer_it_used() {
    let broker = Broker::start();
    let (producer, _) = producer_on(&broker);
    let first = bounded_test(producer.producer()).await.unwrap();
    *producer.producer.lock().await = None;
    let second = bounded_test(producer.producer()).await.unwrap();

    producer.forget(None).await;
    let after_none = producer.producer.lock().await.is_some();
    producer.forget(Some(Arc::clone(&first))).await;
    let after_stale = producer.producer.lock().await.is_some();
    producer.forget(Some(Arc::clone(&second))).await;
    let after_current = producer.producer.lock().await.is_some();

    assert!(after_none, "nothing used, nothing forgotten");
    assert!(
        after_stale,
        "a producer that was replaced is not the kept one"
    );
    assert!(!after_current, "the producer that was used is forgotten");
    drop((first, second, producer));
}

#[tokio::test(start_paused = true)]
async fn a_connect_and_an_acknowledgement_that_each_fit_their_limit_share_the_request_timeout() {
    let (recorder, _guard) = LogRecorder::install();
    let broker = Broker::start();
    broker.fake.on(ApiKey::Metadata, |_| {
        Control::Delay(Duration::from_millis(1900))
    });
    broker.fake.on(ApiKey::Produce, |_| {
        Control::Delay(Duration::from_millis(2900))
    });
    let (producer, _) = producer_on(&broker);
    let started = Instant::now();

    let result = bounded_test(producer.publish(&owner("owner-a"), UnreadCount::new(1))).await;

    assert_eq!(result, Err(HistoryError::Unavailable));
    assert_eq!(started.elapsed(), REQUEST_TIMEOUT);
    let lines = failures(&recorder);
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].field("reason"), Some("timeout"));
    drop(producer);
}
