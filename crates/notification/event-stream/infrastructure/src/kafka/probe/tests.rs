use std::time::{Duration, SystemTime};

use event_stream_domain::{Cursor, Refusal, TopicProbe as _, Watermarks};
use krafka::error::ErrorCode;
use krafka::testing::{ApiKey, Control};
use tokio::time::Instant;

use crate::kafka::tests::{
    Broker, REQUEST_TIMEOUT, TOPIC, bounded_test, credentials, settings, unavailable_source,
};
use crate::kafka::{KafkaSecurity, KafkaSettings, SaslMechanism};

/// Longer than the metadata max age the readers set (`METADATA_MAX_AGE`, 5 s) and shorter than the
/// client's idle-connection time-out of 540 s: after it the next partition count asks the broker
/// again instead of answering from the client's cache.
const METADATA_STALE_AFTER: Duration = Duration::from_secs(6);

#[tokio::test(start_paused = true)]
async fn the_partition_count_of_a_topic_of_one_partition_is_one() {
    let broker = Broker::start();
    let probe = broker.topic().probe();

    assert_eq!(
        bounded_test(probe.partition_count()).await.unwrap(),
        Some(1)
    );
}

#[tokio::test(start_paused = true)]
async fn the_partition_count_of_a_topic_of_three_partitions_is_three() {
    let broker = Broker::start();
    assert!(broker.fake.create_topic("wide", 3));
    let settings = KafkaSettings {
        topic: "wide".to_owned(),
        ..settings(KafkaSecurity::Plaintext)
    };
    let probe = broker.topic_with(settings).probe();

    assert_eq!(
        bounded_test(probe.partition_count()).await.unwrap(),
        Some(3)
    );
}

#[tokio::test(start_paused = true)]
async fn the_watermarks_of_an_empty_topic_are_equal() {
    let broker = Broker::start();
    let probe = broker.topic().probe();

    let watermarks = bounded_test(probe.watermarks()).await.unwrap();
    drop(probe);

    assert_eq!(
        watermarks,
        Watermarks {
            earliest: Cursor::START,
            end: Cursor::START,
        }
    );
}

#[tokio::test(start_paused = true)]
async fn the_watermarks_are_the_log_start_and_the_end_the_broker_reports() {
    let broker = Broker::start();
    broker.produce(&["a", "b", "c", "d"]).await;
    broker.move_log_start(2);
    let probe = broker.topic().probe();

    let watermarks = bounded_test(probe.watermarks()).await.unwrap();
    drop(probe);

    assert_eq!(
        watermarks,
        Watermarks {
            earliest: Cursor::new(2),
            end: Cursor::new(4),
        }
    );
}

#[tokio::test(start_paused = true)]
async fn the_end_is_the_last_stable_offset_below_an_open_transaction() {
    let broker = Broker::start();
    broker.produce(&["a"]).await;
    broker.fake.hold_transaction_markers(true);
    broker.produce_in_transaction("open", &["b"], true).await;
    let probe = broker.topic().probe();

    let watermarks = bounded_test(probe.watermarks()).await.unwrap();
    drop(probe);

    assert_eq!(watermarks.end, Cursor::new(1));
}

#[tokio::test(start_paused = true)]
async fn the_probe_keeps_its_reader_between_calls() {
    let broker = Broker::start();
    let probe = broker.topic().probe();

    bounded_test(probe.partition_count()).await.unwrap();
    bounded_test(probe.watermarks()).await.unwrap();
    bounded_test(probe.watermarks()).await.unwrap();
    drop(probe);

    assert_eq!(broker.connections(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_silent_broker_makes_the_watermarks_unavailable_within_the_request_time_out() {
    let broker = Broker::start();
    let probe = broker.topic().probe();
    bounded_test(probe.watermarks()).await.unwrap();
    broker.fake.on(ApiKey::ListOffsets, |_| Control::Silence);
    let started = Instant::now();

    let result = bounded_test(probe.watermarks()).await;
    let elapsed = started.elapsed();
    drop(probe);

    unavailable_source(result);
    assert_eq!(elapsed, REQUEST_TIMEOUT);
}

#[tokio::test(start_paused = true)]
async fn a_dropped_connection_is_unavailable_and_the_next_call_connects_again() {
    let broker = Broker::start();
    let probe = broker.topic().probe();
    bounded_test(probe.watermarks()).await.unwrap();
    broker
        .fake
        .on_once(ApiKey::ListOffsets, |_| Control::Disconnect);

    let failed = bounded_test(probe.watermarks()).await;
    let connections_after_failure = broker.connections();
    let recovered = bounded_test(probe.watermarks()).await;
    drop(probe);

    unavailable_source(failed);
    assert_eq!(connections_after_failure, 1);
    assert_eq!(recovered.unwrap().end, Cursor::START);
    assert_eq!(broker.connections(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_silent_broker_makes_the_partition_count_unavailable_within_the_request_time_out() {
    let broker = Broker::start();
    let probe = broker.topic().probe();
    bounded_test(probe.partition_count()).await.unwrap();
    tokio::time::advance(METADATA_STALE_AFTER).await;
    broker.fake.on(ApiKey::Metadata, |_| Control::Silence);
    let started = Instant::now();

    let silent = bounded_test(probe.partition_count()).await;
    let elapsed = started.elapsed();
    let idle_after_failure = probe.pool.locked().len();
    broker.fake.clear_hooks();
    let recovered = bounded_test(probe.partition_count()).await;
    drop(probe);

    unavailable_source(silent);
    assert_eq!(elapsed, REQUEST_TIMEOUT);
    assert_eq!(idle_after_failure, 0);
    assert_eq!(recovered.unwrap(), Some(1));
    assert_eq!(broker.connections(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_dropped_connection_makes_the_partition_count_unavailable_and_the_next_call_connects_again()
 {
    let broker = Broker::start();
    let probe = broker.topic().probe();
    bounded_test(probe.partition_count()).await.unwrap();
    tokio::time::advance(METADATA_STALE_AFTER).await;
    broker
        .fake
        .on_once(ApiKey::Metadata, |_| Control::Disconnect);

    let failed = bounded_test(probe.partition_count()).await;
    let idle_after_failure = probe.pool.locked().len();
    let recovered = bounded_test(probe.partition_count()).await;
    drop(probe);

    unavailable_source(failed);
    assert_eq!(idle_after_failure, 0);
    assert_eq!(recovered.unwrap(), Some(1));
    assert_eq!(broker.connections(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_broker_error_on_the_watermarks_is_unavailable() {
    let broker = Broker::start();
    broker.fake.on(ApiKey::ListOffsets, |_| {
        Control::Error(ErrorCode::UnknownServerError)
    });
    let probe = broker.topic().probe();

    let source = unavailable_source(bounded_test(probe.watermarks()).await);
    drop(probe);

    assert!(source.contains("UnknownServerError"), "{source}");
}

#[tokio::test(start_paused = true)]
async fn a_crashed_broker_is_unavailable_and_a_restarted_one_answers_again() {
    let broker = Broker::start();
    let probe = broker.topic().probe();
    broker.fake.crash(0);

    let crashed = bounded_test(probe.partition_count()).await;
    broker.fake.restart(0);
    let restarted = bounded_test(probe.partition_count()).await;
    drop(probe);

    unavailable_source(crashed);
    assert_eq!(restarted.unwrap(), Some(1));
}

#[tokio::test(start_paused = true)]
async fn a_crash_after_a_successful_call_is_unavailable_and_the_probe_recovers_after_the_restart() {
    let broker = Broker::start();
    let probe = broker.topic().probe();
    bounded_test(probe.watermarks()).await.unwrap();
    broker.fake.crash(0);

    let crashed = bounded_test(probe.watermarks()).await;
    broker.fake.restart(0);
    let restarted = bounded_test(probe.watermarks()).await;
    drop(probe);

    unavailable_source(crashed);
    assert_eq!(restarted.unwrap().end, Cursor::START);
    assert!(broker.connections() >= 2);
    assert_eq!(broker.requests_of_readers(ApiKey::CreateTopics), 0);
    assert!(
        broker
            .fake
            .with_state(|state| state.partition(TOPIC, 0).is_some())
    );
}

#[tokio::test(start_paused = true)]
async fn a_partition_added_to_the_topic_is_counted_once_the_cached_metadata_is_stale() {
    let broker = Broker::start();
    let probe = broker.topic().probe();
    let before = bounded_test(probe.partition_count()).await.unwrap();

    assert!(broker.fake.add_partitions(TOPIC, 3) > 0);
    tokio::time::advance(METADATA_STALE_AFTER).await;
    let after = bounded_test(probe.partition_count()).await.unwrap();
    drop(probe);

    assert_eq!(before, Some(1));
    assert_eq!(after, Some(3));
}

fn at_ms(milliseconds: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH
        .checked_add(Duration::from_millis(milliseconds))
        .unwrap()
}

/// Three records stamped 1 000, 3 000 and 3 000 milliseconds.
async fn broker_with_stamped_records() -> Broker {
    let broker = Broker::start();
    broker
        .produce_at(&[("a", 1_000), ("b", 3_000), ("c", 3_000)])
        .await;
    broker
}

#[tokio::test(start_paused = true)]
async fn the_offset_at_a_time_before_the_first_record_is_the_first_offset() {
    let broker = broker_with_stamped_records().await;
    let probe = broker.topic().probe();

    let offset = bounded_test(probe.offset_at(at_ms(0))).await.unwrap();
    drop(probe);

    assert_eq!(offset, Some(Cursor::new(0)));
}

#[tokio::test(start_paused = true)]
async fn the_offset_at_the_time_of_a_record_is_that_record() {
    let broker = broker_with_stamped_records().await;
    let probe = broker.topic().probe();

    let first = bounded_test(probe.offset_at(at_ms(1_000))).await.unwrap();
    let later = bounded_test(probe.offset_at(at_ms(3_000))).await.unwrap();
    drop(probe);

    assert_eq!(first, Some(Cursor::new(0)));
    assert_eq!(later, Some(Cursor::new(1)));
}

#[tokio::test(start_paused = true)]
async fn the_offset_at_a_time_between_two_records_is_the_newer_one() {
    let broker = broker_with_stamped_records().await;
    let probe = broker.topic().probe();

    let just_after = bounded_test(probe.offset_at(at_ms(1_001))).await.unwrap();
    let midway = bounded_test(probe.offset_at(at_ms(2_000))).await.unwrap();
    let just_before = bounded_test(probe.offset_at(at_ms(2_999))).await.unwrap();
    drop(probe);

    assert_eq!(just_after, Some(Cursor::new(1)));
    assert_eq!(midway, Some(Cursor::new(1)));
    assert_eq!(just_before, Some(Cursor::new(1)));
}

#[tokio::test(start_paused = true)]
async fn the_offset_at_a_time_after_the_last_record_is_none() {
    let broker = broker_with_stamped_records().await;
    let probe = broker.topic().probe();

    let offset = bounded_test(probe.offset_at(at_ms(3_001))).await.unwrap();
    drop(probe);

    assert_eq!(offset, None);
}

#[tokio::test(start_paused = true)]
async fn the_offset_at_any_time_of_an_empty_topic_is_none() {
    let broker = Broker::start();
    let probe = broker.topic().probe();

    let offset = bounded_test(probe.offset_at(at_ms(0))).await.unwrap();
    drop(probe);

    assert_eq!(offset, None);
}

#[tokio::test(start_paused = true)]
async fn the_offset_at_a_time_before_the_epoch_is_the_offset_at_the_epoch() {
    let broker = broker_with_stamped_records().await;
    let probe = broker.topic().probe();
    let before_the_epoch = SystemTime::UNIX_EPOCH
        .checked_sub(Duration::from_secs(60))
        .unwrap();

    let offset = bounded_test(probe.offset_at(before_the_epoch))
        .await
        .unwrap();
    drop(probe);

    assert_eq!(offset, Some(Cursor::new(0)));
}

#[tokio::test(start_paused = true)]
async fn the_offset_at_a_time_beyond_the_client_range_is_none() {
    let broker = broker_with_stamped_records().await;
    let probe = broker.topic().probe();
    let far = SystemTime::UNIX_EPOCH
        .checked_add(Duration::from_secs(u64::MAX / 2))
        .unwrap();

    let offset = bounded_test(probe.offset_at(far)).await.unwrap();
    drop(probe);

    assert_eq!(offset, None);
}

#[tokio::test(start_paused = true)]
async fn the_offset_at_a_time_of_a_missing_topic_is_unavailable() {
    let broker = Broker::start();
    let settings = KafkaSettings {
        topic: "absent".to_owned(),
        ..settings(KafkaSecurity::Plaintext)
    };
    let probe = broker.topic_with(settings).probe();

    let result = bounded_test(probe.offset_at(at_ms(0))).await;
    let idle_after_failure = probe.pool.locked().len();
    drop(probe);

    unavailable_source(result);
    assert_eq!(idle_after_failure, 0);
}

#[tokio::test(start_paused = true)]
async fn the_offset_at_a_time_on_a_broker_that_refuses_the_credentials_is_a_refusal() {
    let broker = Broker::start();
    broker.fake.require_sasl_plain("reader", "another-pass");
    let settings = settings(KafkaSecurity::SaslPlaintext(credentials(
        SaslMechanism::Plain,
    )));
    let probe = broker.topic_with(settings).probe();

    let error = bounded_test(probe.offset_at(at_ms(0))).await.unwrap_err();
    drop(probe);

    assert_eq!(error.refusal(), Some(Refusal::Credentials));
}

#[tokio::test(start_paused = true)]
async fn the_offset_at_a_time_keeps_the_reader_of_the_probe() {
    let broker = broker_with_stamped_records().await;
    let probe = broker.topic().probe();

    bounded_test(probe.watermarks()).await.unwrap();
    bounded_test(probe.offset_at(at_ms(0))).await.unwrap();
    bounded_test(probe.offset_at(at_ms(1))).await.unwrap();
    drop(probe);

    assert_eq!(broker.connections(), 1);
}

#[tokio::test(start_paused = true)]
async fn the_lookup_asks_for_the_milliseconds_of_the_time_on_partition_zero() {
    let broker = Broker::start();
    let probe = broker.topic().probe();

    bounded_test(probe.offset_at(at_ms(1_234))).await.unwrap();
    drop(probe);

    let lookups = broker
        .fake
        .with_state(|state| state.list_offsets_lookups.clone());
    let lookup = lookups.last().unwrap();
    assert_eq!(
        (lookup.topic.as_str(), lookup.partition, lookup.timestamp),
        (TOPIC, 0, 1_234)
    );
}

#[tokio::test(start_paused = true)]
async fn a_silent_broker_makes_the_offset_at_unavailable_within_the_request_time_out() {
    let broker = Broker::start();
    let probe = broker.topic().probe();
    bounded_test(probe.watermarks()).await.unwrap();
    broker.fake.on(ApiKey::ListOffsets, |_| Control::Silence);
    let started = Instant::now();

    let result = bounded_test(probe.offset_at(at_ms(0))).await;
    let elapsed = started.elapsed();
    let idle_after_failure = probe.pool.locked().len();
    drop(probe);

    unavailable_source(result);
    assert_eq!(elapsed, REQUEST_TIMEOUT);
    assert_eq!(idle_after_failure, 0);
}

#[tokio::test(start_paused = true)]
async fn a_broker_error_on_the_offset_at_is_unavailable() {
    let broker = Broker::start();
    broker.fake.on(ApiKey::ListOffsets, |_| {
        Control::Error(ErrorCode::UnknownServerError)
    });
    let probe = broker.topic().probe();

    let source = unavailable_source(bounded_test(probe.offset_at(at_ms(0))).await);
    drop(probe);

    assert!(source.contains("UnknownServerError"), "{source}");
}
