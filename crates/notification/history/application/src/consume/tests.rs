use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use history_domain::{HistoryError, SourceRecord};
use test_support::clock::FixedClock;
use test_support::history::{
    CallLog, FakeNotificationRepository, RecordingHistoryMetrics, RecordingUnreadPublisher,
    ScriptedEventSource, ScriptedWarningBound,
};

use super::ConsumeHistory;
use crate::settings::HistoryTtl;
use crate::store::{StoreNotifications, StorePorts, StoreReport, StoreSettings};
use crate::types::HistoryTypes;
use crate::unread::UnreadNotifier;

/// 2026-11-14T12:00:00Z.
const NOW_SECONDS: u64 = 1_794_657_600;
const BATCH: usize = 7;

struct Fixture {
    source: ScriptedEventSource,
    repository: FakeNotificationRepository,
    log: CallLog,
    consumer: ConsumeHistory,
}

fn fixture() -> Fixture {
    let log = CallLog::new();
    let repository = FakeNotificationRepository::new().with_log(log.clone());
    let publisher = RecordingUnreadPublisher::new().with_log(log.clone());
    let metrics = RecordingHistoryMetrics::new();
    let notifier = UnreadNotifier::new(
        Arc::new(repository.clone()),
        Arc::new(publisher),
        Arc::new(metrics.clone()),
        Arc::new(ScriptedWarningBound::admitting()),
    );
    let store = StoreNotifications::new(
        StorePorts {
            repository: Arc::new(repository.clone()),
            notifier,
            metrics: Arc::new(metrics),
            clock: Arc::new(FixedClock::at(
                UNIX_EPOCH
                    .checked_add(Duration::from_secs(NOW_SECONDS))
                    .unwrap(),
            )),
        },
        HistoryTypes::parse("order.paid").unwrap(),
        StoreSettings {
            max_record_bytes: 4096,
            ttl: HistoryTtl::new(Duration::from_hours(48)).unwrap(),
            store_timeout: Duration::from_secs(7),
        },
    );
    let source = ScriptedEventSource::new();
    let consumer = ConsumeHistory::new(Box::new(source.clone()), store, BATCH);
    Fixture {
        source,
        repository,
        log,
        consumer,
    }
}

fn paid(number: u32) -> SourceRecord {
    let text = format!(
        r#"{{"id":"00000000-0000-4000-8000-{number:012}","type":"order.paid","occurredAt":"2026-11-14T10:00:00Z","userId":"u1","data":{{}}}}"#
    );
    SourceRecord {
        value: Some(text.into_bytes()),
        offset: u64::from(number),
    }
}

#[tokio::test]
async fn a_batch_is_stored_and_then_committed() {
    let mut fixture = fixture();
    fixture.source.push_poll(Ok(vec![paid(1), paid(2)]));

    let report = fixture.consumer.round().await;

    assert_eq!(
        report,
        Ok(StoreReport {
            stored: 2,
            skipped: 0
        })
    );
    assert_eq!(fixture.repository.row_count(), 2);
    assert_eq!(fixture.source.commits(), 1);
    assert_eq!(fixture.source.requested(), vec![BATCH]);
    assert_eq!(
        fixture.log.entries().first().map(String::as_str),
        Some("store")
    );
}

#[tokio::test]
async fn an_empty_poll_stores_and_commits_nothing() {
    let mut fixture = fixture();
    fixture.source.push_poll(Ok(Vec::new()));

    let report = fixture.consumer.round().await;

    assert_eq!(report, Ok(StoreReport::default()));
    assert_eq!(fixture.repository.calls(), 0);
    assert_eq!(fixture.source.commits(), 0);
}

#[tokio::test]
async fn a_failed_poll_is_unavailable_and_commits_nothing() {
    let mut fixture = fixture();
    fixture.source.push_poll(Err(HistoryError::Unavailable));

    let report = fixture.consumer.round().await;

    assert_eq!(report, Err(HistoryError::Unavailable));
    assert_eq!(fixture.repository.calls(), 0);
    assert_eq!(fixture.source.commits(), 0);
}

#[tokio::test]
async fn a_failed_store_commits_nothing_so_the_batch_comes_again() {
    let mut fixture = fixture();
    fixture.repository.set_unavailable(true);
    fixture.source.push_poll(Ok(vec![paid(1)]));
    fixture.source.push_poll(Ok(vec![paid(1)]));

    let failed = fixture.consumer.round().await;
    fixture.repository.set_unavailable(false);
    let retried = fixture.consumer.round().await;

    assert_eq!(failed, Err(HistoryError::Unavailable));
    assert_eq!(
        retried,
        Ok(StoreReport {
            stored: 1,
            skipped: 0
        })
    );
    assert_eq!(fixture.source.commits(), 1);
    assert_eq!(fixture.repository.row_count(), 1);
}

#[tokio::test]
async fn a_failed_commit_is_unavailable_after_the_batch_was_stored() {
    let mut fixture = fixture();
    fixture.source.push_poll(Ok(vec![paid(1)]));
    fixture.source.push_commit(Err(HistoryError::Unavailable));

    let report = fixture.consumer.round().await;

    assert_eq!(report, Err(HistoryError::Unavailable));
    assert_eq!(fixture.repository.row_count(), 1);
    assert_eq!(fixture.source.commits(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_store_that_never_answers_fails_the_round_and_commits_nothing() {
    let mut fixture = fixture();
    fixture.repository.hang("store");
    fixture.source.push_poll(Ok(vec![paid(1)]));

    let report = fixture.consumer.round().await;

    assert_eq!(report, Err(HistoryError::Unavailable));
    assert_eq!(fixture.source.commits(), 0);
    assert_eq!(fixture.repository.row_count(), 0);
}
