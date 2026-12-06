use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use history_domain::{HistoryError, SourceRecord};
use test_support::clock::FixedClock;
use test_support::history::{
    CallLog, FakeHistoryProgress, FakeNotificationRepository, RecordingHistoryMetrics,
    RecordingUnreadPublisher, ScriptedEventSource, ScriptedWarningBound,
};
use test_support::log::LogRecorder;
use tracing::Level;

use super::{ConsumeHistory, PROGRESS_COALESCE};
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

const REFRESH: Duration = Duration::from_secs(1);

struct Reporting {
    fixture: Fixture,
    progress: FakeHistoryProgress,
    warnings: ScriptedWarningBound,
}

fn reporting() -> Reporting {
    reporting_with(ScriptedWarningBound::admitting())
}

fn reporting_with(warnings: ScriptedWarningBound) -> Reporting {
    let mut fixture = fixture();
    let progress = FakeHistoryProgress::new();
    fixture.consumer = fixture.consumer.with_progress(
        Arc::new(progress.clone()),
        REFRESH,
        Arc::new(warnings.clone()),
    );
    Reporting {
        fixture,
        progress,
        warnings,
    }
}

async fn idle_round(reporting: &mut Reporting) {
    reporting.fixture.source.push_poll(Ok(Vec::new()));
    assert_eq!(
        reporting.fixture.consumer.round().await,
        Ok(StoreReport::default())
    );
}

#[test]
fn the_coalescing_period_is_100_milliseconds() {
    assert_eq!(PROGRESS_COALESCE, Duration::from_millis(100));
}

#[tokio::test(start_paused = true)]
async fn a_committed_batch_records_the_position_of_the_source_alone() {
    let mut reporting = reporting();
    reporting.fixture.source.set_position(Some(9));
    reporting
        .fixture
        .source
        .push_poll(Ok(vec![paid(1), paid(2)]));

    let report = reporting.fixture.consumer.round().await;

    assert_eq!(
        report,
        Ok(StoreReport {
            stored: 2,
            skipped: 0
        })
    );
    assert_eq!(reporting.progress.recorded(), vec![9]);
    assert_eq!(reporting.fixture.source.commits(), 1);
}

#[tokio::test(start_paused = true)]
async fn an_empty_poll_records_the_position_too() {
    let mut reporting = reporting();
    reporting.fixture.source.set_position(Some(4));

    idle_round(&mut reporting).await;

    assert_eq!(reporting.progress.recorded(), vec![4]);
    assert_eq!(reporting.fixture.source.commits(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_source_that_knows_no_position_records_nothing() {
    let mut reporting = reporting();

    idle_round(&mut reporting).await;

    assert_eq!(reporting.progress.recorded(), Vec::<u64>::new());
    assert_eq!(reporting.warnings.asked(), Vec::<(String, String)>::new());
}

#[tokio::test(start_paused = true)]
async fn a_failed_poll_a_failed_store_and_a_failed_commit_record_nothing() {
    let mut reporting = reporting();
    reporting.fixture.source.set_position(Some(3));
    reporting
        .fixture
        .source
        .push_poll(Err(HistoryError::Unavailable));
    assert_eq!(
        reporting.fixture.consumer.round().await,
        Err(HistoryError::Unavailable)
    );

    reporting.fixture.repository.set_unavailable(true);
    reporting.fixture.source.push_poll(Ok(vec![paid(1)]));
    assert_eq!(
        reporting.fixture.consumer.round().await,
        Err(HistoryError::Unavailable)
    );
    reporting.fixture.repository.set_unavailable(false);

    reporting.fixture.source.push_poll(Ok(vec![paid(1)]));
    reporting
        .fixture
        .source
        .push_commit(Err(HistoryError::Unavailable));
    assert_eq!(
        reporting.fixture.consumer.round().await,
        Err(HistoryError::Unavailable)
    );

    assert_eq!(reporting.progress.recorded(), Vec::<u64>::new());
}

#[tokio::test(start_paused = true)]
async fn a_failed_record_neither_fails_the_round_nor_the_commit_and_is_a_counted_warning() {
    let (logs, _guard) = LogRecorder::install();
    let mut reporting = reporting_with(ScriptedWarningBound::with_answers([Some(3)]));
    reporting.progress.set_failing(true);
    reporting.fixture.source.set_position(Some(8));
    reporting.fixture.source.push_poll(Ok(vec![paid(1)]));

    let report = reporting.fixture.consumer.round().await;

    assert_eq!(
        report,
        Ok(StoreReport {
            stored: 1,
            skipped: 0
        })
    );
    assert_eq!(reporting.fixture.source.commits(), 1);
    assert_eq!(
        reporting.warnings.asked(),
        vec![("progress".to_owned(), "record".to_owned())]
    );
    let lines = logs.lines();
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].level, Level::WARN);
    assert_eq!(lines[0].message, "history progress mark was not written");
    assert_eq!(lines[0].field("suppressed"), Some("3"));
}

#[tokio::test(start_paused = true)]
async fn a_bounded_warning_is_left_out_without_failing_anything() {
    let (logs, _guard) = LogRecorder::install();
    let mut reporting = reporting_with(ScriptedWarningBound::with_answers([None]));
    reporting.progress.set_failing(true);
    reporting.fixture.source.set_position(Some(8));

    idle_round(&mut reporting).await;

    assert_eq!(reporting.warnings.asked().len(), 1);
    assert_eq!(logs.lines().len(), 0, "a bounded warning writes no line");
}

#[tokio::test(start_paused = true)]
async fn a_changed_position_is_written_once_per_100_milliseconds_and_the_last_value_wins() {
    let mut reporting = reporting();
    reporting.fixture.source.set_position(Some(1));
    idle_round(&mut reporting).await;

    reporting.fixture.source.set_position(Some(2));
    tokio::time::advance(PROGRESS_COALESCE.saturating_sub(Duration::from_millis(1))).await;
    idle_round(&mut reporting).await;
    assert_eq!(reporting.progress.recorded(), vec![1]);

    reporting.fixture.source.set_position(Some(3));
    tokio::time::advance(Duration::from_millis(1)).await;
    idle_round(&mut reporting).await;

    assert_eq!(reporting.progress.recorded(), vec![1, 3]);
}

#[tokio::test(start_paused = true)]
async fn an_unchanged_position_is_rewritten_once_per_refresh() {
    let mut reporting = reporting();
    reporting.fixture.source.set_position(Some(5));
    idle_round(&mut reporting).await;

    tokio::time::advance(REFRESH.saturating_sub(Duration::from_millis(1))).await;
    idle_round(&mut reporting).await;
    assert_eq!(reporting.progress.recorded(), vec![5]);

    tokio::time::advance(Duration::from_millis(1)).await;
    idle_round(&mut reporting).await;
    assert_eq!(reporting.progress.recorded(), vec![5, 5]);

    idle_round(&mut reporting).await;
    assert_eq!(reporting.progress.recorded(), vec![5, 5]);
}

#[tokio::test(start_paused = true)]
async fn a_failed_write_counts_as_an_attempt_so_a_down_mark_is_tried_at_the_same_pace() {
    let mut reporting = reporting();
    reporting.progress.set_failing(true);
    reporting.fixture.source.set_position(Some(5));
    idle_round(&mut reporting).await;
    idle_round(&mut reporting).await;
    assert_eq!(reporting.warnings.asked().len(), 1);

    tokio::time::advance(REFRESH).await;
    idle_round(&mut reporting).await;

    assert_eq!(reporting.warnings.asked().len(), 2);
}
