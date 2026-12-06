//! The supervised consumer under paused time: its pauses, its restarts and its stop.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use history_application::{
    HistoryTtl, StoreNotifications, StorePorts, StoreSettings, UnreadNotifier,
};
use history_domain::{
    EventSource, HistoryError, HistoryMetrics, HistoryState, HistoryStatusSource as _, SourceRecord,
};
use history_infrastructure::warning::{Bound, INTERVAL};
use history_infrastructure::{ValkeyLink, ValkeyNotificationRepository};
use test_support::clock::FixedClock;
use test_support::history::{
    FakeHistoryProgress, FakeNotificationRepository, HistoryMetricCall, RecordingHistoryMetrics,
    RecordingUnreadPublisher, ScriptedEventSource, ScriptedWarningBound,
};
use test_support::log::LogRecorder;
use tokio::sync::watch;
use tokio::task::{JoinSet, yield_now};
use tracing::Level;

use super::{HistoryBackground, PROBE_INTERVAL};
use crate::history::{HistoryHealth, SourceFactory, StatusMetrics};

const RETRY: Duration = Duration::from_secs(1);
const BATCH: usize = 5;
const PROGRESS_REFRESH: Duration = Duration::from_secs(1);
const STORE_TIMEOUT: Duration = Duration::from_secs(7);

/// 2026-11-14T12:00:00Z.
const NOW_SECONDS: u64 = 1_794_657_600;

fn now() -> SystemTime {
    SystemTime::UNIX_EPOCH
        .checked_add(Duration::from_secs(NOW_SECONDS))
        .unwrap()
}

struct Fixture {
    repository: FakeNotificationRepository,
    publisher: RecordingUnreadPublisher,
    health: Arc<HistoryHealth>,
    progress: FakeHistoryProgress,
}

/// The background over the fakes, with `source` for the consumer.
fn background(source: SourceFactory) -> (Fixture, HistoryBackground) {
    let repository = FakeNotificationRepository::new();
    let publisher = RecordingUnreadPublisher::new();
    let progress = FakeHistoryProgress::new();
    let health = Arc::new(HistoryHealth::enabled());
    let metrics: Arc<dyn HistoryMetrics> = Arc::new(StatusMetrics::new(
        Arc::clone(&health),
        Arc::new(RecordingHistoryMetrics::new()),
    ));
    let notifier = UnreadNotifier::new(
        Arc::new(repository.clone()),
        Arc::new(publisher.clone()),
        Arc::clone(&metrics),
        Arc::new(ScriptedWarningBound::admitting()),
    );
    let store = StoreNotifications::new(
        StorePorts {
            repository: Arc::new(repository.clone()),
            notifier,
            metrics: Arc::clone(&metrics),
            clock: Arc::new(FixedClock::at(now())),
        },
        history_application::HistoryTypes::parse("order.paid").unwrap(),
        StoreSettings {
            max_record_bytes: 4096,
            ttl: HistoryTtl::new(Duration::from_hours(48)).unwrap(),
            store_timeout: STORE_TIMEOUT,
        },
    );
    let background = HistoryBackground {
        source,
        store,
        batch_max: BATCH,
        progress: Arc::new(progress.clone()),
        progress_refresh: PROGRESS_REFRESH,
        retry_delay: RETRY,
        health: Arc::clone(&health),
        probe: None,
    };
    (
        Fixture {
            repository,
            publisher,
            health,
            progress,
        },
        background,
    )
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

/// A factory that hands out the same scripted source every time.
fn scripted(source: &ScriptedEventSource) -> SourceFactory {
    let source = source.clone();
    SourceFactory::new(move || Box::new(source.clone()))
}

/// Lets every ready task run until none is.
async fn settle() {
    for _ in 0..64 {
        yield_now().await;
    }
}

/// Moves the paused clock by `by` and lets the tasks react.
async fn advance(by: Duration) {
    tokio::time::advance(by).await;
    settle().await;
}

/// Starts the loops and returns the stop sender and the tasks.
fn start(background: HistoryBackground) -> (watch::Sender<bool>, JoinSet<()>) {
    let (stop, stopping) = watch::channel(false);
    let tasks = background.spawn(&stopping);
    (stop, tasks)
}

/// Stops the loops and waits for them.
async fn stop(stop: &watch::Sender<bool>, mut tasks: JoinSet<()>) {
    stop.send_replace(true);
    tokio::time::timeout(Duration::from_secs(5), async {
        while tasks.join_next().await.is_some() {}
    })
    .await
    .expect("the loops end at once");
}

#[tokio::test(start_paused = true)]
async fn a_polled_batch_is_stored_committed_and_announced_and_the_history_becomes_ready() {
    let source = ScriptedEventSource::new();
    source.push_poll(Ok(vec![paid(1), paid(2)]));
    let (fixture, background) = background(scripted(&source));

    let (stopper, tasks) = start(background);
    settle().await;

    assert_eq!(fixture.repository.row_count(), 2);
    assert_eq!(source.commits(), 1);
    assert_eq!(source.requested().first(), Some(&BATCH));
    assert_eq!(fixture.publisher.published(), vec![("u1".to_owned(), 2)]);
    let status = fixture.health.status();
    assert_eq!(status.state, HistoryState::Ready);
    assert!(status.consumer_running && status.database_reachable);
    stop(&stopper, tasks).await;
    assert!(!fixture.health.status().consumer_running);
}

#[tokio::test(start_paused = true)]
async fn a_failed_round_is_logged_counted_and_retried_after_the_retry_delay() {
    let (logs, _guard) = LogRecorder::install();
    let source = ScriptedEventSource::new();
    source.push_poll(Err(HistoryError::Unavailable));
    source.push_poll(Ok(vec![paid(1)]));
    let (fixture, background) = background(scripted(&source));

    let (stopper, tasks) = start(background);
    settle().await;

    assert_eq!(
        source.requested().len(),
        1,
        "no second poll before the pause"
    );
    assert!(!fixture.health.status().consumer_running);
    assert_eq!(fixture.health.restarts(), 1);
    advance(RETRY.saturating_sub(Duration::from_millis(1))).await;
    assert_eq!(source.requested().len(), 1, "just before the pause ends");
    advance(Duration::from_millis(1)).await;
    assert_eq!(source.requested().len(), 3, "the retry, then the next poll");
    assert_eq!(fixture.repository.row_count(), 1);
    assert!(fixture.health.status().consumer_running);
    let failed: Vec<_> = logs
        .lines()
        .into_iter()
        .filter(|line| line.message == "history round failed, retrying")
        .collect();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].level, Level::WARN);
    assert_eq!(failed[0].field("task"), Some("history-consumer"));
    stop(&stopper, tasks).await;
}

#[tokio::test(start_paused = true)]
async fn a_consumer_that_fails_every_round_never_reports_running() {
    let source = ScriptedEventSource::new();
    for _ in 0..4 {
        source.push_poll(Err(HistoryError::Unavailable));
    }
    let (fixture, background) = background(scripted(&source));

    let (stopper, tasks) = start(background);
    settle().await;
    for round in 1..=4 {
        assert!(
            !fixture.health.status().consumer_running,
            "running after failed round {round}"
        );
        assert_eq!(fixture.health.restarts(), round);
        advance(RETRY).await;
    }

    assert_eq!(source.requested().len(), 5, "four failures, then a wait");
    assert!(!fixture.health.status().consumer_running);
    stop(&stopper, tasks).await;
}

#[tokio::test(start_paused = true)]
async fn a_dead_consumer_is_logged_counted_and_started_again_after_the_retry_delay() {
    let (logs, _guard) = LogRecorder::install();
    let source = ScriptedEventSource::new();
    source.push_poll(Ok(vec![paid(1)]));
    let made = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&made);
    let inner = source.clone();
    let factory = SourceFactory::new(move || {
        assert!(
            counter.fetch_add(1, Ordering::Relaxed) > 0,
            "the first start panics"
        );
        Box::new(inner.clone())
    });
    let (fixture, background) = background(factory);

    let (stopper, tasks) = start(background);
    settle().await;

    assert_eq!(made.load(Ordering::Relaxed), 1);
    assert_eq!(fixture.health.restarts(), 1);
    assert!(!fixture.health.status().consumer_running);
    advance(RETRY.saturating_sub(Duration::from_millis(1))).await;
    assert_eq!(
        made.load(Ordering::Relaxed),
        1,
        "just before the pause ends"
    );
    advance(Duration::from_millis(1)).await;
    assert_eq!(made.load(Ordering::Relaxed), 2);
    assert_eq!(fixture.repository.row_count(), 1, "the new consumer reads");
    let died: Vec<_> = logs
        .lines()
        .into_iter()
        .filter(|line| line.message == "history task died, restarting")
        .collect();
    assert_eq!(died.len(), 1);
    assert_eq!(died[0].level, Level::ERROR);
    assert_eq!(died[0].field("task"), Some("history-consumer"));
    stop(&stopper, tasks).await;
}

#[tokio::test(start_paused = true)]
async fn a_consumer_publishes_its_position_and_a_restarted_one_does_so_at_its_first_round() {
    let source = ScriptedEventSource::new();
    source.set_position(Some(7));
    source.push_poll(Ok(Vec::new()));
    let made = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&made);
    let inner = source.clone();
    let factory = SourceFactory::new(move || {
        assert!(
            counter.fetch_add(1, Ordering::Relaxed) > 0,
            "the first start panics"
        );
        Box::new(inner.clone())
    });
    let (fixture, background) = background(factory);

    let (stopper, tasks) = start(background);
    settle().await;
    assert!(fixture.progress.recorded().is_empty(), "the dead start");
    advance(RETRY).await;

    assert_eq!(made.load(Ordering::Relaxed), 2);
    assert_eq!(fixture.progress.recorded(), vec![7]);
    stop(&stopper, tasks).await;
}

#[tokio::test(start_paused = true)]
async fn a_stop_ends_a_round_in_flight_and_both_loops_at_once() {
    let source = ScriptedEventSource::new();
    let (fixture, background) = background(scripted(&source));

    let (stopper, tasks) = start(background);
    settle().await;
    assert_eq!(source.requested().len(), 1, "the poll waits for ever");
    assert!(
        !fixture.health.status().consumer_running,
        "not running before a round has succeeded"
    );

    stop(&stopper, tasks).await;

    assert!(!fixture.health.status().consumer_running);
    assert_eq!(source.commits(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_stop_during_the_retry_pause_of_the_consumer_ends_it() {
    let source = ScriptedEventSource::new();
    source.push_poll(Err(HistoryError::Unavailable));
    let (fixture, background) = background(scripted(&source));

    let (stopper, tasks) = start(background);
    settle().await;
    assert_eq!(fixture.health.restarts(), 1);

    stop(&stopper, tasks).await;

    assert_eq!(source.requested().len(), 1, "no poll after the stop");
}

#[tokio::test(start_paused = true)]
async fn a_stop_during_the_pause_after_a_dead_consumer_ends_the_supervisor() {
    let factory = SourceFactory::new(|| panic!("every start panics"));
    let (fixture, background) = background(factory);

    let (stopper, tasks) = start(background);
    settle().await;
    assert_eq!(fixture.health.restarts(), 1);

    stop(&stopper, tasks).await;

    assert_eq!(fixture.health.restarts(), 1, "no start after the stop");
}

/// A source that tells whether it was dropped inside a runtime.
#[derive(Debug)]
struct Tracked {
    inner: ScriptedEventSource,
    dropped_in_runtime: Arc<AtomicBool>,
}

#[async_trait]
impl EventSource for Tracked {
    async fn poll(&mut self, max_records: usize) -> Result<Vec<SourceRecord>, HistoryError> {
        self.inner.poll(max_records).await
    }

    async fn commit(&mut self) -> Result<(), HistoryError> {
        self.inner.commit().await
    }

    fn position(&self) -> Option<u64> {
        self.inner.position()
    }
}

impl Drop for Tracked {
    fn drop(&mut self) {
        self.dropped_in_runtime.store(
            tokio::runtime::Handle::try_current().is_ok(),
            Ordering::Relaxed,
        );
    }
}

#[tokio::test(start_paused = true)]
async fn the_source_is_dropped_inside_the_runtime_when_the_node_stops() {
    let dropped = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&dropped);
    let factory = SourceFactory::new(move || {
        let inner = ScriptedEventSource::new();
        inner.push_poll(Ok(vec![paid(1)]));
        Box::new(Tracked {
            inner,
            dropped_in_runtime: Arc::clone(&seen),
        })
    });
    let (fixture, background) = background(factory);

    let (stopper, tasks) = start(background);
    settle().await;
    assert_eq!(fixture.repository.row_count(), 1);
    assert!(
        !dropped.load(Ordering::Relaxed),
        "alive while the node runs"
    );
    stop(&stopper, tasks).await;

    assert!(dropped.load(Ordering::Relaxed));
}

#[tokio::test(start_paused = true)]
async fn a_store_that_never_answers_fails_the_round_and_the_consumer_is_not_running_until_one_succeeds()
 {
    let (logs, _guard) = LogRecorder::install();
    let source = ScriptedEventSource::new();
    source.push_poll(Ok(vec![paid(1)]));
    source.push_poll(Ok(vec![paid(1)]));
    let (fixture, background) = background(scripted(&source));
    fixture.repository.hang("store");

    let (stopper, tasks) = start(background);
    settle().await;
    assert!(
        !fixture.health.status().consumer_running,
        "not running while the first round has not succeeded"
    );
    advance(STORE_TIMEOUT.saturating_sub(Duration::from_millis(1))).await;
    assert!(!fixture.health.status().consumer_running);
    assert_eq!(fixture.health.restarts(), 0, "just before the limit");
    advance(Duration::from_millis(1)).await;

    assert!(!fixture.health.status().consumer_running);
    assert_eq!(fixture.health.restarts(), 1);
    assert_eq!(source.commits(), 0, "nothing was committed");
    assert_eq!(fixture.repository.row_count(), 0);
    let failed: Vec<_> = logs
        .lines()
        .into_iter()
        .filter(|line| line.message == "history round failed, retrying")
        .collect();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].field("task"), Some("history-consumer"));
    stop(&stopper, tasks).await;
}

#[tokio::test(start_paused = true)]
async fn a_consumer_that_fails_every_round_logs_one_line_per_interval_with_the_count_left_out() {
    let (logs, _guard) = LogRecorder::install();
    let source = ScriptedEventSource::new();
    for _ in 0..40 {
        source.push_poll(Err(HistoryError::Unavailable));
    }
    let (_fixture, background) = background(scripted(&source));

    let (stopper, tasks) = start(background);
    settle().await;
    for _ in 0..9 {
        advance(RETRY).await;
    }
    let failed = || -> Vec<_> {
        logs.lines()
            .into_iter()
            .filter(|line| line.message == "history round failed, retrying")
            .collect()
    };
    assert_eq!(failed().len(), 1, "ten rounds failed, one line");
    assert_eq!(failed()[0].field("suppressed"), Some("0"));
    advance(RETRY).await;

    let lines = failed();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[1].field("task"), Some("history-consumer"));
    assert_eq!(lines[1].field("suppressed"), Some("9"));
    stop(&stopper, tasks).await;
}

/// A store over a cluster that nothing listens on, whose gauge feeds `health` and `recorder`.
fn dead_store(
    health: &Arc<HistoryHealth>,
    recorder: &RecordingHistoryMetrics,
) -> Arc<ValkeyNotificationRepository> {
    let seeds = ["redis://127.0.0.1:1".to_owned()];
    let link = ValkeyLink::new(
        &seeds,
        Duration::from_millis(200),
        Duration::from_millis(300),
    )
    .unwrap();
    let metrics: Arc<dyn HistoryMetrics> = Arc::new(StatusMetrics::new(
        Arc::clone(health),
        Arc::new(recorder.clone()),
    ));
    Arc::new(ValkeyNotificationRepository::new(
        link,
        Duration::from_hours(24),
        100,
        Arc::new(FixedClock::at(now())),
        metrics,
    ))
}

#[tokio::test(start_paused = true)]
async fn the_probe_pings_at_once_and_every_interval_and_feeds_the_readiness() {
    let source = ScriptedEventSource::new();
    let (fixture, mut background) = background(scripted(&source));
    let recorder = RecordingHistoryMetrics::new();
    background.probe = Some(dead_store(&background.health, &recorder));
    assert_eq!(fixture.health.status().state, HistoryState::Starting);

    let (stopper, tasks) = start(background);
    settle().await;

    let first = recorder.count(HistoryMetricCall::DatabaseUp(false));
    assert_eq!(first, 1, "one ping at the start");
    assert_eq!(fixture.health.status().state, HistoryState::Degraded);
    assert!(!fixture.health.status().database_reachable);
    advance(PROBE_INTERVAL).await;
    assert_eq!(recorder.count(HistoryMetricCall::DatabaseUp(false)), 2);
    stop(&stopper, tasks).await;
}

#[tokio::test(start_paused = true)]
async fn a_stop_during_the_pause_of_the_probe_ends_it() {
    let source = ScriptedEventSource::new();
    let (_fixture, mut background) = background(scripted(&source));
    let recorder = RecordingHistoryMetrics::new();
    background.probe = Some(dead_store(&background.health, &recorder));

    let (stopper, tasks) = start(background);
    settle().await;
    stop(&stopper, tasks).await;

    advance(PROBE_INTERVAL).await;
    assert_eq!(recorder.count(HistoryMetricCall::DatabaseUp(false)), 1);
}

/// One call per owner at once, as the mark-all calls of 200 owners are.
async fn mark_all(notifier: &UnreadNotifier, count: usize) {
    let mut calls = JoinSet::new();
    for number in 0..count {
        calls.spawn(notify_owner(notifier.clone(), number));
    }
    while calls.join_next().await.is_some() {}
}

async fn notify_owner(notifier: UnreadNotifier, number: usize) {
    let owner = history_domain::OwnerId::new(format!("owner-{number}")).unwrap();
    notifier.notify(&owner).await;
}

/// BUG-10 of QA 7: with Kafka down, 200 owners fail at once and the unread warning was written 200
/// times within a second. One line stands for them now, and the next one comes after the interval.
#[tokio::test(start_paused = true)]
async fn the_unread_warning_of_a_kafka_outage_is_one_line_per_interval_with_the_count_left_out() {
    let (logs, _guard) = LogRecorder::install();
    let publisher = RecordingUnreadPublisher::new();
    publisher.set_failing(true);
    let notifier = UnreadNotifier::new(
        Arc::new(FakeNotificationRepository::new()),
        Arc::new(publisher),
        Arc::new(RecordingHistoryMetrics::new()),
        Arc::new(Bound::default()),
    );
    mark_all(&notifier, 200).await;

    let first = logs.lines();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].message, "unread count not published");
    assert_eq!(first[0].field("suppressed"), Some("0"));
    assert_eq!(
        first[0].field("error"),
        Some("The unread count could not be published to Kafka.")
    );
    advance(INTERVAL).await;
    mark_all(&notifier, 1).await;
    let second = logs.lines();
    assert_eq!(second.len(), 2);
    assert_eq!(second[1].field("suppressed"), Some("199"));
}
