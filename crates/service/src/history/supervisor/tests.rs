//! The supervised loops under paused time: the consumer and the sweep, their pauses, their
//! restarts and their stop.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use history_application::{
    RetentionDays, StoreNotifications, StorePorts, StoreSettings, SweepBatch, SweepExpired,
    SweepSettings, UnreadNotifier,
};
use history_domain::{
    EventSource, HistoryError, HistoryMetrics, HistoryState, HistoryStatusSource as _,
    Notification, NotificationId, OccurredAt, OwnerId, Parameters, SourceRecord, TypeCode,
};
use shared_domain::Clock;
use test_support::clock::FixedClock;
use test_support::history::{
    FakeNotificationRepository, RecordingHistoryMetrics, RecordingUnreadPublisher,
    ScriptedEventSource,
};
use test_support::log::LogRecorder;
use tokio::sync::watch;
use tokio::task::{JoinSet, yield_now};
use tracing::Level;

use super::HistoryBackground;
use crate::history::{HistoryHealth, SourceFactory, StatusMetrics};

const RETRY: Duration = Duration::from_secs(1);
const INTERVAL: Duration = Duration::from_secs(60);
const BATCH: usize = 5;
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
}

/// The background over the fakes, with `source` for the consumer and `clock` for the sweep.
fn background(source: SourceFactory, clock: Arc<dyn Clock>) -> (Fixture, HistoryBackground) {
    let repository = FakeNotificationRepository::new();
    let publisher = RecordingUnreadPublisher::new();
    let health = Arc::new(HistoryHealth::enabled());
    let metrics: Arc<dyn HistoryMetrics> = Arc::new(StatusMetrics::new(
        Arc::clone(&health),
        Arc::new(RecordingHistoryMetrics::new()),
    ));
    let notifier = UnreadNotifier::new(
        Arc::new(repository.clone()),
        Arc::new(publisher.clone()),
        Arc::clone(&metrics),
    );
    let retention = RetentionDays::new(30).unwrap();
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
            retention,
            store_timeout: STORE_TIMEOUT,
        },
    );
    let sweep = SweepExpired::new(
        Arc::new(repository.clone()),
        metrics,
        clock,
        SweepSettings {
            retention,
            batch: SweepBatch::new(2).unwrap(),
            pause: Duration::from_millis(10),
        },
    );
    let background = HistoryBackground {
        source,
        store,
        batch_max: BATCH,
        sweep,
        sweep_interval: INTERVAL,
        retry_delay: RETRY,
        health: Arc::clone(&health),
    };
    (
        Fixture {
            repository,
            publisher,
            health,
        },
        background,
    )
}

fn at_now() -> Arc<dyn Clock> {
    Arc::new(FixedClock::at(now()))
}

fn paid(number: u32) -> SourceRecord {
    let text = format!(
        r#"{{"id":"00000000-0000-4000-8000-{number:012}","type":"order.paid","occurredAt":"2026-11-14T10:00:00Z","userId":"u1","data":{{}}}}"#
    );
    SourceRecord {
        value: Some(text.into_bytes()),
    }
}

fn expired(number: u8) -> Notification {
    Notification {
        id: NotificationId::parse(&format!("00000000-0000-0000-0000-{number:012}")).unwrap(),
        owner: OwnerId::new("u1".to_owned()).unwrap(),
        type_code: TypeCode::new("order.paid".to_owned()).unwrap(),
        occurred_at: OccurredAt::parse("2026-01-01T00:00:00Z".to_owned()).unwrap(),
        parameters: Parameters::default(),
        read: false,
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
    let (fixture, background) = background(scripted(&source), at_now());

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
    let (fixture, background) = background(scripted(&source), at_now());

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
    let (fixture, background) = background(scripted(&source), at_now());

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
    let (fixture, background) = background(factory, at_now());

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

/// A clock that panics on its first reading and then tells a fixed time: the first sweep dies.
#[derive(Debug)]
struct PanicsOnce {
    read: AtomicBool,
}

impl Clock for PanicsOnce {
    fn now(&self) -> SystemTime {
        assert!(
            self.read.swap(true, Ordering::Relaxed),
            "the first sweep panics"
        );
        now()
    }
}

#[tokio::test(start_paused = true)]
async fn a_dead_sweep_is_logged_counted_and_started_again_after_the_retry_delay() {
    let (logs, _guard) = LogRecorder::install();
    let clock = Arc::new(PanicsOnce {
        read: AtomicBool::new(false),
    });
    let (fixture, background) = background(scripted(&ScriptedEventSource::new()), clock);
    fixture.repository.seed(expired(1));

    let (stopper, tasks) = start(background);
    settle().await;

    assert_eq!(fixture.health.restarts(), 1);
    assert_eq!(fixture.repository.row_count(), 1);
    advance(RETRY).await;
    assert_eq!(
        fixture.repository.row_count(),
        0,
        "the second sweep removes it"
    );
    let died: Vec<_> = logs
        .lines()
        .into_iter()
        .filter(|line| line.message == "history task died, restarting")
        .collect();
    assert_eq!(died.len(), 1);
    assert_eq!(died[0].field("task"), Some("history-sweep"));
    stop(&stopper, tasks).await;
}

#[tokio::test(start_paused = true)]
async fn the_sweep_runs_at_the_start_and_then_every_interval() {
    let (fixture, background) = background(scripted(&ScriptedEventSource::new()), at_now());
    fixture.repository.seed(expired(1));
    fixture.repository.seed(expired(2));
    fixture.repository.seed(expired(3));

    let (stopper, tasks) = start(background);
    settle().await;
    let at_start = fixture.repository.calls();
    advance(Duration::from_millis(10)).await;
    let after_pauses = fixture.repository.row_count();
    advance(INTERVAL.saturating_sub(Duration::from_millis(1))).await;
    let before_interval = fixture.repository.calls();
    advance(Duration::from_millis(1)).await;
    let after_interval = fixture.repository.calls();

    assert_eq!(at_start, 1, "the first statement of the first sweep");
    assert_eq!(after_pauses, 0, "the sweep goes on until a short batch");
    assert_eq!(before_interval, 2, "two statements: 2 rows, then 1 row");
    assert_eq!(
        after_interval, 3,
        "the next sweep starts after the interval"
    );
    stop(&stopper, tasks).await;
}

#[tokio::test(start_paused = true)]
async fn a_failed_sweep_is_logged_counted_and_retried_after_the_retry_delay_not_the_interval() {
    let (logs, _guard) = LogRecorder::install();
    let (fixture, background) = background(scripted(&ScriptedEventSource::new()), at_now());
    fixture.repository.set_unavailable(true);

    let (stopper, tasks) = start(background);
    settle().await;
    let first = fixture.repository.calls();
    advance(RETRY.saturating_sub(Duration::from_millis(1))).await;
    let before = fixture.repository.calls();
    advance(Duration::from_millis(1)).await;
    let after = fixture.repository.calls();

    assert_eq!((first, before, after), (1, 1, 2));
    assert_eq!(fixture.health.restarts(), 2);
    assert!(!fixture.health.status().database_reachable);
    let failed: Vec<_> = logs
        .lines()
        .into_iter()
        .filter(|line| line.field("task") == Some("history-sweep"))
        .collect();
    assert!(
        failed
            .iter()
            .all(|line| line.message == "history round failed, retrying")
    );
    assert_eq!(failed.len(), 2);
    stop(&stopper, tasks).await;
}

#[tokio::test(start_paused = true)]
async fn a_stop_ends_a_round_in_flight_and_both_loops_at_once() {
    let source = ScriptedEventSource::new();
    let (fixture, background) = background(scripted(&source), at_now());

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
    let (fixture, background) = background(scripted(&source), at_now());

    let (stopper, tasks) = start(background);
    settle().await;
    assert_eq!(fixture.health.restarts(), 1);

    stop(&stopper, tasks).await;

    assert_eq!(source.requested().len(), 1, "no poll after the stop");
}

#[tokio::test(start_paused = true)]
async fn a_stop_during_the_pause_after_a_dead_consumer_ends_the_supervisor() {
    let factory = SourceFactory::new(|| panic!("every start panics"));
    let (fixture, background) = background(factory, at_now());

    let (stopper, tasks) = start(background);
    settle().await;
    assert_eq!(fixture.health.restarts(), 1);

    stop(&stopper, tasks).await;

    assert_eq!(fixture.health.restarts(), 1, "no start after the stop");
}

#[tokio::test(start_paused = true)]
async fn a_stop_during_the_wait_for_the_next_sweep_ends_the_sweep() {
    let (fixture, background) = background(scripted(&ScriptedEventSource::new()), at_now());

    let (stopper, tasks) = start(background);
    settle().await;
    let calls = fixture.repository.calls();
    stop(&stopper, tasks).await;
    advance(INTERVAL).await;

    assert_eq!(fixture.repository.calls(), calls);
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
    let (fixture, background) = background(factory, at_now());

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
async fn a_stop_cuts_a_sweep_that_waits_on_the_database_and_both_loops_end_at_once() {
    let (fixture, background) = background(scripted(&ScriptedEventSource::new()), at_now());
    fixture.repository.seed(expired(1));
    fixture.repository.hang("delete_expired");

    let (stopper, tasks) = start(background);
    settle().await;
    assert_eq!(fixture.repository.calls(), 1, "the statement is in flight");
    let started = tokio::time::Instant::now();

    stop(&stopper, tasks).await;

    assert_eq!(
        started.elapsed(),
        Duration::ZERO,
        "no waiting for the statement"
    );
    assert_eq!(fixture.repository.row_count(), 1, "nothing was removed");
}

#[tokio::test(start_paused = true)]
async fn a_store_that_never_answers_fails_the_round_and_the_consumer_is_not_running_until_one_succeeds()
 {
    let (logs, _guard) = LogRecorder::install();
    let source = ScriptedEventSource::new();
    source.push_poll(Ok(vec![paid(1)]));
    source.push_poll(Ok(vec![paid(1)]));
    let (fixture, background) = background(scripted(&source), at_now());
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
