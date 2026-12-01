use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use history_domain::{
    HistoryError, Notification, NotificationId, OccurredAt, OwnerId, Parameters, TypeCode,
};
use test_support::clock::FixedClock;
use test_support::history::{
    FakeNotificationRepository, HistoryMetricCall, RecordingHistoryMetrics,
};
use tokio::sync::watch;
use tokio::time::Instant;

use super::{SweepExpired, SweepSettings};
use crate::settings::{RetentionDays, SweepBatch};

/// 2026-11-14T12:00:00Z.
const NOW_SECONDS: u64 = 1_794_657_600;
const PAUSE: Duration = Duration::from_secs(10);
const HALF_PAUSE: Duration = Duration::from_secs(5);
const TWO_PAUSES: Duration = Duration::from_secs(20);

struct Fixture {
    repository: FakeNotificationRepository,
    metrics: RecordingHistoryMetrics,
    sweep: SweepExpired,
}

fn fixture(batch: u32) -> Fixture {
    let repository = FakeNotificationRepository::new();
    let metrics = RecordingHistoryMetrics::new();
    let sweep = SweepExpired::new(
        Arc::new(repository.clone()),
        Arc::new(metrics.clone()),
        Arc::new(FixedClock::at(
            UNIX_EPOCH
                .checked_add(Duration::from_secs(NOW_SECONDS))
                .unwrap(),
        )),
        SweepSettings {
            retention: RetentionDays::new(30).unwrap(),
            batch: SweepBatch::new(batch).unwrap(),
            pause: PAUSE,
        },
    );
    Fixture {
        repository,
        metrics,
        sweep,
    }
}

fn notification(number: u32, at: &str) -> Notification {
    Notification {
        id: NotificationId::parse(&format!("00000000-0000-0000-0000-{number:012}")).unwrap(),
        owner: OwnerId::new("u1".to_owned()).unwrap(),
        type_code: TypeCode::new("order.paid".to_owned()).unwrap(),
        occurred_at: OccurredAt::parse(at.to_owned()).unwrap(),
        parameters: Parameters::default(),
        read: false,
    }
}

const OLD: &str = "2020-01-01T00:00:00Z";
const FRESH: &str = "2026-11-14T10:00:00Z";

fn seed_old(fixture: &Fixture, count: u32) {
    for number in 1..=count {
        fixture.repository.seed(notification(number, OLD));
    }
}

async fn run(fixture: &Fixture) -> Result<u64, HistoryError> {
    let (_sender, mut stopping) = watch::channel(false);
    tokio::time::timeout(Duration::from_secs(600), fixture.sweep.run(&mut stopping))
        .await
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn deletes_batches_until_one_returns_fewer_rows_than_the_batch_and_pauses_between() {
    let fixture = fixture(2);
    seed_old(&fixture, 5);
    fixture.repository.seed(notification(9, FRESH));
    let start = Instant::now();

    let total = run(&fixture).await;

    assert_eq!(total, Ok(5));
    assert_eq!(fixture.repository.calls(), 3);
    assert_eq!(fixture.repository.row_count(), 1);
    assert_eq!(start.elapsed(), TWO_PAUSES);
    assert_eq!(
        fixture.metrics.calls(),
        [
            HistoryMetricCall::DatabaseUp(true),
            HistoryMetricCall::Swept(2),
            HistoryMetricCall::DatabaseUp(true),
            HistoryMetricCall::Swept(2),
            HistoryMetricCall::DatabaseUp(true),
            HistoryMetricCall::Swept(1),
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_full_last_batch_is_followed_by_one_empty_statement() {
    let fixture = fixture(2);
    seed_old(&fixture, 4);

    let total = run(&fixture).await;

    assert_eq!(total, Ok(4));
    assert_eq!(fixture.repository.calls(), 3);
    assert_eq!(fixture.metrics.count(HistoryMetricCall::Swept(2)), 2);
}

#[tokio::test(start_paused = true)]
async fn nothing_to_remove_is_one_statement_and_no_count() {
    let fixture = fixture(2);
    fixture.repository.seed(notification(1, FRESH));
    let start = Instant::now();

    let total = run(&fixture).await;

    assert_eq!(total, Ok(0));
    assert_eq!(fixture.repository.calls(), 1);
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert_eq!(
        fixture.metrics.calls(),
        [HistoryMetricCall::DatabaseUp(true)]
    );
}

#[tokio::test(start_paused = true)]
async fn a_row_exactly_at_the_cutoff_is_kept_and_one_second_older_is_removed() {
    let fixture = fixture(10);
    // 30 days before 2026-11-14T12:00:00Z is 2026-10-15T12:00:00Z.
    fixture
        .repository
        .seed(notification(1, "2026-10-15T11:59:59Z"));
    fixture
        .repository
        .seed(notification(2, "2026-10-15T12:00:00Z"));

    let total = run(&fixture).await;

    assert_eq!(total, Ok(1));
    assert_eq!(fixture.repository.row_count(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_sweep_that_is_told_to_stop_before_it_starts_does_nothing() {
    let fixture = fixture(2);
    seed_old(&fixture, 3);
    let (sender, mut stopping) = watch::channel(false);
    sender.send(true).unwrap();

    let total = fixture.sweep.run(&mut stopping).await;

    assert_eq!(total, Ok(0));
    assert_eq!(fixture.repository.calls(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_stop_during_a_pause_ends_the_sweep_at_once_with_what_it_removed() {
    let fixture = fixture(2);
    seed_old(&fixture, 6);
    let (sender, mut stopping) = watch::channel(false);
    let start = Instant::now();

    let stopper = async {
        tokio::time::sleep(HALF_PAUSE).await;
        sender.send(true).unwrap();
    };
    let (total, ()) = tokio::join!(fixture.sweep.run(&mut stopping), stopper);

    assert_eq!(total, Ok(2));
    assert_eq!(start.elapsed(), HALF_PAUSE);
    assert_eq!(fixture.repository.calls(), 1);
    assert_eq!(fixture.repository.row_count(), 4);
}

#[tokio::test(start_paused = true)]
async fn a_dropped_sender_stops_the_sweep_at_its_next_pause() {
    let fixture = fixture(2);
    seed_old(&fixture, 6);
    let (sender, mut stopping) = watch::channel(false);
    drop(sender);

    let total = fixture.sweep.run(&mut stopping).await;

    assert_eq!(total, Ok(2));
    assert_eq!(fixture.repository.calls(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_failure_in_the_middle_keeps_what_was_removed_and_the_next_sweep_goes_on() {
    let fixture = fixture(2);
    seed_old(&fixture, 5);
    fixture.repository.fail_after(1);

    let failed = run(&fixture).await;

    assert_eq!(failed, Err(HistoryError::Unavailable));
    assert_eq!(fixture.repository.row_count(), 3);
    assert_eq!(
        fixture.metrics.calls(),
        [
            HistoryMetricCall::DatabaseUp(true),
            HistoryMetricCall::Swept(2),
            HistoryMetricCall::DatabaseUp(false),
        ]
    );
    fixture.repository.set_unavailable(false);
    assert_eq!(run(&fixture).await, Ok(3));
    assert_eq!(fixture.repository.row_count(), 0);
}
