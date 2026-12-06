use std::sync::Arc;

use history_domain::{
    CatchUpFrameKind, CatchUpMode, CatchUpResult, CatchUpStreamOutcome, HistoryMetrics as _,
    HistoryState, HistoryStatus, HistoryStatusSource as _, PublishOutcome, SkipReason,
};
use rstest::rstest;
use test_support::history::{HistoryMetricCall, RecordingHistoryMetrics};

use super::{HistoryHealth, StatusMetrics};

/// The status of `state`; `flags` are `(database reachable, consumer running)`.
const fn status(state: HistoryState, flags: (bool, bool)) -> HistoryStatus {
    HistoryStatus {
        state,
        database_reachable: flags.0,
        consumer_running: flags.1,
    }
}

#[test]
fn a_history_that_just_started_is_starting() {
    let health = HistoryHealth::enabled();

    assert_eq!(
        health.status(),
        status(HistoryState::Starting, (false, false))
    );
    assert_eq!(health.restarts(), 0);
}

#[test]
fn a_history_stays_starting_until_the_database_was_used_even_with_a_running_consumer() {
    let health = HistoryHealth::enabled();
    health.consumer_running(true);

    assert_eq!(
        health.status(),
        status(HistoryState::Starting, (false, true))
    );
}

#[rstest]
#[case::up_and_running(true, true, HistoryState::Ready)]
#[case::up_without_consumer(true, false, HistoryState::Degraded)]
#[case::down_with_consumer(false, true, HistoryState::Degraded)]
#[case::down_without_consumer(false, false, HistoryState::Degraded)]
fn the_state_follows_the_database_and_the_consumer(
    #[case] database: bool,
    #[case] consumer: bool,
    #[case] expected: HistoryState,
) {
    let health = HistoryHealth::enabled();
    health.database_up(database);
    health.consumer_running(consumer);

    assert_eq!(health.status(), status(expected, (database, consumer)));
}

#[test]
fn the_database_flag_follows_the_last_use_in_both_directions() {
    let health = HistoryHealth::enabled();
    health.consumer_running(true);

    health.database_up(true);
    let up = health.status();
    health.database_up(false);
    let down = health.status();
    health.database_up(true);
    let again = health.status();

    assert_eq!(up, status(HistoryState::Ready, (true, true)));
    assert_eq!(down, status(HistoryState::Degraded, (false, true)));
    assert_eq!(again, up);
}

#[test]
fn the_consumer_flag_follows_the_last_report_in_both_directions() {
    let health = HistoryHealth::enabled();
    health.database_up(true);

    health.consumer_running(true);
    let running = health.status();
    health.consumer_running(false);
    let stopped = health.status();

    assert_eq!(running, status(HistoryState::Ready, (true, true)));
    assert_eq!(stopped, status(HistoryState::Degraded, (true, false)));
}

#[test]
fn a_disabled_history_is_degraded_whatever_is_reported() {
    let health = HistoryHealth::disabled();
    health.database_up(true);
    health.consumer_running(true);

    assert_eq!(
        health.status(),
        status(HistoryState::Degraded, (false, false))
    );
}

#[test]
fn every_restart_is_counted() {
    let health = HistoryHealth::enabled();

    health.restarted();
    health.restarted();

    assert_eq!(health.restarts(), 2);
}

#[test]
fn the_metrics_decorator_forwards_every_metric_and_feeds_the_health_from_the_database_gauge() {
    let health = Arc::new(HistoryHealth::enabled());
    let inner = RecordingHistoryMetrics::new();
    let metrics = StatusMetrics::new(Arc::clone(&health), Arc::new(inner.clone()));

    metrics.stored(3);
    metrics.skipped(SkipReason::Expired);
    metrics.unread_published(PublishOutcome::Failed);
    metrics.consumer_lag(9);
    metrics.catch_up_request(CatchUpMode::Since, CatchUpResult::RetentionGap);
    metrics.catch_up_stream(CatchUpStreamOutcome::Behind);
    metrics.catch_up_frames(CatchUpFrameKind::FloorDropped, 4);
    let before = health.status();
    metrics.database_up(true);
    let up = health.status();
    metrics.database_up(false);
    let down = health.status();

    assert_eq!(
        inner.calls(),
        vec![
            HistoryMetricCall::Stored(3),
            HistoryMetricCall::Skipped(SkipReason::Expired),
            HistoryMetricCall::UnreadPublished(PublishOutcome::Failed),
            HistoryMetricCall::ConsumerLag(9),
            HistoryMetricCall::CatchUpRequest(CatchUpMode::Since, CatchUpResult::RetentionGap),
            HistoryMetricCall::CatchUpStream(CatchUpStreamOutcome::Behind),
            HistoryMetricCall::CatchUpFrames(CatchUpFrameKind::FloorDropped, 4),
            HistoryMetricCall::DatabaseUp(true),
            HistoryMetricCall::DatabaseUp(false),
        ]
    );
    assert_eq!(before.state, HistoryState::Starting);
    assert!(up.database_reachable);
    assert!(!down.database_reachable);
}
