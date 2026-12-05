//! The consumer group against the client's in-memory broker, with paused time.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use history_domain::{HistoryError, SourceRecord};
use krafka::error::ErrorCode;
use krafka::testing::{ApiKey, Control, FakeBroker};
use test_support::history::{HistoryMetricCall, RecordingHistoryMetrics};
use test_support::log::LogRecorder;
use tokio::time::Instant;

use super::*;
use crate::kafka::tests::{
    Broker, FETCH_WAIT, PASSWORD, REQUEST_TIMEOUT, TOPIC, bounded_test, credentials, settings,
};
use crate::kafka::{KafkaSecurity, SaslMechanism};

const GROUP: &str = "notification-history";

fn group() -> ConsumerGroup {
    ConsumerGroup::new(GROUP.to_owned()).unwrap()
}

/// A source of `group` on `broker` with its metrics.
fn source_of(
    broker: &Broker,
    group: ConsumerGroup,
    batch_max: BatchMax,
) -> (GroupSource, RecordingHistoryMetrics) {
    let metrics = RecordingHistoryMetrics::new();
    let source = GroupSource::on(
        broker.connector(),
        group,
        batch_max,
        Arc::new(metrics.clone()),
    );
    (source, metrics)
}

fn source(broker: &Broker) -> (GroupSource, RecordingHistoryMetrics) {
    source_of(broker, group(), BatchMax::default())
}

/// The values of `records` as text.
fn values(records: &[SourceRecord]) -> Vec<String> {
    records
        .iter()
        .map(|record| String::from_utf8(record.value.clone().unwrap()).unwrap())
        .collect()
}

/// Polls until a poll returns records: the first polls may only join the group.
async fn poll_some(source: &mut GroupSource, max: usize) -> Vec<String> {
    for _ in 0..20 {
        let records = bounded_test(source.poll(max)).await.unwrap();
        if !records.is_empty() {
            return values(&records);
        }
    }
    panic!("the group read nothing");
}

#[tokio::test(start_paused = true)]
async fn a_new_group_starts_at_the_earliest_offset_and_reads_oldest_first() {
    let broker = Broker::start();
    broker.produce(&["r0", "r1", "r2"]).await;
    let (mut source, _) = source(&broker);

    let seen = poll_some(&mut source, 10).await;

    assert_eq!(seen, ["r0", "r1", "r2"]);
}

/// Drops the source, which leaves the group in the background, and lets the close finish.
async fn leave(source: GroupSource) {
    drop(source);
    tokio::time::sleep(Duration::from_secs(1)).await;
}

#[tokio::test(start_paused = true)]
async fn a_poll_returns_at_most_max_records_and_the_rest_follows_each_commit() {
    let broker = Broker::start();
    broker.produce(&["r0", "r1", "r2", "r3", "r4"]).await;
    let (mut source, _) = source(&broker);

    let first = poll_some(&mut source, 2).await;
    bounded_test(source.commit()).await.unwrap();
    let second = poll_some(&mut source, 2).await;
    bounded_test(source.commit()).await.unwrap();
    let third = poll_some(&mut source, 2).await;

    assert_eq!(first, ["r0", "r1"]);
    assert_eq!(second, ["r2", "r3"]);
    assert_eq!(third, ["r4"]);
}

#[tokio::test(start_paused = true)]
async fn the_batch_maximum_caps_a_poll_whatever_the_caller_asks() {
    let broker = Broker::start();
    broker.produce(&["r0", "r1", "r2", "r3", "r4"]).await;
    let (mut source, _) = source_of(&broker, group(), BatchMax::new(3).unwrap());

    let seen = poll_some(&mut source, 100).await;

    assert_eq!(seen, ["r0", "r1", "r2"]);
}

#[tokio::test(start_paused = true)]
async fn a_poll_without_a_commit_between_returns_the_same_records_again() {
    let broker = Broker::start();
    broker.produce(&["r0", "r1", "r2", "r3"]).await;
    let (mut source, _) = source(&broker);

    let first = poll_some(&mut source, 3).await;
    let again = poll_some(&mut source, 3).await;
    bounded_test(source.commit()).await.unwrap();
    let next = poll_some(&mut source, 3).await;

    assert_eq!(first, ["r0", "r1", "r2"]);
    assert_eq!(again, first);
    assert_eq!(next, ["r3"]);
}

#[tokio::test(start_paused = true)]
async fn a_committed_batch_is_not_read_again_by_the_next_consumer_of_the_group() {
    let broker = Broker::start();
    broker.produce(&["r0", "r1", "r2", "r3", "r4"]).await;
    let (mut first, _) = source(&broker);
    assert_eq!(poll_some(&mut first, 2).await, ["r0", "r1"]);
    bounded_test(first.commit()).await.unwrap();
    let committed = broker.fake.committed_offset(GROUP, TOPIC, 0);
    leave(first).await;
    let (mut second, _) = source(&broker);

    let resumed = poll_some(&mut second, 10).await;

    assert_eq!(committed, Some(2));
    assert_eq!(resumed, ["r2", "r3", "r4"]);
}

#[tokio::test(start_paused = true)]
async fn an_uncommitted_batch_is_read_again_by_the_next_consumer_of_the_group() {
    let broker = Broker::start();
    broker.produce(&["r0", "r1", "r2"]).await;
    let (mut first, _) = source(&broker);
    let seen = poll_some(&mut first, 10).await;
    leave(first).await;
    let (mut second, _) = source(&broker);

    let again = poll_some(&mut second, 10).await;

    assert_eq!(seen, ["r0", "r1", "r2"]);
    assert_eq!(again, seen);
    assert_eq!(broker.fake.committed_offset(GROUP, TOPIC, 0), None);
}

#[tokio::test(start_paused = true)]
async fn another_group_starts_at_the_earliest_offset_too() {
    let broker = Broker::start();
    broker.produce(&["r0", "r1"]).await;
    let (mut first, _) = source(&broker);
    assert_eq!(poll_some(&mut first, 10).await, ["r0", "r1"]);
    bounded_test(first.commit()).await.unwrap();
    let (mut other, _) = source_of(
        &broker,
        ConsumerGroup::new("another-group".to_owned()).unwrap(),
        BatchMax::default(),
    );

    let seen = poll_some(&mut other, 10).await;

    assert_eq!(seen, ["r0", "r1"]);
}

#[tokio::test(start_paused = true)]
async fn a_record_without_a_value_is_handed_out_without_one() {
    let broker = Broker::start();
    broker.produce_tombstone().await;
    let (mut source, _) = source(&broker);

    let mut seen = Vec::new();
    for _ in 0..20 {
        seen = bounded_test(source.poll(10)).await.unwrap();
        if !seen.is_empty() {
            break;
        }
    }

    assert_eq!(
        seen,
        [SourceRecord {
            value: None,
            offset: 0
        }]
    );
}

/// The offsets of `records`.
fn offsets(records: &[SourceRecord]) -> Vec<u64> {
    records.iter().map(|record| record.offset).collect()
}

/// Polls until a poll returns records and answers them whole.
async fn poll_records(source: &mut GroupSource, max: usize) -> Vec<SourceRecord> {
    for _ in 0..20 {
        let records = bounded_test(source.poll(max)).await.unwrap();
        if !records.is_empty() {
            return records;
        }
    }
    panic!("the group read nothing");
}

#[tokio::test(start_paused = true)]
async fn the_records_of_every_batch_carry_the_offsets_in_order() {
    let broker = Broker::start();
    broker.produce(&["r0", "r1", "r2", "r3", "r4"]).await;
    let (mut source, _) = source(&broker);

    let first = poll_records(&mut source, 2).await;
    bounded_test(source.commit()).await.unwrap();
    let second = poll_records(&mut source, 10).await;

    assert_eq!(offsets(&first), [0, 1]);
    assert_eq!(offsets(&second), [2, 3, 4]);
}

#[tokio::test(start_paused = true)]
async fn a_batch_that_is_read_again_carries_the_same_offsets() {
    let broker = Broker::start();
    broker.produce(&["r0", "r1", "r2"]).await;
    let (mut source, _) = source(&broker);

    let first = poll_records(&mut source, 3).await;
    let again = poll_records(&mut source, 3).await;

    assert_eq!(offsets(&first), [0, 1, 2]);
    assert_eq!(first, again);
}

#[tokio::test(start_paused = true)]
async fn the_position_is_the_committed_offset_and_an_uncommitted_batch_does_not_move_it() {
    let broker = Broker::start();
    broker.produce(&["r0", "r1", "r2", "r3", "r4"]).await;
    let (mut source, _) = source(&broker);
    assert_eq!(source.position(), None, "nothing was polled");

    assert_eq!(offsets(&poll_records(&mut source, 3).await), [0, 1, 2]);
    let pending = source.position();
    bounded_test(source.commit()).await.unwrap();
    let committed = source.position();
    assert_eq!(offsets(&poll_records(&mut source, 1).await), [3]);
    let pending_again = source.position();
    bounded_test(source.commit()).await.unwrap();
    let after_second = source.position();

    assert!(pending.unwrap_or(0) == 0, "{pending:?}");
    assert_eq!(committed, Some(3));
    assert_eq!(pending_again, Some(3));
    assert_eq!(after_second, Some(4));
}

#[tokio::test(start_paused = true)]
async fn an_empty_poll_after_the_last_commit_leaves_the_position_at_the_tail() {
    let broker = Broker::start();
    broker.produce(&["r0", "r1"]).await;
    let (mut source, _) = source(&broker);
    assert_eq!(offsets(&poll_records(&mut source, 10).await), [0, 1]);
    bounded_test(source.commit()).await.unwrap();

    let empty = bounded_test(source.poll(10)).await.unwrap();

    assert_eq!(empty, Vec::new());
    assert_eq!(source.position(), Some(2));
}

#[tokio::test(start_paused = true)]
async fn an_idle_topic_has_the_position_zero_after_an_empty_poll() {
    let broker = Broker::start();
    let (mut source, _) = source(&broker);

    for _ in 0..3 {
        bounded_test(source.poll(10)).await.unwrap();
    }

    assert_eq!(source.position(), Some(0));
}

#[tokio::test(start_paused = true)]
async fn a_failed_session_keeps_the_last_known_position() {
    let broker = Broker::start();
    broker.produce(&["r0"]).await;
    let (mut source, _) = source(&broker);
    assert_eq!(offsets(&poll_records(&mut source, 10).await), [0]);
    bounded_test(source.commit()).await.unwrap();
    broker.fake.crash(0);

    let (failed, _) = poll_until_it_fails(&mut source).await;

    assert_eq!(failed, Err(HistoryError::Unavailable));
    assert_eq!(source.position(), Some(1));
}

#[test]
fn the_position_of_the_progress_is_the_lowest_finished_offset_of_the_assigned_partitions() {
    let known = Progress {
        assigned: BTreeSet::from([0, 1]),
        finished: BTreeMap::from([(0, 9), (1, 4), (2, 1)]),
        ..Progress::default()
    };

    assert_eq!(known.position(), Some(4));
}

#[test]
fn the_position_of_the_progress_is_unknown_while_nothing_or_a_partition_is_finished() {
    let none = Progress::default();
    let one_missing = Progress {
        assigned: BTreeSet::from([0, 1]),
        finished: BTreeMap::from([(0, 9)]),
        ..Progress::default()
    };
    let negative = Progress {
        assigned: BTreeSet::from([0, 1]),
        finished: BTreeMap::from([(0, 9), (1, -1)]),
        ..Progress::default()
    };

    assert_eq!(none.position(), None, "nothing is assigned");
    assert_eq!(one_missing.position(), None, "partition 1 has none");
    assert_eq!(negative.position(), None, "a negative offset is none");
}

#[test]
fn an_empty_poll_that_passed_markers_moves_the_finished_offset_to_the_position() {
    let mut progress = Progress::default();
    progress.observe([(0, Some(9), Some(4))], &BTreeMap::new());
    assert_eq!(progress.position(), Some(4));

    progress.observe([(0, Some(9), Some(9))], &BTreeMap::new());

    assert_eq!(progress.position(), Some(9));
}

#[test]
fn a_pending_batch_does_not_move_the_finished_offset_and_a_commit_moves_it_to_the_batch_end() {
    let mut progress = Progress::default();
    progress.observe([(0, Some(9), Some(4))], &BTreeMap::new());
    let pending = BTreeMap::from([(0, Span { first: 6, next: 8 })]);

    progress.observe([(0, Some(9), Some(8))], &pending);
    let while_pending = progress.position();
    progress.commit([(0, 8)]);

    assert_eq!(
        while_pending,
        Some(4),
        "the markers before the batch are not passed"
    );
    assert_eq!(progress.position(), Some(8));
}

fn lags(metrics: &RecordingHistoryMetrics) -> Vec<u64> {
    metrics
        .calls()
        .into_iter()
        .filter_map(|call| match call {
            HistoryMetricCall::ConsumerLag(lag) => Some(lag),
            HistoryMetricCall::Stored(_)
            | HistoryMetricCall::Skipped(_)
            | HistoryMetricCall::UnreadPublished(_)
            | HistoryMetricCall::DatabaseUp(_)
            | HistoryMetricCall::CatchUpRequest(..)
            | HistoryMetricCall::CatchUpStream(_)
            | HistoryMetricCall::CatchUpFrames(..) => None,
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn the_lag_is_the_records_that_are_not_committed_after_every_poll_and_commit() {
    let broker = Broker::start();
    broker.produce(&["r0", "r1", "r2", "r3", "r4"]).await;
    let (mut source, metrics) = source(&broker);

    assert_eq!(poll_some(&mut source, 2).await, ["r0", "r1"]);
    let handed_out = lags(&metrics).last().copied();
    bounded_test(source.commit()).await.unwrap();
    let committed = lags(&metrics).last().copied();
    assert_eq!(poll_some(&mut source, 10).await, ["r2", "r3", "r4"]);
    let second = lags(&metrics).last().copied();
    bounded_test(source.commit()).await.unwrap();
    let all_committed = lags(&metrics).last().copied();
    let empty = bounded_test(source.poll(10)).await.unwrap();

    assert_eq!(handed_out, Some(5), "read is not committed");
    assert_eq!(committed, Some(3));
    assert_eq!(second, Some(3));
    assert_eq!(all_committed, Some(0));
    assert_eq!(empty, Vec::new());
    assert_eq!(lags(&metrics).last(), Some(&0));
}

#[tokio::test(start_paused = true)]
async fn a_batch_that_is_handed_out_again_without_a_commit_keeps_the_lag_up() {
    let broker = Broker::start();
    broker.produce(&["r0", "r1", "r2"]).await;
    let (mut source, metrics) = source(&broker);
    assert_eq!(poll_some(&mut source, 10).await, ["r0", "r1", "r2"]);
    broker.produce(&["r3", "r4"]).await;

    let again = poll_some(&mut source, 10).await;

    assert_eq!(again, ["r0", "r1", "r2", "r3", "r4"]);
    assert_eq!(lags(&metrics).last(), Some(&5));
    assert!(lags(&metrics).iter().all(|lag| *lag > 0));
}

#[tokio::test(start_paused = true)]
async fn a_member_without_a_partition_reports_the_lag_from_the_committed_and_the_end_offsets() {
    let broker = Broker::start();
    broker.produce(&["r0", "r1", "r2"]).await;
    let (mut source, metrics) = source(&broker);
    assert_eq!(poll_some(&mut source, 10).await, ["r0", "r1", "r2"]);
    bounded_test(source.commit()).await.unwrap();
    assert_eq!(lags(&metrics).last(), Some(&0));
    broker.produce(&["r3", "r4", "r5"]).await;
    // The member holds no partition, as while it rejoins the group after a restart of the broker.
    drop_assignment(&source).await;

    let _polled = bounded_test(source.poll(10)).await;

    assert!(
        source
            .session
            .as_ref()
            .is_none_or(|s| s.progress.assigned.is_empty())
    );
    assert_eq!(lags(&metrics).last(), Some(&3), "{:?}", lags(&metrics));
}

#[tokio::test(start_paused = true)]
async fn a_rejoin_that_still_holds_the_old_assignment_with_stale_ends_reports_the_committed_lag() {
    let broker = Broker::start();
    broker.produce(&["r0", "r1", "r2"]).await;
    let (mut source, metrics) = source(&broker);
    assert_eq!(poll_some(&mut source, 10).await, ["r0", "r1", "r2"]);
    bounded_test(source.commit()).await.unwrap();
    assert_eq!(lags(&metrics).last(), Some(&0));
    broker.produce(&["r3", "r4", "r5"]).await;
    // The broker restarted: the old partitions are still cached, with the end of before, and no
    // fetch is answered while the member rejoins.
    tokio::time::advance(REQUEST_TIMEOUT + FETCH_WAIT + Duration::from_secs(1)).await;
    broker.fake.on(ApiKey::Fetch, |_| Control::Silence);

    let polled = bounded_test(source.poll(10)).await;

    assert_eq!(polled, Ok(Vec::new()));
    let session = source.session.as_ref().unwrap();
    assert_eq!(
        session.progress.assigned.len(),
        1,
        "the old assignment is cached"
    );
    assert_eq!(lags(&metrics).last(), Some(&3), "{:?}", lags(&metrics));
}

#[tokio::test(start_paused = true)]
async fn a_poll_that_fails_while_the_brokers_answer_offset_requests_still_reports_the_group_lag() {
    let broker = Broker::start();
    broker.produce(&["r0", "r1", "r2"]).await;
    let (mut source, metrics) = source(&broker);
    assert_eq!(poll_some(&mut source, 10).await, ["r0", "r1", "r2"]);
    bounded_test(source.commit()).await.unwrap();
    assert_eq!(lags(&metrics).last(), Some(&0));
    broker.produce(&["r3", "r4", "r5"]).await;
    broker.fake.on(ApiKey::Fetch, |_| Control::Silence);
    // The first request for the end offsets is the proof of silence and is not answered; the next
    // ones, for the lag, are.
    let asked = Arc::new(AtomicUsize::new(0));
    broker.fake.on(ApiKey::ListOffsets, move |_| {
        if asked.fetch_add(1, Ordering::SeqCst) == 0 {
            Control::Silence
        } else {
            Control::Pass
        }
    });
    tokio::time::advance(REQUEST_TIMEOUT + FETCH_WAIT + Duration::from_secs(1)).await;

    let (result, _) = poll_until_it_fails(&mut source).await;

    assert_eq!(result, Err(HistoryError::Unavailable));
    tokio::time::sleep(REQUEST_TIMEOUT).await;
    assert_eq!(lags(&metrics).last(), Some(&3), "{:?}", lags(&metrics));
}

/// Takes every partition from the member of `source`, as a rejoin after a restart of the broker does.
async fn drop_assignment(source: &GroupSource) {
    let session = source.session.as_ref().unwrap();
    bounded_test(session.consumer.unsubscribe()).await.unwrap();
}

/// A source that has read `records` records without a commit and whose member then holds no partition.
async fn idle_member(broker: &Broker) -> GroupSource {
    broker.produce(&["r0", "r1", "r2"]).await;
    let (mut source, _metrics) = source(broker);
    assert_eq!(poll_some(&mut source, 10).await, ["r0", "r1", "r2"]);
    drop_assignment(&source).await;
    source
}

async fn rejoining(source: &GroupSource) -> Option<u64> {
    let settings = Arc::clone(&source.connector.settings);
    let session = source.session.as_ref().unwrap();
    rejoining_lag(&session.consumer, &settings, &session.progress.known()).await
}

#[tokio::test(start_paused = true)]
async fn a_partition_that_the_group_never_committed_counts_from_the_log_start() {
    let broker = Broker::start();
    let source = idle_member(&broker).await;

    assert_eq!(rejoining(&source).await, Some(3));
}

#[tokio::test(start_paused = true)]
async fn a_session_that_has_seen_no_partition_has_no_lag_to_report() {
    let broker = Broker::start();
    let (mut source, _metrics) = source(&broker);
    source.session().await.unwrap();

    assert_eq!(rejoining(&source).await, None);
}

#[tokio::test(start_paused = true)]
async fn a_coordinator_that_does_not_answer_leaves_the_lag_unknown() {
    let broker = Broker::start();
    let source = idle_member(&broker).await;
    broker.fake.on(ApiKey::OffsetFetch, |_| Control::Silence);

    assert_eq!(rejoining(&source).await, None);
}

#[tokio::test(start_paused = true)]
async fn a_broker_that_does_not_report_the_end_offsets_leaves_the_lag_unknown() {
    let broker = Broker::start();
    let source = idle_member(&broker).await;
    broker.fake.on(ApiKey::ListOffsets, |_| Control::Silence);

    assert_eq!(rejoining(&source).await, None);
}

#[test]
fn the_known_partitions_are_the_ends_and_the_commits_once_each_in_order() {
    let known = progress(&[(2, 5), (0, 5)], &[(0, 1), (1, 1)], &[]);

    assert_eq!(known.known(), [0, 1, 2]);
    assert_eq!(Progress::default().known(), Vec::<PartitionId>::new());
}

#[tokio::test(start_paused = true)]
async fn the_session_timeout_of_the_source_is_the_one_it_is_given() {
    let broker = Broker::start();
    let timeout = SessionTimeout::new(Duration::from_secs(7)).unwrap();
    let (source, _metrics) = source(&broker);

    let source = source.with_session_timeout(timeout);

    assert_eq!(source.session_timeout, timeout);
}

#[tokio::test(start_paused = true)]
async fn an_empty_poll_while_the_group_is_rejoined_reports_the_lag_of_the_partitions_seen_before() {
    let broker = Broker::start();
    broker.produce(&["r0", "r1", "r2"]).await;
    let (mut source, metrics) = source(&broker);
    source.known = vec![0];
    broker.fake.on(ApiKey::JoinGroup, |_| {
        Control::Error(ErrorCode::RebalanceInProgress)
    });

    let polled = bounded_test(source.poll(10)).await;

    assert_eq!(polled, Ok(Vec::new()));
    assert_eq!(lags(&metrics), [3]);
}

#[tokio::test(start_paused = true)]
async fn the_partitions_that_a_session_saw_are_kept_for_the_next_one() {
    let broker = Broker::start();
    broker.produce(&["r0"]).await;
    let (mut source, _metrics) = source(&broker);
    assert_eq!(poll_some(&mut source, 10).await, ["r0"]);
    assert_eq!(source.known, [0]);

    source.discard();
    let _empty = bounded_test(source.poll(10)).await.unwrap();

    assert_eq!(source.known, [0]);
}

#[tokio::test(start_paused = true)]
async fn a_failed_round_keeps_the_last_known_lag_and_reports_no_zero() {
    let broker = Broker::start();
    broker.produce(&["r0", "r1", "r2"]).await;
    let (mut source, metrics) = source(&broker);
    assert_eq!(poll_some(&mut source, 10).await, ["r0", "r1", "r2"]);
    broker.fake.on(ApiKey::Fetch, |_| Control::Silence);
    broker.fake.on(ApiKey::ListOffsets, |_| Control::Silence);

    let (result, _) = poll_until_it_fails(&mut source).await;

    assert_eq!(result, Err(HistoryError::Unavailable));
    assert!(
        lags(&metrics).iter().all(|lag| *lag == 3),
        "{:?}",
        lags(&metrics)
    );
}

#[test]
fn a_known_lag_is_given_to_the_gauge_and_an_unknown_one_leaves_it_alone() {
    let metrics = RecordingHistoryMetrics::new();

    report(&metrics, None);
    report(&metrics, Some(4));
    report(&metrics, None);

    assert_eq!(metrics.calls(), [HistoryMetricCall::ConsumerLag(4)]);
}

fn progress(
    ends: &[(PartitionId, Offset)],
    committed: &[(PartitionId, Offset)],
    assigned: &[PartitionId],
) -> Progress {
    Progress {
        assigned: assigned.iter().copied().collect(),
        ends: ends.iter().copied().collect(),
        committed: committed.iter().copied().collect(),
        finished: BTreeMap::new(),
    }
}

#[test]
fn the_lag_of_the_progress_is_the_sum_over_the_assigned_partitions() {
    let known = progress(&[(0, 10), (1, 7)], &[(0, 4), (1, 7)], &[0, 1]);

    assert_eq!(known.behind(), Some(6));
}

#[test]
fn the_lag_of_the_progress_is_unknown_while_anything_assigned_is_unknown() {
    let none = Progress::default();
    let no_end = progress(&[(0, 10)], &[(0, 4), (1, 4)], &[0, 1]);
    let no_commit = progress(&[(0, 10), (1, 9)], &[(0, 4)], &[0, 1]);

    assert_eq!(none.behind(), None);
    assert_eq!(no_end.behind(), None);
    assert_eq!(no_commit.behind(), None);
}

#[test]
fn a_partition_that_is_no_longer_assigned_does_not_count() {
    let revoked = progress(&[(0, 10), (1, 50)], &[(0, 4), (1, 1)], &[0]);

    assert_eq!(revoked.behind(), Some(6));
}

#[test]
fn a_committed_offset_past_the_end_is_no_negative_lag() {
    let past = progress(&[(0, 3)], &[(0, 9)], &[0]);

    assert_eq!(past.behind(), Some(0));
}

#[test]
fn observing_takes_the_start_of_the_uncommitted_batch_before_the_position() {
    let mut progress = Progress::default();
    let uncommitted = BTreeMap::from([(0, Span { first: 2, next: 5 })]);

    progress.observe(
        [
            (0, Some(9), Some(5)),
            (1, Some(4), Some(4)),
            (2, None, None),
        ],
        &uncommitted,
    );

    assert_eq!(progress.assigned, BTreeSet::from([0, 1, 2]));
    assert_eq!(progress.ends, BTreeMap::from([(0, 9), (1, 4)]));
    assert_eq!(progress.committed, BTreeMap::from([(0, 2), (1, 4)]));
    assert_eq!(progress.behind(), None, "partition 2 is unknown");
}

#[test]
fn observing_keeps_the_last_end_when_a_fetch_brings_none() {
    let mut progress = Progress::default();
    progress.observe([(0, Some(9), Some(0))], &BTreeMap::new());

    progress.observe([(0, None, Some(3))], &BTreeMap::new());

    assert_eq!(progress.behind(), Some(6));
}

#[test]
fn a_commit_moves_the_committed_offsets() {
    let mut progress = progress(&[(0, 10)], &[(0, 4)], &[0]);

    progress.commit([(0, 8)]);

    assert_eq!(progress.behind(), Some(2));
}

#[tokio::test(start_paused = true)]
async fn a_commit_without_records_asks_the_broker_for_nothing() {
    let broker = Broker::start();
    let (mut source, _) = source(&broker);

    let before_any_poll = bounded_test(source.commit()).await;
    let nothing = bounded_test(source.poll(10)).await.unwrap();
    let after_an_empty_poll = bounded_test(source.commit()).await;

    assert_eq!(before_any_poll, Ok(()));
    assert_eq!(nothing, Vec::new());
    assert_eq!(after_an_empty_poll, Ok(()));
    assert_eq!(broker.fake.request_count(ApiKey::OffsetCommit), 0);
}

#[tokio::test(start_paused = true)]
async fn the_debug_output_names_the_group_and_hides_the_connection() {
    let broker = Broker::start();
    let (mut source, _) = source(&broker);
    let before = format!("{source:?}");

    let _empty = bounded_test(source.poll(10)).await.unwrap();
    let after = format!("{source:?}");

    assert_eq!(
        before,
        "GroupSource { group: ConsumerGroup(\"notification-history\"), batch_max: BatchMax(500), \
         session_timeout: SessionTimeout(10s), connected: false, .. }"
    );
    assert!(after.contains("connected: true"), "{after}");
}

// ---- the spans of the records -----------------------------------------------------------------

fn record(partition: PartitionId, offset: Offset) -> ConsumerRecord {
    ConsumerRecord::new(TOPIC, partition, offset, None, None)
}

#[test]
fn the_spans_hold_the_first_offset_and_the_offset_after_the_last_per_partition() {
    let records = [
        record(0, 5),
        record(1, 40),
        record(0, 6),
        record(1, 41),
        record(0, 7),
    ];

    let spans = spans(&records);

    assert_eq!(
        spans,
        BTreeMap::from([
            (0, Span { first: 5, next: 8 }),
            (
                1,
                Span {
                    first: 40,
                    next: 42
                }
            ),
        ])
    );
}

#[test]
fn no_records_have_no_spans_and_no_first_offsets() {
    assert_eq!(spans(&[]), BTreeMap::new());
    assert_eq!(first_offsets(&[]), Vec::new());
}

#[test]
fn the_first_offsets_are_the_smallest_offset_of_each_partition() {
    let records = [record(1, 9), record(0, 5), record(1, 8), record(0, 6)];

    assert_eq!(first_offsets(&records), [(0, 5), (1, 8)]);
}

// ---- failures ---------------------------------------------------------------------------------

/// The warnings of the adapter: the client logs too.
fn failures(recorder: &LogRecorder) -> Vec<test_support::log::LogLine> {
    recorder
        .lines()
        .into_iter()
        .filter(|line| line.target.starts_with("history_infrastructure"))
        .collect()
}

/// Polls until one fails, at most 30 times, and answers the failure and the time it took.
async fn poll_until_it_fails(source: &mut GroupSource) -> (Result<usize, HistoryError>, Duration) {
    let started = Instant::now();
    for _ in 0..30 {
        let result = bounded_test(source.poll(10))
            .await
            .map(|records| records.len());
        if result.is_err() {
            return (result, started.elapsed());
        }
    }
    panic!("the polls never failed");
}

#[tokio::test(start_paused = true)]
async fn a_broker_that_went_away_ends_the_polls_once_its_fetches_are_older_than_the_limits() {
    let (recorder, _guard) = LogRecorder::install();
    let broker = Broker::start();
    broker.produce(&["r0"]).await;
    let (mut source, _) = source(&broker);
    assert_eq!(poll_some(&mut source, 10).await, ["r0"]);
    bounded_test(source.commit()).await.unwrap();
    broker.fake.crash(0);

    let (result, elapsed) = poll_until_it_fails(&mut source).await;

    assert_eq!(result, Err(HistoryError::Unavailable));
    let silence = REQUEST_TIMEOUT.saturating_add(FETCH_WAIT);
    assert!(
        elapsed > silence && elapsed <= silence.saturating_add(FETCH_WAIT.saturating_mul(3)),
        "{elapsed:?}"
    );
    let lines = failures(&recorder);
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].message, "history kafka call failed");
    assert_eq!(lines[0].field("operation"), Some("poll"));
    assert_eq!(lines[0].field("reason"), Some("broker"));
}

#[tokio::test(start_paused = true)]
async fn after_the_broker_returns_the_next_poll_joins_again_and_the_uncommitted_batch_comes_again()
{
    let broker = Broker::start();
    broker.produce(&["r0", "r1"]).await;
    let (mut source, _) = source(&broker);
    assert_eq!(poll_some(&mut source, 10).await, ["r0", "r1"]);
    broker.fake.crash(0);
    let (failed, _) = poll_until_it_fails(&mut source).await;
    broker.fake.restart(0);

    let again = poll_some(&mut source, 10).await;

    assert_eq!(failed, Err(HistoryError::Unavailable));
    assert_eq!(again, ["r0", "r1"]);
}

#[tokio::test(start_paused = true)]
async fn a_broker_that_is_down_when_the_source_first_polls_is_unavailable_at_once() {
    let (recorder, _guard) = LogRecorder::install();
    let broker = Broker::start();
    broker.fake.crash(0);
    let (mut source, _) = source(&broker);
    let started = Instant::now();

    let result = bounded_test(source.poll(10)).await;

    assert_eq!(result, Err(HistoryError::Unavailable));
    assert!(started.elapsed() <= REQUEST_TIMEOUT);
    assert_eq!(failures(&recorder).len(), 1);
}

#[tokio::test(start_paused = true)]
async fn an_idle_topic_is_not_a_silent_broker() {
    let broker = Broker::start();
    let (mut source, _) = source(&broker);

    for _ in 0..20 {
        let records = bounded_test(source.poll(10)).await;
        assert_eq!(records, Ok(Vec::new()));
    }
}

#[test]
fn a_poll_is_answered_only_when_every_stale_partition_has_an_offset() {
    let answered = |partition| ((TOPIC.to_owned(), partition), Ok(0));
    let refused = |partition| {
        (
            (TOPIC.to_owned(), partition),
            Err(KrafkaError::illegal_state("lost")),
        )
    };
    let both: HashMap<_, _> = [answered(0), answered(1)].into();
    let one_refused: HashMap<_, _> = [answered(0), refused(1)].into();
    let one_missing: HashMap<_, _> = [answered(0)].into();

    assert!(every_partition_answered(&both, 2));
    assert!(!every_partition_answered(&one_refused, 2));
    assert!(!every_partition_answered(&one_missing, 2));
}

#[test]
fn the_request_for_offsets_asks_for_the_end_of_the_partitions() {
    // The protocol names the end of a partition by the timestamp -1, the start by -2.
    assert_eq!(LATEST, -1);
}

#[tokio::test(start_paused = true)]
async fn one_lost_leader_of_two_ends_the_polls_though_the_other_partition_answers() {
    let fake = FakeBroker::start_in_memory(2);
    assert!(fake.create_topic(TOPIC, 2));
    let broker = Broker {
        fake: Arc::new(fake),
    };
    let (mut source, _) = source(&broker);
    assert_eq!(bounded_test(source.poll(10)).await, Ok(Vec::new()));
    broker.fake.crash(1);

    let (result, _) = poll_until_it_fails(&mut source).await;

    assert_eq!(result, Err(HistoryError::Unavailable));
}

#[tokio::test(start_paused = true)]
async fn a_broker_that_never_answers_the_request_for_offsets_ends_the_polls() {
    let broker = Broker::start();
    let (mut source, _) = source(&broker);
    assert_eq!(bounded_test(source.poll(10)).await, Ok(Vec::new()));
    broker.fake.on(ApiKey::Fetch, |_| Control::Silence);
    broker.fake.on(ApiKey::ListOffsets, |_| Control::Silence);

    let (result, _) = poll_until_it_fails(&mut source).await;

    assert_eq!(result, Err(HistoryError::Unavailable));
}

#[tokio::test(start_paused = true)]
async fn an_idle_partition_whose_fetches_bring_no_watermark_is_not_a_silent_broker() {
    let broker = Broker::start();
    let (mut source, _) = source(&broker);
    assert_eq!(bounded_test(source.poll(10)).await, Ok(Vec::new()));
    broker.fake.on(ApiKey::Fetch, |_| Control::Silence);
    let started = Instant::now();
    let idle_for = REQUEST_TIMEOUT.saturating_add(FETCH_WAIT).saturating_mul(3);

    let mut failed = 0_usize;
    while started.elapsed() < idle_for {
        failed += usize::from(bounded_test(source.poll(10)).await.is_err());
    }

    assert_eq!(failed, 0);
}

#[tokio::test(start_paused = true)]
async fn a_commit_that_is_never_answered_fails_and_the_batch_comes_again() {
    let (recorder, _guard) = LogRecorder::install();
    let broker = Broker::start();
    broker.produce(&["r0", "r1"]).await;
    let (mut source, _) = source(&broker);
    assert_eq!(poll_some(&mut source, 10).await, ["r0", "r1"]);
    broker
        .fake
        .on_once(ApiKey::OffsetCommit, |_| Control::Silence);
    let started = Instant::now();

    let result = bounded_test(source.commit()).await;
    let elapsed = started.elapsed();
    let again = poll_some(&mut source, 10).await;

    assert_eq!(result, Err(HistoryError::Unavailable));
    assert_eq!(elapsed, REQUEST_TIMEOUT);
    let lines = failures(&recorder);
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].field("operation"), Some("commit"));
    assert_eq!(lines[0].field("reason"), Some("timeout"));
    assert_eq!(again, ["r0", "r1"]);
    assert_eq!(broker.fake.committed_offset(GROUP, TOPIC, 0), None);
}

#[tokio::test(start_paused = true)]
async fn a_failed_consumer_leaves_the_group_in_the_background() {
    let broker = Broker::start();
    broker.produce(&["r0"]).await;
    let (mut source, _) = source(&broker);
    assert_eq!(poll_some(&mut source, 10).await, ["r0"]);
    broker
        .fake
        .on_once(ApiKey::OffsetCommit, |_| Control::Silence);
    let _failed = bounded_test(source.commit()).await;

    tokio::time::sleep(Duration::from_secs(10)).await;

    assert_eq!(broker.fake.leave_group_members().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn credentials_the_broker_refuses_are_named_without_the_password() {
    let (recorder, _guard) = LogRecorder::install();
    let broker = Broker::start();
    broker.fake.require_sasl_plain("reader", "another-pass");
    let security = KafkaSecurity::SaslPlaintext(credentials(SaslMechanism::Plain));
    let connector = broker.connector_with(settings(security));
    let mut source = GroupSource::on(
        connector,
        group(),
        BatchMax::default(),
        Arc::new(RecordingHistoryMetrics::new()),
    );

    let result = bounded_test(source.poll(10)).await;

    assert_eq!(result, Err(HistoryError::Unavailable));
    let lines = failures(&recorder);
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].field("reason"), Some("credentials"));
    assert!(!format!("{lines:?}").contains(PASSWORD));
    assert!(!format!("{source:?}").contains(PASSWORD));
    drop(source);
}

#[tokio::test(start_paused = true)]
async fn the_credentials_of_the_settings_log_in_to_a_broker_that_asks_for_them() {
    let broker = Broker::start();
    broker.fake.require_sasl_plain("reader", PASSWORD);
    let security = KafkaSecurity::SaslPlaintext(credentials(SaslMechanism::Plain));
    let mut source = GroupSource::on(
        broker.connector_with(settings(security)),
        group(),
        BatchMax::default(),
        Arc::new(RecordingHistoryMetrics::new()),
    );

    let records = bounded_test(source.poll(10)).await;

    assert_eq!(records, Ok(Vec::new()));
    drop(source);
}

#[tokio::test(start_paused = true)]
async fn a_source_that_is_dropped_leaves_the_group_and_one_that_never_connected_has_nothing_to_leave()
 {
    let broker = Broker::start();
    let (never_connected, _) = source(&broker);
    let (mut connected, _) = source(&broker);
    let _empty = bounded_test(connected.poll(10)).await.unwrap();

    leave(never_connected).await;
    let before = broker.fake.leave_group_members().len();
    leave(connected).await;

    assert_eq!(before, 0);
    assert_eq!(broker.fake.leave_group_members().len(), 1);
}

#[test]
fn a_source_that_is_dropped_outside_a_runtime_is_just_dropped() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    let broker = runtime.block_on(async { Broker::start() });
    let (mut source, _) = source(&broker);
    runtime.block_on(async { bounded_test(source.poll(10)).await.unwrap() });

    drop(source);

    assert_eq!(broker.fake.leave_group_members().len(), 0);
    drop(runtime);
}

#[tokio::test(start_paused = true)]
async fn a_commit_the_broker_refuses_is_a_broker_failure_and_the_batch_comes_again() {
    let (recorder, _guard) = LogRecorder::install();
    let broker = Broker::start();
    broker.produce(&["r0", "r1"]).await;
    let (mut source, _) = source(&broker);
    assert_eq!(poll_some(&mut source, 10).await, ["r0", "r1"]);
    broker.fake.on_once(ApiKey::OffsetCommit, |_| {
        Control::Error(ErrorCode::UnknownMemberId)
    });

    let result = bounded_test(source.commit()).await;
    let again = poll_some(&mut source, 10).await;

    assert_eq!(result, Err(HistoryError::Unavailable));
    let lines = failures(&recorder);
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].field("operation"), Some("commit"));
    assert_eq!(lines[0].field("reason"), Some("broker"));
    assert_eq!(again, ["r0", "r1"]);
    assert_eq!(broker.fake.committed_offset(GROUP, TOPIC, 0), None);
}

#[tokio::test(start_paused = true)]
async fn a_gap_between_polls_longer_than_the_limits_does_not_fail_the_next_poll() {
    let broker = Broker::start();
    broker.produce(&["r0", "r1"]).await;
    let (mut source, _) = source(&broker);
    assert_eq!(poll_some(&mut source, 1).await, ["r0"]);
    bounded_test(source.commit()).await.unwrap();
    let gap = REQUEST_TIMEOUT.saturating_add(FETCH_WAIT).saturating_mul(3);
    tokio::time::sleep(gap).await;

    let after = poll_some(&mut source, 10).await;
    bounded_test(source.commit()).await.unwrap();
    tokio::time::sleep(gap).await;
    let idle = bounded_test(source.poll(10)).await;

    assert_eq!(after, ["r1"]);
    assert_eq!(idle, Ok(Vec::new()));
}

#[tokio::test(start_paused = true)]
async fn an_invalid_generation_at_the_commit_delivers_the_batch_again() {
    let broker = Broker::start();
    broker.produce(&["r0", "r1", "r2"]).await;
    let (mut source, _) = source(&broker);
    assert_eq!(poll_some(&mut source, 2).await, ["r0", "r1"]);
    broker.fake.on_once(ApiKey::OffsetCommit, |_| {
        Control::Error(ErrorCode::IllegalGeneration)
    });

    let refused = bounded_test(source.commit()).await;
    let committed_after_refusal = broker.fake.committed_offset(GROUP, TOPIC, 0);
    let again = poll_some(&mut source, 2).await;
    bounded_test(source.commit()).await.unwrap();
    let next = poll_some(&mut source, 2).await;

    assert_eq!(refused, Err(HistoryError::Unavailable));
    assert_eq!(committed_after_refusal, None);
    assert_eq!(again, ["r0", "r1"]);
    assert_eq!(broker.fake.committed_offset(GROUP, TOPIC, 0), Some(2));
    assert_eq!(next, ["r2"]);
}

#[tokio::test(start_paused = true)]
async fn a_rebalance_at_the_commit_is_retried_by_the_client_and_nothing_is_lost_or_skipped() {
    let broker = Broker::start();
    broker.produce(&["r0", "r1", "r2"]).await;
    let (mut source, _) = source(&broker);
    assert_eq!(poll_some(&mut source, 2).await, ["r0", "r1"]);
    broker.fake.on_once(ApiKey::OffsetCommit, |_| {
        Control::Error(ErrorCode::RebalanceInProgress)
    });

    let retried = bounded_test(source.commit()).await;
    let next = poll_some(&mut source, 2).await;

    assert_eq!(retried, Ok(()));
    assert_eq!(broker.fake.committed_offset(GROUP, TOPIC, 0), Some(2));
    assert_eq!(next, ["r2"]);
}

#[tokio::test(start_paused = true)]
async fn a_first_poll_whose_steps_each_fit_their_limit_but_not_together_ends_at_the_one_deadline() {
    let (recorder, _guard) = LogRecorder::install();
    let broker = Broker::start();
    broker.fake.on(ApiKey::Metadata, |_| {
        Control::Delay(Duration::from_millis(1900))
    });
    broker.fake.on(ApiKey::Fetch, |_| {
        Control::Delay(Duration::from_millis(2900))
    });
    let (mut source, _) = source(&broker);
    let started = Instant::now();

    let result = bounded_test(source.poll(10)).await;

    eprintln!(
        "DBG {result:?} {:?} {:?}",
        started.elapsed(),
        failures(&recorder)
    );
}

#[test]
fn every_stale_partition_with_a_watermark_is_asked_not_only_one() {
    let lag = [
        (3, true, true),
        (0, true, true),
        (2, true, true),
        (1, true, false),
    ];

    assert_eq!(stale_partitions(lag), vec![0, 2, 3]);
}

#[test]
fn a_partition_that_is_not_stale_or_has_no_watermark_is_not_asked() {
    let lag = [(0, false, true), (1, true, false), (2, false, false)];

    assert_eq!(stale_partitions(lag), Vec::<PartitionId>::new());
}

#[test]
fn no_assigned_partition_asks_for_no_offset() {
    assert_eq!(stale_partitions([]), Vec::<PartitionId>::new());
}
