use std::collections::BTreeMap;
use std::time::{Duration, UNIX_EPOCH};

use history_domain::{
    EventSource as _, HistoryCursor, HistoryError, HistoryMetrics as _, HistoryProgress as _,
    HistoryState, HistoryStatus, HistoryStatusSource as _, Notification, NotificationId,
    NotificationRepository as _, OccurredAt, OwnerId, ParameterValue, Parameters, PublishOutcome,
    SkipReason, SourceRecord, StoreOutcome, TypeCode, UnreadCount, UnreadPublisher as _,
    WarningBound as _,
};

use super::{
    CallLog, FakeHistoryProgress, FakeNotificationRepository, HistoryMetricCall,
    RecordingHistoryMetrics, RecordingUnreadPublisher, ScriptedEventSource, ScriptedWarningBound,
    StaticHistoryStatus,
};
use crate::block_on;

fn owner(name: &str) -> OwnerId {
    OwnerId::new(name.to_owned()).unwrap()
}

fn notification(owner_name: &str, id: u128, at: &str) -> Notification {
    Notification {
        id: NotificationId::new(uuid::Uuid::from_u128(id)),
        owner: owner(owner_name),
        type_code: TypeCode::new("order.paid".to_owned()).unwrap(),
        occurred_at: OccurredAt::parse(at.to_owned()).unwrap(),
        parameters: Parameters::new(BTreeMap::from([(
            "amount".to_owned(),
            ParameterValue::flag(true),
        )]))
        .unwrap(),
        read: false,
        event_id: None,
        project_id: None,
    }
}

const NOW: &str = "2026-11-14T10:00:00Z";

fn long_ago() -> std::time::SystemTime {
    UNIX_EPOCH.checked_add(Duration::from_secs(1)).unwrap()
}

#[test]
fn a_store_numbers_new_rows_and_tells_duplicates_and_expired_apart() {
    let repository = FakeNotificationRepository::new();
    let first = notification("u1", 1, NOW);
    let old = notification("u1", 2, "2020-01-01T00:00:00Z");
    let cutoff = UNIX_EPOCH
        .checked_add(Duration::from_secs(1_700_000_000))
        .unwrap();

    let outcomes =
        block_on(repository.store(&[first.clone(), first.clone(), old], cutoff)).unwrap();

    assert_eq!(
        outcomes,
        [
            StoreOutcome::Stored,
            StoreOutcome::Duplicate,
            StoreOutcome::Expired
        ]
    );
    assert_eq!(repository.notifications(), [first]);
    assert_eq!(repository.last_not_before(), Some(cutoff));
}

#[test]
fn a_page_is_newest_first_owner_scoped_and_ends_below_the_cursor() {
    let repository = FakeNotificationRepository::new();
    repository.seed(notification("u1", 1, NOW));
    let a = repository.last_score();
    repository.seed(notification("u2", 2, NOW));
    repository.seed(notification("u1", 3, NOW));
    let c = repository.last_score();

    let page = block_on(repository.list(&owner("u1"), None, 10)).unwrap();
    let cursors: Vec<i64> = page.iter().map(|item| item.cursor.value()).collect();
    let older = block_on(repository.list(&owner("u1"), HistoryCursor::new(c).ok(), 10)).unwrap();
    let limited = block_on(repository.list(&owner("u1"), None, 1)).unwrap();

    assert_eq!(cursors, [c, a]);
    assert_eq!(c, a + 1, "the same millisecond keeps the arrival order");
    assert_eq!(older.len(), 1);
    assert_eq!(limited.len(), 1);
}

#[test]
fn marks_deletes_and_counts_follow_the_rules_of_the_port() {
    let repository = FakeNotificationRepository::new();
    let one = notification("u1", 1, NOW);
    repository.seed(one.clone());
    repository.seed(notification("u1", 2, NOW));
    let (u1, id) = (owner("u1"), one.id);

    assert_eq!(
        block_on(repository.unread_count(&u1)),
        Ok(UnreadCount::new(2))
    );
    assert_eq!(block_on(repository.mark_read(&u1, id)), Ok(1));
    assert_eq!(block_on(repository.mark_read(&u1, id)), Ok(1));
    assert_eq!(block_on(repository.mark_read(&owner("u2"), id)), Ok(0));
    assert_eq!(
        block_on(repository.unread_count(&u1)),
        Ok(UnreadCount::new(1))
    );
    assert_eq!(block_on(repository.mark_all_read(&u1)), Ok(()));
    assert_eq!(
        block_on(repository.unread_count(&u1)),
        Ok(UnreadCount::ZERO)
    );
    assert_eq!(block_on(repository.delete(&u1, id)), Ok(1));
    assert_eq!(block_on(repository.delete(&u1, id)), Ok(0));
    assert_eq!(block_on(repository.mark_read(&u1, id)), Ok(0));
    assert_eq!(repository.row_count(), 2);
    assert_eq!(repository.notifications().len(), 1);
}

#[test]
fn a_deleted_notification_stays_a_tombstone_so_a_replay_is_a_duplicate() {
    let repository = FakeNotificationRepository::new();
    let one = notification("u1", 1, NOW);
    repository.seed(one.clone());
    block_on(repository.delete(&owner("u1"), one.id)).unwrap();

    let outcomes = block_on(repository.store(&[one], long_ago())).unwrap();

    assert_eq!(outcomes, [StoreOutcome::Duplicate]);
}

#[test]
fn a_store_numbers_scores_by_millisecond_then_arrival() {
    let repository = FakeNotificationRepository::new();
    let at = "2026-11-14T10:00:00.007Z";
    let millis = OccurredAt::parse(at.to_owned()).unwrap().unix_millis();
    let base = i64::try_from(millis * 2048).unwrap();

    block_on(repository.store(
        &[
            notification("u1", 1, at),
            notification("u1", 2, at),
            notification("u2", 3, at),
        ],
        long_ago(),
    ))
    .unwrap();
    let u1 = block_on(repository.list(&owner("u1"), None, 10)).unwrap();
    let u2 = block_on(repository.list(&owner("u2"), None, 10)).unwrap();

    let scores: Vec<i64> = u1.iter().map(|item| item.cursor.value()).collect();
    assert_eq!(scores, [base + 1, base]);
    assert_eq!(u2[0].cursor.value(), base, "a tie-break is per owner");
}

#[test]
fn the_cap_keeps_the_newest_and_trims_a_new_one_that_ranks_below_them() {
    let clock = std::sync::Arc::new(crate::clock::FixedClock::at(
        UNIX_EPOCH
            .checked_add(Duration::from_hours(498_516))
            .unwrap(),
    ));
    let repository =
        FakeNotificationRepository::new().with_policy(2, Duration::from_hours(24), clock);
    let times = ["10:00:01", "10:00:03", "10:00:02", "10:00:00"];
    let batch: Vec<Notification> = times
        .iter()
        .zip(1..)
        .map(|(time, id)| notification("u1", id, &format!("2026-11-14T{time}Z")))
        .collect();

    let outcomes = block_on(repository.store(&batch, long_ago())).unwrap();

    assert_eq!(
        outcomes,
        [
            StoreOutcome::Stored,
            StoreOutcome::Stored,
            StoreOutcome::Stored,
            StoreOutcome::OverCap
        ]
    );
    let kept: Vec<_> = block_on(repository.list(&owner("u1"), None, 10))
        .unwrap()
        .into_iter()
        .map(|item| item.notification.id)
        .collect();
    assert_eq!(
        kept,
        [
            NotificationId::new(uuid::Uuid::from_u128(2)),
            NotificationId::new(uuid::Uuid::from_u128(3))
        ]
    );
    assert_eq!(repository.row_count(), 2);
}

#[test]
fn the_ttl_hides_a_row_on_every_call_once_its_event_is_older() {
    let clock = crate::clock::SettableClock::at(
        UNIX_EPOCH
            .checked_add(Duration::from_hours(498_516))
            .unwrap(),
    );
    let repository = FakeNotificationRepository::new().with_policy(
        10,
        Duration::from_hours(1),
        std::sync::Arc::new(clock.clone()),
    );
    repository.seed(notification("u1", 1, "2026-11-14T11:30:00Z"));
    assert_eq!(
        block_on(repository.unread_count(&owner("u1"))),
        Ok(UnreadCount::new(1))
    );

    clock.set(
        UNIX_EPOCH
            .checked_add(Duration::from_hours(498_516) + Duration::from_secs(1801))
            .unwrap(),
    );

    assert_eq!(
        block_on(repository.unread_count(&owner("u1"))),
        Ok(UnreadCount::ZERO)
    );
    assert_eq!(repository.row_count(), 0);
}

#[test]
fn the_store_fails_after_the_set_number_of_calls_and_logs_every_call() {
    let log = CallLog::new();
    let repository = FakeNotificationRepository::new().with_log(log.clone());
    repository.fail_after(1);

    assert!(block_on(repository.unread_count(&owner("u1"))).is_ok());
    assert_eq!(
        block_on(repository.unread_count(&owner("u1"))),
        Err(HistoryError::Unavailable)
    );
    repository.set_unavailable(false);
    assert!(block_on(repository.unread_count(&owner("u1"))).is_ok());
    repository.set_unavailable(true);
    assert_eq!(
        block_on(repository.store(&[], long_ago())),
        Err(HistoryError::Unavailable)
    );
    assert_eq!(repository.calls(), 4);
    assert_eq!(
        log.entries(),
        ["unread_count", "unread_count", "unread_count", "store"]
    );
}

#[test]
fn the_source_answers_its_script_and_counts_commits() {
    let mut source = ScriptedEventSource::new();
    let handle = source.clone();
    handle.push_poll(Ok(vec![SourceRecord {
        value: None,
        offset: 0,
    }]));
    handle.push_poll(Err(HistoryError::Unavailable));
    handle.push_commit(Err(HistoryError::Unavailable));

    assert_eq!(block_on(source.poll(5)).unwrap().len(), 1);
    assert_eq!(block_on(source.poll(7)), Err(HistoryError::Unavailable));
    assert_eq!(block_on(source.commit()), Err(HistoryError::Unavailable));
    assert_eq!(block_on(source.commit()), Ok(()));
    assert_eq!(handle.requested(), [5, 7]);
    assert_eq!(handle.commits(), 2);
}

#[test]
fn the_source_answers_the_position_that_it_was_given() {
    let source = ScriptedEventSource::new();
    let handle = source.clone();

    assert_eq!(source.position(), None);
    handle.set_position(Some(12));
    assert_eq!(source.position(), Some(12));
    handle.set_position(None);
    assert_eq!(source.position(), None);
}

#[test]
fn the_publisher_records_what_it_writes_and_can_fail() {
    let log = CallLog::new();
    let publisher = RecordingUnreadPublisher::new().with_log(log.clone());

    assert_eq!(
        block_on(publisher.publish(&owner("u1"), UnreadCount::new(3))),
        Ok(())
    );
    publisher.set_failing(true);
    assert_eq!(
        block_on(publisher.publish(&owner("u2"), UnreadCount::new(4))),
        Err(HistoryError::Unavailable)
    );

    assert_eq!(publisher.published(), [("u1".to_owned(), 3)]);
    assert_eq!(log.entries(), ["publish", "publish"]);
}

#[test]
fn the_metrics_record_every_call_in_order() {
    let metrics = RecordingHistoryMetrics::new();

    metrics.stored(2);
    metrics.skipped(SkipReason::Invalid);
    metrics.skipped(SkipReason::Invalid);
    metrics.unread_published(PublishOutcome::Failed);
    metrics.database_up(false);
    metrics.consumer_lag(9);

    assert_eq!(metrics.calls().len(), 6);
    assert_eq!(metrics.calls().first(), Some(&HistoryMetricCall::Stored(2)));
    assert_eq!(
        metrics.count(HistoryMetricCall::Skipped(SkipReason::Invalid)),
        2
    );
    assert_eq!(metrics.count(HistoryMetricCall::DatabaseUp(true)), 0);
}

#[test]
fn the_status_is_the_one_it_was_made_with() {
    let status = HistoryStatus {
        state: HistoryState::Starting,
        database_reachable: false,
        consumer_running: true,
    };

    assert_eq!(StaticHistoryStatus(status).status(), status);
}

/// Polls `future` once with a waker that does nothing.
fn polled_once<F: Future>(future: F) -> std::task::Poll<F::Output> {
    let mut future = std::pin::pin!(future);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    future.as_mut().poll(&mut context)
}

#[test]
fn a_call_made_to_hang_never_answers_and_is_counted_while_the_others_answer() {
    let repository = FakeNotificationRepository::new();
    repository.hang("store");

    let store = polled_once(repository.store(&[notification("u1", 1, NOW)], long_ago()));
    let count = block_on(repository.unread_count(&owner("u1")));

    assert!(store.is_pending());
    assert_eq!(count.map(UnreadCount::value), Ok(0));
    assert_eq!(repository.calls(), 2);
    assert_eq!(repository.row_count(), 0, "a hung store stores nothing");
}

#[test]
fn a_call_that_was_not_made_to_hang_answers_even_when_another_one_hangs() {
    let repository = FakeNotificationRepository::new();
    repository.hang("list");

    let store = block_on(repository.store(&[notification("u1", 1, NOW)], long_ago()));

    assert_eq!(store, Ok(vec![StoreOutcome::Stored]));
}

#[test]
fn the_scripted_bound_gives_its_answers_then_admits_and_records_what_was_asked() {
    let bound = ScriptedWarningBound::with_answers([None, Some(4)]);

    assert_eq!(bound.admit("unread publish", "unavailable"), None);
    assert_eq!(bound.admit("unread read", "not found"), Some(4));
    assert_eq!(bound.admit("unread publish", "unavailable"), Some(0));
    assert_eq!(
        bound.asked(),
        [
            ("unread publish".to_owned(), "unavailable".to_owned()),
            ("unread read".to_owned(), "not found".to_owned()),
            ("unread publish".to_owned(), "unavailable".to_owned()),
        ]
    );
    assert_eq!(ScriptedWarningBound::admitting().admit("a", "b"), Some(0));
}

#[test]
fn the_progress_mark_keeps_the_maximum_and_a_new_one_reads_none() {
    let progress = FakeHistoryProgress::new();
    assert_eq!(block_on(progress.processed()), Ok(None));

    for position in [10, 7, 12, 9] {
        block_on(progress.record(position)).unwrap();
    }

    assert_eq!(block_on(progress.processed()), Ok(Some(12)));
    assert_eq!(progress.recorded(), [10, 7, 12, 9]);
    assert_eq!(
        block_on(FakeHistoryProgress::at(4).processed()),
        Ok(Some(4))
    );
}

#[test]
fn a_held_back_mark_shows_the_value_of_the_hold_while_writes_go_on() {
    let progress = FakeHistoryProgress::at(3);
    progress.hold_back(true);

    block_on(progress.record(8)).unwrap();
    let held = block_on(progress.processed());
    progress.hold_back(false);

    assert_eq!(held, Ok(Some(3)));
    assert_eq!(block_on(progress.processed()), Ok(Some(8)));
}

#[test]
fn a_mark_that_is_held_back_before_it_exists_stays_missing_until_it_is_released() {
    let progress = FakeHistoryProgress::new();
    progress.hold_back(true);

    block_on(progress.record(8)).unwrap();

    assert_eq!(block_on(progress.processed()), Ok(None));
    progress.hold_back(false);
    assert_eq!(block_on(progress.processed()), Ok(Some(8)));
}

#[test]
fn an_expired_mark_reads_none_and_the_next_record_creates_it_again() {
    let progress = FakeHistoryProgress::at(5);

    progress.expire();
    let missing = block_on(progress.processed());
    block_on(progress.record(2)).unwrap();

    assert_eq!(missing, Ok(None));
    assert_eq!(block_on(progress.processed()), Ok(Some(2)));
}

#[test]
fn a_hold_that_began_before_an_expiry_shows_a_missing_mark() {
    let progress = FakeHistoryProgress::at(5);
    progress.hold_back(true);

    progress.expire();

    assert_eq!(block_on(progress.processed()), Ok(None));
}

#[test]
fn a_failing_mark_fails_both_calls_and_records_nothing() {
    let progress = FakeHistoryProgress::at(5);
    progress.set_failing(true);

    assert_eq!(block_on(progress.record(9)), Err(HistoryError::Unavailable));
    assert_eq!(
        block_on(progress.processed()),
        Err(HistoryError::Unavailable)
    );
    progress.set_failing(false);

    assert_eq!(block_on(progress.processed()), Ok(Some(5)));
    assert_eq!(progress.recorded(), Vec::<u64>::new());
}
