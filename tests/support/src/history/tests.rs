use std::collections::BTreeMap;
use std::time::{Duration, UNIX_EPOCH};

use history_domain::{
    EventSource as _, HistoryCursor, HistoryError, HistoryMetrics as _, HistoryState,
    HistoryStatus, HistoryStatusSource as _, Notification, NotificationId,
    NotificationRepository as _, OccurredAt, OwnerId, ParameterValue, Parameters, PublishOutcome,
    SkipReason, SourceRecord, StoreOutcome, TypeCode, UnreadCount, UnreadPublisher as _,
};

use super::{
    CallLog, FakeNotificationRepository, HistoryMetricCall, RecordingHistoryMetrics,
    RecordingUnreadPublisher, ScriptedEventSource, StaticHistoryStatus,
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
    let a = repository.last_sequence();
    repository.seed(notification("u2", 2, NOW));
    repository.seed(notification("u1", 3, NOW));
    let c = repository.last_sequence();

    let page = block_on(repository.list(&owner("u1"), None, 10)).unwrap();
    let cursors: Vec<i64> = page.iter().map(|item| item.cursor.value()).collect();
    let older = block_on(repository.list(&owner("u1"), HistoryCursor::new(c).ok(), 10)).unwrap();
    let limited = block_on(repository.list(&owner("u1"), None, 1)).unwrap();

    assert_eq!(cursors, [c, a]);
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
fn the_sweep_removes_expired_rows_in_batches() {
    let repository = FakeNotificationRepository::new();
    for id in 1..=3 {
        repository.seed(notification("u1", id, "2020-01-01T00:00:00Z"));
    }
    repository.seed(notification("u1", 9, NOW));
    let cutoff = UNIX_EPOCH
        .checked_add(Duration::from_secs(1_700_000_000))
        .unwrap();

    assert_eq!(block_on(repository.delete_expired(cutoff, 2)), Ok(2));
    assert_eq!(block_on(repository.delete_expired(cutoff, 2)), Ok(1));
    assert_eq!(block_on(repository.delete_expired(cutoff, 2)), Ok(0));
    assert_eq!(repository.row_count(), 1);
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
    handle.push_poll(Ok(vec![SourceRecord { value: None }]));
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
    metrics.swept(5);
    metrics.unread_published(PublishOutcome::Failed);
    metrics.database_up(false);
    metrics.consumer_lag(9);

    assert_eq!(metrics.calls().len(), 7);
    assert_eq!(metrics.calls().first(), Some(&HistoryMetricCall::Stored(2)));
    assert_eq!(
        metrics.count(HistoryMetricCall::Skipped(SkipReason::Invalid)),
        2
    );
    assert_eq!(metrics.count(HistoryMetricCall::Swept(5)), 1);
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
    repository.hang("delete_expired");

    let store = polled_once(repository.store(&[notification("u1", 1, NOW)], long_ago()));
    let sweep = polled_once(repository.delete_expired(long_ago(), 10));
    let count = block_on(repository.unread_count(&owner("u1")));

    assert!(store.is_pending());
    assert!(sweep.is_pending());
    assert_eq!(count.map(UnreadCount::value), Ok(0));
    assert_eq!(repository.calls(), 3);
    assert_eq!(repository.row_count(), 0, "a hung store stores nothing");
}

#[test]
fn a_call_that_was_not_made_to_hang_answers_even_when_another_one_hangs() {
    let repository = FakeNotificationRepository::new();
    repository.hang("delete_expired");

    let store = block_on(repository.store(&[notification("u1", 1, NOW)], long_ago()));

    assert_eq!(store, Ok(vec![StoreOutcome::Stored]));
}

#[test]
fn a_store_rejects_the_notifications_of_the_rejected_owner_only() {
    let repository = FakeNotificationRepository::new();
    repository.reject_owner(owner("u2"));

    let outcomes = block_on(
        repository.store(
            &[
                notification("u1", 1, NOW),
                notification("u2", 2, NOW),
                notification("u2", 3, "2020-01-01T00:00:00Z"),
            ],
            UNIX_EPOCH
                .checked_add(Duration::from_secs(1_700_000_000))
                .unwrap(),
        ),
    )
    .unwrap();

    assert_eq!(
        outcomes,
        [
            StoreOutcome::Stored,
            StoreOutcome::Rejected,
            StoreOutcome::Expired
        ]
    );
    assert_eq!(repository.row_count(), 1);
}
