use std::collections::BTreeMap;
use std::time::{Duration, UNIX_EPOCH};

use history_domain::{
    CatchUpOutcome, CatchUpPage, CatchUpQuery, CatchUpStart, Digest, Epoch, EventSource as _,
    HistoryCursor, HistoryError, HistoryMetrics as _, HistoryProgress as _, HistoryState,
    HistoryStatus, HistoryStatusSource as _, Notification, NotificationId,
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

    let page = block_on(repository.list(&owner("u1"), None, 10))
        .unwrap()
        .items;
    let cursors: Vec<i64> = page.iter().map(|item| item.cursor.value()).collect();
    let older = block_on(repository.list(&owner("u1"), HistoryCursor::new(c).ok(), 10))
        .unwrap()
        .items;
    let limited = block_on(repository.list(&owner("u1"), None, 1))
        .unwrap()
        .items;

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
    let u1 = block_on(repository.list(&owner("u1"), None, 10))
        .unwrap()
        .items;
    let u2 = block_on(repository.list(&owner("u2"), None, 10))
        .unwrap()
        .items;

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
        .items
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

// ---- the catch-up -------------------------------------------------------------------------------

fn keyed(owner_name: &str, id: u128, at: &str, key: u64, project: Option<&str>) -> Notification {
    let mut item = notification(owner_name, id, at);
    item.event_id = Some(key).filter(|key| *key > 0);
    item.project_id = project.map(owner);
    item
}

fn q(
    start: Option<CatchUpStart>,
    since: Option<OccurredAt>,
    limit: u32,
    ensure_epoch: bool,
) -> CatchUpQuery {
    CatchUpQuery {
        start,
        since,
        limit,
        ensure_epoch,
    }
}

fn page_of(outcome: Result<CatchUpOutcome, HistoryError>) -> CatchUpPage {
    match outcome.unwrap() {
        CatchUpOutcome::Page(page) => page,
        CatchUpOutcome::CursorUnknown => panic!("a page was expected"),
    }
}

fn keys(page: &CatchUpPage) -> Vec<Option<u64>> {
    page.items.iter().map(|item| item.key).collect()
}

fn cursor(epoch: Epoch, key: u64) -> CatchUpStart {
    CatchUpStart::parse(&format!("n1.{epoch}.{key}")).unwrap()
}

fn clocked(cap: usize, hours: u64) -> (FakeNotificationRepository, crate::clock::SettableClock) {
    let clock = crate::clock::SettableClock::at(
        UNIX_EPOCH
            .checked_add(Duration::from_hours(498_516))
            .unwrap(),
    );
    let repository = FakeNotificationRepository::new().with_policy(
        cap,
        Duration::from_hours(hours),
        std::sync::Arc::new(clock.clone()),
    );
    (repository, clock)
}

#[test]
fn a_scripted_catch_up_answers_once_in_order_and_every_query_is_recorded() {
    let repository = FakeNotificationRepository::new();
    repository.script_catch_up(CatchUpOutcome::CursorUnknown);
    repository.script_catch_up(CatchUpOutcome::CursorUnknown);

    let scripted = [
        block_on(repository.catch_up(&owner("u1"), q(None, None, 3, false))).unwrap(),
        block_on(repository.catch_up(&owner("u1"), q(Some(CatchUpStart::Origin), None, 4, true)))
            .unwrap(),
    ];
    let by_rules = block_on(repository.catch_up(&owner("u1"), q(None, None, 5, false))).unwrap();

    assert_eq!(
        scripted,
        [CatchUpOutcome::CursorUnknown, CatchUpOutcome::CursorUnknown]
    );
    assert!(matches!(by_rules, CatchUpOutcome::Page(_)));
    assert_eq!(
        repository.catch_up_queries(),
        [
            q(None, None, 3, false),
            q(Some(CatchUpStart::Origin), None, 4, true),
            q(None, None, 5, false),
        ]
    );
}

#[test]
fn a_catch_up_walks_the_live_keys_oldest_first_in_pages() {
    let repository = FakeNotificationRepository::new();
    let batch: Vec<Notification> = (1..=20)
        .map(|n| keyed("u1", u128::from(n), NOW, n * 10, (n == 3).then_some("p1")))
        .collect();
    block_on(repository.store(&batch, long_ago())).unwrap();
    block_on(repository.delete(&owner("u1"), NotificationId::new(uuid::Uuid::from_u128(2))))
        .unwrap();
    let mut seen = Vec::new();
    let mut start = Some(CatchUpStart::Origin);
    let mut pages = 0;
    loop {
        let page = page_of(block_on(
            repository.catch_up(&owner("u1"), q(start, None, 7, false)),
        ));
        pages += 1;
        seen.extend(keys(&page).into_iter().flatten());
        if !page.more {
            break;
        }
        let epoch = page.epoch.unwrap();
        start = Some(cursor(epoch, *seen.last().unwrap()));
        assert_eq!(page.items.len(), 7);
    }

    let expected: Vec<u64> = (1..=20).filter(|n| *n != 2).map(|n| n * 10).collect();
    assert_eq!(seen, expected);
    assert_eq!(pages, 3);
    let first = page_of(block_on(
        repository.catch_up(&owner("u1"), q(None, None, 100, false)),
    ));
    let second = &first.items[1];
    assert_eq!(second.project_id, Some(owner("p1")));
    assert_eq!(second.stored.notification.id.as_uuid().as_u128(), 3);
    assert_eq!(first.items[0].project_id, None);
    assert!(!first.more);
    assert!(!first.retention_gap);
}

#[test]
fn a_notification_without_a_key_is_listed_only_without_a_start_and_sets_the_gap() {
    let repository = FakeNotificationRepository::new();
    let user = owner("u1");
    let batch = [
        keyed("u1", 1, NOW, 0, None),
        keyed("u1", 2, NOW, 5, None),
        keyed("u1", 3, NOW, 0, None),
    ];
    block_on(repository.store(&batch, long_ago())).unwrap();

    let none = page_of(block_on(
        repository.catch_up(&user, q(None, None, 10, false)),
    ));
    let origin = page_of(block_on(
        repository.catch_up(&user, q(Some(CatchUpStart::Origin), None, 10, false)),
    ));
    let after = page_of(block_on(repository.catch_up(
        &user,
        q(Some(cursor(origin.epoch.unwrap(), 4)), None, 10, false),
    )));

    assert_eq!(keys(&none), [None, None, Some(5)]);
    assert_eq!(keys(&origin), [Some(5)]);
    assert_eq!(keys(&after), [Some(5)]);
    assert!(none.retention_gap && origin.retention_gap && after.retention_gap);
    for id in [1, 3] {
        block_on(repository.delete(&user, NotificationId::new(uuid::Uuid::from_u128(id)))).unwrap();
    }
    let healed = page_of(block_on(
        repository.catch_up(&user, q(Some(CatchUpStart::Origin), None, 10, false)),
    ));
    assert!(!healed.retention_gap);
}

#[test]
fn a_cursor_of_another_owner_a_forged_one_and_an_old_epoch_are_unknown() {
    let repository = FakeNotificationRepository::new();
    block_on(repository.store(
        &[keyed("u1", 1, NOW, 5, None), keyed("u2", 2, NOW, 6, None)],
        long_ago(),
    ))
    .unwrap();
    let mine = page_of(block_on(
        repository.catch_up(&owner("u1"), q(None, None, 10, false)),
    ))
    .epoch
    .unwrap();
    let theirs = page_of(block_on(
        repository.catch_up(&owner("u2"), q(None, None, 10, false)),
    ))
    .epoch
    .unwrap();
    assert_ne!(mine, theirs);

    for stranger in [theirs, Epoch::new(1)] {
        assert_eq!(
            block_on(
                repository.catch_up(&owner("u1"), q(Some(cursor(stranger, 5)), None, 10, false))
            ),
            Ok(CatchUpOutcome::CursorUnknown)
        );
    }
    let above = page_of(block_on(
        repository.catch_up(&owner("u1"), q(Some(cursor(mine, 900)), None, 10, false)),
    ));
    assert_eq!(keys(&above), []);
    repository.expire_epoch(&owner("u1"));
    assert_eq!(
        block_on(repository.catch_up(&owner("u1"), q(Some(cursor(mine, 5)), None, 10, false))),
        Ok(CatchUpOutcome::CursorUnknown)
    );
    let renewed = page_of(block_on(
        repository.catch_up(&owner("u1"), q(None, None, 10, false)),
    ))
    .epoch
    .unwrap();
    assert_ne!(renewed, mine);
}

#[test]
fn ensure_epoch_makes_the_epoch_of_an_owner_with_none_and_a_read_does_not() {
    let repository = FakeNotificationRepository::new();
    let user = owner("u1");

    let plain = page_of(block_on(
        repository.catch_up(&user, q(Some(CatchUpStart::Origin), None, 10, false)),
    ));
    let unknown =
        block_on(repository.catch_up(&user, q(Some(cursor(Epoch::new(9), 0)), None, 10, false)));
    let made = page_of(block_on(
        repository.catch_up(&user, q(Some(CatchUpStart::Origin), None, 10, true)),
    ));
    let again = page_of(block_on(
        repository.catch_up(&user, q(None, None, 10, false)),
    ));

    assert_eq!(plain.epoch, None);
    assert_eq!(unknown, Ok(CatchUpOutcome::CursorUnknown));
    assert!(made.epoch.is_some());
    assert_eq!(again.epoch, made.epoch);
    assert!(!made.retention_gap && !made.more && made.items.is_empty());
}

#[test]
fn since_keeps_only_events_at_or_after_it_and_a_future_time_is_empty() {
    let repository = FakeNotificationRepository::new();
    let batch = [
        keyed("u1", 1, "2026-11-14T10:00:00Z", 1, None),
        keyed("u1", 2, "2026-11-14T10:00:05Z", 2, None),
        keyed("u1", 3, "2026-11-14T09:59:00Z", 3, None),
    ];
    block_on(repository.store(&batch, long_ago())).unwrap();
    let user = owner("u1");
    let since = |text: &str| Some(OccurredAt::parse(text.to_owned()).unwrap());

    let from = page_of(block_on(
        repository.catch_up(&user, q(None, since("2026-11-14T10:00:00Z"), 10, false)),
    ));
    let combined = page_of(block_on(repository.catch_up(
        &user,
        q(
            Some(CatchUpStart::Origin),
            since("2026-11-14T10:00:01Z"),
            10,
            false,
        ),
    )));
    let future = page_of(block_on(
        repository.catch_up(&user, q(None, since("2099-01-01T00:00:00Z"), 10, false)),
    ));
    let continued = page_of(block_on(repository.catch_up(
        &user,
        q(
            Some(cursor(from.epoch.unwrap(), 1)),
            since("2026-11-14T10:00:00Z"),
            10,
            false,
        ),
    )));

    assert_eq!(keys(&from), [Some(1), Some(2)]);
    assert_eq!(keys(&combined), [Some(2)]);
    assert_eq!(keys(&future), []);
    assert_eq!(keys(&continued), [Some(2)]);
}

#[test]
fn a_late_event_has_a_later_key_and_is_caught_up_while_the_list_keeps_the_score_order() {
    let repository = FakeNotificationRepository::new();
    let user = owner("u1");
    block_on(repository.store(
        &[keyed("u1", 1, "2026-11-14T10:00:10Z", 10, None)],
        long_ago(),
    ))
    .unwrap();
    let epoch = page_of(block_on(
        repository.catch_up(&user, q(None, None, 10, false)),
    ))
    .epoch
    .unwrap();

    block_on(repository.store(
        &[keyed("u1", 2, "2026-11-14T10:00:01Z", 11, None)],
        long_ago(),
    ))
    .unwrap();

    let after = page_of(block_on(
        repository.catch_up(&user, q(Some(cursor(epoch, 10)), None, 10, false)),
    ));
    let listed = block_on(repository.list(&user, None, 10)).unwrap().items;
    assert_eq!(keys(&after), [Some(11)]);
    let ids: Vec<u128> = listed
        .iter()
        .map(|item| item.notification.id.as_uuid().as_u128())
        .collect();
    assert_eq!(ids, [1, 2]);
}

#[test]
fn the_floor_follows_removals_of_live_keyed_notifications_only() {
    let (repository, clock) = clocked(2, 24);
    let user = owner("u1");
    block_on(repository.store(
        &[
            keyed("u1", 1, "2026-11-14T11:00:00Z", 10, None),
            keyed("u1", 2, "2026-11-14T11:00:01Z", 11, None),
            keyed("u1", 3, "2026-11-14T11:00:02Z", 12, None),
        ],
        long_ago(),
    ))
    .unwrap();
    let epoch = page_of(block_on(
        repository.catch_up(&user, q(None, None, 10, false)),
    ))
    .epoch
    .unwrap();
    let gap = |key: u64| {
        page_of(block_on(
            repository.catch_up(&user, q(Some(cursor(epoch, key)), None, 10, false)),
        ))
        .retention_gap
    };

    assert!(gap(9));
    assert!(!gap(10));
    block_on(repository.delete(&user, NotificationId::new(uuid::Uuid::from_u128(2)))).unwrap();
    block_on(repository.store(
        &[keyed("u1", 4, "2026-11-14T11:00:03Z", 13, None)],
        long_ago(),
    ))
    .unwrap();
    assert!(!gap(10), "the trimmed tombstone raised nothing");
    clock.set(
        UNIX_EPOCH
            .checked_add(Duration::from_hours(498_516 + 24))
            .unwrap(),
    );
    block_on(repository.unread_count(&user)).unwrap();
    assert!(
        gap(12),
        "the expiry of a live notification raised the floor"
    );
}

#[test]
fn since_reports_a_gap_below_the_cutoff_and_at_or_below_the_trim_watermark() {
    let (repository, _clock) = clocked(1, 24);
    let user = owner("u1");
    let since = |text: &str| Some(OccurredAt::parse(text.to_owned()).unwrap());
    block_on(repository.store(
        &[keyed("u1", 1, "2026-11-14T11:00:00Z", 1, None)],
        long_ago(),
    ))
    .unwrap();
    let gap = |text: &str| {
        page_of(block_on(
            repository.catch_up(&user, q(None, since(text), 10, false)),
        ))
        .retention_gap
    };

    assert!(!gap("2026-11-14T11:00:00Z"));
    assert!(gap("2026-11-12T00:00:00Z"));
    block_on(repository.store(
        &[keyed("u1", 2, "2026-11-14T11:00:05Z", 2, None)],
        long_ago(),
    ))
    .unwrap();
    assert!(gap("2026-11-14T11:00:00Z"), "the trim watermark reaches it");
    assert!(!gap("2026-11-14T11:00:01Z"));
}

#[test]
fn a_key_below_the_highest_stored_moves_the_floor_above_it() {
    let repository = FakeNotificationRepository::new();
    let user = owner("u1");
    block_on(repository.store(&[keyed("u1", 1, NOW, 20, None)], long_ago())).unwrap();
    let epoch = page_of(block_on(
        repository.catch_up(&user, q(None, None, 10, false)),
    ))
    .epoch
    .unwrap();
    block_on(repository.store(&[keyed("u1", 2, NOW, 30, None)], long_ago())).unwrap();
    assert!(
        !page_of(block_on(
            repository.catch_up(&user, q(Some(cursor(epoch, 30)), None, 10, false))
        ))
        .retention_gap
    );

    block_on(repository.store(&[keyed("u1", 3, NOW, 25, None)], long_ago())).unwrap();

    assert!(
        page_of(block_on(
            repository.catch_up(&user, q(Some(cursor(epoch, 30)), None, 10, false))
        ))
        .retention_gap
    );
    assert!(
        !page_of(block_on(
            repository.catch_up(&user, q(Some(cursor(epoch, 31)), None, 10, false))
        ))
        .retention_gap
    );
}

#[test]
fn a_seeded_notification_counts_for_the_highest_key_and_catch_up_is_counted_and_logged() {
    let log = CallLog::new();
    let repository = FakeNotificationRepository::new().with_log(log.clone());
    repository.seed(keyed("u1", 1, NOW, 40, None));

    let page = page_of(block_on(
        repository.catch_up(&owner("u1"), q(None, None, 10, false)),
    ));
    repository.set_unavailable(true);

    assert_eq!(keys(&page), [Some(40)]);
    assert_eq!(
        block_on(repository.catch_up(&owner("u1"), q(None, None, 10, false))),
        Err(HistoryError::Unavailable)
    );
    assert_eq!(log.entries(), ["catch_up", "catch_up"]);
}

// ---- the digest ---------------------------------------------------------------------------------

fn digest_of(repository: &FakeNotificationRepository, user: &str) -> Digest {
    block_on(repository.digest(&owner(user))).unwrap()
}

#[test]
fn an_owner_without_an_epoch_has_the_zero_digest_and_no_newest_cursor() {
    let repository = FakeNotificationRepository::new();

    let digest = digest_of(&repository, "u1");
    let listing = block_on(repository.list(&owner("u1"), None, 10)).unwrap();

    assert_eq!(digest.epoch, None);
    assert_eq!(
        (digest.high, digest.floor, digest.revision, digest.unread),
        (0, 0, 0, UnreadCount::ZERO)
    );
    assert_eq!(listing.newest, None);
}

#[test]
fn every_visible_change_moves_the_digest_and_a_no_op_does_not() {
    let repository = FakeNotificationRepository::new();
    let user = owner("u1");
    let mut seen = vec![digest_of(&repository, "u1")];
    let mut step = |repository: &FakeNotificationRepository, same: bool| {
        let digest = digest_of(repository, "u1");
        let last = *seen.last().unwrap();
        assert_eq!(digest == last, same);
        if !same {
            seen.push(digest);
        }
    };
    let id = |n: u128| NotificationId::new(uuid::Uuid::from_u128(n));

    block_on(repository.store(&[keyed("u1", 1, NOW, 10, None)], long_ago())).unwrap();
    step(&repository, false);
    block_on(repository.store(&[keyed("u1", 1, NOW, 10, None)], long_ago())).unwrap();
    step(&repository, true);
    block_on(repository.store(
        &[keyed("u1", 2, NOW, 11, None), keyed("u1", 3, NOW, 12, None)],
        long_ago(),
    ))
    .unwrap();
    step(&repository, false);
    assert_eq!(block_on(repository.mark_read(&user, id(1))), Ok(1));
    step(&repository, false);
    assert_eq!(block_on(repository.mark_read(&user, id(1))), Ok(1));
    step(&repository, true);
    block_on(repository.mark_all_read(&user)).unwrap();
    step(&repository, false);
    block_on(repository.mark_all_read(&user)).unwrap();
    step(&repository, true);
    assert_eq!(block_on(repository.delete(&user, id(2))), Ok(1));
    step(&repository, false);
    assert_eq!(block_on(repository.delete(&user, id(2))), Ok(0));
    step(&repository, true);
    assert_eq!(block_on(repository.mark_read(&user, id(2))), Ok(0));
    step(&repository, true);

    let last = digest_of(&repository, "u1");
    assert_eq!(last.revision, 5);
    assert_eq!(last.unread, UnreadCount::ZERO);
}

#[test]
fn a_trim_and_an_expiry_of_a_live_notification_move_the_revision_and_a_tombstone_does_not() {
    let (repository, clock) = clocked(2, 24);
    let user = owner("u1");
    let id = |n: u128| NotificationId::new(uuid::Uuid::from_u128(n));
    block_on(repository.store(
        &[
            keyed("u1", 1, "2026-11-14T11:00:00Z", 10, None),
            keyed("u1", 2, "2026-11-14T11:00:01Z", 11, None),
        ],
        long_ago(),
    ))
    .unwrap();
    let stored = digest_of(&repository, "u1");

    block_on(repository.store(
        &[keyed("u1", 3, "2026-11-14T11:00:02Z", 12, None)],
        long_ago(),
    ))
    .unwrap();
    let trimmed = digest_of(&repository, "u1");
    block_on(repository.delete(&user, id(2))).unwrap();
    let deleted = digest_of(&repository, "u1");
    block_on(repository.store(
        &[keyed("u1", 4, "2026-11-14T11:00:03Z", 13, None)],
        long_ago(),
    ))
    .unwrap();
    let tombstone_trimmed = digest_of(&repository, "u1");
    clock.set(
        UNIX_EPOCH
            .checked_add(Duration::from_hours(498_516 + 24))
            .unwrap(),
    );
    let expired = digest_of(&repository, "u1");

    assert_eq!(
        trimmed.revision,
        stored.revision + 2,
        "a store and a trim of a live one"
    );
    assert_eq!(deleted.revision, trimmed.revision + 1);
    assert_eq!(
        tombstone_trimmed.revision,
        deleted.revision + 1,
        "a store only: the trimmed tombstone raised nothing"
    );
    assert_eq!(expired.revision, tombstone_trimmed.revision + 2);
    assert_eq!(expired.floor, 13);
}

#[test]
fn the_list_carries_the_newest_cursor_and_an_expired_epoch_resets_the_digest() {
    let repository = FakeNotificationRepository::new();
    block_on(repository.store(&[keyed("u1", 1, NOW, 10, None)], long_ago())).unwrap();

    let listing = block_on(repository.list(&owner("u1"), None, 10)).unwrap();
    let digest = digest_of(&repository, "u1");
    repository.expire_epoch(&owner("u1"));
    let renewed = digest_of(&repository, "u1");

    let newest = listing.newest.unwrap();
    assert_eq!(newest.epoch(), digest.epoch.unwrap());
    assert_eq!(newest.key(), 10);
    assert_ne!(renewed.epoch, digest.epoch);
    assert_eq!(renewed.revision, 0);
    assert_eq!(renewed.high, 10, "the new index starts from the rows");
}
