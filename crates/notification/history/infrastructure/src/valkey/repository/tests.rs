use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use history_domain::{
    CatchUpOutcome, CatchUpQuery, CatchUpStart, Epoch, HistoryError, Notification, NotificationId,
    NotificationRepository as _, OccurredAt, OwnerId, Parameters, StoreOutcome, TypeCode,
};
use test_support::clock::SettableClock;
use test_support::history::{HistoryMetricCall, RecordingHistoryMetrics};
use test_support::log::LogRecorder;
use uuid::Uuid;

use super::{ValkeyNotificationRepository, millis, random_epoch};
use crate::valkey::codec;
use crate::valkey::link::{Failure, ValkeyLink};

const LIMIT: Duration = Duration::from_millis(300);

fn notification(owner: &str, id: u128, at: &str) -> Notification {
    Notification {
        id: NotificationId::new(Uuid::from_u128(id)),
        owner: OwnerId::new(owner.to_owned()).unwrap(),
        type_code: TypeCode::new("order.paid".to_owned()).unwrap(),
        occurred_at: OccurredAt::parse(at.to_owned()).unwrap(),
        parameters: Parameters::new(BTreeMap::new()).unwrap(),
        read: false,
        event_id: None,
        project_id: None,
    }
}

fn unreachable_repository() -> (ValkeyNotificationRepository, RecordingHistoryMetrics) {
    let link = ValkeyLink::new(&["redis://127.0.0.1:1".to_owned()], LIMIT, LIMIT).unwrap();
    let metrics = RecordingHistoryMetrics::new();
    let clock = Arc::new(SettableClock::at(
        UNIX_EPOCH.checked_add(Duration::from_hours(1000)).unwrap(),
    ));
    let repository = ValkeyNotificationRepository::new(
        link,
        Duration::from_hours(24),
        100,
        clock,
        Arc::new(metrics.clone()),
    );
    (repository, metrics)
}

#[test]
fn a_time_before_the_epoch_is_millisecond_zero() {
    let before = UNIX_EPOCH.checked_sub(Duration::from_secs(5)).unwrap();

    assert_eq!(millis(before), 0);
    assert_eq!(millis(UNIX_EPOCH + Duration::from_millis(1500)), 1500);
}

#[test]
fn the_batch_is_grouped_by_owner_in_order_of_first_appearance() {
    let batch = [
        notification("b", 1, "2026-11-14T12:00:00Z"),
        notification("a", 2, "2026-11-14T12:00:00Z"),
        notification("b", 3, "2026-11-14T12:00:01Z"),
    ];
    let mut outcomes = BTreeMap::new();

    let groups = ValkeyNotificationRepository::groups(&batch, UNIX_EPOCH, &mut outcomes);

    let shape: Vec<_> = groups
        .iter()
        .map(|group| {
            (
                group.owner.as_str(),
                group.places.clone(),
                group.items.len(),
            )
        })
        .collect();
    assert_eq!(shape, [("b", vec![0, 2], 2), ("a", vec![1], 1)]);
    assert_eq!(outcomes.len(), 0);
}

#[test]
fn an_old_event_and_an_unscorable_event_are_expired_and_in_no_group() {
    let batch = [
        notification("a", 1, "2026-11-01T00:00:00Z"),
        notification("a", 2, "2026-11-14T12:00:00Z"),
        notification("a", 3, "2110-01-01T00:00:00Z"),
    ];
    let not_before = OccurredAt::parse("2026-11-02T00:00:00Z".to_owned())
        .unwrap()
        .instant();
    let mut outcomes = BTreeMap::new();

    let groups = ValkeyNotificationRepository::groups(&batch, not_before, &mut outcomes);

    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].places, [1]);
    assert_eq!(
        outcomes,
        BTreeMap::from([(0, StoreOutcome::Expired), (2, StoreOutcome::Expired)])
    );
}

#[test]
fn the_score_base_of_an_item_is_the_millisecond_times_2048() {
    let batch = [notification("a", 1, "2026-12-01T10:00:00Z")];
    let mut outcomes = BTreeMap::new();

    let groups = ValkeyNotificationRepository::groups(&batch, UNIX_EPOCH, &mut outcomes);

    assert_eq!(groups[0].items[0].base_score, 3_678_452_121_600_000);
    assert_eq!(
        groups[0].items[0].id,
        "00000000-0000-0000-0000-000000000001"
    );
}

#[test]
fn the_kafka_id_and_the_project_become_the_key_and_the_project_of_the_item() {
    let mut keyed = notification("a", 1, "2026-12-01T10:00:00Z");
    keyed.event_id = Some(42);
    keyed.project_id = Some(OwnerId::new("project-7".to_owned()).unwrap());
    let plain = notification("a", 2, "2026-12-01T10:00:00Z");
    let mut outcomes = BTreeMap::new();

    let groups = ValkeyNotificationRepository::groups(&[keyed, plain], UNIX_EPOCH, &mut outcomes);

    let items = &groups[0].items;
    assert_eq!((items[0].key, items[0].project.as_str()), (42, "project-7"));
    assert_eq!((items[1].key, items[1].project.as_str()), (0, ""));
}

#[test]
fn a_random_epoch_is_never_zero_and_differs_between_calls() {
    let epochs: Vec<_> = (0..8).map(|_| random_epoch()).collect();

    assert!(epochs.iter().all(|epoch| epoch.value() != 0));
    assert!(epochs.iter().any(|epoch| *epoch != epochs[0]));
}

#[test]
fn a_chosen_epoch_source_replaces_the_random_one() {
    let link = ValkeyLink::new(&["redis://127.0.0.1:1".to_owned()], LIMIT, LIMIT).unwrap();
    let repository = ValkeyNotificationRepository::new(
        link,
        Duration::from_hours(24),
        100,
        Arc::new(SettableClock::at(UNIX_EPOCH)),
        Arc::new(RecordingHistoryMetrics::new()),
    )
    .with_epochs(Arc::new(|| Epoch::new(77)));

    assert_eq!((repository.epochs)(), Epoch::new(77));
}

#[tokio::test]
async fn an_unreachable_cluster_makes_every_call_unavailable_and_the_gauge_down() {
    let (repository, metrics) = unreachable_repository();
    let owner = OwnerId::new("a".to_owned()).unwrap();
    let id = NotificationId::new(Uuid::from_u128(1));
    let batch = [notification("a", 1, "2026-12-01T10:00:00Z")];

    assert_eq!(
        repository.store(&batch, SystemTime::UNIX_EPOCH).await,
        Err(HistoryError::Unavailable)
    );
    assert_eq!(
        repository.list(&owner, None, 10).await,
        Err(HistoryError::Unavailable)
    );
    assert_eq!(
        repository.unread_count(&owner).await,
        Err(HistoryError::Unavailable)
    );
    assert_eq!(
        repository.mark_read(&owner, id).await,
        Err(HistoryError::Unavailable)
    );
    assert_eq!(
        repository.mark_all_read(&owner).await,
        Err(HistoryError::Unavailable)
    );
    assert_eq!(
        repository.delete(&owner, id).await,
        Err(HistoryError::Unavailable)
    );
    assert_eq!(repository.probe().await, Err(HistoryError::Unavailable));
    assert_eq!(metrics.count(HistoryMetricCall::DatabaseUp(false)), 7);
    assert_eq!(metrics.count(HistoryMetricCall::DatabaseUp(true)), 0);
}

#[tokio::test]
async fn a_batch_that_has_nothing_to_store_needs_no_cluster() {
    let (repository, metrics) = unreachable_repository();
    let batch = [notification("a", 1, "2026-11-01T00:00:00Z")];
    let not_before = OccurredAt::parse("2026-11-02T00:00:00Z".to_owned())
        .unwrap()
        .instant();

    let outcomes = repository.store(&batch, not_before).await.unwrap();

    assert_eq!(outcomes, [StoreOutcome::Expired]);
    assert_eq!(metrics.calls().len(), 0);
}

#[test]
fn the_debug_text_shows_nothing_of_the_link() {
    let (repository, _metrics) = unreachable_repository();

    assert_eq!(
        format!("{repository:?}"),
        "ValkeyNotificationRepository { .. }"
    );
}

fn answering(
    answers: impl IntoIterator<Item = Result<redis::Value, Failure>>,
) -> (ValkeyNotificationRepository, RecordingHistoryMetrics) {
    let link = ValkeyLink::new(&["redis://127.0.0.1:1".to_owned()], LIMIT, LIMIT)
        .unwrap()
        .answering(answers);
    let metrics = RecordingHistoryMetrics::new();
    let clock = Arc::new(SettableClock::at(
        UNIX_EPOCH.checked_add(Duration::from_hours(1000)).unwrap(),
    ));
    let repository = ValkeyNotificationRepository::new(
        link,
        Duration::from_hours(24),
        100,
        clock,
        Arc::new(metrics.clone()),
    );
    (repository, metrics)
}

fn owner(name: &str) -> OwnerId {
    OwnerId::new(name.to_owned()).unwrap()
}

#[tokio::test(start_paused = true)]
async fn a_burst_of_failed_calls_writes_one_warning_per_operation_and_reason_and_counts_the_rest() {
    let (recorder, _guard) = LogRecorder::install();
    let (repository, metrics) = answering((0..8).map(|_| Err(Failure::Timeout)));
    let owner = owner("a");

    for _ in 0..5 {
        assert_eq!(
            repository.list(&owner, None, 10).await,
            Err(HistoryError::Unavailable)
        );
    }
    assert_eq!(
        repository.unread_count(&owner).await,
        Err(HistoryError::Unavailable)
    );
    tokio::time::advance(crate::warning::INTERVAL).await;
    assert_eq!(
        repository.list(&owner, None, 10).await,
        Err(HistoryError::Unavailable)
    );

    let lines = recorder.lines();
    let shown: Vec<_> = lines
        .iter()
        .map(|line| (line.field("operation"), line.field("suppressed")))
        .collect();
    assert!(
        lines
            .iter()
            .all(|line| line.message == "history database call failed")
    );
    assert_eq!(
        shown,
        [
            (Some("list"), Some("0")),
            (Some("unread_count"), Some("0")),
            (Some("list"), Some("4")),
        ]
    );
    assert_eq!(metrics.count(HistoryMetricCall::DatabaseUp(false)), 7);
}

#[tokio::test]
async fn an_answer_that_is_no_array_of_outcomes_fails_the_store_and_sets_the_gauge_down() {
    let (repository, metrics) = answering([Ok(redis::Value::Okay)]);
    let batch = [notification("o", 1, "2026-12-01T12:00:00Z")];
    let not_before = UNIX_EPOCH;

    let outcome = repository.store(&batch, not_before).await;

    assert_eq!(outcome, Err(HistoryError::Unavailable));
    assert!(
        metrics
            .calls()
            .contains(&HistoryMetricCall::DatabaseUp(false))
    );
}

#[tokio::test]
async fn an_answer_that_is_no_page_fails_the_list() {
    let (repository, metrics) = answering([Ok(redis::Value::Okay)]);

    let outcome = repository.list(&owner("o"), None, 10).await;

    assert_eq!(outcome, Err(HistoryError::Unavailable));
    assert!(
        metrics
            .calls()
            .contains(&HistoryMetricCall::DatabaseUp(false))
    );
}

fn query(start: Option<CatchUpStart>, ensure_epoch: bool) -> CatchUpQuery {
    CatchUpQuery {
        start,
        since: None,
        limit: 10,
        ensure_epoch,
    }
}

#[tokio::test]
async fn a_catch_up_returns_its_page_and_counts_the_bodies_that_do_not_read_back() {
    let bulk = |text: &str| redis::Value::BulkString(text.as_bytes().to_vec());
    let good = codec::encode(&notification("o", 1, "2026-12-01T12:00:00Z"));
    let id = "00000000-0000-0000-0000-000000000001";
    let mut flat = vec![
        redis::Value::Int(1),
        bulk("00000000000000ff"),
        redis::Value::Int(1),
        redis::Value::Int(0),
    ];
    for (key, body) in [("8", b"garbage".to_vec()), ("9", good)] {
        flat.extend([
            bulk(key),
            bulk(id),
            redis::Value::BulkString(body),
            bulk(""),
            bulk("3678452121600000"),
            bulk("0"),
        ]);
    }
    let (repository, metrics) = answering([Ok(redis::Value::Array(flat))]);

    let outcome = repository
        .catch_up(&owner("o"), query(Some(CatchUpStart::Origin), false))
        .await
        .unwrap();

    let CatchUpOutcome::Page(page) = outcome else {
        panic!("a page was expected");
    };
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].key, Some(9));
    assert!(page.more);
    let skipped = HistoryMetricCall::Skipped(history_domain::SkipReason::Invalid);
    assert_eq!(
        metrics
            .calls()
            .iter()
            .filter(|call| **call == skipped)
            .count(),
        1
    );
}

#[tokio::test]
async fn an_unknown_cursor_is_the_answer_zero() {
    let (repository, _metrics) = answering([Ok(redis::Value::Array(vec![redis::Value::Int(0)]))]);

    let outcome = repository.catch_up(&owner("o"), query(None, true)).await;

    assert_eq!(outcome, Ok(CatchUpOutcome::CursorUnknown));
}

#[tokio::test]
async fn an_answer_that_is_no_catch_up_and_a_failed_call_fail_it() {
    let (repository, metrics) = answering([Ok(redis::Value::Okay), Err(Failure::Timeout)]);

    for _ in 0..2 {
        assert_eq!(
            repository.catch_up(&owner("o"), query(None, false)).await,
            Err(HistoryError::Unavailable)
        );
    }
    assert!(
        metrics
            .calls()
            .contains(&HistoryMetricCall::DatabaseUp(false))
    );
}

#[tokio::test]
async fn an_answer_that_is_no_integer_fails_the_count_the_mark_and_the_delete() {
    let (repository, _metrics) = answering([
        Ok(redis::Value::Okay),
        Ok(redis::Value::Okay),
        Ok(redis::Value::Okay),
    ]);
    let id = NotificationId::new(Uuid::from_u128(1));

    assert_eq!(
        repository.unread_count(&owner("o")).await,
        Err(HistoryError::Unavailable)
    );
    assert_eq!(
        repository.mark_read(&owner("o"), id).await,
        Err(HistoryError::Unavailable)
    );
    assert_eq!(
        repository.delete(&owner("o"), id).await,
        Err(HistoryError::Unavailable)
    );
}

#[tokio::test]
async fn the_outcomes_of_the_script_are_returned_in_the_order_of_the_batch() {
    let (repository, _metrics) = answering([Ok(redis::Value::Array(vec![
        redis::Value::Int(0),
        redis::Value::Int(1),
    ]))]);
    let batch = [
        notification("o", 1, "2026-12-01T12:00:00Z"),
        notification("o", 2, "2026-12-01T12:00:01Z"),
    ];

    let outcomes = repository.store(&batch, UNIX_EPOCH).await;

    assert_eq!(
        outcomes,
        Ok(vec![StoreOutcome::Stored, StoreOutcome::Duplicate])
    );
}

#[tokio::test]
async fn a_page_lists_what_reads_back_and_counts_the_bodies_that_do_not() {
    let bulk = |text: &str| redis::Value::BulkString(text.as_bytes().to_vec());
    let good = codec::encode(&notification("o", 1, "2026-12-01T12:00:00Z"));
    let id = "00000000-0000-0000-0000-000000000001";
    let page = redis::Value::Array(vec![
        bulk(""),
        bulk("0"),
        bulk("3678452121600001"),
        bulk(id),
        redis::Value::BulkString(b"garbage".to_vec()),
        bulk("1"),
        bulk("0"),
        bulk("3678452121600000"),
        bulk(id),
        redis::Value::BulkString(good),
        bulk("0"),
        bulk("9"),
    ]);
    let (repository, metrics) = answering([Ok(page)]);

    let listed = repository.list(&owner("o"), None, 10).await.unwrap().items;

    assert_eq!(listed.len(), 1);
    assert!(listed[0].notification.read);
    assert_eq!(listed[0].notification.event_id, Some(9));
    let skipped = HistoryMetricCall::Skipped(history_domain::SkipReason::Invalid);
    assert_eq!(
        metrics
            .calls()
            .iter()
            .filter(|call| **call == skipped)
            .count(),
        1
    );
}

fn headed(entries: Vec<redis::Value>, epoch: &str, high: &str) -> redis::Value {
    let bulk = |text: &str| redis::Value::BulkString(text.as_bytes().to_vec());
    let mut flat = vec![bulk(epoch), bulk(high)];
    flat.extend(entries);
    redis::Value::Array(flat)
}

fn entry_of(score: &str, id: u128, body: &[u8]) -> Vec<redis::Value> {
    let bulk = |bytes: &[u8]| redis::Value::BulkString(bytes.to_vec());
    vec![
        bulk(score.as_bytes()),
        bulk(Uuid::from_u128(id).to_string().as_bytes()),
        bulk(body),
        bulk(b"1"),
        bulk(b"0"),
    ]
}

#[tokio::test]
async fn a_page_that_lost_a_body_goes_on_behind_the_last_entry_until_it_is_full() {
    let good = |n: u128| codec::encode(&notification("o", n, "2026-12-01T12:00:00Z"));
    let first = [
        entry_of("30", 1, &good(1)),
        entry_of("20", 2, b"garbage"),
        entry_of("10", 3, b"garbage"),
    ]
    .concat();
    let second = [entry_of("9", 4, &good(4)), entry_of("8", 5, &good(5))].concat();
    let (repository, metrics) = answering([
        Ok(headed(first, "00000000000000ff", "5")),
        Ok(headed(second, "00000000000000ff", "9")),
    ]);

    let listed = repository.list(&owner("o"), None, 3).await.unwrap().items;

    let ids: Vec<u128> = listed
        .iter()
        .map(|stored| stored.notification.id.as_uuid().as_u128())
        .collect();
    assert_eq!(ids, [1, 4, 5]);
    let skipped = HistoryMetricCall::Skipped(history_domain::SkipReason::Invalid);
    let counted = metrics.calls().iter().filter(|c| **c == skipped).count();
    assert_eq!(counted, 2);
}

#[tokio::test]
async fn a_refill_that_reads_more_than_the_page_needs_is_cut_to_the_limit() {
    let good = |n: u128| codec::encode(&notification("o", n, "2026-12-01T12:00:00Z"));
    let first = [entry_of("30", 1, b"garbage"), entry_of("20", 2, &good(2))].concat();
    let second = [
        entry_of("10", 3, &good(3)),
        entry_of("9", 4, &good(4)),
        entry_of("8", 5, &good(5)),
    ]
    .concat();
    let (repository, _metrics) = answering([
        Ok(headed(first, "00000000000000ff", "5")),
        Ok(headed(second, "00000000000000ff", "9")),
    ]);

    let listing = repository.list(&owner("o"), None, 2).await.unwrap();

    let ids: Vec<u128> = listing
        .items
        .iter()
        .map(|stored| stored.notification.id.as_uuid().as_u128())
        .collect();
    assert_eq!(ids, [2, 3]);
    assert_eq!(listing.newest.unwrap().to_string(), "n1.00000000000000ff.5");
}

#[tokio::test]
async fn a_page_that_ends_short_after_a_lost_body_ends_the_walk() {
    let first = [entry_of("30", 1, b"garbage"), entry_of("20", 2, b"garbage")].concat();
    let (repository, _metrics) = answering([
        Ok(headed(first, "00000000000000ff", "5")),
        Ok(headed(Vec::new(), "", "0")),
    ]);

    let listed = repository.list(&owner("o"), None, 2).await.unwrap().items;

    assert_eq!(listed.len(), 0);
}

#[tokio::test]
async fn a_full_page_of_lost_bodies_with_no_readable_last_score_fails_the_list() {
    let first = [entry_of("30", 1, b"garbage"), entry_of("x", 2, b"garbage")].concat();
    let (repository, metrics) = answering([Ok(headed(first, "00000000000000ff", "5"))]);

    let outcome = repository.list(&owner("o"), None, 2).await;

    assert_eq!(outcome, Err(HistoryError::Unavailable));
    assert_eq!(metrics.count(HistoryMetricCall::DatabaseUp(false)), 1);
}

#[tokio::test]
async fn an_integer_is_the_count_the_mark_and_the_delete() {
    let (repository, _metrics) = answering([
        Ok(redis::Value::Int(2)),
        Ok(redis::Value::Int(1)),
        Ok(redis::Value::Int(1)),
    ]);
    let id = NotificationId::new(Uuid::from_u128(1));

    assert_eq!(
        repository.unread_count(&owner("o")).await.unwrap().value(),
        2
    );
    assert_eq!(repository.mark_read(&owner("o"), id).await, Ok(1));
    assert_eq!(repository.delete(&owner("o"), id).await, Ok(1));
}

#[tokio::test]
async fn a_digest_is_what_the_script_answers() {
    let bulk = |text: &str| redis::Value::BulkString(text.as_bytes().to_vec());
    let (repository, _metrics) = answering([
        Ok(redis::Value::Array(vec![
            bulk("00000000000000ff"),
            bulk("7"),
            bulk("3"),
            bulk("9"),
            redis::Value::Int(2),
        ])),
        Ok(redis::Value::Okay),
        Err(Failure::Timeout),
    ]);

    let digest = repository.digest(&owner("o")).await.unwrap();

    assert_eq!(digest.epoch, Some(Epoch::new(255)));
    assert_eq!(
        (
            digest.high,
            digest.floor,
            digest.revision,
            digest.unread.value()
        ),
        (7, 3, 9, 2)
    );
    for _ in 0..2 {
        assert_eq!(
            repository.digest(&owner("o")).await,
            Err(HistoryError::Unavailable)
        );
    }
}
