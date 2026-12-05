//! The catch-up read of the Valkey store against the three-master cluster (story 2.6). Every test
//! uses owners of its own and never flushes or scans the cluster.

use std::time::Duration;

use history_domain::{
    CatchUpOutcome, CatchUpPage, CatchUpQuery, CatchUpStart, Epoch, HistoryError,
    NotificationRepository as _, OccurredAt, SkipReason,
};
use history_infrastructure::ValkeyNotificationRepository;
use redis::AsyncCommands as _;
use redis::cluster::ClusterClient;
use test_support::history::HistoryMetricCall;

use crate::support::{
    TEST_LIMIT, fresh, id, keyed, notification, owner, valkey_floor, valkey_later,
    valkey_repository, valkey_repository_with_epoch, valkey_urls,
};

const DAY: Duration = Duration::from_hours(24);
const EPOCH: Epoch = Epoch::new(0x0123_4567_89ab_cdef);

async fn bounded<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(TEST_LIMIT, future)
        .await
        .expect("the call must end on its own")
}

/// A second of 2026-12-01, written as an RFC 3339 time; 43 200 is the noon of the test clock.
fn at(seconds: u32) -> String {
    format!(
        "2026-12-01T{:02}:{:02}:{:02}Z",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    )
}

fn since(seconds: u32) -> OccurredAt {
    OccurredAt::parse(at(seconds)).unwrap()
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

async fn call(
    store: &ValkeyNotificationRepository,
    user: &str,
    query: CatchUpQuery,
) -> Result<CatchUpOutcome, HistoryError> {
    bounded(store.catch_up(&owner(user), query)).await
}

fn page(outcome: Result<CatchUpOutcome, HistoryError>) -> CatchUpPage {
    match outcome.unwrap() {
        CatchUpOutcome::Page(page) => page,
        CatchUpOutcome::CursorUnknown => panic!("a page was expected"),
    }
}

fn keys(page: &CatchUpPage) -> Vec<Option<u64>> {
    page.items.iter().map(|item| item.key).collect()
}

fn ids(page: &CatchUpPage) -> Vec<u128> {
    page.items
        .iter()
        .map(|item| item.stored.notification.id.as_uuid().as_u128())
        .collect()
}

fn after(epoch: Epoch, key: u64) -> CatchUpStart {
    CatchUpStart::parse(&format!("n1.{epoch}.{key}")).unwrap()
}

fn origin() -> CatchUpStart {
    CatchUpStart::Origin
}

async fn raw() -> redis::cluster_async::ClusterConnection {
    ClusterClient::new(valkey_urls())
        .unwrap()
        .get_async_connection()
        .await
        .unwrap()
}

#[tokio::test]
async fn a_walk_of_100_notifications_with_tombstones_is_one_script_call_per_page() {
    let (store, metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let user = fresh("walk");
    let batch: Vec<_> = (1..=100_u64)
        .map(|n| {
            let second = 40_000 + u32::try_from(n).unwrap();
            keyed(&user, u128::from(n), &at(second), n * 3, None)
        })
        .collect();
    bounded(store.store(&batch, valkey_floor())).await.unwrap();
    for n in [10_u64, 20, 30] {
        bounded(store.delete(&owner(&user), id(u128::from(n))))
            .await
            .unwrap();
    }
    let mut seen = Vec::new();
    let mut start = Some(origin());
    let mut pages = 0;
    let before = metrics.count(HistoryMetricCall::DatabaseUp(true));

    loop {
        let answer = page(call(&store, &user, q(start, None, 7, false)).await);
        pages += 1;
        let last = answer.items.last().and_then(|item| item.key);
        seen.extend(keys(&answer).into_iter().flatten());
        if !answer.more {
            break;
        }
        assert_eq!(answer.items.len(), 7);
        start = Some(after(answer.epoch.unwrap(), last.unwrap()));
    }

    let expected: Vec<u64> = (1..=100)
        .filter(|n| ![10, 20, 30].contains(n))
        .map(|n| n * 3)
        .collect();
    assert_eq!(seen, expected);
    assert_eq!(pages, 14);
    assert_eq!(
        metrics.count(HistoryMetricCall::DatabaseUp(true)) - before,
        14
    );
}

#[tokio::test]
async fn an_item_carries_its_key_its_project_its_list_position_and_its_read_state() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let user = fresh("item");
    bounded(store.store(
        &[
            keyed(&user, 1, &at(40_000), 5, Some("project-a")),
            keyed(&user, 2, &at(40_001), 6, None),
        ],
        valkey_floor(),
    ))
    .await
    .unwrap();
    bounded(store.mark_read(&owner(&user), id(2)))
        .await
        .unwrap();

    let answer = page(call(&store, &user, q(Some(origin()), None, 10, false)).await);

    assert_eq!(keys(&answer), [Some(5), Some(6)]);
    assert_eq!(answer.items[0].project_id, Some(owner("project-a")));
    assert_eq!(answer.items[1].project_id, None);
    assert!(!answer.items[0].stored.notification.read);
    assert!(answer.items[1].stored.notification.read);
    let listed = bounded(store.list(&owner(&user), None, 10))
        .await
        .unwrap()
        .items;
    assert_eq!(listed[1].cursor, answer.items[0].stored.cursor);
    assert!(!answer.more);
    assert!(!answer.retention_gap);
}

#[tokio::test]
async fn notifications_without_a_key_are_never_returned_after_a_start_and_set_the_gap() {
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    let user = fresh("keyless");
    bounded(store.store(
        &[
            notification(&user, 1, &at(40_000)),
            keyed(&user, 2, &at(40_001), 5, None),
            notification(&user, 3, &at(40_002)),
        ],
        valkey_floor(),
    ))
    .await
    .unwrap();

    let none = page(call(&store, &user, q(None, None, 10, false)).await);
    let from_origin = page(call(&store, &user, q(Some(origin()), None, 10, false)).await);
    let from_cursor = page(call(&store, &user, q(Some(after(EPOCH, 0)), None, 10, false)).await);
    let continuation = page(
        call(
            &store,
            &user,
            q(Some(after(EPOCH, 5)), Some(since(40_000)), 10, false),
        )
        .await,
    );

    assert_eq!(keys(&none), [None, None, Some(5)]);
    assert_eq!(ids(&none), [1, 3, 2]);
    assert_eq!(keys(&from_origin), [Some(5)]);
    assert_eq!(keys(&from_cursor), [Some(5)]);
    assert_eq!(keys(&continuation), []);
    assert!(none.retention_gap && from_origin.retention_gap && from_cursor.retention_gap);
    assert!(continuation.retention_gap);
    for n in [1, 3] {
        bounded(store.delete(&owner(&user), id(n))).await.unwrap();
    }
    let healed = page(call(&store, &user, q(Some(origin()), None, 10, false)).await);
    assert!(!healed.retention_gap);
}

#[tokio::test]
async fn since_without_a_start_lists_the_notifications_without_a_key_first_and_the_continuation_does_not()
 {
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    let user = fresh("since-keyless");
    bounded(store.store(
        &[
            notification(&user, 1, &at(40_000)),
            keyed(&user, 2, &at(40_001), 5, None),
            keyed(&user, 3, &at(40_002), 6, None),
        ],
        valkey_floor(),
    ))
    .await
    .unwrap();

    let first = page(call(&store, &user, q(None, Some(since(40_000)), 2, false)).await);
    let next = page(
        call(
            &store,
            &user,
            q(Some(after(EPOCH, 5)), Some(since(40_000)), 2, false),
        )
        .await,
    );

    assert_eq!(ids(&first), [1, 2]);
    assert!(first.more && first.retention_gap);
    assert_eq!(ids(&next), [3]);
    assert!(!next.more && next.retention_gap);
}

#[tokio::test]
async fn a_cursor_of_another_owner_a_forged_one_and_an_old_epoch_are_unknown_alike() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let mine = fresh("mine");
    let theirs = fresh("theirs");
    bounded(store.store(
        &[
            keyed(&mine, 1, &at(40_000), 5, None),
            keyed(&theirs, 2, &at(40_001), 6, None),
        ],
        valkey_floor(),
    ))
    .await
    .unwrap();
    let my_epoch = page(call(&store, &mine, q(None, None, 10, false)).await)
        .epoch
        .unwrap();
    let their_epoch = page(call(&store, &theirs, q(None, None, 10, false)).await)
        .epoch
        .unwrap();
    assert_ne!(my_epoch, their_epoch);
    let _: () = raw().await.del(format!("nh:{{{mine}}}:n")).await.unwrap();
    bounded(store.store(&[keyed(&mine, 9, &at(40_009), 7, None)], valkey_floor()))
        .await
        .unwrap();
    let renewed = page(call(&store, &mine, q(Some(origin()), None, 10, false)).await)
        .epoch
        .unwrap();
    assert_ne!(renewed, my_epoch);

    let answers = [
        call(
            &store,
            &mine,
            q(Some(after(their_epoch, 5)), None, 10, false),
        )
        .await,
        call(
            &store,
            &mine,
            q(Some(after(Epoch::new(1), 5)), None, 10, false),
        )
        .await,
        call(&store, &mine, q(Some(after(my_epoch, 5)), None, 10, false)).await,
        call(
            &store,
            &mine,
            q(Some(after(my_epoch, 0)), Some(since(40_000)), 10, true),
        )
        .await,
    ];

    for answer in answers {
        assert_eq!(answer, Ok(CatchUpOutcome::CursorUnknown));
    }
}

#[tokio::test]
async fn a_key_above_the_highest_stored_is_accepted_and_returns_what_is_stored_after_it() {
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    let user = fresh("above");
    bounded(store.store(&[keyed(&user, 1, &at(40_000), 5, None)], valkey_floor()))
        .await
        .unwrap();

    let empty = page(call(&store, &user, q(Some(after(EPOCH, 900)), None, 10, false)).await);
    bounded(store.store(&[keyed(&user, 2, &at(40_001), 901, None)], valkey_floor()))
        .await
        .unwrap();
    let later = page(call(&store, &user, q(Some(after(EPOCH, 900)), None, 10, false)).await);

    assert_eq!(keys(&empty), []);
    assert!(!empty.retention_gap);
    assert_eq!(keys(&later), [Some(901)]);
}

#[tokio::test]
async fn ensure_epoch_creates_the_epoch_of_an_owner_with_none_and_a_plain_read_does_not() {
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    let user = fresh("ensure");

    let plain = page(call(&store, &user, q(Some(origin()), None, 10, false)).await);
    let exists: bool = raw()
        .await
        .exists(format!("nh:{{{user}}}:n"))
        .await
        .unwrap();
    let unknown = call(&store, &user, q(Some(after(EPOCH, 0)), None, 10, false)).await;
    let made = page(call(&store, &user, q(Some(origin()), None, 10, true)).await);
    let known = call(&store, &user, q(Some(after(EPOCH, 0)), None, 10, false)).await;

    assert_eq!(plain.epoch, None);
    assert!(!exists);
    assert_eq!(unknown, Ok(CatchUpOutcome::CursorUnknown));
    assert_eq!(made.epoch, Some(EPOCH));
    assert!(made.items.is_empty() && !made.more && !made.retention_gap);
    assert!(matches!(known, Ok(CatchUpOutcome::Page(_))));
}

#[tokio::test]
async fn since_keeps_events_at_or_after_it_with_any_start_and_a_future_time_is_empty() {
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    let user = fresh("since");
    bounded(store.store(
        &[
            keyed(&user, 1, &at(40_000), 1, None),
            keyed(&user, 2, &at(40_005), 2, None),
            keyed(&user, 3, &at(30_000), 3, None),
            keyed(&user, 4, &at(40_010), 4, None),
        ],
        valkey_floor(),
    ))
    .await
    .unwrap();

    let from = page(call(&store, &user, q(None, Some(since(40_000)), 10, false)).await);
    let combined = page(
        call(
            &store,
            &user,
            q(Some(origin()), Some(since(40_001)), 10, false),
        )
        .await,
    );
    let cursor = page(
        call(
            &store,
            &user,
            q(Some(after(EPOCH, 1)), Some(since(40_000)), 10, false),
        )
        .await,
    );
    let old = page(
        call(
            &store,
            &user,
            q(Some(origin()), Some(since(30_000)), 10, false),
        )
        .await,
    );
    let future = page(call(&store, &user, q(None, Some(since(86_399)), 10, false)).await);
    let paged = page(call(&store, &user, q(None, Some(since(40_000)), 1, false)).await);

    assert_eq!(keys(&from), [Some(1), Some(2), Some(4)]);
    assert_eq!(keys(&combined), [Some(2), Some(4)]);
    assert_eq!(keys(&cursor), [Some(2), Some(4)]);
    assert_eq!(keys(&old), [Some(1), Some(2), Some(3), Some(4)]);
    assert!(future.items.is_empty() && !future.more);
    assert!(paged.more);
}

#[tokio::test]
async fn a_late_event_is_caught_up_after_the_cursor_and_the_list_keeps_the_score_order() {
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    let user = fresh("late");
    bounded(store.store(&[keyed(&user, 1, &at(40_100), 10, None)], valkey_floor()))
        .await
        .unwrap();
    let first = page(call(&store, &user, q(Some(origin()), None, 10, false)).await);
    assert_eq!(keys(&first), [Some(10)]);

    bounded(store.store(&[keyed(&user, 2, &at(40_001), 11, None)], valkey_floor()))
        .await
        .unwrap();

    let next = page(call(&store, &user, q(Some(after(EPOCH, 10)), None, 10, false)).await);
    assert_eq!(keys(&next), [Some(11)]);
    let listed = bounded(store.list(&owner(&user), None, 10))
        .await
        .unwrap()
        .items;
    let listed_ids: Vec<u128> = listed
        .iter()
        .map(|item| item.notification.id.as_uuid().as_u128())
        .collect();
    assert_eq!(listed_ids, [1, 2]);
}

#[tokio::test]
async fn the_list_names_the_arrival_key_of_each_keyed_notification_and_none_for_the_others() {
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    let user = fresh("list-keys");
    bounded(store.store(
        &[
            keyed(&user, 1, &at(40_000), 10, None),
            notification(&user, 2, &at(40_001)),
            keyed(&user, 3, &at(40_002), 12, Some("p1")),
        ],
        valkey_floor(),
    ))
    .await
    .unwrap();

    let listing = bounded(store.list(&owner(&user), None, 10)).await.unwrap();

    let listed: Vec<(u128, Option<u64>)> = listing
        .items
        .iter()
        .map(|item| {
            (
                item.notification.id.as_uuid().as_u128(),
                item.notification.event_id,
            )
        })
        .collect();
    assert_eq!(listed, [(3, Some(12)), (2, None), (1, Some(10))]);
    assert_eq!(
        listing.newest.map(history_domain::SyncCursor::key),
        Some(12)
    );
    assert_eq!(
        listing.newest.map(history_domain::SyncCursor::epoch),
        Some(EPOCH)
    );
}

#[tokio::test]
async fn the_retention_gap_follows_the_floor_the_origin_and_the_tombstones() {
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 2, EPOCH);
    let user = fresh("floor");
    bounded(store.store(
        &[
            keyed(&user, 1, &at(40_000), 10, None),
            keyed(&user, 2, &at(40_001), 11, None),
        ],
        valkey_floor(),
    ))
    .await
    .unwrap();
    bounded(store.store(&[keyed(&user, 3, &at(40_002), 12, None)], valkey_floor()))
        .await
        .unwrap();
    let gap = |key: u64| {
        let store = &store;
        let user = user.clone();
        async move {
            page(call(store, &user, q(Some(after(EPOCH, key)), None, 10, false)).await)
                .retention_gap
        }
    };

    assert!(
        gap(9).await,
        "key 10 was trimmed and the cursor is below it"
    );
    assert!(!gap(10).await);
    let origin_page = page(call(&store, &user, q(Some(origin()), None, 10, false)).await);
    assert!(
        !origin_page.retention_gap,
        "the origin has no gap without a key"
    );
    bounded(store.delete(&owner(&user), id(2))).await.unwrap();
    bounded(store.store(&[keyed(&user, 4, &at(40_003), 13, None)], valkey_floor()))
        .await
        .unwrap();
    assert!(!gap(10).await, "a trimmed tombstone raised nothing");
    assert!(!gap(11).await);
}

#[tokio::test]
async fn the_expiry_of_a_live_notification_raises_the_floor() {
    let (store, clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    let user = fresh("expiry");
    bounded(store.store(
        &[
            keyed(&user, 1, &at(39_600), 10, None),
            keyed(&user, 2, &at(44_000), 11, None),
        ],
        valkey_floor(),
    ))
    .await
    .unwrap();
    assert!(
        !page(call(&store, &user, q(Some(after(EPOCH, 9)), None, 10, false)).await).retention_gap
    );

    clock.set(valkey_later(24));

    let answer = page(call(&store, &user, q(Some(after(EPOCH, 9)), None, 10, false)).await);
    assert!(answer.retention_gap);
    assert_eq!(keys(&answer), [Some(11)]);
    assert!(
        !page(call(&store, &user, q(Some(after(EPOCH, 10)), None, 10, false)).await).retention_gap
    );
}

#[tokio::test]
async fn since_reports_a_gap_below_the_cutoff_and_at_or_below_the_trim_watermark() {
    let (store, clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 1, EPOCH);
    let user = fresh("since-gap");
    bounded(store.store(&[keyed(&user, 1, &at(40_000), 1, None)], valkey_floor()))
        .await
        .unwrap();
    let gap = |seconds: u32| {
        let store = &store;
        let user = user.clone();
        async move {
            page(call(store, &user, q(None, Some(since(seconds)), 10, false)).await).retention_gap
        }
    };

    assert!(!gap(40_000).await);
    bounded(store.store(&[keyed(&user, 2, &at(40_005), 2, None)], valkey_floor()))
        .await
        .unwrap();
    assert!(gap(40_000).await, "the trimmed entry sits at the watermark");
    assert!(!gap(40_001).await);
    clock.set(valkey_later(1));
    assert!(!gap(43_300).await);
    clock.set(valkey_later(30));
    assert!(
        gap(43_300).await,
        "the time is older than the cutoff of the clock"
    );
}

#[tokio::test]
async fn a_body_that_does_not_read_back_is_left_out_and_counted() {
    let (store, metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let user = fresh("garbage-catch-up");
    bounded(store.store(&[keyed(&user, 1, &at(40_000), 5, None)], valkey_floor()))
        .await
        .unwrap();
    let rank = 1_796_126_400_000_i64 * 2048 + 700;
    let planted = "00000000-0000-0000-0000-0000000000f1";
    let mut connection = raw().await;
    let _: () = connection
        .zadd(format!("nh:{{{user}}}:z"), planted, rank)
        .await
        .unwrap();
    let _: () = connection
        .hset(format!("nh:{{{user}}}:b"), planted, "garbage")
        .await
        .unwrap();
    let _: () = connection
        .zadd(format!("nh:{{{user}}}:s"), planted, 6)
        .await
        .unwrap();

    let answer = page(call(&store, &user, q(Some(origin()), None, 10, false)).await);

    assert_eq!(keys(&answer), [Some(5)]);
    assert_eq!(
        metrics.count(HistoryMetricCall::Skipped(SkipReason::Invalid)),
        1
    );
}
