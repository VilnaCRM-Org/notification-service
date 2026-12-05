//! The Valkey store against the three-master cluster of the test stack (`VALKEY_URLS`). Every test
//! uses owners of its own and never flushes or scans the cluster, so the tests run in parallel and
//! leave nothing that another test reads.

use std::time::Duration;

use history_domain::{
    Epoch, HistoryCursor, HistoryError, HistoryProgress as _, MAX_SYNC_KEY,
    NotificationRepository as _, ParameterKind, StoreOutcome, UnreadCount,
};
use history_infrastructure::kafka::ConsumerGroup;
use history_infrastructure::valkey::link::{Failure, Request, ValkeyLink};
use history_infrastructure::valkey::{ValkeyProgress, codec};
use redis::cluster::ClusterClient;
use redis::{AsyncCommands as _, Value};
use test_support::history::HistoryMetricCall;

use crate::legacy::{self, Legacy};
use crate::support::{
    TEST_LIMIT, fresh, id, keyed, notification, owner, valkey_floor, valkey_later,
    valkey_repository, valkey_repository_with_epoch, valkey_urls,
};

const DAY: Duration = Duration::from_hours(24);
const NOON: &str = "2026-12-01T12:00:00Z";

async fn bounded<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(TEST_LIMIT, future)
        .await
        .expect("the call must end on its own")
}

/// A second of the day of the clock, written as an RFC 3339 time.
fn at(seconds: u32) -> String {
    format!(
        "2026-12-01T{:02}:{:02}:{:02}Z",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    )
}

async fn raw() -> redis::cluster_async::ClusterConnection {
    ClusterClient::new(valkey_urls())
        .unwrap()
        .get_async_connection()
        .await
        .unwrap()
}

fn ids(page: &[history_domain::StoredNotification]) -> Vec<u128> {
    page.iter()
        .map(|stored| stored.notification.id.as_uuid().as_u128())
        .collect()
}

// ---- the port ---------------------------------------------------------------------------------

#[tokio::test]
async fn a_stored_notification_is_listed_counted_marked_and_deleted() {
    let (store, metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let user = fresh("flow");
    let owner = owner(&user);

    let outcomes = bounded(store.store(&[notification(&user, 1, NOON)], valkey_floor())).await;
    let page = bounded(store.list(&owner, None, 10)).await.unwrap().items;
    let unread = bounded(store.unread_count(&owner)).await.unwrap();

    assert_eq!(outcomes.unwrap(), [StoreOutcome::Stored]);
    assert_eq!(ids(&page), [1]);
    let expected = notification(&user, 1, NOON);
    let stored = &page[0].notification;
    assert_eq!(stored.id, expected.id);
    assert_eq!(stored.owner, expected.owner);
    assert_eq!(stored.type_code, expected.type_code);
    assert_eq!(
        stored.occurred_at.unix_millis(),
        expected.occurred_at.unix_millis()
    );
    assert_eq!(stored.parameters, expected.parameters);
    assert_eq!(unread, UnreadCount::new(1));
    assert_eq!(bounded(store.mark_read(&owner, id(1))).await, Ok(1));
    assert_eq!(bounded(store.mark_read(&owner, id(1))).await, Ok(1));
    assert_eq!(
        bounded(store.unread_count(&owner)).await,
        Ok(UnreadCount::ZERO)
    );
    let page = bounded(store.list(&owner, None, 10)).await.unwrap().items;
    assert!(page[0].notification.read);
    assert_eq!(bounded(store.delete(&owner, id(1))).await, Ok(1));
    assert_eq!(bounded(store.delete(&owner, id(1))).await, Ok(0));
    assert_eq!(bounded(store.mark_read(&owner, id(1))).await, Ok(0));
    assert_eq!(
        bounded(store.list(&owner, None, 10))
            .await
            .unwrap()
            .items
            .len(),
        0
    );
    assert!(metrics.count(HistoryMetricCall::DatabaseUp(true)) >= 10);
    assert_eq!(metrics.count(HistoryMetricCall::DatabaseUp(false)), 0);
}

#[tokio::test]
async fn the_parameters_of_a_notification_read_back() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let user = fresh("params");

    bounded(store.store(&[notification(&user, 5, NOON)], valkey_floor()))
        .await
        .unwrap();
    let page = bounded(store.list(&owner(&user), None, 10))
        .await
        .unwrap()
        .items;

    let parameters = &page[0].notification.parameters;
    let (name, value) = parameters.members().next().unwrap();
    assert_eq!(
        (name, value.kind()),
        ("orderNumber", ParameterKind::Number("5"))
    );
}

#[tokio::test]
async fn a_replayed_notification_is_a_duplicate_even_after_a_delete() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let user = fresh("replay");
    let owner = owner(&user);
    let batch = [notification(&user, 1, NOON)];
    let floor = valkey_floor();

    bounded(store.store(&batch, floor)).await.unwrap();
    let again = bounded(store.store(&batch, floor)).await.unwrap();
    bounded(store.delete(&owner, id(1))).await.unwrap();
    let after_delete = bounded(store.store(&batch, floor)).await.unwrap();

    assert_eq!(again, [StoreOutcome::Duplicate]);
    assert_eq!(after_delete, [StoreOutcome::Duplicate]);
    assert_eq!(
        bounded(store.list(&owner, None, 10))
            .await
            .unwrap()
            .items
            .len(),
        0
    );
}

#[tokio::test]
async fn a_pair_twice_in_a_batch_is_stored_once_and_other_owners_do_not_collide() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let (first, second) = (fresh("pair-a"), fresh("pair-b"));
    let batch = [
        notification(&first, 1, NOON),
        notification(&second, 1, NOON),
        notification(&first, 1, NOON),
    ];

    let outcomes = bounded(store.store(&batch, valkey_floor())).await.unwrap();

    assert_eq!(
        outcomes,
        [
            StoreOutcome::Stored,
            StoreOutcome::Stored,
            StoreOutcome::Duplicate
        ]
    );
    assert_eq!(
        bounded(store.list(&owner(&first), None, 10))
            .await
            .unwrap()
            .items
            .len(),
        1
    );
    assert_eq!(
        bounded(store.list(&owner(&second), None, 10))
            .await
            .unwrap()
            .items
            .len(),
        1
    );
}

#[tokio::test]
async fn an_owner_never_reads_or_changes_another_owners_notifications() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let (mine, other) = (fresh("mine"), fresh("other"));
    bounded(store.store(&[notification(&mine, 1, NOON)], valkey_floor()))
        .await
        .unwrap();

    assert_eq!(
        bounded(store.list(&owner(&other), None, 10))
            .await
            .unwrap()
            .items
            .len(),
        0
    );
    assert_eq!(bounded(store.mark_read(&owner(&other), id(1))).await, Ok(0));
    assert_eq!(bounded(store.delete(&owner(&other), id(1))).await, Ok(0));
    assert_eq!(
        bounded(store.unread_count(&owner(&mine))).await,
        Ok(UnreadCount::new(1))
    );
}

#[tokio::test]
async fn mark_all_read_clears_the_unread_count_and_keeps_the_notifications() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let user = fresh("markall");
    let batch: Vec<_> = (1..=3)
        .map(|n| notification(&user, n, &at(40_000 + u32::try_from(n).unwrap())))
        .collect();
    bounded(store.store(&batch, valkey_floor())).await.unwrap();

    bounded(store.mark_all_read(&owner(&user))).await.unwrap();

    assert_eq!(
        bounded(store.unread_count(&owner(&user))).await,
        Ok(UnreadCount::ZERO)
    );
    let page = bounded(store.list(&owner(&user), None, 10))
        .await
        .unwrap()
        .items;
    assert_eq!(page.len(), 3);
    assert!(page.iter().all(|stored| stored.notification.read));
}

#[tokio::test]
async fn a_notification_stored_read_is_not_counted() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let user = fresh("readfirst");
    let mut read = notification(&user, 1, NOON);
    read.read = true;

    bounded(store.store(&[read], valkey_floor())).await.unwrap();

    assert_eq!(
        bounded(store.unread_count(&owner(&user))).await,
        Ok(UnreadCount::ZERO)
    );
}

// ---- ordering and paging ----------------------------------------------------------------------

#[tokio::test]
async fn the_list_is_newest_first_by_the_time_of_the_event_and_arrival_order_breaks_ties() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let user = fresh("order");
    let batch = [
        notification(&user, 1, "2026-12-01T10:00:00Z"),
        notification(&user, 2, "2026-12-01T11:00:00Z"),
        notification(&user, 3, "2026-12-01T11:00:00Z"),
        notification(&user, 4, "2026-12-01T09:00:00Z"),
    ];

    bounded(store.store(&batch, valkey_floor())).await.unwrap();
    let page = bounded(store.list(&owner(&user), None, 10))
        .await
        .unwrap()
        .items;

    assert_eq!(ids(&page), [3, 2, 1, 4]);
}

#[tokio::test]
async fn the_score_is_the_millisecond_times_2048_plus_the_tie_break() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let user = fresh("score");
    let batch = [notification(&user, 1, NOON), notification(&user, 2, NOON)];

    bounded(store.store(&batch, valkey_floor())).await.unwrap();
    let page = bounded(store.list(&owner(&user), None, 10))
        .await
        .unwrap()
        .items;

    let base = 1_796_126_400_000_i64.saturating_mul(2048);
    assert_eq!(page[0].cursor.value(), base.saturating_add(1));
    assert_eq!(page[1].cursor.value(), base);
}

#[tokio::test]
async fn a_walk_by_cursor_visits_every_notification_once() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let user = fresh("walk");
    let owner = owner(&user);
    let batch: Vec<_> = (1..=25)
        .map(|n| notification(&user, n, &at(30_000 + u32::try_from(n).unwrap())))
        .collect();
    bounded(store.store(&batch, valkey_floor())).await.unwrap();

    let mut seen = Vec::new();
    let mut before: Option<HistoryCursor> = None;
    loop {
        let page = bounded(store.list(&owner, before, 10)).await.unwrap().items;
        if page.is_empty() {
            break;
        }
        seen.extend(ids(&page));
        before = page.last().map(|stored| stored.cursor);
    }

    assert_eq!(seen, (1..=25).rev().collect::<Vec<u128>>());
}

/// Every id of the history of `owner`, newest first, read `size` at a time by cursor.
async fn walk(
    store: &history_infrastructure::ValkeyNotificationRepository,
    owner: &history_domain::OwnerId,
    size: u32,
) -> Vec<u128> {
    let mut seen = Vec::new();
    let mut before: Option<HistoryCursor> = None;
    loop {
        let page = bounded(store.list(owner, before, size))
            .await
            .unwrap()
            .items;
        if page.is_empty() {
            return seen;
        }
        seen.extend(ids(&page));
        before = page.last().map(|stored| stored.cursor);
    }
}

#[tokio::test]
async fn a_burst_of_one_millisecond_far_over_the_cap_keeps_unique_items_that_page_exactly_once() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 10);
    let user = fresh("tiebreak");
    let batch: Vec<_> = (1..=2060).map(|n| notification(&user, n, NOON)).collect();

    let outcomes = bounded(store.store(&batch, valkey_floor())).await.unwrap();
    let seen = walk(&store, &owner(&user), 3).await;

    let stored: Vec<usize> = (0..outcomes.len())
        .filter(|place| outcomes[*place] == StoreOutcome::Stored)
        .collect();
    assert_eq!(stored, (11..=20).collect::<Vec<usize>>());
    assert_eq!(seen, (12..=21).rev().collect::<Vec<u128>>());
}

#[tokio::test]
async fn deleted_notifications_are_skipped_without_shortening_a_page() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let user = fresh("gaps");
    let owner = owner(&user);
    let batch: Vec<_> = (1..=6)
        .map(|n| notification(&user, n, &at(30_000 + u32::try_from(n).unwrap())))
        .collect();
    bounded(store.store(&batch, valkey_floor())).await.unwrap();
    for gone in [6, 5, 4] {
        bounded(store.delete(&owner, id(gone))).await.unwrap();
    }

    let page = bounded(store.list(&owner, None, 2)).await.unwrap().items;

    assert_eq!(ids(&page), [3, 2]);
}

// ---- retention --------------------------------------------------------------------------------

#[tokio::test]
async fn an_owner_keeps_the_newest_cap_and_an_older_arrival_is_over_the_cap() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 10);
    let user = fresh("cap");
    let owner = owner(&user);
    let batch: Vec<_> = (1..=12)
        .map(|n| notification(&user, n, &at(40_000 + u32::try_from(n).unwrap() * 10)))
        .collect();

    let outcomes = bounded(store.store(&batch, valkey_floor())).await.unwrap();
    let older = bounded(store.store(&[notification(&user, 99, &at(100))], valkey_floor()))
        .await
        .unwrap();
    let page = bounded(store.list(&owner, None, 100)).await.unwrap().items;

    assert_eq!(outcomes[..2], [StoreOutcome::OverCap; 2]);
    assert!(
        outcomes[2..]
            .iter()
            .all(|outcome| *outcome == StoreOutcome::Stored)
    );
    assert_eq!(older, [StoreOutcome::OverCap]);
    assert_eq!(ids(&page), (3..=12).rev().collect::<Vec<u128>>());
    assert_eq!(
        bounded(store.unread_count(&owner)).await,
        Ok(UnreadCount::new(10))
    );
}

#[tokio::test]
async fn a_replayed_notification_that_was_trimmed_stays_over_the_cap() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 10);
    let user = fresh("retrim");
    let owner = owner(&user);
    let batch: Vec<_> = (1..=11)
        .map(|n| notification(&user, n, &at(40_000 + u32::try_from(n).unwrap() * 10)))
        .collect();
    bounded(store.store(&batch, valkey_floor())).await.unwrap();

    let again = bounded(store.store(&batch[..1], valkey_floor()))
        .await
        .unwrap();
    let page = bounded(store.list(&owner, None, 100)).await.unwrap().items;

    assert_eq!(again, [StoreOutcome::OverCap]);
    assert_eq!(ids(&page), (2..=11).rev().collect::<Vec<u128>>());
}

#[tokio::test]
async fn a_replay_never_revives_a_trimmed_tombstone_or_evicts_a_live_notification() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 10);
    let user = fresh("revive");
    let owner = owner(&user);
    let same_millisecond = [
        notification(&user, 1, &at(40_000)),
        notification(&user, 2, &at(40_000)),
    ];
    let newer: Vec<_> = (3..=10)
        .map(|n| notification(&user, n, &at(40_000 + u32::try_from(n).unwrap())))
        .collect();
    bounded(store.store(&same_millisecond, valkey_floor()))
        .await
        .unwrap();
    bounded(store.store(&newer, valkey_floor())).await.unwrap();
    bounded(store.delete(&owner, id(1))).await.unwrap();
    let eleventh = [notification(&user, 11, &at(41_000))];
    bounded(store.store(&eleventh, valkey_floor()))
        .await
        .unwrap();

    let replay = bounded(store.store(&same_millisecond[..1], valkey_floor()))
        .await
        .unwrap();
    let page = bounded(store.list(&owner, None, 100)).await.unwrap().items;

    assert_eq!(replay, [StoreOutcome::OverCap]);
    assert_eq!(ids(&page), (2..=11).rev().collect::<Vec<u128>>());
    assert_eq!(
        bounded(store.unread_count(&owner)).await,
        Ok(UnreadCount::new(10))
    );
}

#[tokio::test]
async fn a_burst_of_one_millisecond_over_the_cap_keeps_the_newest_and_refuses_only_the_trimmed() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 10);
    let user = fresh("burst");
    let owner = owner(&user);
    let burst: Vec<_> = (1..=12).map(|n| notification(&user, n, NOON)).collect();

    let outcomes = bounded(store.store(&burst, valkey_floor())).await.unwrap();
    let page = bounded(store.list(&owner, None, 100)).await.unwrap().items;
    let replay_trimmed = bounded(store.store(&burst[..2], valkey_floor()))
        .await
        .unwrap();
    let replay_kept = bounded(store.store(&burst[2..4], valkey_floor()))
        .await
        .unwrap();
    let newer = bounded(store.store(&[notification(&user, 13, NOON)], valkey_floor()))
        .await
        .unwrap();

    assert_eq!(outcomes[..2], [StoreOutcome::OverCap; 2]);
    assert!(outcomes[2..].iter().all(|o| *o == StoreOutcome::Stored));
    assert_eq!(ids(&page), (3..=12).rev().collect::<Vec<u128>>());
    assert_eq!(replay_trimmed, [StoreOutcome::OverCap; 2]);
    assert_eq!(replay_kept, [StoreOutcome::Duplicate; 2]);
    assert_eq!(newer, [StoreOutcome::Stored]);
}

#[tokio::test]
async fn a_replay_from_a_millisecond_before_the_watermark_is_over_the_cap_whoever_it_is() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 10);
    let user = fresh("older");
    let batch: Vec<_> = (1..=12)
        .map(|n| notification(&user, n, &at(40_000 + u32::try_from(n).unwrap() * 10)))
        .collect();
    bounded(store.store(&batch, valkey_floor())).await.unwrap();

    let replay = bounded(store.store(&batch[..2], valkey_floor()))
        .await
        .unwrap();
    let stranger = bounded(store.store(&[notification(&user, 99, &at(100))], valkey_floor()))
        .await
        .unwrap();

    assert_eq!(replay, [StoreOutcome::OverCap; 2]);
    assert_eq!(stranger, [StoreOutcome::OverCap]);
}

#[tokio::test]
async fn a_replay_of_a_live_notification_of_a_trimmed_millisecond_is_still_a_duplicate() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 10);
    let user = fresh("liveagain");
    let batch: Vec<_> = (1..=2)
        .map(|n| notification(&user, n, &at(40_000)))
        .chain((3..=11).map(|n| notification(&user, n, &at(40_000 + u32::try_from(n).unwrap()))))
        .collect();
    bounded(store.store(&batch, valkey_floor())).await.unwrap();

    let replay = bounded(store.store(&batch[1..2], valkey_floor()))
        .await
        .unwrap();

    assert_eq!(replay, [StoreOutcome::Duplicate]);
}

#[tokio::test]
async fn the_keys_of_an_owner_and_its_trim_watermark_expire_together() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 10);
    let user = fresh("watermark");
    let batch: Vec<_> = (1..=11)
        .map(|n| notification(&user, n, &at(40_000 + u32::try_from(n).unwrap())))
        .collect();
    bounded(store.store(&batch, valkey_floor())).await.unwrap();

    let mut connection = raw().await;
    let mark: i64 = connection
        .hget(format!("nh:{{{user}}}:w"), "m")
        .await
        .unwrap();
    let ttl: i64 = connection.pttl(format!("nh:{{{user}}}:w")).await.unwrap();

    let midnight_ms = 1_796_126_400_000_i64 - 43_200_000;
    let trimmed = (midnight_ms + 40_001 * 1000).saturating_mul(2048);
    assert_eq!(mark, trimmed);
    assert!(ttl > 0 && ttl <= 86_400_000, "{ttl}");
}

#[tokio::test]
async fn a_notification_trimmed_later_in_its_own_batch_is_over_the_cap() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 10);
    let user = fresh("laterbatch");
    let owner = owner(&user);
    let kept: Vec<_> = (10..=19)
        .map(|n| notification(&user, n, &at(40_000 + u32::try_from(n).unwrap() * 10)))
        .collect();
    bounded(store.store(&kept, valkey_floor())).await.unwrap();
    let batch = [
        notification(&user, 1, &at(40_105)),
        notification(&user, 2, &at(41_000)),
        notification(&user, 3, &at(41_001)),
    ];

    let outcomes = bounded(store.store(&batch, valkey_floor())).await.unwrap();
    let page = bounded(store.list(&owner, None, 100)).await.unwrap().items;

    assert_eq!(
        outcomes,
        [
            StoreOutcome::OverCap,
            StoreOutcome::Stored,
            StoreOutcome::Stored
        ]
    );
    assert_eq!(ids(&page), [3, 2, 19, 18, 17, 16, 15, 14, 13, 12]);
}

#[tokio::test]
async fn a_prune_raises_the_watermark_to_the_highest_score_it_removed() {
    let (store, _metrics, clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let user = fresh("pruned");
    let batch = [
        notification(&user, 1, "2026-12-01T01:00:00Z"),
        notification(&user, 2, "2026-12-01T01:30:00Z"),
        notification(&user, 3, "2026-12-01T11:00:00Z"),
    ];
    bounded(store.store(&batch, valkey_floor())).await.unwrap();

    clock.set(valkey_later(14));
    bounded(store.list(&owner(&user), None, 10)).await.unwrap();

    let mut connection = raw().await;
    let mark: i64 = connection
        .hget(format!("nh:{{{user}}}:w"), "m")
        .await
        .unwrap();
    let ttl: i64 = connection.pttl(format!("nh:{{{user}}}:w")).await.unwrap();
    let half_past_one = (1_796_126_400_000_i64 - 37_800_000).saturating_mul(2048);
    assert_eq!(mark, half_past_one);
    assert!(ttl > 0 && ttl <= 86_400_000, "{ttl}");
}

#[tokio::test]
async fn a_tombstone_counts_toward_the_cap() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 10);
    let user = fresh("tomb");
    let owner = owner(&user);
    let batch: Vec<_> = (1..=10)
        .map(|n| notification(&user, n, &at(40_000 + u32::try_from(n).unwrap() * 10)))
        .collect();
    bounded(store.store(&batch, valkey_floor())).await.unwrap();
    bounded(store.delete(&owner, id(10))).await.unwrap();

    let outcomes = bounded(store.store(&[notification(&user, 11, &at(41_000))], valkey_floor()))
        .await
        .unwrap();
    let page = bounded(store.list(&owner, None, 100)).await.unwrap().items;

    assert_eq!(outcomes, [StoreOutcome::Stored]);
    assert_eq!(ids(&page), [11, 9, 8, 7, 6, 5, 4, 3, 2]);
}

#[tokio::test]
async fn nothing_older_than_the_time_to_live_is_read_or_counted() {
    let (store, _metrics, clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let user = fresh("ttl");
    let owner = owner(&user);
    let batch = [
        notification(&user, 1, "2026-12-01T01:00:00Z"),
        notification(&user, 2, "2026-12-01T11:00:00Z"),
    ];
    bounded(store.store(&batch, valkey_floor())).await.unwrap();

    clock.set(valkey_later(14));
    let page = bounded(store.list(&owner, None, 10)).await.unwrap().items;

    assert_eq!(ids(&page), [2]);
    assert_eq!(
        bounded(store.unread_count(&owner)).await,
        Ok(UnreadCount::new(1))
    );
    clock.set(valkey_later(36));
    assert_eq!(
        bounded(store.list(&owner, None, 10))
            .await
            .unwrap()
            .items
            .len(),
        0
    );
    assert_eq!(
        bounded(store.unread_count(&owner)).await,
        Ok(UnreadCount::ZERO)
    );
}

#[tokio::test]
async fn an_event_before_the_floor_is_expired_and_makes_no_key() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let user = fresh("expired");

    let outcomes = bounded(store.store(
        &[notification(&user, 1, "2026-11-01T00:00:00Z")],
        valkey_floor(),
    ))
    .await
    .unwrap();

    assert_eq!(outcomes, [StoreOutcome::Expired]);
    let mut connection = raw().await;
    let exists: i64 = connection.exists(format!("nh:{{{user}}}:z")).await.unwrap();
    assert_eq!(exists, 0);
}

#[tokio::test]
async fn every_key_of_an_owner_expires_with_the_time_to_live() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let user = fresh("pexpire");
    bounded(store.store(&[notification(&user, 1, NOON)], valkey_floor()))
        .await
        .unwrap();

    let mut connection = raw().await;
    for suffix in ["z", "b", "u"] {
        let ttl: i64 = connection
            .pttl(format!("nh:{{{user}}}:{suffix}"))
            .await
            .unwrap();
        assert!(ttl > 0 && ttl <= 86_400_000, "{suffix}: {ttl}");
    }
}

#[tokio::test]
async fn a_body_that_does_not_read_back_is_left_out_and_counted() {
    let (store, metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let user = fresh("garbage");
    bounded(store.store(&[notification(&user, 1, NOON)], valkey_floor()))
        .await
        .unwrap();
    let mut connection = raw().await;
    let rank = 1_796_126_400_000_i64
        .saturating_mul(2048)
        .saturating_add(500);
    let _: () = connection
        .zadd(
            format!("nh:{{{user}}}:z"),
            "00000000-0000-0000-0000-0000000000ff",
            rank,
        )
        .await
        .unwrap();
    let _: () = connection
        .hset(
            format!("nh:{{{user}}}:b"),
            "00000000-0000-0000-0000-0000000000ff",
            "garbage",
        )
        .await
        .unwrap();

    let page = bounded(store.list(&owner(&user), None, 10))
        .await
        .unwrap()
        .items;

    assert_eq!(ids(&page), [1]);
    assert_eq!(
        metrics.count(HistoryMetricCall::Skipped(
            history_domain::SkipReason::Invalid
        )),
        1
    );
}

/// Puts a body that does not read back at the rank of the second of the day `seconds`, plus 500.
async fn plant_garbage(user: &str, seconds: i64, id: &str) {
    let midnight_ms = 1_796_126_400_000_i64 - 43_200_000;
    let millis = midnight_ms.saturating_add(seconds.saturating_mul(1000));
    let rank = millis.saturating_mul(2048).saturating_add(500);
    let mut connection = raw().await;
    let _: () = connection
        .zadd(format!("nh:{{{user}}}:z"), id, rank)
        .await
        .unwrap();
    let _: () = connection
        .hset(format!("nh:{{{user}}}:b"), id, "garbage")
        .await
        .unwrap();
}

#[tokio::test]
async fn a_body_that_does_not_read_back_never_hides_an_older_notification_from_a_page() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let user = fresh("holes");
    let owner = owner(&user);
    let batch: Vec<_> = (1..=5)
        .map(|n| notification(&user, n, &at(40_000 + u32::try_from(n).unwrap() * 10)))
        .collect();
    bounded(store.store(&batch, valkey_floor())).await.unwrap();
    plant_garbage(&user, 40_040, "00000000-0000-0000-0000-0000000000f1").await;
    plant_garbage(&user, 40_030, "00000000-0000-0000-0000-0000000000f2").await;

    let middle = bounded(store.list(&owner, None, 3)).await.unwrap().items;
    let after = bounded(store.list(&owner, middle.last().map(|stored| stored.cursor), 3))
        .await
        .unwrap()
        .items;

    assert_eq!(ids(&middle), [5, 4, 3]);
    assert_eq!(ids(&after), [2, 1]);
    assert_eq!(walk(&store, &owner, 2).await, [5, 4, 3, 2, 1]);
}

/// The score of the first notification of the millisecond of [`NOON`].
const NOON_BASE: i64 = 1_796_126_400_000 * 2048;

/// Copies the body of notification `from` as notification `number` at `rank`.
async fn plant_copy(user: &str, from: u128, number: u128, rank: i64) {
    let mut connection = raw().await;
    let bodies = format!("nh:{{{user}}}:b");
    let body: Vec<u8> = connection
        .hget(&bodies, id(from).as_uuid().to_string())
        .await
        .unwrap();
    let name = id(number).as_uuid().to_string();
    let _: () = connection
        .zadd(format!("nh:{{{user}}}:z"), &name, rank)
        .await
        .unwrap();
    let _: () = connection.hset(&bodies, &name, body).await.unwrap();
}

async fn watermark(user: &str) -> (i64, usize) {
    let mut connection = raw().await;
    let key = format!("nh:{{{user}}}:w");
    let mark: i64 = connection.hget(&key, "m").await.unwrap();
    let fields: usize = connection.hlen(&key).await.unwrap();
    (mark, fields)
}

#[tokio::test]
async fn the_watermark_holds_at_most_the_cap_of_ids_and_closes_the_millisecond_past_it() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 2);
    let user = fresh("closed");
    let owner = owner(&user);
    let burst: Vec<_> = (1..=3000).map(|n| notification(&user, n, NOON)).collect();

    bounded(store.store(&burst, valkey_floor())).await.unwrap();
    let (mark, fields) = watermark(&user).await;
    let kept = ids(&bounded(store.list(&owner, None, 100)).await.unwrap().items);
    let replay = bounded(store.store(&burst, valkey_floor())).await.unwrap();

    assert_eq!(mark, NOON_BASE + 2047);
    assert_eq!(fields, 1);
    assert_eq!(kept.len(), 2);
    for (place, outcome) in replay.iter().enumerate() {
        let number = u128::try_from(place + 1).unwrap();
        let expected = if kept.contains(&number) {
            StoreOutcome::Duplicate
        } else {
            StoreOutcome::OverCap
        };
        assert_eq!(*outcome, expected, "{number}");
    }
}

#[tokio::test]
async fn the_watermark_keeps_exactly_the_cap_of_ids_and_does_not_close_the_millisecond_at_it() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 2);
    let user = fresh("atcap");
    let owner = owner(&user);
    let burst: Vec<_> = (1..=4).map(|n| notification(&user, n, NOON)).collect();

    bounded(store.store(&burst, valkey_floor())).await.unwrap();
    let (mark, fields) = watermark(&user).await;
    let replay = bounded(store.store(&burst, valkey_floor())).await.unwrap();
    let newer = bounded(store.store(&[notification(&user, 5, NOON)], valkey_floor()))
        .await
        .unwrap();
    let page = bounded(store.list(&owner, None, 100)).await.unwrap().items;

    assert_eq!((mark, fields), (NOON_BASE + 1, 3));
    assert_eq!(
        replay,
        [
            StoreOutcome::OverCap,
            StoreOutcome::OverCap,
            StoreOutcome::Duplicate,
            StoreOutcome::Duplicate
        ]
    );
    assert_eq!(newer, [StoreOutcome::Stored]);
    assert_eq!(ids(&page), [5, 4]);
}

#[tokio::test]
async fn a_newcomer_of_a_millisecond_whose_tie_break_is_used_up_is_over_the_cap() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let user = fresh("usedup");
    let owner = owner(&user);
    bounded(store.store(&[notification(&user, 1, NOON)], valkey_floor()))
        .await
        .unwrap();
    plant_copy(&user, 1, 2, NOON_BASE + 2047).await;

    let outcomes = bounded(store.store(&[notification(&user, 3, NOON)], valkey_floor()))
        .await
        .unwrap();
    let later = bounded(store.store(&[notification(&user, 4, &at(43_201))], valkey_floor()))
        .await
        .unwrap();
    let page = bounded(store.list(&owner, None, 100)).await.unwrap().items;

    assert_eq!(outcomes, [StoreOutcome::OverCap]);
    assert_eq!(later, [StoreOutcome::Stored]);
    assert_eq!(ids(&page), [4, 2, 1]);
}

#[tokio::test]
async fn a_cursor_held_across_the_last_tie_break_of_a_millisecond_sees_no_item_twice() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let user = fresh("held");
    let owner = owner(&user);
    bounded(store.store(&[notification(&user, 1, NOON)], valkey_floor()))
        .await
        .unwrap();
    plant_copy(&user, 1, 2, NOON_BASE + 2045).await;
    plant_copy(&user, 1, 3, NOON_BASE + 2046).await;
    let first = bounded(store.list(&owner, None, 2)).await.unwrap().items;

    let last_slot = bounded(store.store(&[notification(&user, 4, NOON)], valkey_floor()))
        .await
        .unwrap();
    let used_up = bounded(store.store(&[notification(&user, 5, NOON)], valkey_floor()))
        .await
        .unwrap();
    let rest = bounded(store.list(&owner, first.last().map(|stored| stored.cursor), 100))
        .await
        .unwrap()
        .items;
    let all = bounded(store.list(&owner, None, 100)).await.unwrap().items;

    assert_eq!(ids(&first), [3, 2]);
    assert_eq!(last_slot, [StoreOutcome::Stored]);
    assert_eq!(used_up, [StoreOutcome::OverCap]);
    assert_eq!(ids(&rest), [1]);
    assert_eq!(ids(&all), [4, 3, 2, 1]);
}

#[tokio::test]
async fn a_page_over_a_history_of_lost_bodies_takes_two_round_trips_at_most() {
    let (store, metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let user = fresh("garbage");
    let owner = owner(&user);
    bounded(store.store(&[notification(&user, 1, &at(40_000))], valkey_floor()))
        .await
        .unwrap();
    for seconds in 1..100_i64 {
        let name = id(u128::try_from(1000 + seconds).unwrap())
            .as_uuid()
            .to_string();
        plant_garbage(&user, 40_000 + seconds, &name).await;
    }
    let before = metrics.count(HistoryMetricCall::DatabaseUp(true));

    let page = bounded(store.list(&owner, None, 1)).await.unwrap().items;

    let trips = metrics.count(HistoryMetricCall::DatabaseUp(true)) - before;
    assert_eq!(ids(&page), [1]);
    assert_eq!(trips, 2);
}

// ---- the cluster ------------------------------------------------------------------------------

/// The slot ranges of the three masters of the test cluster.
const RANGES: [(u16, u16); 3] = [(0, 5460), (5461, 10922), (10923, 16383)];

async fn slot_of(connection: &mut redis::cluster_async::ClusterConnection, key: &str) -> u16 {
    redis::cmd("CLUSTER")
        .arg("KEYSLOT")
        .arg(key)
        .query_async::<u16>(connection)
        .await
        .unwrap()
}

/// Owners that together have a slot in each of the three ranges, `per_range` of each.
async fn owners_across_the_cluster(per_range: usize) -> Vec<String> {
    let mut connection = raw().await;
    let mut found: [Vec<String>; 3] = [Vec::new(), Vec::new(), Vec::new()];
    let prefix = fresh("slot");
    for n in 0..10_000 {
        let name = format!("{prefix}-{n}");
        let slot = slot_of(&mut connection, &format!("nh:{{{name}}}:z")).await;
        let range = RANGES
            .iter()
            .position(|(low, high)| (*low..=*high).contains(&slot))
            .unwrap();
        if found[range].len() < per_range {
            found[range].push(name);
        }
        if found.iter().all(|owners| owners.len() == per_range) {
            break;
        }
    }
    assert!(found.iter().all(|owners| owners.len() == per_range));
    found.concat()
}

#[tokio::test]
async fn the_seven_keys_of_an_owner_share_one_slot() {
    let mut connection = raw().await;
    for user in owners_across_the_cluster(4).await {
        let mut slots = Vec::new();
        for suffix in ["z", "b", "u", "w", "s", "k", "n"] {
            slots.push(slot_of(&mut connection, &format!("nh:{{{user}}}:{suffix}")).await);
        }
        assert!(slots.iter().all(|slot| *slot == slots[0]), "{slots:?}");
    }
}

#[tokio::test]
async fn a_command_over_the_keys_of_two_slots_fails_with_crossslot() {
    let owners = owners_across_the_cluster(1).await;
    let mut connection = raw().await;
    let key = |user: &str| format!("nh:{{{user}}}:u");

    let failure = redis::cmd("SUNION")
        .arg(key(&owners[0]))
        .arg(key(&owners[1]))
        .query_async::<Value>(&mut connection)
        .await
        .unwrap_err();

    assert_eq!(failure.code(), Some("CROSSSLOT"));
}

#[tokio::test]
async fn every_operation_runs_on_every_node_without_a_crossslot_error() {
    let seeds = valkey_urls();
    for seed in &seeds {
        let owners = owners_across_the_cluster(8).await;
        let (store, metrics, _clock) = valkey_repository(std::slice::from_ref(seed), DAY, 100);
        for user in &owners {
            let owner = owner(user);
            let batch = [notification(user, 1, NOON), notification(user, 2, NOON)];
            let stored = bounded(store.store(&batch, valkey_floor())).await.unwrap();
            let page = bounded(store.list(&owner, None, 10)).await.unwrap().items;
            let unread = bounded(store.unread_count(&owner)).await.unwrap();
            let marked = bounded(store.mark_read(&owner, id(1))).await.unwrap();
            let removed = bounded(store.delete(&owner, id(2))).await.unwrap();
            bounded(store.mark_all_read(&owner)).await.unwrap();

            assert_eq!(stored.len(), 2);
            assert!(ids(&page).len() <= 2);
            assert!(unread.value() <= 2);
            assert_eq!((marked, removed), (1, 1));
        }
        assert_eq!(metrics.count(HistoryMetricCall::DatabaseUp(false)), 0);
    }
}

/// The answer of a node to one inline command over a plain socket.
#[expect(
    clippy::disallowed_methods,
    reason = "the test speaks RESP to one node to see its redirection"
)]
fn ask(port: u16, command: &str) -> String {
    use std::io::{Read as _, Write as _};
    let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .write_all(format!("{command}\r\n").as_bytes())
        .unwrap();
    let mut buffer = [0_u8; 256];
    let read = stream.read(&mut buffer).unwrap();
    String::from_utf8_lossy(&buffer[..read]).into_owned()
}

#[tokio::test]
async fn a_node_that_does_not_own_the_slot_answers_moved_and_the_client_follows_it() {
    let owners = owners_across_the_cluster(1).await;
    let user = owners[2].clone();
    let key = format!("nh:{{{user}}}:z");
    let first_node_answer = ask(7001, &format!("ZCARD {key}"));
    let (store, metrics, _clock) =
        valkey_repository(&["redis://localhost:7001".to_owned()], DAY, 100);

    let outcomes = bounded(store.store(&[notification(&user, 1, NOON)], valkey_floor()))
        .await
        .unwrap();
    let page = bounded(store.list(&owner(&user), None, 10))
        .await
        .unwrap()
        .items;

    assert!(
        first_node_answer.starts_with("-MOVED "),
        "{first_node_answer}"
    );
    assert_eq!(outcomes, [StoreOutcome::Stored]);
    assert_eq!(ids(&page), [1]);
    assert_eq!(metrics.count(HistoryMetricCall::DatabaseUp(false)), 0);
}

#[tokio::test]
async fn a_batch_of_more_owners_than_the_limit_answers_in_the_order_of_the_batch() {
    let (store, metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let users: Vec<String> = (0..150).map(|n| fresh(&format!("fan{n}"))).collect();
    let batch: Vec<_> = users
        .iter()
        .flat_map(|user| {
            [
                notification(user, 1, NOON),
                notification(user, 2, NOON),
                notification(user, 1, NOON),
            ]
        })
        .collect();

    let outcomes = bounded(store.store(&batch, valkey_floor())).await.unwrap();

    let expected: Vec<_> = users
        .iter()
        .flat_map(|_| {
            [
                StoreOutcome::Stored,
                StoreOutcome::Stored,
                StoreOutcome::Duplicate,
            ]
        })
        .collect();
    assert_eq!(outcomes, expected);
    for user in [&users[0], &users[75], &users[149]] {
        let page = bounded(store.list(&owner(user), None, 10))
            .await
            .unwrap()
            .items;
        assert_eq!(ids(&page), [2, 1]);
    }
    assert_eq!(metrics.count(HistoryMetricCall::DatabaseUp(false)), 0);
}

#[tokio::test]
async fn concurrent_stores_of_one_owner_keep_the_cap_and_lose_nothing() {
    let (store, _metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let store = std::sync::Arc::new(store);
    let user = fresh("race");
    let mut tasks = tokio::task::JoinSet::new();
    for n in 1..=32_u32 {
        let (store, user) = (std::sync::Arc::clone(&store), user.clone());
        tasks.spawn(async move {
            let item = notification(&user, u128::from(n), &at(40_000 + n));
            store.store(&[item], valkey_floor()).await
        });
    }
    while let Some(done) = bounded(tasks.join_next()).await {
        assert_eq!(done.unwrap().unwrap(), [StoreOutcome::Stored]);
    }

    let page = bounded(store.list(&owner(&user), None, 100))
        .await
        .unwrap()
        .items;

    assert_eq!(page.len(), 32);
    assert_eq!(
        bounded(store.unread_count(&owner(&user))).await,
        Ok(UnreadCount::new(32))
    );
}

// ---- failure ----------------------------------------------------------------------------------

#[tokio::test]
async fn an_unreachable_cluster_is_unavailable_within_the_limit() {
    let urls = ["redis://127.0.0.1:1".to_owned()];
    let (store, metrics, _clock) = valkey_repository(&urls, DAY, 100);
    let user = owner(&fresh("dead"));

    let outcome = bounded(store.list(&user, None, 10)).await;

    assert_eq!(outcome, Err(HistoryError::Unavailable));
    assert_eq!(metrics.count(HistoryMetricCall::DatabaseUp(false)), 1);
}

#[tokio::test]
async fn concurrent_calls_to_an_unreachable_cluster_share_the_failure_of_one_connect() {
    let urls = ["redis://127.0.0.1:1".to_owned()];
    let (store, metrics, _clock) = valkey_repository(&urls, DAY, 100);

    let (first, second, third) = tokio::join!(
        bounded(store.probe()),
        bounded(store.probe()),
        bounded(store.probe())
    );

    assert_eq!(first, Err(HistoryError::Unavailable));
    assert_eq!(second, Err(HistoryError::Unavailable));
    assert_eq!(third, Err(HistoryError::Unavailable));
    assert_eq!(metrics.count(HistoryMetricCall::DatabaseUp(false)), 3);
}

#[tokio::test]
async fn the_probe_of_a_working_cluster_succeeds_and_sets_the_gauge_up() {
    let (store, metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);

    assert_eq!(bounded(store.probe()).await, Ok(()));
    assert_eq!(metrics.calls(), [HistoryMetricCall::DatabaseUp(true)]);
}

#[tokio::test]
async fn a_call_that_fails_after_connecting_is_a_server_failure_and_the_next_call_works() {
    let link = ValkeyLink::new(&valkey_urls(), TEST_LIMIT, TEST_LIMIT).unwrap();
    let mut script = redis::cmd("EVAL");
    script.arg("return redis.call('no-such-command')").arg(0);
    let broken = Request::Command(script);
    let ping = Request::Command(redis::cmd("PING"));

    assert!(bounded(link.call(&ping)).await.is_ok());
    assert_eq!(bounded(link.call(&broken)).await, Err(Failure::Server));
    assert!(bounded(link.call(&ping)).await.is_ok());
}

#[expect(
    clippy::disallowed_methods,
    reason = "integration tests open the sockets their subject talks to"
)]
#[tokio::test]
async fn a_cluster_that_never_answers_is_a_timeout_of_the_link() {
    // A socket that accepts and never answers: the client waits for the topology until the link gives up.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let urls = vec![format!("redis://{}", listener.local_addr().unwrap())];
    let link = ValkeyLink::new(&urls, Duration::from_millis(300), TEST_LIMIT).unwrap();
    let request = Request::Command(redis::cmd("PING"));

    let failure = bounded(link.call(&request)).await.unwrap_err();
    drop(listener);

    assert_eq!(failure, Failure::Timeout);
}

// ---- the progress mark ------------------------------------------------------------------------

fn progress_on(urls: &[String], group: &str, refresh: Duration) -> ValkeyProgress {
    progress_waiting(urls, group, refresh, Duration::ZERO)
}

fn progress_waiting(
    urls: &[String],
    group: &str,
    refresh: Duration,
    fetch_wait: Duration,
) -> ValkeyProgress {
    let link = ValkeyLink::new(urls, Duration::from_secs(5), Duration::from_secs(5)).unwrap();
    ValkeyProgress::new(
        link,
        &ConsumerGroup::new(group.to_owned()).unwrap(),
        refresh,
        fetch_wait,
    )
}

#[tokio::test]
async fn the_progress_mark_keeps_the_maximum_and_a_missing_mark_reads_none() {
    let progress = progress_on(&valkey_urls(), &fresh("mark"), Duration::from_secs(60));

    assert_eq!(bounded(progress.processed()).await, Ok(None));
    for position in [10, 7, 12] {
        bounded(progress.record(position)).await.unwrap();
    }
    let after_three = bounded(progress.processed()).await;
    bounded(progress.record(9)).await.unwrap();
    let after_smaller = bounded(progress.processed()).await;

    assert_eq!(after_three, Ok(Some(12)));
    assert_eq!(after_smaller, Ok(Some(12)));
}

#[tokio::test]
async fn a_position_that_no_cursor_can_carry_is_kept_as_the_largest_key() {
    let progress = progress_on(&valkey_urls(), &fresh("mark"), Duration::from_secs(60));

    bounded(progress.record(u64::MAX)).await.unwrap();

    assert_eq!(bounded(progress.processed()).await, Ok(Some(MAX_SYNC_KEY)));
}

async fn mark_ttl(group: &str) -> i64 {
    redis::cmd("PTTL")
        .arg(format!("nh:{{progress:{group}}}"))
        .query_async(&mut raw().await)
        .await
        .unwrap()
}

#[tokio::test]
async fn a_write_renews_the_expiry_of_the_progress_mark() {
    let group = fresh("mark");
    let progress = progress_on(&valkey_urls(), &group, Duration::from_secs(2));
    bounded(progress.record(5)).await.unwrap();
    let first = mark_ttl(&group).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let later = mark_ttl(&group).await;

    bounded(progress.record(5)).await.unwrap();
    let renewed = mark_ttl(&group).await;

    assert!(first <= 6000 && later < first, "{first} {later}");
    assert!(renewed > later && renewed <= 6000, "{later} {renewed}");
    assert_eq!(bounded(progress.processed()).await, Ok(Some(5)));
}

#[tokio::test]
async fn the_progress_mark_has_the_expiry_of_three_refreshes() {
    let group = fresh("mark");
    let progress = progress_on(&valkey_urls(), &group, Duration::from_secs(2));
    bounded(progress.record(5)).await.unwrap();

    let mut connection = raw().await;
    let remaining: i64 = redis::cmd("PTTL")
        .arg(format!("nh:{{progress:{group}}}"))
        .query_async(&mut connection)
        .await
        .unwrap();

    assert!((1..=6000).contains(&remaining), "{remaining}");
    assert!(remaining > 3000, "{remaining}");
}

#[tokio::test]
async fn the_progress_mark_outlives_one_idle_round_of_the_consumer() {
    let group = fresh("mark");
    let progress = progress_waiting(
        &valkey_urls(),
        &group,
        Duration::from_secs(1),
        Duration::from_secs(5),
    );
    bounded(progress.record(5)).await.unwrap();

    let remaining = mark_ttl(&group).await;

    assert!((5001..=6000).contains(&remaining), "{remaining}");
}

#[tokio::test]
async fn two_groups_never_share_a_mark() {
    let first = progress_on(&valkey_urls(), &fresh("mark-a"), Duration::from_secs(60));
    let second = progress_on(&valkey_urls(), &fresh("mark-b"), Duration::from_secs(60));

    bounded(first.record(30)).await.unwrap();
    bounded(second.record(4)).await.unwrap();

    assert_eq!(bounded(first.processed()).await, Ok(Some(30)));
    assert_eq!(bounded(second.processed()).await, Ok(Some(4)));
}

#[tokio::test]
async fn the_progress_mark_is_written_and_read_on_every_node_without_a_crossslot_error() {
    for seed in valkey_urls() {
        for group in owners_across_the_cluster(3).await {
            let progress =
                progress_on(std::slice::from_ref(&seed), &group, Duration::from_secs(60));

            bounded(progress.record(8)).await.unwrap();

            assert_eq!(bounded(progress.processed()).await, Ok(Some(8)));
        }
    }
}

// ---- the arrival index (story 2.3) -------------------------------------------------------------

const EPOCH: Epoch = Epoch::new(0x0123_4567_89ab_cdef);

fn key_of(user: &str, suffix: &str) -> String {
    format!("nh:{{{user}}}:{suffix}")
}

async fn meta(user: &str) -> std::collections::HashMap<String, String> {
    raw().await.hgetall(key_of(user, "n")).await.unwrap()
}

async fn arrival(user: &str) -> Vec<(String, u64)> {
    let scored: Vec<(String, f64)> = raw()
        .await
        .zrange_withscores(key_of(user, "s"), 0, -1)
        .await
        .unwrap();
    scored
        .into_iter()
        .map(|(id, score)| (id, format!("{score}").parse().unwrap()))
        .collect()
}

#[tokio::test]
async fn an_ingest_gives_every_key_of_the_owner_an_expiry() {
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    let user = fresh("expiry");
    let batch = [keyed(&user, 1, NOON, 7, Some("project-a"))];

    bounded(store.store(&batch, valkey_floor())).await.unwrap();

    let mut connection = raw().await;
    let ttl = u64::try_from(DAY.as_millis()).unwrap();
    for suffix in ["z", "b", "u", "s", "k"] {
        let left: i64 = connection.pttl(key_of(&user, suffix)).await.unwrap();
        assert!(
            (1..=i64::try_from(ttl).unwrap()).contains(&left),
            "{suffix}: {left}"
        );
    }
    let life: i64 = connection.pttl(key_of(&user, "n")).await.unwrap();
    let week = i64::try_from(7 * ttl).unwrap();
    assert!(life > week - 60_000 && life <= week, "{life}");
}

#[tokio::test]
async fn the_meta_hash_outlives_the_ttl_by_a_day_when_that_is_longer_than_a_week() {
    let ten_days = Duration::from_hours(240);
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), ten_days, 100, EPOCH);
    let user = fresh("long-life");

    bounded(store.store(
        &[keyed(&user, 1, NOON, 7, None)],
        valkey_now_floor(ten_days),
    ))
    .await
    .unwrap();

    let life: i64 = raw().await.pttl(key_of(&user, "n")).await.unwrap();
    let eleven_days = i64::try_from(Duration::from_hours(264).as_millis()).unwrap();
    assert!(life > eleven_days - 60_000 && life <= eleven_days, "{life}");
}

fn valkey_now_floor(ttl: Duration) -> std::time::SystemTime {
    crate::support::valkey_now().checked_sub(ttl).unwrap()
}

#[tokio::test]
async fn the_body_is_the_codec_version_1_body_whatever_the_key_and_the_project() {
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    let user = fresh("body");
    let batch = [keyed(&user, 1, NOON, 7, Some("project-a"))];

    bounded(store.store(&batch, valkey_floor())).await.unwrap();

    let body: Vec<u8> = raw()
        .await
        .hget(key_of(&user, "b"), id(1).as_uuid().to_string())
        .await
        .unwrap();
    assert_eq!(body, codec::encode(&notification(&user, 1, NOON)));
    assert_eq!(body[0], b'1');
}

#[tokio::test]
async fn the_key_is_the_score_of_the_arrival_set_and_the_project_is_kept_only_when_there_is_one() {
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    let user = fresh("arrival");
    let batch = [
        keyed(&user, 1, NOON, 7, Some("project-a")),
        keyed(&user, 2, NOON, 9, None),
        notification(&user, 3, NOON),
    ];

    let outcomes = bounded(store.store(&batch, valkey_floor())).await.unwrap();

    assert_eq!(outcomes, [StoreOutcome::Stored; 3]);
    let scores: std::collections::BTreeMap<String, u64> =
        arrival(&user).await.into_iter().collect();
    assert_eq!(scores[&id(1).as_uuid().to_string()], 7);
    assert_eq!(scores[&id(2).as_uuid().to_string()], 9);
    assert_eq!(scores[&id(3).as_uuid().to_string()], 0);
    let projects: std::collections::HashMap<String, String> =
        raw().await.hgetall(key_of(&user, "k")).await.unwrap();
    assert_eq!(
        projects,
        std::collections::HashMap::from([(id(1).as_uuid().to_string(), "project-a".to_owned())])
    );
    let meta = meta(&user).await;
    assert_eq!(meta["h"], "9");
    assert_eq!(meta["f"], "0");
}

#[tokio::test]
async fn a_duplicate_an_expired_and_an_over_cap_notification_change_neither_s_nor_h() {
    let (store, clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 2, EPOCH);
    let user = fresh("refused");
    bounded(store.store(
        &[
            keyed(&user, 1, &at(43_200), 10, None),
            keyed(&user, 2, &at(43_201), 11, None),
        ],
        valkey_floor(),
    ))
    .await
    .unwrap();
    // 1 is trimmed by the newcomer 3; 4 is older than the trim watermark; 5 is a replay of 2.
    bounded(store.store(&[keyed(&user, 3, &at(43_300), 12, None)], valkey_floor()))
        .await
        .unwrap();
    let before = (arrival(&user).await, meta(&user).await);

    let outcomes = bounded(store.store(
        &[
            keyed(&user, 4, &at(43_000), 90, None),
            keyed(&user, 2, &at(43_201), 91, None),
            keyed(&user, 6, "2020-01-01T00:00:00Z", 92, None),
        ],
        valkey_floor(),
    ))
    .await
    .unwrap();

    assert_eq!(
        outcomes,
        [
            StoreOutcome::OverCap,
            StoreOutcome::Duplicate,
            StoreOutcome::Expired
        ]
    );
    assert_eq!((arrival(&user).await, meta(&user).await), before);
    drop(clock);
}

#[tokio::test]
async fn the_first_ingest_takes_the_epoch_from_the_candidate_and_later_ones_keep_it() {
    let user = fresh("epoch");
    let (first, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    let (second, _clock) =
        valkey_repository_with_epoch(&valkey_urls(), DAY, 100, Epoch::new(0xfeed));

    bounded(first.store(&[keyed(&user, 1, NOON, 5, None)], valkey_floor()))
        .await
        .unwrap();
    bounded(second.store(&[keyed(&user, 2, NOON, 6, None)], valkey_floor()))
        .await
        .unwrap();

    assert_eq!(meta(&user).await["e"], "0123456789abcdef");
}

#[tokio::test]
async fn a_replayed_batch_changes_nothing_and_the_revision_rises_once_per_storing_ingest() {
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    let user = fresh("revision");
    let batch = [
        keyed(&user, 1, NOON, 5, None),
        keyed(&user, 2, NOON, 6, None),
    ];

    bounded(store.store(&batch, valkey_floor())).await.unwrap();
    let once = (arrival(&user).await, meta(&user).await);
    let replay = bounded(store.store(&batch, valkey_floor())).await.unwrap();
    let twice = (arrival(&user).await, meta(&user).await);
    bounded(store.store(&[keyed(&user, 3, NOON, 7, None)], valkey_floor()))
        .await
        .unwrap();

    assert_eq!(once.1["r"], "1");
    assert_eq!(replay, [StoreOutcome::Duplicate; 2]);
    assert_eq!(once, twice);
    assert_eq!(meta(&user).await["r"], "2");
    assert_eq!(meta(&user).await["h"], "7");
}

#[tokio::test]
async fn two_tasks_that_ingest_for_one_owner_leave_every_stored_key_in_s_exactly_once() {
    let user = fresh("concurrent");
    let (one, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 200, EPOCH);
    let (two, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 200, EPOCH);
    let batches = |offset: u128| -> Vec<_> {
        (0..100_u128)
            .map(|n| {
                let number = 2 * n + offset;
                keyed(&user, number, NOON, u64::try_from(number).unwrap(), None)
            })
            .collect()
    };
    let (odd, even) = (batches(1), batches(2));

    tokio::join!(
        async {
            for chunk in odd.chunks(1) {
                bounded(one.store(chunk, valkey_floor())).await.unwrap();
            }
        },
        async {
            for chunk in even.chunks(1) {
                bounded(two.store(chunk, valkey_floor())).await.unwrap();
            }
        }
    );

    let scores: std::collections::BTreeSet<u64> = arrival(&user)
        .await
        .into_iter()
        .map(|(_, score)| score)
        .collect();
    assert_eq!(scores.len(), 200);
    assert_eq!(scores.first(), Some(&1));
    assert_eq!(scores.last(), Some(&200));
    assert_eq!(meta(&user).await["h"], "200");
    assert_eq!(meta(&user).await["r"], "200");
}

#[tokio::test]
async fn a_meta_hash_that_expired_while_the_arrival_set_lives_gets_a_new_epoch() {
    let user = fresh("new-epoch");
    let (first, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    let (later, _clock) =
        valkey_repository_with_epoch(&valkey_urls(), DAY, 100, Epoch::new(0xbeef));
    bounded(first.store(&[keyed(&user, 1, NOON, 5, None)], valkey_floor()))
        .await
        .unwrap();
    let _: i64 = raw().await.del(key_of(&user, "n")).await.unwrap();

    bounded(later.unread_count(&owner(&user))).await.unwrap();

    let meta = meta(&user).await;
    assert_eq!(meta["e"], "000000000000beef");
    assert_eq!(meta["h"], "5");
    assert_eq!(meta["f"], "0");
}

#[tokio::test]
async fn the_floor_takes_the_highest_key_when_the_arrival_set_is_gone_and_the_meta_hash_lives() {
    let user = fresh("floor");
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    bounded(store.store(
        &[
            keyed(&user, 1, NOON, 5, None),
            keyed(&user, 2, NOON, 8, None),
        ],
        valkey_floor(),
    ))
    .await
    .unwrap();
    for suffix in ["z", "b", "u", "s", "k", "w"] {
        let _: i64 = raw().await.del(key_of(&user, suffix)).await.unwrap();
    }

    bounded(store.unread_count(&owner(&user))).await.unwrap();

    let meta = meta(&user).await;
    assert_eq!(meta["e"], "0123456789abcdef");
    assert_eq!(meta["f"], "8");
    assert_eq!(meta["h"], "8");
}

#[tokio::test]
async fn an_owner_without_any_key_gets_no_meta_hash_from_a_read() {
    let user = fresh("untouched");
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);

    bounded(store.unread_count(&owner(&user))).await.unwrap();

    let exists: bool = raw().await.exists(key_of(&user, "n")).await.unwrap();
    assert!(!exists);
}

// ---- the floor and the revision ---------------------------------------------------------------

async fn project_of(user: &str, id: u128) -> Option<String> {
    raw()
        .await
        .hget(key_of(user, "k"), id_text(id))
        .await
        .unwrap()
}

fn id_text(number: u128) -> String {
    uuid::Uuid::from_u128(number).to_string()
}

fn members(arrival: &[(String, u64)]) -> Vec<String> {
    arrival.iter().map(|(id, _)| id.clone()).collect()
}

#[tokio::test]
async fn the_cap_trim_removes_the_entry_from_s_and_k_raises_the_floor_and_the_revision() {
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 2, EPOCH);
    let user = fresh("trim-floor");
    bounded(store.store(
        &[
            keyed(&user, 1, &at(43_200), 10, Some("alpha")),
            keyed(&user, 2, &at(43_201), 11, None),
        ],
        valkey_floor(),
    ))
    .await
    .unwrap();

    bounded(store.store(&[keyed(&user, 3, &at(43_300), 12, None)], valkey_floor()))
        .await
        .unwrap();

    let meta = meta(&user).await;
    assert_eq!(meta["f"], "10");
    assert_eq!(meta["h"], "12");
    assert_eq!(meta["r"], "3");
    assert_eq!(members(&arrival(&user).await), [id_text(2), id_text(3)]);
    assert_eq!(project_of(&user, 1).await, None);
}

#[tokio::test]
async fn trimming_a_tombstone_leaves_the_floor_and_the_revision_as_they_were() {
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 2, EPOCH);
    let user = fresh("trim-tombstone");
    bounded(store.store(
        &[
            keyed(&user, 1, &at(43_200), 10, None),
            keyed(&user, 2, &at(43_201), 11, None),
        ],
        valkey_floor(),
    ))
    .await
    .unwrap();
    assert_eq!(bounded(store.delete(&owner(&user), id(1))).await, Ok(1));
    assert_eq!(meta(&user).await["r"], "2");

    bounded(store.store(&[keyed(&user, 3, &at(43_300), 12, None)], valkey_floor()))
        .await
        .unwrap();

    let meta = meta(&user).await;
    assert_eq!(meta["f"], "0");
    assert_eq!(meta["r"], "3");
    assert_eq!(members(&arrival(&user).await), [id_text(2), id_text(3)]);
}

#[tokio::test]
async fn a_notification_trimmed_in_its_own_call_changes_nothing_in_s_floor_or_revision() {
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 2, EPOCH);
    let user = fresh("trim-own");
    let batch = [
        keyed(&user, 1, &at(43_200), 10, Some("alpha")),
        keyed(&user, 2, &at(43_201), 11, None),
        keyed(&user, 3, &at(43_202), 12, None),
    ];

    let outcomes = bounded(store.store(&batch, valkey_floor())).await.unwrap();

    assert_eq!(
        outcomes,
        [
            StoreOutcome::OverCap,
            StoreOutcome::Stored,
            StoreOutcome::Stored
        ]
    );
    let meta = meta(&user).await;
    assert_eq!(meta["f"], "0");
    assert_eq!(meta["h"], "12");
    assert_eq!(meta["r"], "1");
    assert_eq!(members(&arrival(&user).await), [id_text(2), id_text(3)]);
    assert_eq!(project_of(&user, 1).await, None);
}

#[tokio::test]
async fn the_ttl_prune_removes_live_entries_read_ones_included_and_raises_floor_and_revision() {
    let (store, clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    let user = fresh("prune-floor");
    bounded(store.store(
        &[
            keyed(&user, 1, "2026-12-01T01:00:00Z", 10, Some("alpha")),
            keyed(&user, 2, "2026-12-01T01:30:00Z", 11, None),
            keyed(&user, 3, "2026-12-01T11:00:00Z", 12, None),
        ],
        valkey_floor(),
    ))
    .await
    .unwrap();
    assert_eq!(bounded(store.mark_read(&owner(&user), id(2))).await, Ok(1));
    assert_eq!(meta(&user).await["r"], "2");

    clock.set(valkey_later(14));
    bounded(store.unread_count(&owner(&user))).await.unwrap();

    let meta = meta(&user).await;
    assert_eq!(meta["f"], "11");
    assert_eq!(meta["h"], "12");
    assert_eq!(meta["r"], "4");
    assert_eq!(members(&arrival(&user).await), [id_text(3)]);
    assert_eq!(project_of(&user, 1).await, None);
}

#[tokio::test]
async fn the_ttl_prune_of_a_tombstone_leaves_the_floor_and_the_revision() {
    let (store, clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    let user = fresh("prune-tombstone");
    bounded(store.store(
        &[
            keyed(&user, 1, "2026-12-01T01:00:00Z", 10, None),
            keyed(&user, 2, "2026-12-01T11:00:00Z", 11, None),
        ],
        valkey_floor(),
    ))
    .await
    .unwrap();
    assert_eq!(bounded(store.delete(&owner(&user), id(1))).await, Ok(1));
    assert_eq!(meta(&user).await["r"], "2");

    clock.set(valkey_later(14));
    bounded(store.unread_count(&owner(&user))).await.unwrap();

    let meta = meta(&user).await;
    assert_eq!(meta["f"], "0");
    assert_eq!(meta["r"], "2");
    assert_eq!(members(&arrival(&user).await), [id_text(2)]);
}

#[tokio::test]
async fn a_mark_a_mark_all_and_a_delete_raise_the_revision_only_when_they_change_something() {
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    let user = fresh("revision-changes");
    let who = owner(&user);
    bounded(store.store(
        &[
            keyed(&user, 1, &at(43_200), 10, None),
            keyed(&user, 2, &at(43_201), 11, None),
            keyed(&user, 3, &at(43_202), 12, None),
        ],
        valkey_floor(),
    ))
    .await
    .unwrap();
    let revision = async || meta(&user).await["r"].clone();
    assert_eq!(revision().await, "1");

    assert_eq!(bounded(store.mark_read(&who, id(1))).await, Ok(1));
    assert_eq!(revision().await, "2");
    assert_eq!(bounded(store.mark_read(&who, id(1))).await, Ok(1));
    assert_eq!(bounded(store.mark_read(&who, id(99))).await, Ok(0));
    assert_eq!(revision().await, "2");

    bounded(store.mark_all_read(&who)).await.unwrap();
    assert_eq!(revision().await, "3");
    bounded(store.mark_all_read(&who)).await.unwrap();
    assert_eq!(revision().await, "3");

    assert_eq!(bounded(store.delete(&who, id(3))).await, Ok(1));
    assert_eq!(revision().await, "4");
    assert_eq!(bounded(store.delete(&who, id(3))).await, Ok(0));
    assert_eq!(bounded(store.delete(&who, id(98))).await, Ok(0));
    assert_eq!(revision().await, "4");
    let meta = meta(&user).await;
    assert_eq!(meta["f"], "0");
    assert_eq!(meta["h"], "12");
}

#[tokio::test]
async fn a_mark_all_of_an_owner_without_keys_creates_nothing() {
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    let user = fresh("markall-empty");

    bounded(store.mark_all_read(&owner(&user))).await.unwrap();

    let exists: bool = raw().await.exists(key_of(&user, "n")).await.unwrap();
    assert!(!exists);
}

#[tokio::test]
async fn the_page_the_count_and_the_mark_are_those_of_17_when_only_the_meta_hash_lives() {
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    let user = fresh("only-meta");
    let who = owner(&user);
    bounded(store.store(&[keyed(&user, 1, NOON, 5, None)], valkey_floor()))
        .await
        .unwrap();
    for suffix in ["z", "b", "u", "s", "k", "w"] {
        let _: i64 = raw().await.del(key_of(&user, suffix)).await.unwrap();
    }

    assert_eq!(
        bounded(store.list(&who, None, 10))
            .await
            .unwrap()
            .items
            .len(),
        0
    );
    assert_eq!(
        bounded(store.unread_count(&who)).await,
        Ok(UnreadCount::ZERO)
    );
    assert_eq!(bounded(store.mark_read(&who, id(1))).await, Ok(0));
    assert_eq!(bounded(store.delete(&who, id(1))).await, Ok(0));
    bounded(store.mark_all_read(&who)).await.unwrap();
    assert_eq!(meta(&user).await["r"], "1");
}

// ---- the reconcile and the out-of-order guard -------------------------------------------------

fn now_ms(later_hours: u64) -> u64 {
    let now = if later_hours == 0 {
        crate::support::valkey_now()
    } else {
        valkey_later(later_hours)
    };
    u64::try_from(
        now.duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

/// What a pod that still runs the scripts of #17 does to store `n`.
async fn legacy_store(user: &str, n: &history_domain::Notification, cap: u32) {
    let args = vec![
        n.id.as_uuid().to_string().into_bytes(),
        n.occurred_at
            .unix_millis()
            .saturating_mul(2048)
            .to_string()
            .into_bytes(),
        codec::encode(n),
        b"0".to_vec(),
    ];
    legacy::run(user, Legacy::Ingest, now_ms(0), cap, &args).await;
}

fn scores(arrival: &[(String, u64)]) -> Vec<(String, u64)> {
    let mut sorted = arrival.to_vec();
    sorted.sort();
    sorted
}

#[tokio::test]
async fn keys_written_by_the_scripts_of_17_get_an_epoch_and_score_0_in_the_arrival_set() {
    let user = fresh("legacy-first");
    for number in 1..=3_u128 {
        legacy_store(
            &user,
            &notification(&user, number, &at(43_200 + u32::try_from(number).unwrap())),
            100,
        )
        .await;
    }
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    let who = owner(&user);

    let page = bounded(store.list(&who, None, 10)).await.unwrap().items;
    let count = bounded(store.unread_count(&who)).await;

    assert_eq!(ids(&page), [3, 2, 1]);
    assert_eq!(count, Ok(UnreadCount::new(3)));
    let meta = meta(&user).await;
    assert_eq!(meta["e"], "0123456789abcdef");
    assert_eq!(meta["h"], "0");
    assert_eq!(meta["f"], "0");
    assert_eq!(meta["r"], "3");
    assert_eq!(
        scores(&arrival(&user).await),
        (1..=3_u128).map(|n| (id_text(n), 0)).collect::<Vec<_>>()
    );
    assert_eq!(
        bounded(store.list(&who, None, 10))
            .await
            .unwrap()
            .items
            .len(),
        3
    );
    assert_eq!(
        meta_of(&user).await["r"],
        "3",
        "a second call changes nothing"
    );
}

async fn meta_of(user: &str) -> std::collections::HashMap<String, String> {
    meta(user).await
}

#[tokio::test]
async fn a_member_that_a_pod_of_17_adds_after_the_epoch_is_indexed_by_the_next_call() {
    let user = fresh("legacy-add");
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    bounded(store.store(&[keyed(&user, 1, &at(43_200), 10, None)], valkey_floor()))
        .await
        .unwrap();
    let before = meta(&user).await;
    legacy_store(&user, &notification(&user, 2, &at(43_300)), 100).await;

    assert_eq!(
        bounded(store.unread_count(&owner(&user))).await,
        Ok(UnreadCount::new(2))
    );

    let after = meta(&user).await;
    assert_eq!(after["r"], "2");
    assert_eq!(after["f"], before["f"]);
    assert_eq!(after["h"], before["h"]);
    assert_eq!(
        scores(&arrival(&user).await),
        [(id_text(1), 10), (id_text(2), 0)]
    );
}

#[tokio::test]
async fn a_swap_by_the_trim_of_17_is_reconciled_as_a_removal_and_an_addition() {
    let user = fresh("legacy-swap");
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 3, EPOCH);
    bounded(store.store(
        &[
            keyed(&user, 1, &at(43_200), 10, Some("alpha")),
            keyed(&user, 2, &at(43_201), 11, None),
            keyed(&user, 3, &at(43_202), 12, None),
        ],
        valkey_floor(),
    ))
    .await
    .unwrap();
    assert_eq!(meta(&user).await["r"], "1");
    legacy_store(&user, &notification(&user, 4, &at(43_203)), 3).await;

    let page = bounded(store.list(&owner(&user), None, 10))
        .await
        .unwrap()
        .items;

    assert_eq!(ids(&page), [4, 3, 2]);
    let meta = meta(&user).await;
    assert_eq!(meta["f"], "10");
    assert_eq!(meta["h"], "12");
    assert_eq!(meta["r"], "3");
    assert_eq!(
        scores(&arrival(&user).await),
        [(id_text(2), 11), (id_text(3), 12), (id_text(4), 0)]
    );
    assert_eq!(project_of(&user, 1).await, None);
}

#[tokio::test]
async fn a_member_without_a_key_that_the_trim_of_17_removes_raises_the_revision_only() {
    let user = fresh("legacy-keyless");
    legacy_store(&user, &notification(&user, 1, &at(43_200)), 2).await;
    legacy_store(&user, &notification(&user, 2, &at(43_201)), 2).await;
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 2, EPOCH);
    bounded(store.unread_count(&owner(&user))).await.unwrap();
    let before = meta(&user).await["r"].parse::<u64>().unwrap();
    legacy_store(&user, &notification(&user, 3, &at(43_202)), 2).await;

    bounded(store.unread_count(&owner(&user))).await.unwrap();

    let meta = meta(&user).await;
    assert_eq!(meta["f"], "0");
    assert_eq!(meta["r"].parse::<u64>().unwrap(), before + 2);
    assert_eq!(
        scores(&arrival(&user).await),
        [(id_text(2), 0), (id_text(3), 0)]
    );
}

#[tokio::test]
async fn the_prune_of_17_is_reconciled_with_the_floor_and_the_revision() {
    let user = fresh("legacy-prune");
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    bounded(store.store(
        &[
            keyed(&user, 1, "2026-12-01T01:00:00Z", 10, None),
            keyed(&user, 2, "2026-12-01T11:00:00Z", 11, None),
        ],
        valkey_floor(),
    ))
    .await
    .unwrap();
    legacy::run(&user, Legacy::Count, now_ms(14), 100, &[]).await;

    bounded(store.unread_count(&owner(&user))).await.unwrap();

    let meta = meta(&user).await;
    assert_eq!(meta["f"], "10");
    assert_eq!(meta["r"], "2");
    assert_eq!(arrival(&user).await, [(id_text(2), 11)]);
}

#[tokio::test]
async fn a_mark_or_a_delete_of_17_leaves_nothing_for_the_reconcile_to_change() {
    let user = fresh("legacy-mark");
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    bounded(store.store(
        &[
            keyed(&user, 1, &at(43_200), 10, None),
            keyed(&user, 2, &at(43_201), 11, None),
        ],
        valkey_floor(),
    ))
    .await
    .unwrap();
    let before = (arrival(&user).await, meta(&user).await);
    for (script, number) in [(Legacy::Mark, 1_u128), (Legacy::Delete, 2)] {
        let answer = legacy::run(
            &user,
            script,
            now_ms(0),
            100,
            &[id_text(number).into_bytes()],
        )
        .await;
        assert_eq!(answer, Value::Int(1));
    }

    assert_eq!(
        bounded(store.unread_count(&owner(&user))).await,
        Ok(UnreadCount::ZERO)
    );

    assert_eq!((arrival(&user).await, meta(&user).await), before);
}

#[tokio::test]
async fn a_tombstone_that_a_pod_of_17_trims_is_a_conservative_gap() {
    let user = fresh("legacy-tombstone");
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 2, EPOCH);
    bounded(store.store(
        &[
            keyed(&user, 1, &at(43_200), 10, None),
            keyed(&user, 2, &at(43_201), 11, None),
        ],
        valkey_floor(),
    ))
    .await
    .unwrap();
    assert_eq!(bounded(store.delete(&owner(&user), id(1))).await, Ok(1));
    legacy_store(&user, &notification(&user, 3, &at(43_202)), 2).await;

    bounded(store.unread_count(&owner(&user))).await.unwrap();

    assert_eq!(
        meta(&user).await["f"],
        "10",
        "the owner deleted it, the gap is spurious"
    );
}

#[tokio::test]
async fn a_cap_lowered_under_the_sets_reads_both_whole_and_zeroes_no_key() {
    let user = fresh("legacy-bound");
    let (wide, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 5, EPOCH);
    let batch: Vec<_> = (1..=5_u128)
        .map(|number| {
            let offset = u32::try_from(number).unwrap();
            keyed(
                &user,
                number,
                &at(43_200 + offset),
                20 - u64::from(offset),
                None,
            )
        })
        .collect();
    bounded(wide.store(&batch, valkey_floor())).await.unwrap();
    let before = (scores(&arrival(&user).await), meta(&user).await);
    let (narrow, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 3, EPOCH);

    bounded(narrow.unread_count(&owner(&user))).await.unwrap();

    let after = (scores(&arrival(&user).await), meta(&user).await);
    assert_eq!(after.0.len(), 5);
    assert!(after.0.iter().all(|(_, key)| *key > 0), "{:?}", after.0);
    assert_eq!(after, before, "nothing changed, so nothing is raised");
}

async fn ttl_of(user: &str, suffix: &str) -> i64 {
    raw().await.pttl(key_of(user, suffix)).await.unwrap()
}

#[tokio::test]
async fn a_read_that_reconciles_gives_the_arrival_keys_and_the_projects_an_expiry() {
    for operation in 0..4_u8 {
        let user = fresh("legacy-expiry");
        let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
        let who = owner(&user);
        bounded(store.store(
            &[keyed(&user, 1, &at(43_200), 10, Some("alpha"))],
            valkey_floor(),
        ))
        .await
        .unwrap();
        for suffix in ["s", "k"] {
            let kept: bool = raw().await.persist(key_of(&user, suffix)).await.unwrap();
            assert!(kept, "{suffix} had an expiry");
        }
        legacy_store(&user, &notification(&user, 2, &at(43_300)), 100).await;

        match operation {
            0 => drop(bounded(store.list(&who, None, 10)).await.unwrap()),
            1 => drop(bounded(store.unread_count(&who)).await.unwrap()),
            2 => drop(bounded(store.digest(&who)).await.unwrap()),
            _ => drop(bounded(store.mark_read(&who, id(2))).await.unwrap()),
        }

        for suffix in ["s", "k"] {
            let ttl = ttl_of(&user, suffix).await;
            assert!(ttl > 0 && ttl <= 86_400_000, "{operation} {suffix}: {ttl}");
        }
    }
}

#[tokio::test]
async fn the_arrival_set_that_a_read_creates_for_an_owner_of_17_has_an_expiry() {
    let user = fresh("legacy-created");
    legacy_store(&user, &notification(&user, 1, &at(43_200)), 100).await;
    assert_eq!(ttl_of(&user, "s").await, -2);
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);

    bounded(store.unread_count(&owner(&user))).await.unwrap();

    let ttl = ttl_of(&user, "s").await;
    assert!(ttl > 0 && ttl <= 86_400_000, "{ttl}");
}

#[tokio::test]
async fn a_key_below_the_highest_stored_is_stored_and_moves_the_floor_above_it() {
    let user = fresh("overlap");
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    bounded(store.store(
        &[
            keyed(&user, 1, &at(43_200), 10, None),
            keyed(&user, 2, &at(43_201), 20, None),
        ],
        valkey_floor(),
    ))
    .await
    .unwrap();
    assert_eq!(meta(&user).await["f"], "0");

    let outcomes = bounded(store.store(&[keyed(&user, 3, &at(43_202), 15, None)], valkey_floor()))
        .await
        .unwrap();

    assert_eq!(outcomes, [StoreOutcome::Stored]);
    let meta = meta(&user).await;
    assert_eq!(meta["f"], "21");
    assert_eq!(meta["h"], "20");
    assert_eq!(meta["r"], "2");
    assert_eq!(
        bounded(store.list(&owner(&user), None, 10))
            .await
            .unwrap()
            .items
            .len(),
        3
    );
}

#[tokio::test]
async fn a_key_above_the_highest_stored_raises_neither_the_floor_nor_anything_but_h_and_r() {
    let user = fresh("in-order");
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    bounded(store.store(&[keyed(&user, 1, &at(43_200), 10, None)], valkey_floor()))
        .await
        .unwrap();

    bounded(store.store(&[keyed(&user, 2, &at(43_201), 11, None)], valkey_floor()))
        .await
        .unwrap();

    let meta = meta(&user).await;
    assert_eq!(meta["f"], "0");
    assert_eq!(meta["h"], "11");
}

#[tokio::test]
async fn a_batch_that_is_out_of_order_in_itself_moves_the_floor_too() {
    let user = fresh("overlap-batch");
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);

    bounded(store.store(
        &[
            keyed(&user, 1, &at(43_200), 20, None),
            keyed(&user, 2, &at(43_201), 15, None),
        ],
        valkey_floor(),
    ))
    .await
    .unwrap();

    let meta = meta(&user).await;
    assert_eq!(meta["f"], "21");
    assert_eq!(meta["h"], "20");
}

#[tokio::test]
async fn a_notification_without_a_key_never_moves_the_floor() {
    let user = fresh("keyless");
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    bounded(store.store(&[keyed(&user, 1, &at(43_200), 20, None)], valkey_floor()))
        .await
        .unwrap();

    bounded(store.store(&[notification(&user, 2, &at(43_201))], valkey_floor()))
        .await
        .unwrap();

    assert_eq!(meta(&user).await["f"], "0");
}
