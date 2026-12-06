//! The digest and the snapshot cursor of the list against the three-master cluster (story 2.7).
//! Every test uses owners of its own and never flushes or scans the cluster.

use std::time::Duration;

use history_domain::{
    Digest, Epoch, HistoryError, Notification, NotificationRepository as _, StoreOutcome,
    UnreadCount,
};
use history_infrastructure::ValkeyNotificationRepository;
use history_infrastructure::valkey::codec;
use test_support::history::HistoryMetricCall;

use crate::legacy::{self, Legacy};
use crate::support::{
    TEST_LIMIT, fresh, id, keyed, owner, valkey_floor, valkey_later, valkey_now, valkey_repository,
    valkey_repository_with_epoch, valkey_urls,
};

const DAY: Duration = Duration::from_hours(24);
const EPOCH: Epoch = Epoch::new(0x0123_4567_89ab_cdef);

async fn bounded<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(TEST_LIMIT, future)
        .await
        .expect("the call must end on its own")
}

/// A second of 2026-12-01, written as an RFC 3339 time.
fn at(seconds: u32) -> String {
    format!(
        "2026-12-01T{:02}:{:02}:{:02}Z",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    )
}

async fn digest_of(store: &ValkeyNotificationRepository, user: &str) -> Digest {
    bounded(store.digest(&owner(user))).await.unwrap()
}

async fn put(store: &ValkeyNotificationRepository, item: Notification) -> StoreOutcome {
    bounded(store.store(&[item], valkey_floor())).await.unwrap()[0]
}

#[tokio::test]
async fn an_owner_without_an_epoch_has_the_all_zero_digest_and_no_newest_cursor() {
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    let user = fresh("digest-empty");

    let digest = digest_of(&store, &user).await;
    let listing = bounded(store.list(&owner(&user), None, 10)).await.unwrap();

    assert_eq!(
        digest,
        Digest {
            epoch: None,
            high: 0,
            floor: 0,
            revision: 0,
            unread: UnreadCount::ZERO,
        }
    );
    assert_eq!(listing.newest, None);
    assert_eq!(listing.items, []);
}

#[tokio::test]
async fn every_change_a_client_can_see_changes_the_digest_and_a_no_op_does_not() {
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    let user = fresh("digest-changes");
    let who = owner(&user);
    let mut seen = vec![digest_of(&store, &user).await];

    // Every step must change the digest; `same` steps must leave it as it was.
    assert_eq!(
        put(&store, keyed(&user, 1, &at(40_000), 10, None)).await,
        StoreOutcome::Stored
    );
    let stored = digest_of(&store, &user).await;
    assert_eq!(stored.epoch, Some(EPOCH));
    assert_eq!((stored.high, stored.floor), (10, 0));
    assert_eq!(stored.unread, UnreadCount::new(1));
    seen.push(stored);

    assert_eq!(
        put(&store, keyed(&user, 1, &at(40_000), 10, None)).await,
        StoreOutcome::Duplicate
    );
    assert_eq!(digest_of(&store, &user).await, stored, "a duplicate");

    put(&store, keyed(&user, 2, &at(40_001), 11, None)).await;
    seen.push(digest_of(&store, &user).await);

    assert_eq!(bounded(store.mark_read(&who, id(1))).await, Ok(1));
    let marked = digest_of(&store, &user).await;
    seen.push(marked);
    assert_eq!(bounded(store.mark_read(&who, id(1))).await, Ok(1));
    assert_eq!(digest_of(&store, &user).await, marked, "a repeated mark");

    bounded(store.mark_all_read(&who)).await.unwrap();
    let cleared = digest_of(&store, &user).await;
    seen.push(cleared);
    assert_eq!(cleared.unread, UnreadCount::ZERO);
    bounded(store.mark_all_read(&who)).await.unwrap();
    assert_eq!(digest_of(&store, &user).await, cleared, "an empty mark-all");

    assert_eq!(bounded(store.delete(&who, id(2))).await, Ok(1));
    seen.push(digest_of(&store, &user).await);
    assert_eq!(bounded(store.delete(&who, id(2))).await, Ok(0));
    assert_eq!(&digest_of(&store, &user).await, seen.last().unwrap());

    for (index, one) in seen.iter().enumerate() {
        for other in &seen[index + 1..] {
            assert_ne!(one, other);
        }
    }
}

#[tokio::test]
async fn a_trim_changes_the_digest() {
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 2, EPOCH);
    let user = fresh("digest-trim");
    put(&store, keyed(&user, 1, &at(40_000), 10, None)).await;
    put(&store, keyed(&user, 2, &at(40_001), 11, None)).await;
    let before = digest_of(&store, &user).await;

    put(&store, keyed(&user, 3, &at(40_002), 12, None)).await;

    let after = digest_of(&store, &user).await;
    assert_ne!(after, before);
    assert_eq!(after.floor, 10);
}

#[tokio::test]
async fn the_expiry_of_a_read_notification_at_or_below_the_floor_changes_the_digest() {
    let (store, clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    let user = fresh("digest-expiry");
    put(&store, keyed(&user, 1, &at(70_000), 10, None)).await;
    put(&store, keyed(&user, 2, &at(21_600), 5, None)).await;
    assert_eq!(bounded(store.mark_read(&owner(&user), id(2))).await, Ok(1));
    let before = digest_of(&store, &user).await;
    assert_eq!(
        before.floor, 11,
        "the key below the highest moved the floor"
    );

    clock.set(valkey_later(24));

    let after = digest_of(&store, &user).await;
    assert_eq!((after.floor, after.unread), (before.floor, before.unread));
    assert_eq!(after.high, before.high);
    assert_ne!(after, before);
    assert_eq!(after.revision, before.revision + 1);
}

fn now_ms() -> u64 {
    u64::try_from(
        valkey_now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

/// What a pod that still runs the scripts of #17 does to store `item`.
async fn legacy_store(user: &str, item: &Notification, cap: u32) {
    let args = vec![
        item.id.as_uuid().to_string().into_bytes(),
        item.occurred_at
            .unix_millis()
            .saturating_mul(2048)
            .to_string()
            .into_bytes(),
        codec::encode(item),
        b"0".to_vec(),
    ];
    legacy::run(user, Legacy::Ingest, now_ms(), cap, &args).await;
}

#[tokio::test]
async fn a_reconcile_addition_and_a_reconcile_removal_change_the_digest() {
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 2, EPOCH);
    let user = fresh("digest-reconcile");
    put(&store, keyed(&user, 1, &at(40_000), 10, None)).await;
    let before = digest_of(&store, &user).await;

    legacy_store(&user, &keyed(&user, 2, &at(40_001), 0, None), 2).await;
    let added = digest_of(&store, &user).await;
    assert_ne!(added, before);

    legacy_store(&user, &keyed(&user, 3, &at(40_002), 0, None), 2).await;
    let removed = digest_of(&store, &user).await;
    assert_ne!(removed, added);
    assert_eq!(removed.floor, 10, "the trim of a pod of #17 removed key 10");
}

#[tokio::test]
async fn the_newest_cursor_of_a_page_is_the_one_the_digest_of_the_same_moment_reports() {
    let (store, _clock) = valkey_repository_with_epoch(&valkey_urls(), DAY, 100, EPOCH);
    let user = fresh("digest-newest");
    put(&store, keyed(&user, 1, &at(40_000), 10, None)).await;
    put(&store, keyed(&user, 2, &at(40_001), 12, None)).await;

    let listing = bounded(store.list(&owner(&user), None, 1)).await.unwrap();
    let digest = digest_of(&store, &user).await;

    let newest = listing.newest.unwrap();
    assert_eq!(newest.epoch(), digest.epoch.unwrap());
    assert_eq!(newest.key(), digest.high);
    assert_eq!(newest.to_string(), "n1.0123456789abcdef.12");
    assert_eq!(listing.items.len(), 1);
}

#[tokio::test]
async fn the_digest_and_the_page_are_one_call_each() {
    let (store, metrics, _clock) = valkey_repository(&valkey_urls(), DAY, 100);
    let user = fresh("digest-calls");
    put(&store, keyed(&user, 1, &at(40_000), 10, None)).await;
    let before = metrics.count(HistoryMetricCall::DatabaseUp(true));

    digest_of(&store, &user).await;
    let after_digest = metrics.count(HistoryMetricCall::DatabaseUp(true));
    bounded(store.list(&owner(&user), None, 10)).await.unwrap();
    let after_list = metrics.count(HistoryMetricCall::DatabaseUp(true));

    assert_eq!(after_digest - before, 1);
    assert_eq!(after_list - after_digest, 1);
}

#[tokio::test]
async fn a_digest_of_an_unreachable_cluster_is_unavailable() {
    let (store, _metrics, _clock) =
        valkey_repository(&["redis://127.0.0.1:1".to_owned()], DAY, 100);

    assert_eq!(
        bounded(store.digest(&owner("nobody"))).await,
        Err(HistoryError::Unavailable)
    );
}
