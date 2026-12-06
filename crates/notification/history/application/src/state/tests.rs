use std::sync::Arc;

use history_domain::{Digest, Epoch, HistoryError, OwnerId, UnreadCount};
use rstest::rstest;
use test_support::history::FakeNotificationRepository;

use super::{NotificationState, NotificationStateQuery, matches_tag};

const TAG: &str = "\"d1.00000000000000ab.7.2.5.3\"";

fn digest() -> Digest {
    Digest {
        epoch: Some(Epoch::new(0xab)),
        high: 7,
        floor: 2,
        revision: 5,
        unread: UnreadCount::new(3),
    }
}

#[test]
fn the_tag_holds_the_epoch_the_high_key_the_floor_the_revision_and_the_unread_count() {
    let state = NotificationState::from(digest());

    assert_eq!(state.etag, TAG);
    assert_eq!(
        state.newest_cursor.map(|cursor| cursor.to_string()),
        Some("n1.00000000000000ab.7".to_owned())
    );
    assert_eq!(state.unread.value(), 3);
}

#[test]
fn an_owner_without_an_epoch_has_the_all_zero_tag_and_no_newest_cursor() {
    let digest = Digest {
        epoch: None,
        high: 0,
        floor: 0,
        revision: 0,
        unread: UnreadCount::new(0),
    };

    let state = NotificationState::from(digest);

    assert_eq!(state.etag, "\"d1.0.0.0.0.0\"");
    assert!(state.newest_cursor.is_none());
}

#[rstest]
#[case::high(Digest { high: 8, ..digest() })]
#[case::floor(Digest { floor: 3, ..digest() })]
#[case::revision(Digest { revision: 6, ..digest() })]
#[case::unread(Digest { unread: UnreadCount::new(4), ..digest() })]
#[case::epoch(Digest { epoch: Some(Epoch::new(0xac)), ..digest() })]
fn every_member_of_the_digest_changes_the_tag(#[case] other: Digest) {
    assert_ne!(NotificationState::from(other).etag, TAG);
}

#[rstest]
#[case::the_current_tag(TAG, true)]
#[case::padded(" \"d1.00000000000000ab.7.2.5.3\" ", true)]
#[case::weak("W/\"d1.00000000000000ab.7.2.5.3\"", true)]
#[case::star("*", true)]
#[case::a_list_with_the_current_tag("\"x\", \"d1.00000000000000ab.7.2.5.3\"", true)]
#[case::a_list_with_a_weak_current_tag("\"x\",W/\"d1.00000000000000ab.7.2.5.3\"", true)]
#[case::a_list_with_the_star("\"x\", *", true)]
#[case::a_stale_tag("\"d1.00000000000000ab.7.2.4.3\"", false)]
#[case::the_tag_of_another_owner("\"d1.00000000000000ac.7.2.5.3\"", false)]
#[case::garbage("garbage", false)]
#[case::unquoted("d1.00000000000000ab.7.2.5.3", false)]
#[case::empty("", false)]
#[case::only_commas(" , ,", false)]
#[case::a_weak_marker_alone("W/", false)]
#[case::a_lower_case_weak_marker("w/\"d1.00000000000000ab.7.2.5.3\"", false)]
#[case::a_star_inside_a_tag("\"*\"", false)]
fn the_tag_of_the_client_is_matched_by_weak_comparison(#[case] header: &str, #[case] wanted: bool) {
    assert_eq!(matches_tag(header, TAG), wanted);
}

fn owner() -> OwnerId {
    OwnerId::new("owner-a".to_owned()).unwrap()
}

#[tokio::test]
async fn the_answer_is_unchanged_only_when_the_header_holds_the_current_tag() {
    let repository = FakeNotificationRepository::new();
    let query = NotificationStateQuery::new(Arc::new(repository.clone()));
    let current = query.run(&owner(), None).await.unwrap();

    let same = query
        .run(&owner(), Some(&current.state.etag))
        .await
        .unwrap();
    let other = query.run(&owner(), Some("\"stale\"")).await.unwrap();

    assert!(!current.unchanged);
    assert!(same.unchanged);
    assert!(!other.unchanged);
    assert_eq!(same.state, current.state);
}

#[tokio::test]
async fn a_store_that_cannot_be_read_is_unavailable() {
    let repository = FakeNotificationRepository::new();
    repository.set_unavailable(true);
    let query = NotificationStateQuery::new(Arc::new(repository));

    let error = query.run(&owner(), None).await.unwrap_err();

    assert_eq!(error, HistoryError::Unavailable);
}
