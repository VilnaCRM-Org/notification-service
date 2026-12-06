use event_stream_domain::{
    CatchUpCursor, Cursor, EventType, NotificationsError, OwnerNotifications as _, Replay,
    ReplayRequest, ScopeId,
};

use super::{FakeNotification, FakeOwnerNotifications};
use crate::block_on;

fn request(
    cursor: CatchUpCursor,
    types: &[&str],
    project: Option<&str>,
    limit: usize,
) -> ReplayRequest {
    ReplayRequest {
        owner: ScopeId::new("u1".to_owned()).unwrap(),
        types: types
            .iter()
            .map(|name| EventType::new((*name).to_owned()).unwrap())
            .collect(),
        project: project.map(|id| ScopeId::new(id.to_owned()).unwrap()),
        cursor,
        limit,
    }
}

fn origin(types: &[&str]) -> ReplayRequest {
    request(CatchUpCursor::origin(), types, None, 100)
}

fn keys(answer: Replay) -> Vec<u64> {
    let Replay::Page(page) = answer else {
        panic!("a page was expected");
    };
    page.events
        .iter()
        .map(|event| event.wire_id.value())
        .collect()
}

fn store() -> FakeOwnerNotifications {
    let store = FakeOwnerNotifications::new();
    store.keep(&["order.created", "order.shipped"]);
    store.insert(FakeNotification::new(7, "order.created"));
    store.insert(FakeNotification::new(3, "order.created"));
    store.insert(FakeNotification::new(5, "order.shipped").in_project("p1"));
    store
}

#[test]
fn it_keeps_the_types_it_was_told_to() {
    let store = store();

    assert!(store.keeps(&EventType::new("order.created".to_owned()).unwrap()));
    assert!(!store.keeps(&EventType::new("order.paid".to_owned()).unwrap()));
    assert!(
        !FakeOwnerNotifications::default()
            .keeps(&EventType::new("order.created".to_owned()).unwrap())
    );
}

#[test]
fn the_origin_replays_every_matching_notification_oldest_first() {
    let store = store();

    assert_eq!(
        keys(block_on(store.replay(origin(&["order.created", "order.shipped"]))).unwrap()),
        vec![3, 7]
    );
}

#[test]
fn a_project_notification_replays_for_its_project_only() {
    let store = store();
    let both = ["order.created", "order.shipped"];

    let for_project = request(CatchUpCursor::origin(), &both, Some("p1"), 100);
    let for_other = request(CatchUpCursor::origin(), &both, Some("p2"), 100);

    assert_eq!(
        keys(block_on(store.replay(for_project)).unwrap()),
        vec![3, 5, 7]
    );
    assert_eq!(keys(block_on(store.replay(for_other)).unwrap()), vec![3, 7]);
}

#[test]
fn a_type_outside_the_view_is_dropped_and_no_types_select_nothing() {
    let store = store();

    assert_eq!(
        keys(block_on(store.replay(origin(&["order.shipped"]))).unwrap()),
        Vec::<u64>::new()
    );
    assert_eq!(
        keys(block_on(store.replay(origin(&[]))).unwrap()),
        Vec::<u64>::new()
    );
}

#[test]
fn a_cursor_of_the_epoch_continues_after_its_key() {
    let store = store();
    let cursor = CatchUpCursor::at(&store.epoch(), 3).unwrap();

    let answer = block_on(store.replay(request(cursor, &["order.created"], None, 100))).unwrap();

    assert_eq!(keys(answer), vec![7]);
}

#[test]
fn a_page_is_cut_at_the_limit_and_says_that_more_follows() {
    let store = store();
    let Replay::Page(first) = block_on(store.replay(request(
        CatchUpCursor::origin(),
        &["order.created"],
        None,
        1,
    )))
    .unwrap() else {
        panic!("a page was expected");
    };
    let Replay::Page(whole) = block_on(store.replay(origin(&["order.created"]))).unwrap() else {
        panic!("a page was expected");
    };

    assert_eq!(first.events.len(), 1);
    assert!(first.more);
    assert!(!whole.more);
    assert_eq!(first.events[0].cursor.as_str(), "n1.0123456789abcdef.3");
    assert_eq!(first.epoch, store.epoch());
}

#[test]
fn a_cursor_of_another_epoch_or_malformed_is_unknown() {
    let store = store();
    let other = CatchUpCursor::parse("n1.ffffffffffffffff.3").unwrap();

    assert_eq!(
        block_on(store.replay(request(other, &["order.created"], None, 100))).unwrap(),
        Replay::Unknown
    );
}

#[test]
fn the_unknown_switch_answers_unknown_even_for_the_origin() {
    let store = store();
    store.set_unknown(true);

    assert_eq!(
        block_on(store.replay(origin(&["order.created"]))).unwrap(),
        Replay::Unknown
    );
    store.set_unknown(false);
    assert!(matches!(
        block_on(store.replay(origin(&["order.created"]))).unwrap(),
        Replay::Page(_)
    ));
}

#[test]
fn the_retention_gap_switch_marks_the_page() {
    let store = store();
    store.set_retention_gap(true);

    let Replay::Page(page) = block_on(store.replay(origin(&["order.created"]))).unwrap() else {
        panic!("a page was expected");
    };
    assert!(page.retention_gap);
}

#[test]
fn the_mark_can_be_held_back_or_left_missing() {
    let store = FakeOwnerNotifications::new();

    assert_eq!(
        block_on(store.processed_up_to()).unwrap(),
        Some(Cursor::START)
    );
    store.set_mark(Some(Cursor::new(9)));
    assert_eq!(
        block_on(store.processed_up_to()).unwrap(),
        Some(Cursor::new(9))
    );
    store.set_mark(None);
    assert_eq!(block_on(store.processed_up_to()).unwrap(), None);
}

#[test]
fn the_failing_switch_fails_the_mark_and_the_replay_and_records_the_request() {
    let store = store();
    store.set_failing(true);

    assert_eq!(
        block_on(store.processed_up_to()),
        Err(NotificationsError::Unavailable)
    );
    assert_eq!(
        block_on(store.replay(origin(&["order.created"]))),
        Err(NotificationsError::Unavailable)
    );
    assert_eq!(store.replay_calls(), 1);
    store.set_failing(false);
    assert!(block_on(store.replay(origin(&["order.created"]))).is_ok());
    assert_eq!(store.replay_calls(), 2);
}

#[test]
fn the_requests_are_recorded_in_order() {
    let store = store();
    let first = origin(&["order.created"]);
    let second = request(
        CatchUpCursor::at(&store.epoch(), 3).unwrap(),
        &[],
        Some("p1"),
        5,
    );

    assert!(block_on(store.replay(first.clone())).is_ok());
    assert!(block_on(store.replay(second.clone())).is_ok());

    assert_eq!(store.requests(), vec![first, second]);
}

#[test]
fn a_notification_can_land_between_two_pages() {
    let store = store();
    store.insert_after_replay_call(1, FakeNotification::new(6, "order.created"));
    let cursor = CatchUpCursor::at(&store.epoch(), 3).unwrap();

    let first = block_on(store.replay(request(
        CatchUpCursor::origin(),
        &["order.created"],
        None,
        1,
    )))
    .unwrap();
    let second =
        block_on(store.replay(request(cursor.clone(), &["order.created"], None, 100))).unwrap();
    let third = block_on(store.replay(request(cursor, &["order.created"], None, 100))).unwrap();

    assert_eq!(keys(first), vec![3]);
    assert_eq!(keys(second), vec![6, 7]);
    assert_eq!(keys(third), vec![6, 7]);
}

#[test]
fn a_clone_is_a_handle_on_the_same_store() {
    let store = FakeOwnerNotifications::new();
    let handle = store.clone();
    handle.keep(&["order.created"]);
    handle.insert(FakeNotification::new(1, "order.created"));

    assert_eq!(
        keys(block_on(store.replay(origin(&["order.created"]))).unwrap()),
        vec![1]
    );
}
