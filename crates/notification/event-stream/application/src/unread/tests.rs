use std::collections::BTreeSet;
use std::sync::Arc;

use event_stream_domain::{Cursor, EventType, Scope, Sequence, StoredEvent, StreamIdentity};
use test_support::fixture::scoped_event;

use super::{UNREAD_COUNT, UnreadCounts};
use crate::http::frame::Frame;
use crate::http::hub::Subscriber;
use crate::http::test_node::{Node, POSITION, names, node};
use crate::tail::EventPublisher as _;
use crate::window::Window;

fn count(sequence: u64, event_type: &str, user: Option<&str>) -> StoredEvent {
    scoped_event(sequence, event_type, user, None)
}

fn subscriber(node: &Node, types: &BTreeSet<EventType>) -> Subscriber {
    let scope = test_support::fixture::scope(Some("owner"), None);
    node.hub
        .register(types, &scope, StreamIdentity::unknown())
        .unwrap()
}

fn window() -> Arc<Window> {
    Arc::new(Window::new(100, usize::MAX))
}

fn counts(node: &Node, window: &Arc<Window>) -> UnreadCounts {
    UnreadCounts::new(Arc::clone(&node.hub), Arc::clone(window))
}

#[test]
fn a_count_reaches_the_streams_of_its_owner_with_the_position_of_the_hub_as_its_id() {
    let node = node();
    let mut owner = subscriber(&node, &names(&[UNREAD_COUNT]));
    let mut other = node
        .hub
        .register(
            &names(&[UNREAD_COUNT]),
            &Scope::default(),
            StreamIdentity::unknown(),
        )
        .unwrap();
    let counts = counts(&node, &window());

    assert_eq!(counts.publish(&count(7, UNREAD_COUNT, Some("owner"))), 0);

    let frame = owner.try_recv().unwrap();
    assert_eq!(frame.id(), POSITION.to_string());
    assert_eq!(frame.sequence_beside().map(Sequence::value), Some(7));
    assert!(other.try_recv().is_none());
}

#[test]
fn another_type_and_a_count_without_a_user_are_dropped() {
    let node = node();
    let mut owner = subscriber(&node, &names(&[UNREAD_COUNT, "order.paid"]));
    let counts = counts(&node, &window());

    assert_eq!(counts.publish(&count(7, "order.paid", Some("owner"))), 0);
    assert_eq!(counts.publish(&count(8, UNREAD_COUNT, None)), 0);

    assert!(owner.try_recv().is_none());
}

#[test]
fn a_full_queue_is_reported_as_a_subscriber_that_fell_behind() {
    let node = node();
    let _owner = subscriber(&node, &names(&[UNREAD_COUNT]));
    let counts = counts(&node, &window());

    let behind: usize = (1..=65)
        .map(|own| counts.publish(&count(own, UNREAD_COUNT, Some("owner"))))
        .sum();

    assert_eq!(behind, 1);
}

#[test]
fn neither_the_start_nor_the_progress_of_the_counts_moves_the_hub() {
    let node = node();
    let counts = counts(&node, &window());

    counts.started(Cursor::new(5_000));
    counts.advance(Cursor::new(5_000));

    let position = subscriber(&node, &names(&[UNREAD_COUNT])).position();
    assert_eq!(position, Cursor::new(POSITION));
}

#[test]
fn the_start_sends_the_latest_count_of_each_user_to_the_streams_that_are_open() {
    let node = node();
    let window = window();
    let mut owner = subscriber(&node, &names(&[UNREAD_COUNT]));
    for event in [
        count(3, UNREAD_COUNT, Some("owner")),
        count(4, UNREAD_COUNT, Some("owner")),
        count(5, UNREAD_COUNT, Some("other")),
        count(6, "order.paid", Some("owner")),
        count(7, UNREAD_COUNT, None),
    ] {
        window.push(Arc::new(event));
    }

    counts(&node, &window).started(Cursor::new(7));

    let frame = owner.try_recv().unwrap();
    assert_eq!(frame.sequence_beside().map(Sequence::value), Some(4));
    assert!(owner.try_recv().is_none());
}

#[test]
fn a_frame_beside_the_event_topic_keeps_its_own_sequence_in_every_copy() {
    let event = count(7, UNREAD_COUNT, Some("owner"));
    let frame = Frame::beside(&event, Cursor::START);

    let placed = frame.placed_at(Cursor::new(20));

    assert_eq!(frame.id(), "0");
    assert_eq!(
        (placed.id(), placed.sequence()),
        ("20", Sequence::new(20).unwrap())
    );
    assert_eq!(placed.sequence_beside(), Some(event.sequence));
    let at_20 = Frame::beside(&event, Cursor::new(20));
    assert_eq!((placed.sse(), placed.json()), (at_20.sse(), at_20.json()));
    assert_eq!(placed.graphql_data(), at_20.graphql_data());
    assert_eq!(frame.without_id().sequence_beside(), Some(event.sequence));
    assert_eq!(Frame::encode(&event).sequence_beside(), None);
}
