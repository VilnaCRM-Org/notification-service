use std::collections::BTreeSet;
use std::sync::Arc;

use event_stream_domain::{Cursor, EventType, Scope, Sequence, StoredEvent, StreamIdentity};
use test_support::fixture::scoped_event;
use test_support::metrics::MetricCall;

use super::{UNREAD_COUNT, UnreadCounts};
use crate::http::frame::Frame;
use crate::http::hub::Subscriber;
use crate::http::test_node::{Node, POSITION, names, node};
use crate::tail::EventPublisher as _;

fn count(sequence: u64, event_type: &str, user: Option<&str>) -> StoredEvent {
    scoped_event(sequence, event_type, user, None)
}

fn subscriber(node: &Node, types: &BTreeSet<EventType>) -> Subscriber {
    let scope = test_support::fixture::scope(Some("owner"), None);
    node.hub
        .register(types, &scope, StreamIdentity::unknown())
        .unwrap()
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
    let counts = UnreadCounts::new(Arc::clone(&node.hub));

    assert_eq!(counts.publish(&count(7, UNREAD_COUNT, Some("owner"))), 0);

    let frame = owner.try_recv().unwrap();
    assert_eq!(frame.id(), POSITION.to_string());
    assert_eq!(frame.sequence_beside().map(Sequence::value), Some(7));
    assert!(other.try_recv().is_none());
    assert!(
        node.metrics
            .calls()
            .contains(&MetricCall::EventIn(UNREAD_COUNT.to_owned()))
    );
}

#[test]
fn another_type_and_a_count_without_a_user_are_dropped() {
    let node = node();
    let mut owner = subscriber(&node, &names(&[UNREAD_COUNT, "order.paid"]));
    let counts = UnreadCounts::new(Arc::clone(&node.hub));

    assert_eq!(counts.publish(&count(7, "order.paid", Some("owner"))), 0);
    assert_eq!(counts.publish(&count(8, UNREAD_COUNT, None)), 0);

    assert!(owner.try_recv().is_none());
}

#[test]
fn a_full_queue_is_reported_as_a_subscriber_that_fell_behind() {
    let node = node();
    let _owner = subscriber(&node, &names(&[UNREAD_COUNT]));
    let counts = UnreadCounts::new(Arc::clone(&node.hub));

    let behind: usize = (1..=65)
        .map(|own| counts.publish(&count(own, UNREAD_COUNT, Some("owner"))))
        .sum();

    assert_eq!(behind, 1);
}

#[test]
fn neither_the_start_nor_the_progress_of_the_counts_moves_the_hub() {
    let node = node();
    let counts = UnreadCounts::new(Arc::clone(&node.hub));

    counts.started(Cursor::new(5_000));
    counts.advance(Cursor::new(5_000));

    let position = subscriber(&node, &names(&[UNREAD_COUNT])).position();
    assert_eq!(position, Cursor::new(POSITION));
}

#[test]
fn a_frame_beside_the_event_topic_keeps_its_own_sequence_in_every_copy() {
    let event = count(7, UNREAD_COUNT, Some("owner"));
    let frame = Frame::beside(&event, Cursor::START);

    assert_eq!(frame.id(), "0");
    assert_eq!(frame.without_id().sequence_beside(), Some(event.sequence));
    assert_eq!(Frame::encode(&event).sequence_beside(), None);
}
