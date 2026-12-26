use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use event_stream_domain::{
    CloseWindow, Closure, ClosureTarget, Cursor, EventType, PolicyVersion, PrincipalText, Scope,
    Sequence, StoredEvent, StreamIdentity,
};
use rstest::rstest;
use shared_application::http::{Problem, TYPE_BLANK};
use test_support::clock::{FixedClock, SettableClock};
use test_support::fixture::{scope, scoped_event, stored_event};
use test_support::log::LogRecorder;
use test_support::metrics::{MetricCall, RecordingMetrics};
use tokio::time::{Instant, timeout};
use tracing::Level;

use super::{
    Delivery, Ended, Hub, HubError, HubSettings, RevocationSignal, Revoked, StreamCloser as _,
    Subscriber,
};
use crate::http::frame::Frame;
use crate::status::SubscriberCount;
use crate::tail::EventPublisher;

/// Bounds every await of these tests (time is paused, so nothing really waits).
const WAIT: Duration = Duration::from_secs(5);

const SETTINGS: HubSettings = HubSettings {
    max_subscribers: 100,
    buffer: 16,
};

fn types(names: &[&str]) -> BTreeSet<EventType> {
    names
        .iter()
        .map(|name| EventType::new((*name).to_owned()).unwrap())
        .collect()
}

fn event(sequence: u64, event_type: &str) -> StoredEvent {
    stored_event(sequence, event_type, r#"{"n":1}"#)
}

fn started(settings: HubSettings, position: u64) -> Arc<Hub> {
    let hub = Hub::new(settings, Arc::new(FixedClock::at(SystemTime::UNIX_EPOCH)));
    hub.start(Cursor::new(position));
    hub
}

fn register(hub: &Arc<Hub>, names: &[&str]) -> Subscriber {
    hub.register(&types(names), &Scope::default(), StreamIdentity::unknown())
        .unwrap()
}

/// The hub position, read as the position a new subscriber gets.
fn position_of(hub: &Arc<Hub>) -> Result<Cursor, HubError> {
    hub.register(
        &BTreeSet::new(),
        &Scope::default(),
        StreamIdentity::unknown(),
    )
    .map(|subscriber| subscriber.position())
}

/// The next frame within `WAIT`; panics when none arrives.
async fn next(subscriber: &mut Subscriber) -> Option<Arc<Frame>> {
    timeout(WAIT, subscriber.recv()).await.unwrap()
}

/// True when no frame and no end of queue arrives within `WAIT`.
async fn stays_silent(subscriber: &mut Subscriber) -> bool {
    timeout(WAIT, subscriber.recv()).await.is_err()
}

fn sequence(value: u64) -> Sequence {
    Sequence::new(value).unwrap()
}

fn published_count(hub: &Hub) -> usize {
    *hub.count.borrow()
}

// ----- register --------------------------------------------------------------------------------

#[test]
fn a_new_hub_refuses_a_subscriber_as_not_ready_and_registers_nothing() {
    let hub = Hub::new(SETTINGS, Arc::new(FixedClock::at(SystemTime::UNIX_EPOCH)));

    let refused = hub.register(&types(&["a"]), &Scope::default(), StreamIdentity::unknown());

    assert_eq!(refused.unwrap_err(), HubError::NotReady);
    assert_eq!(hub.subscriber_count(), 0);
    assert_eq!(hub.type_count(), 0);
    assert_eq!(published_count(&hub), 0);
}

#[test]
fn a_registered_subscriber_gets_the_hub_position_and_the_count_rises_and_is_published() {
    let hub = started(SETTINGS, 41);

    let first = register(&hub, &["a"]);
    assert_eq!(first.position(), Cursor::new(41));
    assert_eq!(hub.subscriber_count(), 1);
    assert_eq!(published_count(&hub), 1);

    let second = register(&hub, &["b"]);
    assert_eq!(second.position(), Cursor::new(41));
    assert_eq!(hub.subscriber_count(), 2);
    assert_eq!(published_count(&hub), 2);
    assert_eq!(hub.type_count(), 2);
}

#[test]
fn the_subscriber_below_the_cap_is_registered_and_the_one_at_the_cap_is_refused() {
    let hub = started(
        HubSettings {
            max_subscribers: 2,
            buffer: 1,
        },
        0,
    );
    let _first = register(&hub, &["a"]);
    let _second = register(&hub, &["a"]);

    let refused = hub.register(&types(&["a"]), &Scope::default(), StreamIdentity::unknown());

    assert_eq!(refused.unwrap_err(), HubError::AtCapacity);
    assert_eq!(hub.subscriber_count(), 2);
    assert_eq!(published_count(&hub), 2);
}

#[test]
fn a_closed_hub_refuses_a_subscriber_as_closed() {
    let hub = started(SETTINGS, 0);
    hub.close();

    assert_eq!(
        hub.register(&types(&["a"]), &Scope::default(), StreamIdentity::unknown())
            .unwrap_err(),
        HubError::Closed
    );
    assert_eq!(hub.subscriber_count(), 0);
}

#[rstest]
#[case::closed_before_not_ready(true, None, 5, HubError::Closed)]
#[case::closed_before_at_capacity(true, Some(Cursor::START), 0, HubError::Closed)]
#[case::closed_before_both(true, None, 0, HubError::Closed)]
#[case::not_ready_before_at_capacity(false, None, 0, HubError::NotReady)]
#[case::at_capacity(false, Some(Cursor::START), 0, HubError::AtCapacity)]
fn the_refusals_apply_in_the_order_closed_not_ready_at_capacity(
    #[case] closed: bool,
    #[case] start: Option<Cursor>,
    #[case] max_subscribers: usize,
    #[case] expected: HubError,
) {
    let hub = Hub::new(
        HubSettings {
            max_subscribers,
            buffer: 1,
        },
        Arc::new(FixedClock::at(SystemTime::UNIX_EPOCH)),
    );
    if let Some(position) = start {
        hub.start(position);
    }
    if closed {
        hub.close();
    }

    assert_eq!(
        hub.register(&types(&["a"]), &Scope::default(), StreamIdentity::unknown())
            .unwrap_err(),
        expected
    );
}

// ----- problems --------------------------------------------------------------------------------

#[rstest]
#[case::not_ready(HubError::NotReady, "the node is starting")]
#[case::at_capacity(HubError::AtCapacity, "the node is at its subscriber capacity")]
#[case::closed(HubError::Closed, "the node is shutting down")]
#[case::revoked(HubError::Revoked, "the stream was revoked")]
fn every_refusal_is_a_503_problem_logged_once_as_subscription_rejected(
    #[case] error: HubError,
    #[case] detail: &str,
) {
    let (recorder, _guard) = LogRecorder::install();

    let problem = Problem::from(error);

    assert_eq!(problem.status, 503);
    assert_eq!(problem.r#type, TYPE_BLANK);
    assert_eq!(problem.title, "Service Unavailable");
    assert_eq!(problem.detail.as_deref(), Some(detail));
    assert_eq!(error.to_string(), detail);
    let lines = recorder.lines();
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].level, Level::WARN);
    assert_eq!(lines[0].message, "subscription rejected");
    assert_eq!(lines[0].field("detail"), Some(detail));
}

// ----- deliver ---------------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn an_event_reaches_only_the_subscribers_of_its_type_as_one_shared_frame() {
    let hub = started(SETTINGS, 0);
    let mut first_of_a = register(&hub, &["a"]);
    let mut second_of_a = register(&hub, &["a", "b"]);
    let mut of_b = register(&hub, &["b"]);
    let mut of_none = register(&hub, &[]);

    let delivery = hub.deliver(&event(5, "a"));

    assert_eq!(
        delivery,
        Some(Delivery {
            delivered: 2,
            behind: 0
        })
    );
    let first = next(&mut first_of_a).await.unwrap();
    let second = next(&mut second_of_a).await.unwrap();
    assert!(Arc::ptr_eq(&first, &second));
    assert_eq!(first.sequence(), sequence(5));
    assert_eq!(
        first.json().as_str(),
        r#"{"id":"5","type":"a","data":{"n":1}}"#
    );
    assert!(stays_silent(&mut of_b).await);
    assert!(stays_silent(&mut of_none).await);
    assert_eq!(position_of(&hub), Ok(Cursor::new(5)));
}

#[tokio::test(start_paused = true)]
async fn an_event_of_a_type_without_subscriber_returns_none_and_still_moves_the_position() {
    let hub = started(SETTINGS, 0);
    let mut of_b = register(&hub, &["b"]);

    assert_eq!(hub.deliver(&event(9, "a")), None);

    assert_eq!(position_of(&hub), Ok(Cursor::new(9)));
    assert!(stays_silent(&mut of_b).await);
}

#[test]
fn an_event_before_start_leaves_the_hub_without_position() {
    let hub = Hub::new(SETTINGS, Arc::new(FixedClock::at(SystemTime::UNIX_EPOCH)));

    assert_eq!(hub.deliver(&event(9, "a")), None);

    assert_eq!(position_of(&hub), Err(HubError::NotReady));
}

// ----- scope -----------------------------------------------------------------------------------

fn register_scoped(
    hub: &Arc<Hub>,
    names: &[&str],
    user: Option<&str>,
    project: Option<&str>,
) -> Subscriber {
    hub.register(
        &types(names),
        &scope(user, project),
        StreamIdentity::unknown(),
    )
    .unwrap()
}

#[tokio::test(start_paused = true)]
async fn an_event_of_a_user_reaches_only_the_subscribers_of_that_user_as_one_shared_frame() {
    let hub = started(SETTINGS, 0);
    let mut first = register_scoped(&hub, &["a"], Some("u1"), None);
    let mut same_user = register_scoped(&hub, &["a"], Some("u1"), Some("p9"));
    let mut other_user = register_scoped(&hub, &["a"], Some("u2"), None);
    let mut unscoped = register(&hub, &["a"]);

    let delivery = hub.deliver(&scoped_event(5, "a", Some("u1"), None));

    assert_eq!(
        delivery,
        Some(Delivery {
            delivered: 2,
            behind: 0
        })
    );
    let one = next(&mut first).await.unwrap();
    let two = next(&mut same_user).await.unwrap();
    assert!(Arc::ptr_eq(&one, &two));
    assert!(stays_silent(&mut other_user).await);
    assert!(stays_silent(&mut unscoped).await);
}

#[tokio::test(start_paused = true)]
async fn an_event_of_a_project_reaches_only_the_subscribers_of_that_project() {
    let hub = started(SETTINGS, 0);
    let mut of_p1 = register_scoped(&hub, &["a"], None, Some("p1"));
    let mut of_p2 = register_scoped(&hub, &["a"], None, Some("p2"));

    hub.deliver(&scoped_event(5, "a", None, Some("p1")));

    assert_eq!(next(&mut of_p1).await.unwrap().sequence(), sequence(5));
    assert!(stays_silent(&mut of_p2).await);
}

#[tokio::test(start_paused = true)]
async fn an_event_of_a_user_and_a_project_needs_both_to_match() {
    let hub = started(SETTINGS, 0);
    let mut both = register_scoped(&hub, &["a"], Some("u1"), Some("p1"));
    let mut wrong_project = register_scoped(&hub, &["a"], Some("u1"), Some("p2"));
    let mut user_only = register_scoped(&hub, &["a"], Some("u1"), None);

    let delivery = hub.deliver(&scoped_event(5, "a", Some("u1"), Some("p1")));

    assert_eq!(delivery.unwrap().delivered, 1);
    assert_eq!(next(&mut both).await.unwrap().sequence(), sequence(5));
    assert!(stays_silent(&mut wrong_project).await);
    assert!(stays_silent(&mut user_only).await);
}

#[tokio::test(start_paused = true)]
async fn an_event_without_scope_reaches_every_subscriber_of_its_type_whatever_its_scope() {
    let hub = started(SETTINGS, 0);
    let mut subscribers = [
        register(&hub, &["a"]),
        register_scoped(&hub, &["a"], Some("u1"), None),
        register_scoped(&hub, &["a"], None, Some("p1")),
        register_scoped(&hub, &["a"], Some("u1"), Some("p1")),
    ];

    let delivery = hub.deliver(&event(5, "a"));

    assert_eq!(delivery.unwrap().delivered, 4);
    for subscriber in &mut subscribers {
        assert_eq!(next(subscriber).await.unwrap().sequence(), sequence(5));
    }
}

#[tokio::test(start_paused = true)]
async fn an_event_no_subscriber_of_its_type_is_reached_by_returns_none_and_still_moves_the_position()
 {
    let hub = started(SETTINGS, 0);
    let mut of_u2 = register_scoped(&hub, &["a"], Some("u2"), None);
    let mut unscoped = register(&hub, &["a"]);

    assert_eq!(hub.deliver(&scoped_event(9, "a", Some("u1"), None)), None);

    assert_eq!(position_of(&hub), Ok(Cursor::new(9)));
    assert!(stays_silent(&mut of_u2).await);
    assert!(stays_silent(&mut unscoped).await);
}

#[tokio::test(start_paused = true)]
async fn only_a_reached_subscriber_whose_queue_is_full_falls_behind() {
    let hub = started(
        HubSettings {
            max_subscribers: 10,
            buffer: 1,
        },
        0,
    );
    let mut other_user = register_scoped(&hub, &["a"], Some("u2"), None);
    let mut mine = register_scoped(&hub, &["a"], Some("u1"), None);
    hub.deliver(&scoped_event(1, "a", Some("u1"), None));

    let second = hub.deliver(&scoped_event(2, "a", Some("u1"), None));
    let third = hub.deliver(&scoped_event(3, "a", Some("u2"), None));

    assert_eq!(
        second,
        Some(Delivery {
            delivered: 0,
            behind: 1
        })
    );
    assert_eq!(
        third,
        Some(Delivery {
            delivered: 1,
            behind: 0
        })
    );
    assert_eq!(next(&mut mine).await.unwrap().sequence(), sequence(1));
    assert!(next(&mut mine).await.is_none());
    assert_eq!(next(&mut other_user).await.unwrap().sequence(), sequence(3));
}

#[tokio::test(start_paused = true)]
async fn a_resumed_subscriber_and_a_type_added_later_keep_the_scope_of_the_connection() {
    let hub = started(
        HubSettings {
            max_subscribers: 10,
            buffer: 1,
        },
        0,
    );
    let mut mine = register_scoped(&hub, &["a"], Some("u1"), None);
    hub.deliver(&scoped_event(1, "a", Some("u1"), None));
    hub.deliver(&scoped_event(2, "a", Some("u1"), None));
    assert_eq!(next(&mut mine).await.unwrap().sequence(), sequence(1));
    assert!(next(&mut mine).await.is_none());

    mine.resume().unwrap();
    assert_eq!(mine.subscribe(&types(&["b"])), Cursor::new(2));
    hub.deliver(&scoped_event(3, "a", Some("u2"), None));
    hub.deliver(&scoped_event(4, "b", Some("u2"), None));
    hub.deliver(&scoped_event(5, "a", Some("u1"), None));
    assert_eq!(next(&mut mine).await.unwrap().sequence(), sequence(5));
    hub.deliver(&scoped_event(6, "b", Some("u1"), None));
    assert_eq!(next(&mut mine).await.unwrap().sequence(), sequence(6));

    mine.unsubscribe(&types(&["a"]));
    assert_eq!(hub.type_count(), 1);
}

// ----- falling behind --------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn a_full_queue_makes_the_subscriber_fall_behind_and_resume_rearms_it() {
    let hub = started(
        HubSettings {
            max_subscribers: 10,
            buffer: 2,
        },
        0,
    );
    let mut slow = register(&hub, &["a"]);
    let mut other = register(&hub, &["a"]);

    let one = Some(Delivery {
        delivered: 2,
        behind: 0,
    });
    assert_eq!(hub.deliver(&event(1, "a")), one);
    assert_eq!(next(&mut other).await.unwrap().sequence(), sequence(1));
    assert_eq!(hub.deliver(&event(2, "a")), one);
    assert_eq!(next(&mut other).await.unwrap().sequence(), sequence(2));
    assert_eq!(
        hub.deliver(&event(3, "a")),
        Some(Delivery {
            delivered: 1,
            behind: 1
        })
    );

    assert_eq!(hub.subscriber_count(), 2);
    assert_eq!(published_count(&hub), 2);
    assert_eq!(hub.lock().subscribers[&slow.id].types, types(&["a"]));
    assert_eq!(
        hub.lock().by_type[&types(&["a"]).pop_first().unwrap()].len(),
        1
    );
    assert_eq!(next(&mut slow).await.unwrap().sequence(), sequence(1));
    assert_eq!(next(&mut slow).await.unwrap().sequence(), sequence(2));
    assert!(next(&mut slow).await.is_none());
    assert_eq!(next(&mut other).await.unwrap().sequence(), sequence(3));

    hub.advance(Cursor::new(7));
    assert_eq!(slow.resume(), Ok(Cursor::new(7)));
    assert_eq!(slow.position(), Cursor::new(7));
    assert_eq!(
        hub.lock().by_type[&types(&["a"]).pop_first().unwrap()].len(),
        2
    );

    for id in 8..=9 {
        hub.deliver(&event(id, "a"));
        assert_eq!(next(&mut other).await.unwrap().sequence(), sequence(id));
    }
    assert_eq!(
        hub.deliver(&event(10, "a")),
        Some(Delivery {
            delivered: 1,
            behind: 1
        })
    );
    assert_eq!(next(&mut slow).await.unwrap().sequence(), sequence(8));
    assert_eq!(next(&mut slow).await.unwrap().sequence(), sequence(9));
    assert!(next(&mut slow).await.is_none());
}

#[tokio::test(start_paused = true)]
async fn a_subscriber_behind_changes_only_its_types_until_resume_indexes_exactly_them() {
    let hub = started(
        HubSettings {
            max_subscribers: 10,
            buffer: 1,
        },
        0,
    );
    let mut slow = register(&hub, &["a", "b"]);
    hub.deliver(&event(1, "a"));
    hub.deliver(&event(2, "a"));
    assert_eq!(hub.type_count(), 0);

    let since = slow.subscribe(&types(&["c"]));
    slow.unsubscribe(&types(&["b"]));

    assert_eq!(since, Cursor::new(2));
    assert_eq!(hub.type_count(), 0);
    assert_eq!(hub.lock().subscribers[&slow.id].types, types(&["a", "c"]));
    assert_eq!(next(&mut slow).await.unwrap().sequence(), sequence(1));
    assert!(next(&mut slow).await.is_none());

    assert_eq!(slow.resume(), Ok(Cursor::new(2)));

    assert_eq!(hub.type_count(), 2);
    assert_eq!(hub.deliver(&event(3, "b")), None);
    assert_eq!(hub.deliver(&event(4, "c")).unwrap().delivered, 1);
    assert_eq!(next(&mut slow).await.unwrap().sequence(), sequence(4));
}

#[tokio::test(start_paused = true)]
async fn a_buffer_of_zero_is_used_as_one() {
    let hub = started(
        HubSettings {
            max_subscribers: 10,
            buffer: 0,
        },
        0,
    );
    let mut subscriber = register(&hub, &["a"]);

    assert_eq!(hub.deliver(&event(1, "a")).unwrap().behind, 0);
    assert_eq!(hub.deliver(&event(2, "a")).unwrap().behind, 1);

    assert_eq!(next(&mut subscriber).await.unwrap().sequence(), sequence(1));
    assert!(next(&mut subscriber).await.is_none());
}

// ----- subscribe and unsubscribe ---------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn subscribe_returns_the_hub_position_and_adds_the_types_and_unsubscribe_removes_them() {
    let hub = started(SETTINGS, 3);
    let mut subscriber = register(&hub, &[]);
    let _other = register(&hub, &["b"]);
    assert_eq!(hub.type_count(), 1);
    assert!(stays_silent(&mut subscriber).await);

    hub.advance(Cursor::new(6));
    let since = subscriber.subscribe(&types(&["a", "b"]));

    assert_eq!(since, Cursor::new(6));
    assert_eq!(subscriber.position(), Cursor::new(3));
    assert_eq!(hub.type_count(), 2);
    assert_eq!(hub.deliver(&event(7, "a")).unwrap().delivered, 1);
    assert_eq!(hub.deliver(&event(8, "b")).unwrap().delivered, 2);
    assert_eq!(next(&mut subscriber).await.unwrap().sequence(), sequence(7));
    assert_eq!(next(&mut subscriber).await.unwrap().sequence(), sequence(8));

    subscriber.unsubscribe(&types(&["a", "b"]));

    assert_eq!(hub.type_count(), 1);
    assert_eq!(hub.lock().subscribers[&subscriber.id].types, types(&[]));
    assert_eq!(hub.deliver(&event(9, "a")), None);
    assert_eq!(hub.deliver(&event(10, "b")).unwrap().delivered, 1);
    assert!(stays_silent(&mut subscriber).await);
}

#[test]
fn unsubscribing_a_type_held_only_by_another_subscriber_leaves_it_indexed() {
    let hub = started(SETTINGS, 0);
    let subscriber = register(&hub, &["a"]);
    let _other = register(&hub, &["b"]);

    subscriber.unsubscribe(&types(&["b"]));

    assert_eq!(hub.type_count(), 2);
    assert_eq!(hub.deliver(&event(1, "b")).unwrap().delivered, 1);
}

// ----- position --------------------------------------------------------------------------------

#[test]
fn advance_before_start_changes_nothing() {
    let hub = Hub::new(SETTINGS, Arc::new(FixedClock::at(SystemTime::UNIX_EPOCH)));

    hub.advance(Cursor::new(5));

    assert_eq!(position_of(&hub), Err(HubError::NotReady));
}

#[rstest]
#[case::lower(5, 10)]
#[case::equal(10, 10)]
#[case::higher(20, 20)]
fn advance_after_start_keeps_the_max(#[case] given: u64, #[case] expected: u64) {
    let hub = started(SETTINGS, 10);

    hub.advance(Cursor::new(given));

    assert_eq!(position_of(&hub), Ok(Cursor::new(expected)));
}

#[test]
fn a_second_start_keeps_the_first_position() {
    let hub = started(SETTINGS, 10);

    hub.start(Cursor::new(20));

    assert_eq!(position_of(&hub), Ok(Cursor::new(10)));
}

// ----- drop and drained ------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn a_dropped_subscriber_frees_its_slot_and_drained_completes_at_zero() {
    let hub = started(
        HubSettings {
            max_subscribers: 2,
            buffer: 1,
        },
        0,
    );
    let first = register(&hub, &["a", "b"]);
    let mut second = register(&hub, &["a"]);
    assert!(timeout(WAIT, hub.drained()).await.is_err());

    drop(first);

    assert_eq!(hub.subscriber_count(), 1);
    assert_eq!(published_count(&hub), 1);
    assert_eq!(hub.type_count(), 1);
    assert!(!hub.lock().subscribers.contains_key(&0));
    assert!(timeout(WAIT, hub.drained()).await.is_err());
    assert_eq!(hub.deliver(&event(1, "a")).unwrap().delivered, 1);
    assert_eq!(next(&mut second).await.unwrap().sequence(), sequence(1));
    let third = register(&hub, &["a"]);

    drop(second);
    drop(third);

    assert_eq!(hub.subscriber_count(), 0);
    assert_eq!(published_count(&hub), 0);
    assert_eq!(hub.type_count(), 0);
    assert!(timeout(WAIT, hub.drained()).await.is_ok());
}

#[test]
fn a_subscriber_whose_entry_is_gone_leaves_the_count_and_the_registry_alone_when_dropped() {
    let hub = started(SETTINGS, 0);
    let subscriber = register(&hub, &["a"]);
    hub.lock().subscribers.remove(&subscriber.id);

    drop(subscriber);

    assert_eq!(hub.subscriber_count(), 0);
    assert_eq!(published_count(&hub), 0);
}

#[test]
fn an_id_without_entry_does_not_fall_behind() {
    let hub = started(SETTINGS, 0);
    let _subscriber = register(&hub, &["a"]);

    hub.lock().fall_behind(99);

    assert_eq!(hub.subscriber_count(), 1);
    assert_eq!(hub.type_count(), 1);
}

#[test]
fn a_subscriber_whose_entry_is_gone_resumes_without_getting_an_entry_again() {
    let hub = started(SETTINGS, 0);
    let mut subscriber = register(&hub, &["a"]);
    hub.lock().subscribers.remove(&subscriber.id);

    assert!(subscriber.resume().is_ok());

    assert!(hub.lock().subscribers.is_empty());
    assert_eq!(hub.type_count(), 1);
}

#[tokio::test(start_paused = true)]
async fn drained_completes_at_once_without_subscriber() {
    let hub = Hub::new(SETTINGS, Arc::new(FixedClock::at(SystemTime::UNIX_EPOCH)));

    assert!(timeout(WAIT, hub.drained()).await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn try_recv_takes_the_queued_frames_in_order_without_waiting_and_answers_none_when_empty() {
    let hub = started(SETTINGS, 0);
    let mut subscriber = register(&hub, &["a"]);
    assert!(subscriber.try_recv().is_none());

    hub.deliver(&event(1, "a"));
    hub.deliver(&event(2, "a"));

    assert_eq!(subscriber.try_recv().unwrap().sequence(), sequence(1));
    assert_eq!(subscriber.try_recv().unwrap().sequence(), sequence(2));
    assert!(subscriber.try_recv().is_none());
    hub.close();
    assert!(subscriber.try_recv().is_none());
    assert!(next(&mut subscriber).await.is_none());
}

#[test]
fn the_count_and_the_closed_flag_are_read_while_another_thread_holds_the_registry() {
    let hub = started(SETTINGS, 0);
    let _subscriber = register(&hub, &["a"]);
    let registry = hub.lock();

    let (count, closed) = std::thread::scope(|scope| {
        scope
            .spawn(|| (hub.subscriber_count(), hub.is_closed()))
            .join()
            .unwrap()
    });

    drop(registry);
    assert_eq!((count, closed), (1, false));
}

// ----- close -----------------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn close_ends_every_queue_after_its_frames_and_keeps_the_count_until_the_drop() {
    let hub = started(SETTINGS, 0);
    let mut subscriber = register(&hub, &["a"]);
    hub.deliver(&event(1, "a"));
    hub.deliver(&event(2, "a"));
    assert!(!subscriber.hub_closed());
    assert!(!hub.is_closed());

    hub.close();

    assert!(hub.is_closed());
    assert!(subscriber.hub_closed());
    assert_eq!(hub.type_count(), 0);
    assert_eq!(hub.subscriber_count(), 1);
    assert_eq!(published_count(&hub), 1);
    assert_eq!(next(&mut subscriber).await.unwrap().sequence(), sequence(1));
    assert_eq!(next(&mut subscriber).await.unwrap().sequence(), sequence(2));
    assert!(next(&mut subscriber).await.is_none());
    assert_eq!(subscriber.resume(), Err(HubError::Closed));
    assert_eq!(subscriber.position(), Cursor::START);
    assert_eq!(hub.deliver(&event(3, "a")), None);

    assert_eq!(subscriber.subscribe(&types(&["b"])), Cursor::new(3));
    subscriber.unsubscribe(&types(&["a"]));
    assert_eq!(hub.type_count(), 0);
    assert_eq!(hub.lock().subscribers[&subscriber.id].types, types(&["b"]));

    drop(subscriber);

    assert_eq!(hub.subscriber_count(), 0);
    assert_eq!(published_count(&hub), 0);
}

// ----- counters and traits ---------------------------------------------------------------------

#[test]
fn every_noted_capped_replay_raises_the_counter() {
    let hub = started(SETTINGS, 0);
    let subscriber = register(&hub, &["a"]);
    assert_eq!(hub.replay_capped(), 0);

    subscriber.note_replay_capped();
    subscriber.note_replay_capped();

    assert_eq!(hub.replay_capped(), 2);
    assert_eq!(SubscriberCount::replay_capped(hub.as_ref()), 2);
}

#[tokio::test(start_paused = true)]
async fn the_publisher_maps_started_publish_and_advance_to_the_hub() {
    let hub = Hub::new(
        HubSettings {
            max_subscribers: 10,
            buffer: 1,
        },
        Arc::new(FixedClock::at(SystemTime::UNIX_EPOCH)),
    );
    let publisher: Arc<dyn EventPublisher> = Arc::<Hub>::clone(&hub);

    publisher.started(Cursor::new(4));
    assert_eq!(position_of(&hub), Ok(Cursor::new(4)));
    let mut first = register(&hub, &["a"]);
    let _second = register(&hub, &["a"]);

    assert_eq!(publisher.publish(&event(5, "b")), 0);
    assert_eq!(publisher.publish(&event(6, "a")), 0);
    assert_eq!(publisher.publish(&event(7, "a")), 2);
    assert_eq!(next(&mut first).await.unwrap().sequence(), sequence(6));

    publisher.advance(Cursor::new(3));
    assert_eq!(position_of(&hub), Ok(Cursor::new(7)));
    publisher.advance(Cursor::new(12));
    assert_eq!(position_of(&hub), Ok(Cursor::new(12)));
}

#[test]
fn the_subscriber_count_maps_to_closed_count_and_replay_capped() {
    let hub = started(SETTINGS, 0);
    let first = register(&hub, &["a"]);
    let _second = register(&hub, &["b"]);
    first.note_replay_capped();
    first.note_replay_capped();
    first.note_replay_capped();
    let count: Arc<dyn SubscriberCount> = Arc::<Hub>::clone(&hub);

    assert!(!count.closed());
    assert_eq!(count.count(), 2);
    assert_eq!(count.replay_capped(), 3);

    hub.close();

    assert!(count.closed());
    assert_eq!(count.count(), 2);
}

// ----- structure -------------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn one_event_reaches_ten_thousand_queues_of_its_type_as_one_frame_encoded_once() {
    const SUBSCRIBERS: usize = 10_000;
    let hub = started(
        HubSettings {
            max_subscribers: SUBSCRIBERS,
            buffer: 1,
        },
        0,
    );
    let mut subscribers: Vec<Subscriber> =
        (0..SUBSCRIBERS).map(|_| register(&hub, &["a"])).collect();
    assert_eq!(
        hub.register(&types(&["a"]), &Scope::default(), StreamIdentity::unknown())
            .unwrap_err(),
        HubError::AtCapacity
    );

    let delivery = hub.deliver(&event(1, "a"));

    assert_eq!(
        delivery,
        Some(Delivery {
            delivered: SUBSCRIBERS,
            behind: 0
        })
    );
    let first = next(&mut subscribers[0]).await.unwrap();
    for subscriber in &mut subscribers[1..] {
        let frame = next(subscriber).await.unwrap();
        assert!(Arc::ptr_eq(&first, &frame));
    }
    assert_eq!(Arc::strong_count(&first), 1);
}

#[tokio::test(start_paused = true)]
async fn a_poisoned_registry_is_taken_over() {
    let hub = started(SETTINGS, 0);
    let poisoner = Arc::clone(&hub);
    let outcome = std::thread::spawn(move || {
        let _guard = poisoner.registry.lock().unwrap();
        panic!("poison the registry");
    })
    .join();
    assert!(outcome.is_err());
    assert!(hub.registry.is_poisoned());

    let mut subscriber = register(&hub, &["a"]);
    hub.advance(Cursor::new(2));
    assert_eq!(subscriber.subscribe(&types(&["b"])), Cursor::new(2));
    assert_eq!(hub.deliver(&event(3, "b")).unwrap().delivered, 1);
    assert_eq!(next(&mut subscriber).await.unwrap().sequence(), sequence(3));
    assert_eq!(hub.type_count(), 2);
    assert_eq!(hub.subscriber_count(), 1);
    hub.close();
    assert!(hub.is_closed());
    drop(subscriber);
    assert!(timeout(WAIT, hub.drained()).await.is_ok());
}

fn started_with_metrics(settings: HubSettings, metrics: &RecordingMetrics) -> Arc<Hub> {
    let hub = Hub::with_metrics(
        settings,
        Arc::new(metrics.clone()),
        Arc::new(FixedClock::at(SystemTime::UNIX_EPOCH)),
    );
    hub.start(Cursor::new(0));
    hub
}

#[test]
fn a_delivery_counts_the_frames_queued_by_event_type_and_times_the_fan_out() {
    let metrics = RecordingMetrics::new();
    let hub = started_with_metrics(SETTINGS, &metrics);
    let _first = register(&hub, &["a"]);
    let _second = register(&hub, &["a", "b"]);

    hub.deliver(&event(1, "a"));
    hub.deliver(&event(2, "b"));

    assert_eq!(
        metrics.calls(),
        vec![
            MetricCall::EventDelivered("a".to_owned(), 2),
            MetricCall::SubscribersBehind(0),
            MetricCall::FanOut,
            MetricCall::EventDelivered("b".to_owned(), 1),
            MetricCall::SubscribersBehind(0),
            MetricCall::FanOut,
        ]
    );
}

#[test]
fn a_subscriber_that_falls_behind_is_counted_and_not_delivered_to() {
    let metrics = RecordingMetrics::new();
    let hub = started_with_metrics(
        HubSettings {
            max_subscribers: 4,
            buffer: 1,
        },
        &metrics,
    );
    let _slow = register(&hub, &["a"]);
    let _fast_enough = register(&hub, &["b"]);

    hub.deliver(&event(1, "a"));
    hub.deliver(&event(2, "a"));

    assert_eq!(
        metrics.count(&MetricCall::EventDelivered("a".to_owned(), 1)),
        1
    );
    assert_eq!(
        metrics.count(&MetricCall::EventDelivered("a".to_owned(), 0)),
        1
    );
    assert_eq!(metrics.count(&MetricCall::SubscribersBehind(1)), 1);
}

#[test]
fn an_event_nobody_subscribed_to_records_nothing() {
    let metrics = RecordingMetrics::new();
    let hub = started_with_metrics(SETTINGS, &metrics);
    let _other = register(&hub, &["b"]);

    assert_eq!(hub.deliver(&event(1, "a")), None);

    assert_eq!(metrics.calls(), Vec::new());
}

// ----- closing streams -------------------------------------------------------------------------

const GRACE: u64 = 30;
const LOOKBACK: u64 = 600;

fn window() -> CloseWindow {
    CloseWindow::new(Duration::from_secs(GRACE), Duration::from_secs(LOOKBACK))
}

fn at(seconds: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH
        .checked_add(Duration::from_secs(seconds))
        .unwrap()
}

fn text(value: &str) -> PrincipalText {
    PrincipalText::new(value.to_owned()).unwrap()
}

fn who(subject: Option<&str>, session: Option<&str>, version: Option<i64>) -> StreamIdentity {
    StreamIdentity::new(
        subject.map(text),
        session.map(text),
        version.map(|value| PolicyVersion::from_i64(value).unwrap()),
    )
}

fn closure(target: ClosureTarget, effective: u64, version: Option<i64>) -> Closure {
    Closure::new(
        target,
        at(effective),
        version.map(|value| PolicyVersion::from_i64(value).unwrap()),
    )
}

fn session_of(name: &str) -> ClosureTarget {
    ClosureTarget::Session(text(name))
}

fn user_of(name: &str) -> ClosureTarget {
    ClosureTarget::User(text(name))
}

/// A started hub whose clock the test moves.
fn clocked(settings: HubSettings) -> (Arc<Hub>, SettableClock) {
    let clock = SettableClock::at(at(1_000));
    let hub = Hub::with_metrics(
        settings,
        Arc::new(RecordingMetrics::new()),
        Arc::new(clock.clone()),
    );
    hub.start(Cursor::new(0));
    (hub, clock)
}

fn open(hub: &Arc<Hub>, identity: StreamIdentity) -> Subscriber {
    open_scoped(hub, identity, &Scope::default())
}

fn open_scoped(hub: &Arc<Hub>, identity: StreamIdentity, scope: &Scope) -> Subscriber {
    hub.register(&types(&["a"]), scope, identity).unwrap()
}

fn revoked(subscriber: &Subscriber) -> bool {
    subscriber.signal().is_revoked()
}

fn index_sizes(hub: &Hub) -> (usize, usize, usize) {
    let registry = hub.lock();
    (
        registry.by_type.len(),
        registry.by_user.len(),
        registry.by_session.len(),
    )
}

#[test]
fn a_registered_stream_is_indexed_under_its_subject_scope_and_session() {
    let (hub, _clock) = clocked(SETTINGS);

    let subscriber = open_scoped(
        &hub,
        who(Some("u1"), Some("s1"), None),
        &scope(Some("u2"), None),
    );

    {
        let registry = hub.lock();
        assert_eq!(registry.by_user.len(), 2);
        assert_eq!(registry.by_user["u1"], BTreeSet::from([0]));
        assert_eq!(registry.by_user["u2"], BTreeSet::from([0]));
        assert_eq!(registry.by_session["s1"], BTreeSet::from([0]));
        assert_eq!(registry.subscribers[&0].opened_at, at(1_000));
    }
    drop(subscriber);
    assert_eq!(index_sizes(&hub), (0, 0, 0));
}

#[test]
fn a_subject_equal_to_the_scope_user_is_indexed_once() {
    let (hub, _clock) = clocked(SETTINGS);

    let subscriber = open_scoped(&hub, who(Some("u1"), None, None), &scope(Some("u1"), None));

    assert_eq!(hub.lock().by_user["u1"].len(), 1);
    drop(subscriber);
    assert_eq!(index_sizes(&hub), (0, 0, 0));
}

#[test]
fn the_opening_instant_is_read_from_the_clock_of_the_hub() {
    let (hub, clock) = clocked(SETTINGS);
    clock.set(at(2_000));

    let _subscriber = open(&hub, StreamIdentity::unknown());

    assert_eq!(hub.lock().subscribers[&0].opened_at, at(2_000));
}

#[test]
fn a_session_closure_ends_exactly_the_streams_of_that_session() {
    let (hub, _clock) = clocked(SETTINGS);
    let first = open(&hub, who(Some("u1"), Some("s1"), Some(5)));
    let second = open(&hub, who(Some("u2"), Some("s1"), Some(5)));
    let other_session = open(&hub, who(Some("u1"), Some("s2"), Some(5)));
    let anonymous = open(&hub, StreamIdentity::unknown());

    let ended = hub.close_streams(&closure(session_of("s1"), 1_000, Some(6)), window());

    assert_eq!(ended, 2);
    assert!(revoked(&first) && revoked(&second));
    assert!(!revoked(&other_session) && !revoked(&anonymous));
    assert_eq!(hub.subscriber_count(), 4);
    drop((first, second));
    assert_eq!(hub.subscriber_count(), 2);
}

#[tokio::test]
async fn the_streams_that_stay_receive_the_next_event_without_gap_or_duplicate() {
    let (hub, _clock) = clocked(SETTINGS);
    let mut gone = open(&hub, who(None, Some("s1"), None));
    let mut stays = open(&hub, who(None, Some("s2"), None));
    hub.deliver(&event(1, "a"));

    hub.close_streams(&closure(session_of("s1"), 1_000, Some(1)), window());
    hub.deliver(&event(2, "a"));

    assert_eq!(next(&mut stays).await.unwrap().sequence(), sequence(1));
    assert_eq!(next(&mut stays).await.unwrap().sequence(), sequence(2));
    assert!(stays.try_recv().is_none());
    gone.discard_queue();
    assert!(gone.try_recv().is_none());
    assert!(next(&mut gone).await.is_none());
}

#[test]
fn discard_queue_drops_the_frames_left_after_a_closure() {
    let (hub, _clock) = clocked(SETTINGS);
    let mut gone = open(&hub, who(None, Some("s1"), None));
    hub.deliver(&event(1, "a"));
    hub.deliver(&event(2, "a"));

    hub.close_streams(&closure(session_of("s1"), 1_000, Some(1)), window());
    assert!(gone.try_recv().is_some());
    gone.discard_queue();

    assert!(gone.try_recv().is_none());
}

#[test]
fn a_user_closure_ends_the_streams_of_the_subject_and_of_the_scope_and_no_other() {
    let (hub, _clock) = clocked(SETTINGS);
    let by_subject = open(&hub, who(Some("u1"), None, Some(1)));
    let by_scope = open_scoped(&hub, who(None, None, Some(1)), &scope(Some("u1"), None));
    let other = open_scoped(
        &hub,
        who(Some("u2"), None, Some(1)),
        &scope(Some("u2"), None),
    );
    let project_only = open_scoped(&hub, who(None, None, Some(1)), &scope(None, Some("u1")));

    let ended = hub.close_streams(&closure(user_of("u1"), 1_000, Some(2)), window());

    assert_eq!(ended, 2);
    assert!(revoked(&by_subject) && revoked(&by_scope));
    assert!(!revoked(&other) && !revoked(&project_only));
}

#[test]
fn the_version_rule_ends_only_a_lower_version() {
    let (hub, _clock) = clocked(SETTINGS);
    let below = open(&hub, who(None, Some("s"), Some(4)));
    let equal = open(&hub, who(None, Some("s"), Some(5)));
    let above = open(&hub, who(None, Some("s"), Some(6)));

    let ended = hub.close_streams(&closure(session_of("s"), 1_000, Some(5)), window());

    assert_eq!(ended, 1);
    assert!(revoked(&below) && !revoked(&equal) && !revoked(&above));
}

#[test]
fn a_stream_without_a_version_ends_when_it_opened_by_the_effective_time_plus_grace() {
    let (hub, clock) = clocked(SETTINGS);
    clock.set(at(1_030));
    let on_time = open(&hub, who(None, Some("s"), None));
    clock.set(at(1_031));
    let late = open(&hub, who(None, Some("s"), None));

    hub.close_streams(&closure(session_of("s"), 1_000, Some(5)), window());

    assert!(revoked(&on_time));
    assert!(!revoked(&late));
}

/// The routes held under `event_type`, dead ones included.
fn routes_under(hub: &Hub, event_type: &str) -> usize {
    hub.lock()
        .by_type
        .get(&EventType::new(event_type.to_owned()).unwrap())
        .map_or(0, std::collections::BTreeMap::len)
}

#[test]
fn a_global_closure_that_ends_every_stream_takes_the_indices_whole() {
    let (hub, _clock) = clocked(SETTINGS);
    let mut first = open(&hub, who(Some("u1"), Some("s1"), Some(1)));
    let mut second = open(&hub, who(None, None, Some(2)));

    let ended = hub.close_streams(&closure(ClosureTarget::All, 1_000, Some(3)), window());

    assert_eq!(ended, 2);
    assert!(revoked(&first) && revoked(&second));
    // Every stream ended: one pass set the flags and the indices went whole, nothing is left to
    // prune.
    assert_eq!(index_sizes(&hub), (0, 0, 0));
    assert_eq!(hub.subscriber_count(), 2);
    assert_eq!(hub.deliver(&event(1, "a")), None);
    assert!(first.try_recv().is_none() && second.try_recv().is_none());
    // The drops find nothing to remove and free the slots.
    drop((first, second));
    assert_eq!(index_sizes(&hub), (0, 0, 0));
    assert_eq!(hub.subscriber_count(), 0);
}

#[test]
fn a_global_closure_that_leaves_streams_delivers_only_to_them_and_prunes_only_the_ended_routes() {
    let (hub, _clock) = clocked(SETTINGS);
    let mut ended = hub
        .register(
            &types(&["a", "b"]),
            &Scope::default(),
            who(Some("u1"), Some("s1"), Some(1)),
        )
        .unwrap();
    let mut stays = hub
        .register(
            &types(&["b"]),
            &Scope::default(),
            who(Some("u1"), Some("s1"), Some(9)),
        )
        .unwrap();

    let count = hub.close_streams(&closure(ClosureTarget::All, 1_000, Some(5)), window());

    assert_eq!(count, 1);
    assert!(revoked(&ended) && !revoked(&stays));
    assert_eq!((routes_under(&hub, "a"), routes_under(&hub, "b")), (1, 2));
    // Some routes of the type are dead: only they are pruned, the live one gets the frame.
    assert_eq!(
        hub.deliver(&event(1, "b")),
        Some(Delivery {
            delivered: 1,
            behind: 0
        })
    );
    assert_eq!(routes_under(&hub, "b"), 1);
    assert_eq!(routes_under(&hub, "a"), 1);
    assert_eq!(hub.deliver(&event(2, "a")), None);
    assert_eq!(routes_under(&hub, "a"), 0);
    assert!(ended.try_recv().is_none());
    assert_eq!(stays.try_recv().unwrap().sequence(), sequence(1));
    // The ended stream's drop leaves only the live one in every index.
    drop(ended);
    {
        let registry = hub.lock();
        assert_eq!(registry.by_type.len(), 1);
        assert_eq!(registry.by_user["u1"], BTreeSet::from([1]));
        assert_eq!(registry.by_session["s1"], BTreeSet::from([1]));
    }
    drop(stays);
    assert_eq!(index_sizes(&hub), (0, 0, 0));
}

#[test]
fn a_global_closure_after_a_session_closure_ends_the_streams_left_and_counts_only_them() {
    let (hub, _clock) = clocked(SETTINGS);
    let first = open(&hub, who(None, Some("s1"), Some(1)));
    let second = open(&hub, who(None, Some("s2"), Some(1)));
    hub.close_streams(&closure(session_of("s1"), 1_000, Some(2)), window());
    // The session closure removed the stream it ended from every index at once.
    assert_eq!(routes_under(&hub, "a"), 1);

    let count = hub.close_streams(&closure(ClosureTarget::All, 1_000, Some(2)), window());

    assert_eq!(count, 1);
    assert!(revoked(&first) && revoked(&second));
    assert_eq!(routes_under(&hub, "a"), 1);
    drop((first, second));
    assert_eq!(index_sizes(&hub), (0, 0, 0));
}

#[tokio::test(start_paused = true)]
async fn a_global_closure_wakes_the_awaits_of_the_streams_it_ends() {
    let (hub, _clock) = clocked(SETTINGS);
    let waiting = open(&hub, who(None, None, Some(1)));
    let waits = timeout(WAIT, waiting.race(std::future::pending::<()>()));
    let closes = async {
        tokio::task::yield_now().await;
        hub.close_streams(&closure(ClosureTarget::All, 1_000, Some(2)), window())
    };

    let (waited, ended) = tokio::join!(waits, closes);

    // The routes still hold clones of the queue's sender, so only the wake-up ends the wait.
    assert_eq!(waited.unwrap().unwrap_err(), Revoked);
    assert_eq!(ended, 1);
}

#[tokio::test(start_paused = true)]
async fn dropping_the_ended_value_wakes_the_signals_already_set() {
    let signal = Arc::new(RevocationSignal::new());
    let waits = timeout(WAIT, signal.race(std::future::pending::<()>()));
    let ends = async {
        tokio::task::yield_now().await;
        let mut ended = Ended::default();
        // The pass set this flag and then failed: the value is dropped without a release.
        signal.set();
        ended.signals.push(Arc::clone(&signal));
        drop(ended);
    };

    let (waited, ()) = tokio::join!(waits, ends);

    assert_eq!(waited.unwrap().unwrap_err(), Revoked);
}

/// How many times the ordering test repeats: without the gate a run fails about half the time.
const GATE_RUNS: usize = 20;

#[test]
fn a_delivery_that_starts_while_a_closure_waits_for_the_registry_runs_after_the_closure() {
    for _ in 0..GATE_RUNS {
        a_delivery_waits_behind_the_closure();
    }
}

fn a_delivery_waits_behind_the_closure() {
    let (hub, _clock) = clocked(SETTINGS);
    let mut stream = open(&hub, who(None, None, Some(1)));
    let registry = hub.lock();

    let (ended, delivery) = std::thread::scope(|scope| {
        let closer = scope
            .spawn(|| hub.close_streams(&closure(ClosureTarget::All, 1_000, Some(2)), window()));
        // The closure holds the gate once the gate is taken; it then waits for the registry.
        while hub.closing.try_lock().is_ok() {
            std::thread::yield_now();
        }
        let deliverer = scope.spawn(|| hub.deliver(&event(1, "a")));
        drop(registry);
        (closer.join().unwrap(), deliverer.join().unwrap())
    });

    assert_eq!(ended, 1);
    assert_eq!(delivery, None);
    assert!(stream.try_recv().is_none());
}

#[test]
fn a_closure_ends_every_stream_while_deliveries_run_back_to_back() {
    let (hub, _clock) = clocked(HubSettings {
        max_subscribers: 1_000,
        buffer: 1 << 16,
    });
    let held: Vec<Subscriber> = (0..500)
        .map(|_| open(&hub, who(None, None, Some(1))))
        .collect();
    let delivered = AtomicU64::new(0);
    let closed = AtomicBool::new(false);
    let deadline = Instant::now() + Duration::from_secs(60);

    let ended = std::thread::scope(|scope| {
        scope.spawn(|| {
            // At most 3 000 events, so that the queues stay small; then it waits for the closure.
            while !closed.load(Ordering::Acquire) && Instant::now() < deadline {
                let next = delivered.load(Ordering::Relaxed) + 1;
                if next <= 3_000 {
                    hub.deliver(&event(next, "a"));
                    delivered.store(next, Ordering::Relaxed);
                } else {
                    std::thread::yield_now();
                }
            }
        });
        while delivered.load(Ordering::Relaxed) < 10 && Instant::now() < deadline {
            std::thread::yield_now();
        }
        let ended = hub.close_streams(&closure(ClosureTarget::All, 1_000, Some(2)), window());
        closed.store(true, Ordering::Release);
        ended
    });

    assert_eq!(ended, 500);
    assert!(Instant::now() < deadline);
    drop(held);
}

#[test]
fn a_stream_that_ended_is_not_counted_again() {
    let (hub, _clock) = clocked(SETTINGS);
    let _subscriber = open(&hub, who(None, Some("s"), Some(1)));

    let first = hub.close_streams(&closure(session_of("s"), 1_000, Some(2)), window());
    let second = hub.close_streams(&closure(ClosureTarget::All, 1_000, Some(3)), window());

    assert_eq!((first, second), (1, 0));
}

#[test]
fn a_closure_of_an_unknown_target_ends_nothing() {
    let (hub, _clock) = clocked(SETTINGS);
    let _subscriber = open(&hub, who(Some("u1"), Some("s1"), Some(1)));

    assert_eq!(
        hub.close_streams(&closure(user_of("nobody"), 1_000, Some(2)), window()),
        0
    );
    assert_eq!(
        hub.close_streams(&closure(session_of("none"), 1_000, Some(2)), window()),
        0
    );
}

#[test]
fn a_session_or_user_closure_examines_only_the_index_entries_of_its_target() {
    let (hub, _clock) = clocked(HubSettings {
        max_subscribers: 600,
        buffer: 1,
    });
    let held: Vec<Subscriber> = (0..500)
        .map(|n| {
            open(
                &hub,
                who(
                    Some(&format!("u{n}")),
                    Some(&format!("s{}", n % 50)),
                    Some(1),
                ),
            )
        })
        .collect();
    let examined = || hub.lock().examined;

    assert_eq!(
        hub.close_streams(&closure(session_of("s7"), 1_000, Some(2)), window()),
        10
    );
    assert_eq!(examined(), 10);
    assert_eq!(
        hub.close_streams(&closure(user_of("u8"), 1_000, Some(2)), window()),
        1
    );
    assert_eq!(examined(), 11);
    assert_eq!(
        hub.close_streams(&closure(session_of("missing"), 1_000, Some(2)), window()),
        0
    );
    assert_eq!(examined(), 11);
    // A global closure examines every connection that is still registered: 500 - 10 - 1 are not
    // revoked, and the 11 revoked ones are examined and skipped.
    assert_eq!(
        hub.close_streams(&closure(ClosureTarget::All, 1_000, Some(2)), window()),
        489
    );
    assert_eq!(examined(), 11 + 500);
    drop(held);
}

#[tokio::test]
async fn a_revoked_stream_is_not_armed_again_and_subscribes_to_nothing() {
    let (hub, _clock) = clocked(SETTINGS);
    let mut gone = open(&hub, who(None, Some("s1"), Some(1)));
    hub.close_streams(&closure(session_of("s1"), 1_000, Some(2)), window());

    assert_eq!(gone.resume().unwrap_err(), HubError::Revoked);
    let position = gone.subscribe(&types(&["b"]));
    hub.deliver(&event(1, "b"));

    assert_eq!(position, Cursor::new(0));
    assert!(next(&mut gone).await.is_none());
    assert_eq!(hub.type_count(), 0);
    assert_eq!(hub.lock().subscribers[&0].types, types(&["a"]));
}

#[test]
fn a_stream_that_is_not_revoked_still_subscribes() {
    let (hub, _clock) = clocked(SETTINGS);
    let subscriber = open(&hub, who(None, Some("s1"), Some(1)));

    let position = subscriber.subscribe(&types(&["b"]));

    assert_eq!(position, Cursor::new(0));
    assert_eq!(hub.type_count(), 2);
}

#[test]
fn closing_a_hub_with_a_revoked_stream_answers_closed_first() {
    let (hub, _clock) = clocked(SETTINGS);
    let mut gone = open(&hub, who(None, Some("s1"), Some(1)));
    hub.close_streams(&closure(session_of("s1"), 1_000, Some(2)), window());
    hub.close();

    assert_eq!(gone.resume().unwrap_err(), HubError::Closed);
}

#[test]
fn a_closure_applied_after_a_drop_finds_nothing_to_end() {
    let (hub, _clock) = clocked(SETTINGS);
    let subscriber = open(&hub, who(None, Some("s1"), Some(1)));
    drop(subscriber);

    let ended = hub.close_streams(&closure(session_of("s1"), 1_000, Some(2)), window());

    assert_eq!(ended, 0);
}

// ----- remembered closures ---------------------------------------------------------------------

#[test]
fn a_closure_applied_before_a_racing_registration_ends_it_at_once() {
    let (hub, _clock) = clocked(SETTINGS);
    hub.close_streams(&closure(session_of("s1"), 1_000, Some(5)), window());

    let stream = open(&hub, who(None, Some("s1"), Some(4)));

    assert!(revoked(&stream));
    assert_eq!(hub.revoked_at_registration(), 1);
    assert_eq!(hub.subscriber_count(), 1);
    assert_eq!(index_sizes(&hub), (0, 0, 0));
}

#[tokio::test]
async fn a_stream_registered_revoked_has_no_queue_and_is_never_armed() {
    let (hub, _clock) = clocked(SETTINGS);
    hub.close_streams(&closure(ClosureTarget::All, 1_000, Some(5)), window());

    let mut stream = open(&hub, who(None, None, Some(4)));
    hub.deliver(&event(1, "a"));

    assert!(next(&mut stream).await.is_none());
    assert_eq!(stream.resume().unwrap_err(), HubError::Revoked);
}

#[test]
fn a_closure_applied_after_the_registration_ends_it_through_the_index() {
    let (hub, _clock) = clocked(SETTINGS);
    let stream = open(&hub, who(None, Some("s1"), Some(4)));

    hub.close_streams(&closure(session_of("s1"), 1_000, Some(5)), window());

    assert!(revoked(&stream));
    assert_eq!(hub.revoked_at_registration(), 0);
}

#[test]
fn the_version_part_ends_a_lower_version_for_the_lookback_and_not_after() {
    let (hub, clock) = clocked(SETTINGS);
    hub.close_streams(&closure(session_of("s1"), 1_000, Some(5)), window());

    clock.set(at(1_000 + GRACE + 1));
    let lower = open(&hub, who(None, Some("s1"), Some(4)));
    let equal = open(&hub, who(None, Some("s1"), Some(5)));
    clock.set(at(1_000 + LOOKBACK));
    let expired = open(&hub, who(None, Some("s1"), Some(4)));

    assert!(revoked(&lower));
    assert!(!revoked(&equal));
    assert!(!revoked(&expired));
}

#[test]
fn the_time_part_ends_a_stream_without_a_version_for_the_grace_after_the_later_time() {
    let (hub, clock) = clocked(SETTINGS);
    // E' lies two seconds after the apply time.
    hub.close_streams(&closure(session_of("s1"), 1_002, Some(5)), window());

    clock.set(at(1_002 + GRACE - 1));
    let inside = open(&hub, who(None, Some("s1"), None));
    clock.set(at(1_002 + GRACE));
    let at_the_bound = open(&hub, who(None, Some("s1"), None));
    clock.set(at(1_002 + GRACE + 1));
    let after = open(&hub, who(None, Some("s1"), None));

    assert!(revoked(&inside));
    assert!(revoked(&at_the_bound));
    assert!(!revoked(&after));
}

#[test]
fn a_stream_registering_exactly_at_the_bound_is_ended_before_and_after_the_closure() {
    let bound = 1_002 + GRACE;
    // The stream registers first and the closure finds it in the index.
    let (first, clock) = clocked(SETTINGS);
    clock.set(at(bound));
    let found = open(&first, who(None, Some("s1"), None));
    first.close_streams(&closure(session_of("s1"), 1_002, Some(5)), window());
    // The closure comes first and the stream finds its mark.
    let (second, clock) = clocked(SETTINGS);
    second.close_streams(&closure(session_of("s1"), 1_002, Some(5)), window());
    clock.set(at(bound));
    let marked = open(&second, who(None, Some("s1"), None));

    assert!(revoked(&found));
    assert!(revoked(&marked));
}

#[test]
fn a_gap_closure_is_not_remembered() {
    let (hub, _clock) = clocked(SETTINGS);
    hub.close_streams(&closure(ClosureTarget::All, 1_000, None), window());

    let stream = open(&hub, who(None, None, None));

    assert!(!revoked(&stream));
    assert_eq!(hub.revoked_at_registration(), 0);
}

#[test]
fn a_global_closure_is_remembered_in_its_slot() {
    let (hub, _clock) = clocked(SETTINGS);
    hub.close_streams(&closure(ClosureTarget::All, 1_000, Some(5)), window());

    assert!(revoked(&open(&hub, who(None, None, Some(4)))));
    assert!(!revoked(&open(&hub, who(None, None, Some(5)))));
}

#[test]
fn a_mark_does_not_reach_a_stream_of_another_target() {
    let (hub, _clock) = clocked(SETTINGS);
    hub.close_streams(&closure(session_of("s1"), 1_000, Some(5)), window());

    assert!(!revoked(&open(&hub, who(Some("u1"), Some("s2"), Some(1)))));
}

fn fill_marks(hub: &Arc<Hub>, count: usize) {
    for index in 0..count {
        hub.close_streams(
            &closure(session_of(&format!("t{index}")), 1_000, Some(5)),
            window(),
        );
    }
}

#[test]
fn the_first_target_still_ends_through_the_floor_after_1025_targets() {
    let (recorder, _guard) = LogRecorder::install();
    let (hub, _clock) = clocked(SETTINGS);

    fill_marks(&hub, 1_025);
    let stream = open(&hub, who(None, Some("t0"), Some(4)));
    let unrelated_old = open(&hub, who(None, Some("never"), Some(4)));
    let unrelated_new = open(&hub, who(None, Some("never"), Some(5)));

    assert!(revoked(&stream));
    assert!(revoked(&unrelated_old));
    assert!(!revoked(&unrelated_new));
    assert_eq!(hub.recent_closures_evicted(), 1);
    let lines: Vec<_> = recorder
        .lines()
        .into_iter()
        .filter(|line| line.message == "recent closures evicted")
        .collect();
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].level, Level::WARN);
    assert_eq!(lines[0].field("evicted"), Some("1"));
    assert_eq!(lines[0].field("tracked"), Some("1024"));
}

#[test]
fn a_registration_matching_neither_a_mark_nor_the_floor_opens() {
    let (hub, _clock) = clocked(SETTINGS);
    fill_marks(&hub, 1_025);

    let stream = open(&hub, who(None, Some("never"), Some(5)));

    assert!(!revoked(&stream));
}

#[test]
fn expired_marks_make_room_without_eviction_floor_or_warning() {
    let (recorder, _guard) = LogRecorder::install();
    let (hub, clock) = clocked(SETTINGS);
    fill_marks(&hub, 1_024);
    clock.set(at(1_000 + LOOKBACK + 1));

    hub.close_streams(
        &closure(session_of("new"), 1_000 + LOOKBACK + 1, Some(9)),
        window(),
    );
    let stream = open(&hub, who(None, Some("never"), Some(1)));

    assert_eq!(hub.recent_closures_evicted(), 0);
    assert!(!revoked(&stream));
    assert_eq!(recorder.lines().len(), 0);
    assert_eq!(hub.lock().marks.len(), 1);
}

#[test]
fn an_expired_part_of_a_mark_ends_nothing_even_when_it_is_not_dropped_yet() {
    let (hub, clock) = clocked(SETTINGS);
    hub.close_streams(&closure(user_of("u1"), 1_000, Some(5)), window());
    hub.close_streams(&closure(ClosureTarget::All, 1_000, Some(5)), window());
    clock.set(at(1_000 + LOOKBACK + GRACE + 1));

    let stream = open(&hub, who(Some("u1"), None, Some(1)));

    assert!(!revoked(&stream));
}

#[test]
fn a_closure_after_the_hub_closed_still_answers() {
    let (hub, _clock) = clocked(SETTINGS);
    let _stream = open(&hub, who(None, Some("s"), Some(1)));
    hub.close();

    assert_eq!(
        hub.close_streams(&closure(session_of("s"), 1_000, Some(2)), window()),
        1
    );
}

#[test]
fn a_new_hub_has_evicted_nothing_and_revoked_no_registration() {
    let hub = Hub::new(SETTINGS, Arc::new(FixedClock::at(SystemTime::UNIX_EPOCH)));

    assert_eq!(hub.recent_closures_evicted(), 0);
    assert_eq!(hub.revoked_at_registration(), 0);
}

#[tokio::test]
async fn a_subscriber_races_an_await_against_its_revocation() {
    let (hub, _clock) = clocked(SETTINGS);
    let live = open(&hub, who(Some("u1"), Some("s1"), Some(5)));
    let doomed = open(&hub, who(Some("u2"), Some("s2"), Some(5)));

    assert_eq!(live.race(async { 7 }).await, Ok(7));
    hub.close_streams(&closure(session_of("s2"), 1_000, Some(6)), window());

    assert_eq!(doomed.race(async { 7 }).await, Err(Revoked));
    assert_eq!(live.race(async { 8 }).await, Ok(8));
}

// ----- deliver_beside --------------------------------------------------------------------------

#[test]
fn an_event_beside_the_topic_reaches_its_scope_and_leaves_the_position() {
    let hub = started(SETTINGS, 41);
    let mut subscriber = register(&hub, &["a"]);

    let delivery = hub.deliver_beside(&event(900, "a"));

    assert_eq!(
        delivery,
        Some(Delivery {
            delivered: 1,
            behind: 0
        })
    );
    assert_eq!(subscriber.try_recv().unwrap().id(), "41");
    assert_eq!(position_of(&hub), Ok(Cursor::new(41)));
    assert_eq!(hub.deliver_beside(&event(901, "b")), None);
}

#[test]
fn an_event_beside_the_topic_before_the_start_is_delivered_to_nobody() {
    let hub = Hub::new(SETTINGS, Arc::new(FixedClock::at(SystemTime::UNIX_EPOCH)));

    assert_eq!(hub.deliver_beside(&event(1, "a")), None);
    assert_eq!(position_of(&hub), Err(HubError::NotReady));
}
