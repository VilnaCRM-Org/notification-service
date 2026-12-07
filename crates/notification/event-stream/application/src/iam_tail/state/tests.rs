use std::time::{Duration, UNIX_EPOCH};

use event_stream_domain::{CloseWindow, Cursor, Refusal};

use super::{IamReason, IamSettings, IamShared, IamState, IamTailState};
use crate::tail::TopicFault;

#[test]
fn the_window_carries_the_grace_and_the_lookback() {
    let settings = IamSettings {
        lookback: Duration::from_mins(15),
        grace: Duration::from_secs(30),
    };

    assert_eq!(
        settings.window(),
        CloseWindow::new(Duration::from_secs(30), Duration::from_mins(15))
    );
}

#[test]
fn the_reasons_are_the_fixed_texts_of_d9() {
    assert_eq!(IamReason::Starting.to_string(), "the IAM tail is starting");
    assert_eq!(
        IamReason::Fault(TopicFault::Unreachable).to_string(),
        "the topic is unreachable"
    );
    assert_eq!(
        IamReason::Fault(TopicFault::Missing).to_string(),
        "the topic does not exist"
    );
    assert_eq!(
        IamReason::Fault(TopicFault::Partitions(2)).to_string(),
        "the topic must have exactly one partition, it has 2"
    );
    assert_eq!(
        IamReason::Refused(Refusal::Tls).to_string(),
        "the TLS handshake failed"
    );
    assert_eq!(
        IamReason::Refused(Refusal::Credentials).to_string(),
        "the SASL credentials were rejected"
    );
    assert_eq!(IamReason::Failed.to_string(), "the IAM tail task died");
}

#[test]
fn the_first_state_is_starting_with_empty_counts() {
    let state = IamTailState::default();

    assert_eq!(state.state, IamState::Starting);
    assert_eq!(state.reason, Some(IamReason::Starting));
    assert_eq!(state.position, None);
    assert_eq!(state.end, None);
    assert_eq!(state.observed_at, None);
    assert_eq!((state.rejected, state.closed_streams), (0, 0));
}

#[test]
fn the_shared_part_keeps_the_boot_instant_the_position_and_the_state() {
    let boot = UNIX_EPOCH + Duration::from_secs(5);
    let (shared, receiver) = IamShared::new(boot);
    assert_eq!(shared.boot(), boot);
    assert_eq!(shared.position(), None);
    assert_eq!(shared.state(), IamTailState::default());

    shared.set_position(Cursor::new(7));
    let state = IamTailState {
        state: IamState::Running,
        closed_streams: 3,
        ..IamTailState::default()
    };
    shared.publish(state.clone());

    assert_eq!(shared.position(), Some(Cursor::new(7)));
    assert_eq!(shared.state(), state);
    assert_eq!(*receiver.borrow(), state);
}

#[test]
fn a_dead_task_is_down_with_its_reason_and_keeps_the_counts() {
    let (shared, receiver) = IamShared::new(UNIX_EPOCH);
    shared.set_position(Cursor::new(9));
    shared.add_rejected();
    shared.add_rejected();
    shared.add_closed(3);
    shared.publish(IamTailState {
        state: IamState::Running,
        reason: None,
        ..IamTailState::default()
    });

    shared.died();

    let state = receiver.borrow().clone();
    assert_eq!(state.state, IamState::Down);
    assert_eq!(state.reason, Some(IamReason::Failed));
    assert_eq!((state.rejected, state.closed_streams), (2, 3));
    assert_eq!(state.position, Some(Cursor::new(9)));
}

#[test]
fn the_state_is_published_when_nobody_watches() {
    let (shared, receiver) = IamShared::new(UNIX_EPOCH);
    drop(receiver);

    shared.died();

    assert_eq!(shared.state().state, IamState::Down);
}

#[test]
fn a_dead_task_publishes_the_position_and_counts_of_the_shared_part() {
    let (shared, receiver) = IamShared::new(UNIX_EPOCH);
    shared.set_position(Cursor::new(12));
    shared.add_closed(2);
    shared.add_closed(3);
    shared.add_rejected();

    shared.died();

    let state = receiver.borrow().clone();
    assert_eq!(state.position, Some(Cursor::new(12)));
    assert_eq!((state.rejected, state.closed_streams), (1, 5));
}
