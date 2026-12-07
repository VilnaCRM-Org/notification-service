use std::time::{Duration, SystemTime};

use event_stream_domain::{CloseWindow, Closure, ClosureTarget, PolicyVersion, PrincipalText};

use super::RecordingCloser;
use crate::http::hub::StreamCloser as _;

fn closure(session: &str, version: i64) -> Closure {
    Closure::new(
        ClosureTarget::Session(PrincipalText::new(session.to_owned()).unwrap()),
        SystemTime::UNIX_EPOCH,
        Some(PolicyVersion::from_i64(version).unwrap()),
    )
}

#[test]
fn a_new_closer_has_recorded_nothing_and_answers_zero() {
    let closer = RecordingCloser::default();

    assert_eq!(closer.calls(), vec![]);
    assert_eq!(
        closer.close_streams(
            &closure("s1", 1),
            CloseWindow::new(Duration::from_secs(1), Duration::from_secs(2))
        ),
        0
    );
}

#[test]
fn the_closer_records_every_closure_in_order_and_answers_the_scripted_count() {
    let closer = RecordingCloser::answering(3);
    let first = CloseWindow::new(Duration::from_secs(30), Duration::from_secs(600));
    let second = CloseWindow::new(Duration::from_secs(5), Duration::from_secs(60));

    assert_eq!(closer.close_streams(&closure("s1", 1), first), 3);
    assert_eq!(closer.close_streams(&closure("s2", 2), second), 3);

    assert_eq!(
        closer.calls(),
        vec![(closure("s1", 1), first), (closure("s2", 2), second)]
    );
}
