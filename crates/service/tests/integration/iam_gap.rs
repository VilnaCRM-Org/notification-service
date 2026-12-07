//! The IAM tail on a real broker when retention overtakes its position (T41, D7): the readers are
//! the production ones of `KafkaTopic`, the rounds are driven by the test, and the hub is a double
//! that records the closures.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime};

use event_stream_application::{
    IamPorts, IamSettings, IamShared, IamState, StreamCloser, TailIamEvents,
};
use event_stream_domain::{CloseWindow, Closure, ClosureTarget, Cursor, PrincipalText};
use test_support::clock::FixedClock;

use crate::broker::TestTopic;
use crate::limit::bounded;

/// A hub that ends nothing and keeps the closures it was given, in order.
#[derive(Debug, Default)]
struct RecordingCloser(Mutex<Vec<Closure>>);

impl RecordingCloser {
    fn closures(&self) -> Vec<Closure> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl StreamCloser for RecordingCloser {
    fn close_streams(&self, closure: &Closure, _window: CloseWindow) -> usize {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(closure.clone());
        0
    }
}

/// A valid `iam.session.revoked` record of the session `session`.
fn session_revoked(number: u64, session: &str) -> Vec<u8> {
    let id = crate::broker::envelope_id(number);
    format!(
        r#"{{"id":"{id}","type":"iam.session.revoked","occurredAt":"2026-01-01T00:00:00Z","data":{{"sessionId":"{session}","userId":"owner","policyVersion":7}}}}"#
    )
    .into_bytes()
}

fn session(id: &str) -> ClosureTarget {
    ClosureTarget::Session(PrincipalText::new(id.to_owned()).unwrap())
}

#[tokio::test]
async fn a_position_below_the_log_start_closes_every_stream_once_and_resumes_at_the_log_start() {
    let mut topic = TestTopic::create("iam-gap", 1).await;
    let records: Vec<Vec<u8>> = (0..5_u64)
        .map(|number| session_revoked(number + 1, &format!("s{number}")))
        .collect();
    topic.produce(&records).await;
    let readers = topic.readers();
    let closer = Arc::new(RecordingCloser::default());
    // The boot lookup asks for the first record at or after `boot - lookback`, which is long
    // before the first record, so the tail starts at offset 0.
    let now = SystemTime::UNIX_EPOCH + Duration::from_hours(1);
    let (shared, state) = IamShared::new(now);
    let ports = IamPorts {
        topic: Arc::from(topic.name.as_str()),
        probe: Arc::new(readers.probe()),
        tail: Box::new(readers.tail()),
        clock: Arc::new(FixedClock::at(now)),
        closer: Arc::<RecordingCloser>::clone(&closer),
    };
    let settings = IamSettings {
        lookback: Duration::from_mins(15),
        grace: Duration::from_secs(30),
    };
    let mut tail = TailIamEvents::new(ports, shared, settings);

    // The first round looks the topic over and seeks the reader to offset 0.
    bounded(tail.round()).await.unwrap();
    let started = state.borrow().clone();
    // Retention takes the first three records; the tail still stands at offset 0.
    topic.delete_records_before(3).await;
    // The second round finds the position below the log start: one global closure, and the
    // position is the log start.
    bounded(tail.round()).await.unwrap();
    let jumped = state.borrow().clone();
    let after_jump = closer.closures();
    // The next rounds read the two records that are left.
    while state.borrow().position != Some(Cursor::new(5)) {
        bounded(tail.round()).await.unwrap();
    }
    let finished = state.borrow().clone();
    let closures = closer.closures();
    topic.delete().await;
    drop(topic);

    assert_eq!(started.position, Some(Cursor::START));
    assert_eq!(after_jump.len(), 1, "{after_jump:?}");
    assert_eq!(after_jump[0].target, ClosureTarget::All);
    assert_eq!(after_jump[0].policy_version, None);
    assert_eq!(jumped.position, Some(Cursor::new(3)));
    assert_eq!(jumped.state, IamState::Running);
    let targets: Vec<&ClosureTarget> = closures.iter().map(|closure| &closure.target).collect();
    assert_eq!(
        targets,
        [&ClosureTarget::All, &session("s3"), &session("s4")],
        "the records below the log start are never applied: {closures:?}"
    );
    assert_eq!(finished.state, IamState::Running);
    assert_eq!(finished.rejected, 0);
}
