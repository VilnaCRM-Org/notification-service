//! The IAM tail against the real hub: closures end streams, and nothing of the event tail's
//! publisher is touched.

use std::collections::BTreeSet;

use event_stream_domain::{Cursor, EventType, Scope, StreamIdentity};
use test_support::clock::FixedClock;

use super::*;
use crate::http::hub::{Hub, HubError, HubSettings};

const HUB: HubSettings = HubSettings {
    max_subscribers: 10,
    buffer: 4,
};

fn identity(session: &str, policy_version: i64) -> StreamIdentity {
    StreamIdentity::new(
        None,
        Some(principal(session)),
        Some(version(policy_version)),
    )
}

fn tail_on(
    hub: &Arc<Hub>,
    probe: &ScriptedTopicProbe,
    reader: &ScriptedTopicTail,
) -> TailIamEvents {
    let (shared, _states) = IamShared::new(time(0));
    let dynamic: Arc<dyn StreamCloser> = Arc::<Hub>::clone(hub);
    let ports = IamPorts {
        topic: Arc::from("iam.events.v1"),
        probe: Arc::new(probe.clone()),
        tail: Box::new(reader.clone()),
        clock: Arc::new(SettableClock::at(time(0))),
        closer: dynamic,
    };
    TailIamEvents::new(ports, shared, SETTINGS)
}

fn script(probe: &ScriptedTopicProbe, reader: &ScriptedTopicTail, value: String) {
    probe.push_partition_count(Ok(Some(1)));
    probe.push_watermarks(Ok(marks(0, 20)));
    probe.push_offset_at(Ok(Some(Cursor::new(10))));
    reader.push_seek(Ok(()));
    reader.push_fetch(Ok(batch(vec![record(10, 1, Some(value))], 11)));
}

#[tokio::test(start_paused = true)]
async fn a_session_record_ends_the_stream_of_its_session_and_no_other() {
    let hub = Hub::new(HUB, Arc::new(FixedClock::at(time(0))));
    hub.start(Cursor::new(100));
    let types = BTreeSet::new();
    let revoked = hub
        .register(&types, &Scope::default(), identity("s1", 6))
        .unwrap();
    let other = hub
        .register(&types, &Scope::default(), identity("s2", 6))
        .unwrap();
    let probe = ScriptedTopicProbe::new();
    let reader = ScriptedTopicTail::new();
    script(&probe, &reader, session_value("s1", 7));
    let mut tail = tail_on(&hub, &probe, &reader);

    assert!(timeout(LIMIT, tail.round()).await.unwrap().is_ok());
    assert!(timeout(LIMIT, tail.round()).await.unwrap().is_ok());

    assert!(revoked.signal().is_revoked());
    assert!(!other.signal().is_revoked());
}

#[tokio::test(start_paused = true)]
async fn the_tail_does_not_start_the_hub() {
    let hub = Hub::new(HUB, Arc::new(FixedClock::at(time(0))));
    let probe = ScriptedTopicProbe::new();
    let reader = ScriptedTopicTail::new();
    script(&probe, &reader, session_value("s1", 7));
    let mut tail = tail_on(&hub, &probe, &reader);

    assert!(timeout(LIMIT, tail.round()).await.unwrap().is_ok());
    assert!(timeout(LIMIT, tail.round()).await.unwrap().is_ok());

    let refused = hub.register(
        &BTreeSet::new(),
        &Scope::default(),
        StreamIdentity::unknown(),
    );
    assert!(matches!(refused, Err(HubError::NotReady)));
}

#[tokio::test(start_paused = true)]
async fn the_tail_never_feeds_a_started_hub_as_a_publisher() {
    let hub = Hub::new(HUB, Arc::new(FixedClock::at(time(0))));
    hub.start(Cursor::new(100));
    let types = BTreeSet::from([EventType::new("notification.created".to_owned()).unwrap()]);
    let mut quiet = hub
        .register(&types, &Scope::default(), StreamIdentity::unknown())
        .unwrap();
    let probe = ScriptedTopicProbe::new();
    let reader = ScriptedTopicTail::new();
    script(&probe, &reader, session_value("s1", 7));
    let mut tail = tail_on(&hub, &probe, &reader);

    assert!(timeout(LIMIT, tail.round()).await.unwrap().is_ok());
    assert!(timeout(LIMIT, tail.round()).await.unwrap().is_ok());

    // No frame was queued, the stream was not touched, and the position of the hub is still the
    // one it started with (a delivery or an advance of the IAM record at offset 10 would move it).
    assert!(quiet.try_recv().is_none());
    assert!(!quiet.signal().is_revoked());
    let later = hub
        .register(&types, &Scope::default(), StreamIdentity::unknown())
        .unwrap();
    assert_eq!(later.position(), Cursor::new(100));
}
