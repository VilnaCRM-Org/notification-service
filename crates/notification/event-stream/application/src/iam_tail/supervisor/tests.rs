//! The supervisor: a panic restarts the task after the retry delay, from the last position.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use event_stream_domain::{Batch, Cursor, IamClosureReason, Offset, TopicRecord, Watermarks};
use test_support::clock::SettableClock;
use test_support::log::LogRecorder;
use test_support::metrics::{IamCall, RecordingIamMetrics};
use test_support::topic::{ProbeCall, ScriptedTopicProbe, ScriptedTopicTail, TailCall};
use tokio::sync::watch;
use tokio::time::advance;

use super::{MakeTail, supervise_iam};
use crate::http::hub::StreamCloser;
use crate::iam_tail::{
    IamPorts, IamReason, IamSettings, IamShared, IamState, IamTailState, TailIamEvents,
};

use std::sync::atomic::{AtomicUsize, Ordering};

const RETRY: Duration = Duration::from_secs(5);
const SETTINGS: IamSettings = IamSettings {
    lookback: Duration::from_mins(15),
    grace: Duration::from_secs(30),
};

/// A closer that panics on its second call, once, and counts the closures it ended.
#[derive(Debug, Default)]
struct PanicsOnce {
    calls: AtomicUsize,
}

impl StreamCloser for PanicsOnce {
    fn close_streams(
        &self,
        _closure: &event_stream_domain::Closure,
        _window: event_stream_domain::CloseWindow,
    ) -> usize {
        let call = self.calls.fetch_add(1, Ordering::SeqCst).saturating_add(1);
        assert_ne!(call, 2, "the closer panics");
        1
    }
}

fn session(offset: u64, name: &str) -> TopicRecord {
    let value = format!(
        r#"{{"id":"0190f2a8-7b3c-7d4e-8f00-000000000001","type":"iam.session.revoked","occurredAt":"2023-11-14T22:13:20Z","data":{{"sessionId":"{name}","policyVersion":7}}}}"#
    );
    TopicRecord {
        offset: Offset::new(offset),
        value: Some(value.into_bytes()),
        timestamp: at(1_700_000_001),
        traceparent: None,
    }
}

fn at(seconds: u64) -> SystemTime {
    UNIX_EPOCH
        .checked_add(Duration::from_secs(seconds))
        .unwrap()
}

async fn settle() {
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
}

struct Rig {
    probe: ScriptedTopicProbe,
    reader: ScriptedTopicTail,
    metrics: RecordingIamMetrics,
    shared: Arc<IamShared>,
    states: watch::Receiver<IamTailState>,
    make: MakeTail,
}

fn rig() -> Rig {
    let probe = ScriptedTopicProbe::new();
    let reader = ScriptedTopicTail::new();
    let metrics = RecordingIamMetrics::new();
    let closer = Arc::new(PanicsOnce::default());
    let (shared, states) = IamShared::new(at(1_700_000_000));
    let make: MakeTail = {
        let (probe, reader, shared, metrics) = (
            probe.clone(),
            reader.clone(),
            Arc::clone(&shared),
            metrics.clone(),
        );
        Arc::new(move || {
            let dynamic: Arc<dyn StreamCloser> = Arc::<PanicsOnce>::clone(&closer);
            let ports = IamPorts {
                topic: Arc::from("iam.events.v1"),
                probe: Arc::new(probe.clone()),
                tail: Box::new(reader.clone()),
                clock: Arc::new(SettableClock::at(at(1_700_000_000))),
                closer: dynamic,
            };
            TailIamEvents::new(ports, Arc::clone(&shared), SETTINGS)
                .with_metrics(Arc::new(metrics.clone()))
        })
    };
    Rig {
        probe,
        reader,
        metrics,
        shared,
        states,
        make,
    }
}

#[tokio::test(start_paused = true)]
async fn a_panic_restarts_the_task_after_the_retry_delay_from_the_last_position() {
    let rig = rig();
    let (logs, _guard) = LogRecorder::install();
    rig.probe.push_partition_count(Ok(Some(1)));
    rig.probe.push_watermarks(Ok(Watermarks {
        earliest: Cursor::new(0),
        end: Cursor::new(20),
    }));
    rig.probe.push_offset_at(Ok(Some(Cursor::new(10))));
    rig.reader.push_seek(Ok(()));
    rig.reader.push_fetch(Ok(Batch {
        records: vec![session(10, "s1"), session(11, "s2")],
        next: Cursor::new(12),
    }));
    // The second life: no lookup, the reader is sought to the record that panicked.
    rig.probe.push_partition_count(Ok(Some(1)));
    rig.probe.push_watermarks(Ok(Watermarks {
        earliest: Cursor::new(0),
        end: Cursor::new(20),
    }));
    rig.reader.push_seek(Ok(()));
    rig.reader.push_fetch(Ok(Batch {
        records: vec![session(11, "s2")],
        next: Cursor::new(12),
    }));
    let (_stop, stopping) = watch::channel(false);
    let supervisor = tokio::spawn(supervise_iam(
        Arc::clone(&rig.shared),
        Arc::new(rig.metrics.clone()),
        RETRY,
        Arc::clone(&rig.make),
        stopping,
    ));

    settle().await;
    assert_eq!(rig.shared.position(), Some(Cursor::new(11)));
    assert_eq!(rig.states.borrow().state, IamState::Down);
    assert_eq!(rig.states.borrow().reason, Some(IamReason::Failed));
    // The record applied before the panic stays counted and positioned in the published state.
    assert_eq!(rig.states.borrow().closed_streams, 1);
    assert_eq!(rig.states.borrow().position, Some(Cursor::new(11)));
    assert!(
        rig.metrics
            .calls()
            .ends_with(&[IamCall::Restarted, IamCall::TailUp(false)])
    );
    assert_eq!(
        rig.reader.calls(),
        vec![TailCall::Seek(Cursor::new(10)), TailCall::Fetch]
    );

    advance(RETRY.checked_sub(Duration::from_millis(1)).unwrap()).await;
    settle().await;
    assert_eq!(rig.reader.calls().len(), 2);
    advance(Duration::from_millis(1)).await;
    settle().await;

    assert_eq!(
        rig.reader.calls(),
        vec![
            TailCall::Seek(Cursor::new(10)),
            TailCall::Fetch,
            TailCall::Seek(Cursor::new(11)),
            TailCall::Fetch,
            TailCall::Fetch,
        ]
    );
    let lookups = rig
        .probe
        .calls()
        .into_iter()
        .filter(|call| matches!(call, ProbeCall::OffsetAt(_)))
        .count();
    assert_eq!(lookups, 1);
    assert_eq!(rig.states.borrow().state, IamState::Running);
    assert_eq!(rig.states.borrow().reason, None);
    assert_eq!(rig.shared.position(), Some(Cursor::new(12)));
    let restarts = rig
        .metrics
        .calls()
        .into_iter()
        .filter(|call| *call == IamCall::Restarted)
        .count();
    assert_eq!(restarts, 1);
    assert!(
        rig.metrics
            .calls()
            .contains(&IamCall::StreamsClosed(IamClosureReason::Session, 1))
    );
    assert_eq!(
        logs.lines()
            .iter()
            .filter(|l| l.message == "IAM tail task died, restarting")
            .count(),
        1
    );
    supervisor.abort();
}

#[tokio::test(start_paused = true)]
async fn dropping_the_supervisor_stops_the_task() {
    let rig = rig();
    let probe_holder = Arc::clone(&rig.shared);
    let before = Arc::strong_count(&probe_holder);
    let (_stop, stopping) = watch::channel(false);
    let supervisor = tokio::spawn(supervise_iam(
        Arc::clone(&rig.shared),
        Arc::new(rig.metrics.clone()),
        RETRY,
        Arc::clone(&rig.make),
        stopping,
    ));
    settle().await;
    assert!(Arc::strong_count(&probe_holder) > before);

    supervisor.abort();
    settle().await;

    assert_eq!(Arc::strong_count(&probe_holder), before);
}

#[tokio::test(start_paused = true)]
async fn the_stop_flag_ends_the_supervisor_and_the_task_it_runs() {
    let rig = rig();
    let (stop, stopping) = watch::channel(false);
    let supervisor = tokio::spawn(supervise_iam(
        Arc::clone(&rig.shared),
        Arc::new(rig.metrics.clone()),
        RETRY,
        Arc::clone(&rig.make),
        stopping,
    ));
    settle().await;
    assert!(!supervisor.is_finished());

    stop.send_replace(true);
    settle().await;

    assert!(supervisor.is_finished());
    supervisor.await.unwrap();
    assert_eq!(rig.metrics.calls(), vec![]);
}

#[tokio::test(start_paused = true)]
async fn the_stop_flag_ends_the_pause_before_a_restart() {
    let rig = rig();
    rig.probe.push_partition_count(Ok(Some(1)));
    rig.probe.push_watermarks(Ok(Watermarks {
        earliest: Cursor::new(0),
        end: Cursor::new(20),
    }));
    rig.probe.push_offset_at(Ok(Some(Cursor::new(10))));
    rig.reader.push_seek(Ok(()));
    rig.reader.push_fetch(Ok(Batch {
        records: vec![session(10, "s1"), session(11, "s2")],
        next: Cursor::new(12),
    }));
    let (stop, stopping) = watch::channel(false);
    let supervisor = tokio::spawn(supervise_iam(
        Arc::clone(&rig.shared),
        Arc::new(rig.metrics.clone()),
        RETRY,
        Arc::clone(&rig.make),
        stopping,
    ));
    settle().await;
    assert!(rig.metrics.calls().contains(&IamCall::Restarted));
    assert!(!supervisor.is_finished());

    stop.send_replace(true);
    settle().await;

    assert!(supervisor.is_finished());
    supervisor.await.unwrap();
}
