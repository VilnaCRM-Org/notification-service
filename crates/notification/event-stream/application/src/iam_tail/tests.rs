//! Tests of the IAM tail on scripted ports, a recording closer and paused time.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::ThreadId;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use event_stream_domain::{
    Batch, CloseWindow, Closure, ClosureTarget, Cursor, IamClosureReason, IamOutcome, Offset,
    PolicyVersion, PrincipalText, Refusal, Refused, TopicError, TopicRecord, Watermarks,
};
use test_support::clock::SettableClock;
use test_support::log::{LogLine, LogRecorder};
use test_support::metrics::{IamCall, RecordingIamMetrics};
use test_support::topic::{ProbeCall, ScriptedTopicProbe, ScriptedTopicTail, TailCall};
use tokio::sync::watch;
use tokio::time::{advance, timeout};

use super::{
    IamPorts, IamReason, IamSettings, IamShared, IamState, IamTailState, TailIamEvents, TopicFault,
};
use crate::http::hub::StreamCloser;
use crate::http::hub::recording_closer::RecordingCloser;
use crate::iam::MAX_IAM_RECORD_BYTES;
use crate::tail::RoundFailed;

mod hub;
mod run;

/// A [`RecordingCloser`] that also notes the thread of each call and can panic on one of them.
#[derive(Debug)]
struct TestCloser {
    inner: RecordingCloser,
    threads: Mutex<Vec<ThreadId>>,
    count: AtomicUsize,
    panic_on: Option<usize>,
}

impl TestCloser {
    fn answering(ended: usize) -> Self {
        Self {
            inner: RecordingCloser::answering(ended),
            threads: Mutex::new(Vec::new()),
            count: AtomicUsize::new(0),
            panic_on: None,
        }
    }

    /// A closer whose `call`-th closure (1 is the first) panics.
    fn panicking_on(call: usize) -> Self {
        Self {
            panic_on: Some(call),
            ..Self::answering(0)
        }
    }

    fn calls(&self) -> Vec<(Closure, CloseWindow)> {
        self.inner.calls()
    }

    fn threads(&self) -> Vec<ThreadId> {
        self.threads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl StreamCloser for TestCloser {
    fn close_streams(&self, closure: &Closure, window: CloseWindow) -> usize {
        let call = self.count.fetch_add(1, Ordering::SeqCst).saturating_add(1);
        assert_ne!(Some(call), self.panic_on, "the closer panics");
        self.threads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(std::thread::current().id());
        self.inner.close_streams(closure, window)
    }
}

/// The bound of every awaited call; under paused time a call that pends reaches it at once.
const LIMIT: Duration = Duration::from_secs(60);

/// The second at which the clock of every harness starts and the node booted.
const T0: u64 = 1_700_000_000;

/// `T0` as the `occurredAt` of the records.
const OCCURRED_AT: &str = "2023-11-14T22:13:20Z";

const LOOKBACK: Duration = Duration::from_mins(15);
const GRACE: Duration = Duration::from_secs(30);
const WINDOW: CloseWindow = CloseWindow::new(GRACE, LOOKBACK);
const SETTINGS: IamSettings = IamSettings {
    lookback: LOOKBACK,
    grace: GRACE,
};

/// The time `after` seconds after `T0`.
fn time(after: u64) -> SystemTime {
    UNIX_EPOCH
        .checked_add(Duration::from_secs(T0.saturating_add(after)))
        .unwrap()
}

fn unavailable(text: &str) -> TopicError {
    TopicError::Unavailable(text.into())
}

fn refused(refusal: Refusal) -> TopicError {
    TopicError::Unavailable(Box::new(Refused {
        refusal,
        source: "refused".into(),
    }))
}

fn marks(earliest: u64, end: u64) -> Watermarks {
    Watermarks {
        earliest: Cursor::new(earliest),
        end: Cursor::new(end),
    }
}

fn principal(text: &str) -> PrincipalText {
    PrincipalText::new(text.to_owned()).unwrap()
}

fn version(value: i64) -> PolicyVersion {
    PolicyVersion::from_i64(value).unwrap()
}

fn envelope(event_type: &str, data: &str) -> String {
    format!(
        r#"{{"id":"0190f2a8-7b3c-7d4e-8f00-000000000001","type":"{event_type}","occurredAt":"{OCCURRED_AT}","data":{data}}}"#
    )
}

fn session_value(session: &str, policy_version: i64) -> String {
    envelope(
        "iam.session.revoked",
        &format!(r#"{{"sessionId":"{session}","policyVersion":{policy_version}}}"#),
    )
}

/// A user cutoff whose `tokensValidAfter` is `valid_after` seconds after `T0`.
fn user_value(user: &str, valid_after: u64, policy_version: i64) -> String {
    let micros = T0.saturating_add(valid_after).saturating_mul(1_000_000);
    envelope(
        "iam.user_tokens.cut_off",
        &format!(
            r#"{{"userId":"{user}","tokensValidAfter":{micros},"policyVersion":{policy_version}}}"#
        ),
    )
}

fn ignored_value() -> String {
    envelope("iam.route.created", "{}")
}

/// A record at `offset` whose Kafka timestamp is `timestamp` seconds after `T0`.
fn record(offset: u64, timestamp: u64, value: Option<String>) -> TopicRecord {
    TopicRecord {
        offset: Offset::new(offset),
        value: value.map(String::into_bytes),
        timestamp: time(timestamp),
        traceparent: None,
    }
}

fn batch(records: Vec<TopicRecord>, next: u64) -> Batch {
    Batch {
        records,
        next: Cursor::new(next),
    }
}

fn session_closure(session: &str, effective: SystemTime, policy_version: i64) -> Closure {
    Closure::new(
        ClosureTarget::Session(principal(session)),
        effective,
        Some(version(policy_version)),
    )
}

/// The tail, its doubles and the receiver of its state.
struct Harness {
    tail: TailIamEvents,
    probe: ScriptedTopicProbe,
    reader: ScriptedTopicTail,
    closer: Arc<TestCloser>,
    metrics: RecordingIamMetrics,
    clock: SettableClock,
    shared: Arc<IamShared>,
    states: watch::Receiver<IamTailState>,
}

fn harness() -> Harness {
    harness_with(SETTINGS, 2)
}

/// A harness whose closer ends `ended` streams with every closure.
fn harness_with(settings: IamSettings, ended: usize) -> Harness {
    let probe = ScriptedTopicProbe::new();
    let reader = ScriptedTopicTail::new();
    let closer = Arc::new(TestCloser::answering(ended));
    let metrics = RecordingIamMetrics::new();
    let clock = SettableClock::at(time(0));
    let (shared, states) = IamShared::new(time(0));
    let dynamic: Arc<dyn StreamCloser> = Arc::<TestCloser>::clone(&closer);
    let ports = IamPorts {
        topic: Arc::from("iam.events.v1"),
        probe: Arc::new(probe.clone()),
        tail: Box::new(reader.clone()),
        clock: Arc::new(clock.clone()),
        closer: dynamic,
    };
    let tail = TailIamEvents::new(ports, Arc::clone(&shared), settings)
        .with_metrics(Arc::new(metrics.clone()));
    Harness {
        tail,
        probe,
        reader,
        closer,
        metrics,
        clock,
        shared,
        states,
    }
}

impl Harness {
    /// The answers of a successful start: one partition, the watermarks and the lookup.
    fn script_start(&self, earliest: u64, end: u64, found: Option<u64>) {
        self.probe.push_partition_count(Ok(Some(1)));
        self.probe.push_watermarks(Ok(marks(earliest, end)));
        self.probe.push_offset_at(Ok(found.map(Cursor::new)));
        self.reader.push_seek(Ok(()));
    }

    /// The answers of a start that keeps the position: no lookup.
    fn script_restart(&self, earliest: u64, end: u64) {
        self.probe.push_partition_count(Ok(Some(1)));
        self.probe.push_watermarks(Ok(marks(earliest, end)));
        self.reader.push_seek(Ok(()));
    }

    async fn round(&mut self) -> Result<(), RoundFailed> {
        timeout(LIMIT, self.tail.round())
            .await
            .expect("the round must not wait for ever")
    }

    fn state(&self) -> IamTailState {
        self.states.borrow().clone()
    }
}

fn entries(logs: &LogRecorder, message: &str) -> Vec<LogLine> {
    logs.lines()
        .into_iter()
        .filter(|line| line.message == message)
        .collect()
}

#[tokio::test(start_paused = true)]
async fn the_boot_lookup_reads_the_watermarks_first_and_is_for_the_boot_instant_minus_the_lookback()
{
    let mut h = harness();
    h.probe.push_partition_count(Ok(Some(1)));
    h.probe.push_watermarks(Err(unavailable("down")));
    h.probe.push_partition_count(Ok(Some(1)));
    h.probe.push_watermarks(Ok(marks(0, 40)));
    h.probe.push_offset_at(Err(unavailable("down")));
    h.script_start(0, 41, Some(30));

    assert!(h.round().await.is_err());
    h.clock.set(time(500));
    assert!(h.round().await.is_err());
    h.clock.set(time(900));
    assert!(h.round().await.is_ok());

    let lookup = time(0).checked_sub(LOOKBACK).unwrap();
    assert_eq!(
        h.probe.calls(),
        vec![
            ProbeCall::PartitionCount,
            ProbeCall::Watermarks,
            ProbeCall::PartitionCount,
            ProbeCall::Watermarks,
            ProbeCall::OffsetAt(lookup),
            ProbeCall::PartitionCount,
            ProbeCall::Watermarks,
            ProbeCall::OffsetAt(lookup),
        ]
    );
    assert_eq!(h.reader.calls(), vec![TailCall::Seek(Cursor::new(30))]);
    assert_eq!(h.state().position, Some(Cursor::new(30)));
    assert_eq!(h.state().state, IamState::Running);
}

#[tokio::test(start_paused = true)]
async fn no_record_that_new_starts_at_the_end_read_before_the_lookup_and_a_later_record_is_applied()
{
    let mut h = harness();
    h.script_start(0, 10, None);
    h.reader.push_fetch(Ok(batch(
        vec![record(10, 1, Some(session_value("s1", 7)))],
        11,
    )));

    assert!(h.round().await.is_ok());
    assert_eq!(h.reader.calls(), vec![TailCall::Seek(Cursor::new(10))]);
    assert!(h.round().await.is_ok());

    assert_eq!(h.closer.calls().len(), 1);
    assert_eq!(h.state().position, Some(Cursor::new(11)));
}

#[tokio::test(start_paused = true)]
async fn a_lookback_that_is_not_a_time_before_the_boot_instant_starts_at_the_log_start() {
    let probe = ScriptedTopicProbe::new();
    let reader = ScriptedTopicTail::new();
    let (shared, _states) = IamShared::new(UNIX_EPOCH);
    let ports = IamPorts {
        topic: Arc::from("iam.events.v1"),
        probe: Arc::new(probe.clone()),
        tail: Box::new(reader.clone()),
        clock: Arc::new(SettableClock::at(time(0))),
        closer: Arc::new(RecordingCloser::default()),
    };
    let settings = IamSettings {
        lookback: Duration::MAX,
        ..SETTINGS
    };
    let mut tail = TailIamEvents::new(ports, shared, settings);
    probe.push_partition_count(Ok(Some(1)));
    probe.push_watermarks(Ok(marks(5, 40)));
    reader.push_seek(Ok(()));

    assert!(timeout(LIMIT, tail.round()).await.unwrap().is_ok());

    assert_eq!(
        probe.calls(),
        vec![ProbeCall::PartitionCount, ProbeCall::Watermarks]
    );
    assert_eq!(reader.calls(), vec![TailCall::Seek(Cursor::new(5))]);
}

#[tokio::test(start_paused = true)]
async fn a_failed_read_goes_on_from_the_last_position_without_a_second_lookup() {
    let mut h = harness();
    h.script_start(0, 20, Some(10));
    h.reader.push_fetch(Ok(batch(
        vec![
            record(10, 1, Some(session_value("s1", 7))),
            record(11, 1, Some(session_value("s2", 7))),
        ],
        12,
    )));
    h.reader.push_fetch(Err(unavailable("down")));
    h.script_restart(0, 20);
    h.reader.push_fetch(Ok(batch(
        vec![record(12, 2, Some(session_value("s3", 7)))],
        13,
    )));

    for _ in 0..2 {
        assert!(h.round().await.is_ok());
    }
    assert!(h.round().await.is_err());
    assert!(h.round().await.is_ok());
    assert!(h.round().await.is_ok());

    let applied = h
        .closer
        .calls()
        .into_iter()
        .map(|(closure, _window)| closure.target)
        .collect::<Vec<_>>();
    assert_eq!(
        applied,
        vec![
            ClosureTarget::Session(principal("s1")),
            ClosureTarget::Session(principal("s2")),
            ClosureTarget::Session(principal("s3")),
        ]
    );
    assert_eq!(
        h.reader.calls(),
        vec![
            TailCall::Seek(Cursor::new(10)),
            TailCall::Fetch,
            TailCall::Fetch,
            TailCall::Seek(Cursor::new(12)),
            TailCall::Fetch,
        ]
    );
    let lookups = h
        .probe
        .calls()
        .into_iter()
        .filter(|call| matches!(call, ProbeCall::OffsetAt(_)))
        .count();
    assert_eq!(lookups, 1);
}

#[tokio::test(start_paused = true)]
async fn a_batch_applies_each_closure_in_offset_order_and_counts_every_record() {
    let mut h = harness_with(SETTINGS, 3);
    h.script_start(0, 20, Some(10));
    h.reader.push_fetch(Ok(batch(
        vec![
            record(10, 1, Some("not json".to_owned())),
            record(11, 1, Some(ignored_value())),
            record(12, 1, Some(session_value("s1", 7))),
            record(13, 1, Some(user_value("u1", 2, 8))),
        ],
        14,
    )));

    assert!(h.round().await.is_ok());
    assert!(h.round().await.is_ok());

    let calls = h.closer.calls();
    assert_eq!(
        calls,
        vec![
            (session_closure("s1", time(1), 7), WINDOW),
            (
                Closure::new(
                    ClosureTarget::User(principal("u1")),
                    time(2),
                    Some(version(8))
                ),
                WINDOW
            ),
        ]
    );
    assert_eq!(
        h.metrics.calls(),
        vec![
            IamCall::Lag(10),
            IamCall::TailUp(true),
            IamCall::Event(IamOutcome::Rejected),
            IamCall::Event(IamOutcome::Ignored),
            IamCall::CloseDuration,
            IamCall::StreamsClosed(IamClosureReason::Session, 3),
            IamCall::Event(IamOutcome::Applied),
            IamCall::CloseDuration,
            IamCall::StreamsClosed(IamClosureReason::User, 3),
            IamCall::Event(IamOutcome::Applied),
            IamCall::TailUp(true),
        ]
    );
    let state = h.state();
    assert_eq!(state.rejected, 1);
    assert_eq!(state.closed_streams, 6);
    assert_eq!(state.position, Some(Cursor::new(14)));
}

#[tokio::test(start_paused = true)]
async fn every_applied_record_logs_one_info_entry_with_its_type_offset_and_closed_count() {
    let mut h = harness_with(SETTINGS, 3);
    let (logs, _guard) = LogRecorder::install();
    h.script_start(0, 20, Some(10));
    h.reader.push_fetch(Ok(batch(
        vec![
            record(10, 1, Some("not json".to_owned())),
            record(11, 1, Some(ignored_value())),
            record(12, 1, Some(session_value("s1", 7))),
            record(13, 1, Some(user_value("u1", 2, 8))),
        ],
        14,
    )));

    assert!(h.round().await.is_ok());
    assert!(h.round().await.is_ok());

    let applied = entries(&logs, "iam event applied");
    assert_eq!(applied.len(), 2);
    for line in &applied {
        assert_eq!(line.level, tracing::Level::INFO);
        let names = line
            .fields
            .iter()
            .map(|(name, _value)| name.as_str())
            .collect::<Vec<_>>();
        assert_eq!(names, vec!["type", "offset", "closed"]);
        assert_eq!(line.field("closed"), Some("3"));
    }
    assert_eq!(applied[0].field("type"), Some("iam.session.revoked"));
    assert_eq!(applied[0].field("offset"), Some("12"));
    assert_eq!(applied[1].field("type"), Some("iam.user_tokens.cut_off"));
    assert_eq!(applied[1].field("offset"), Some("13"));
}

#[tokio::test(start_paused = true)]
async fn a_global_cutoff_is_a_global_closure() {
    let mut h = harness();
    h.script_start(0, 20, Some(10));
    let value = envelope(
        "iam.global_tokens.cut_off",
        &format!(
            r#"{{"tokensValidAfter":{},"policyVersion":9}}"#,
            T0.saturating_mul(1_000_000)
        ),
    );
    h.reader
        .push_fetch(Ok(batch(vec![record(10, 0, Some(value))], 11)));

    assert!(h.round().await.is_ok());
    assert!(h.round().await.is_ok());

    assert_eq!(
        h.closer.calls(),
        vec![(
            Closure::new(ClosureTarget::All, time(0), Some(version(9))),
            WINDOW
        )]
    );
    assert!(
        h.metrics
            .calls()
            .contains(&IamCall::StreamsClosed(IamClosureReason::Global, 2))
    );
}

#[tokio::test(start_paused = true)]
async fn the_effective_time_is_the_later_of_e_and_the_record_timestamp_clamped_to_the_horizon() {
    let mut h = harness();
    h.script_start(0, 50, Some(10));
    // E = T0 + 100 s.
    let later_e = user_value("u1", 100, 5);
    // E = T0 (occurredAt), the timestamp is later.
    let earlier_e = session_value("s1", 5);
    let horizon = 900;
    h.reader.push_fetch(Ok(batch(
        vec![
            record(10, 40, Some(later_e)),
            record(11, 40, Some(earlier_e.clone())),
            record(12, 100, Some(earlier_e.clone())),
            record(13, horizon, Some(earlier_e.clone())),
            record(14, horizon.saturating_add(1), Some(earlier_e)),
        ],
        15,
    )));

    assert!(h.round().await.is_ok());
    assert!(h.round().await.is_ok());

    let effective = h
        .closer
        .calls()
        .into_iter()
        .map(|(closure, _window)| closure.effective)
        .collect::<Vec<_>>();
    assert_eq!(
        effective,
        vec![time(100), time(40), time(100), time(900), time(900)]
    );
}

#[tokio::test(start_paused = true)]
async fn a_lookback_shorter_than_360_seconds_clamps_to_the_360_second_horizon() {
    let settings = IamSettings {
        lookback: Duration::from_secs(60),
        grace: Duration::from_secs(30),
    };
    let mut h = harness_with(settings, 0);
    h.script_start(0, 50, Some(10));
    h.reader.push_fetch(Ok(batch(
        vec![
            record(10, 360, Some(session_value("s1", 5))),
            record(11, 361, Some(session_value("s1", 5))),
        ],
        12,
    )));

    assert!(h.round().await.is_ok());
    assert!(h.round().await.is_ok());

    let effective = h
        .closer
        .calls()
        .into_iter()
        .map(|(closure, window)| (closure.effective, window))
        .collect::<Vec<_>>();
    let window = CloseWindow::new(Duration::from_secs(30), Duration::from_secs(60));
    assert_eq!(effective, vec![(time(360), window), (time(360), window)]);
}

#[tokio::test(start_paused = true)]
async fn the_horizon_counts_from_the_time_the_record_is_applied() {
    let mut h = harness();
    h.script_start(0, 50, Some(10));
    h.clock.set(time(1_000));
    h.reader.push_fetch(Ok(batch(
        vec![record(10, 5_000, Some(session_value("s1", 5)))],
        11,
    )));

    assert!(h.round().await.is_ok());
    assert!(h.round().await.is_ok());

    assert_eq!(h.closer.calls()[0].0.effective, time(1_900));
}

#[tokio::test(start_paused = true)]
async fn the_closer_is_called_from_the_task_of_the_tail() {
    let mut h = harness();
    h.script_start(0, 20, Some(10));
    h.reader.push_fetch(Ok(batch(
        vec![record(10, 1, Some(session_value("s1", 7)))],
        11,
    )));
    assert!(h.round().await.is_ok());

    assert!(h.round().await.is_ok());

    assert_eq!(h.closer.threads(), vec![std::thread::current().id()]);
}

#[tokio::test(start_paused = true)]
async fn a_value_over_the_fixed_bound_or_without_a_value_is_rejected_and_the_bound_itself_is_read()
{
    let mut h = harness_with(SETTINGS, 0);
    let (logs, _guard) = LogRecorder::install();
    h.script_start(0, 20, Some(10));
    let padding = |bytes: usize| {
        let base = session_value("s1", 7);
        let fill = bytes
            .saturating_sub(base.len())
            .saturating_sub(r#""pad":"","#.len());
        base.replace(
            r#""policyVersion""#,
            &format!(r#""pad":"{}","policyVersion""#, "x".repeat(fill)),
        )
    };
    let at_bound = padding(MAX_IAM_RECORD_BYTES);
    let over_bound = padding(MAX_IAM_RECORD_BYTES + 1);
    assert_eq!(at_bound.len(), MAX_IAM_RECORD_BYTES);
    assert_eq!(over_bound.len(), MAX_IAM_RECORD_BYTES + 1);
    h.reader.push_fetch(Ok(batch(
        vec![
            record(10, 1, Some(at_bound)),
            record(11, 1, Some(over_bound)),
            record(12, 1, None),
        ],
        13,
    )));

    assert!(h.round().await.is_ok());
    assert!(h.round().await.is_ok());

    assert_eq!(h.closer.calls().len(), 1);
    let rejected = entries(&logs, "IAM record rejected");
    let reasons = rejected
        .iter()
        .map(|line| (line.field("offset"), line.field("reason")))
        .collect::<Vec<_>>();
    assert_eq!(
        reasons,
        vec![
            (Some("11"), Some("value too large")),
            (Some("12"), Some("missing value")),
        ]
    );
    assert_eq!(h.state().rejected, 2);
}

#[tokio::test(start_paused = true)]
async fn a_retention_gap_closes_every_stream_once_logs_and_goes_on_from_the_log_start() {
    let mut h = harness();
    let (logs, _guard) = LogRecorder::install();
    h.script_start(0, 100, Some(10));
    h.reader.push_fetch(Err(TopicError::BelowEarliest {
        earliest: Cursor::new(50),
    }));
    h.probe.push_watermarks(Ok(marks(50, 100)));
    h.reader.push_seek(Ok(()));
    h.reader.push_fetch(Ok(batch(
        vec![record(50, 1, Some(session_value("s1", 7)))],
        51,
    )));
    h.clock.set(time(77));

    assert!(h.round().await.is_ok());
    assert!(h.round().await.is_ok());
    assert!(h.round().await.is_ok());

    let calls = h.closer.calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(
        calls[0],
        (Closure::new(ClosureTarget::All, time(77), None), WINDOW)
    );
    assert!(
        h.metrics
            .calls()
            .contains(&IamCall::StreamsClosed(IamClosureReason::Gap, 2))
    );
    assert_eq!(
        h.reader.calls(),
        vec![
            TailCall::Seek(Cursor::new(10)),
            TailCall::Fetch,
            TailCall::Seek(Cursor::new(50)),
            TailCall::Fetch,
        ]
    );
    assert_eq!(entries(&logs, "iam event applied").len(), 1);
    let lost = entries(&logs, "IAM events lost to retention");
    assert_eq!(lost.len(), 1);
    assert_eq!(lost[0].level, tracing::Level::WARN);
    assert_eq!(lost[0].field("from"), Some("10"));
    assert_eq!(lost[0].field("to"), Some("50"));
    assert_eq!(lost[0].field("distance"), Some("40"));
    assert_eq!(h.state().position, Some(Cursor::new(51)));
}

#[tokio::test(start_paused = true)]
async fn a_refused_seek_after_a_gap_does_not_close_the_streams_a_second_time() {
    let mut h = harness();
    h.script_start(0, 100, Some(10));
    h.reader.push_fetch(Err(TopicError::BelowEarliest {
        earliest: Cursor::new(50),
    }));
    h.reader.push_seek(Err(unavailable("refused")));
    h.script_restart(50, 100);

    assert!(h.round().await.is_ok());
    assert!(h.round().await.is_err());
    assert!(h.round().await.is_ok());

    assert_eq!(h.closer.calls().len(), 1);
    assert_eq!(
        h.reader.calls(),
        vec![
            TailCall::Seek(Cursor::new(10)),
            TailCall::Fetch,
            TailCall::Seek(Cursor::new(50)),
            TailCall::Seek(Cursor::new(50)),
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn the_watermarks_are_read_after_a_batch_without_records_or_a_second_after_the_last_read() {
    let mut h = harness();
    h.script_start(0, 20, Some(10));
    h.reader
        .push_fetch(Ok(batch(vec![record(10, 1, Some(ignored_value()))], 11)));
    h.reader
        .push_fetch(Ok(batch(vec![record(11, 1, Some(ignored_value()))], 12)));
    h.reader.push_fetch(Ok(batch(vec![], 12)));
    h.probe.push_watermarks(Ok(marks(0, 22)));
    h.probe.push_watermarks(Ok(marks(0, 23)));
    let watermark_reads = |h: &Harness| {
        h.probe
            .calls()
            .into_iter()
            .filter(|call| *call == ProbeCall::Watermarks)
            .count()
    };

    assert!(h.round().await.is_ok());
    assert_eq!(watermark_reads(&h), 1);
    assert!(h.round().await.is_ok());
    assert_eq!(watermark_reads(&h), 1);
    advance(Duration::from_secs(1)).await;
    assert!(h.round().await.is_ok());
    assert_eq!(watermark_reads(&h), 2);
    assert!(h.round().await.is_ok());

    assert_eq!(watermark_reads(&h), 3);
    assert_eq!(h.state().end, Some(Cursor::new(23)));
    assert_eq!(h.state().observed_at, Some(time(0)));
}

#[tokio::test(start_paused = true)]
async fn the_partition_count_is_checked_again_after_ten_seconds() {
    let mut h = harness();
    let (logs, _guard) = LogRecorder::install();
    h.script_start(0, 20, Some(10));
    h.reader.push_fetch(Ok(batch(vec![], 10)));
    h.probe.push_watermarks(Ok(marks(0, 20)));
    h.reader.push_fetch(Ok(batch(vec![], 10)));
    h.probe.push_watermarks(Ok(marks(0, 20)));
    h.probe.push_partition_count(Ok(Some(3)));
    h.reader.push_fetch(Ok(batch(vec![], 10)));
    h.probe.push_watermarks(Ok(marks(0, 20)));
    h.probe.push_partition_count(Ok(Some(1)));

    assert!(h.round().await.is_ok());
    assert!(h.round().await.is_ok());
    assert_eq!(h.state().reason, None);
    advance(TailIamEvents::PARTITIONS_CHECK_EVERY).await;
    assert!(h.round().await.is_ok());
    assert_eq!(
        h.state().reason,
        Some(IamReason::Fault(TopicFault::Partitions(3)))
    );
    assert_eq!(h.state().state, IamState::Down);
    assert_eq!(h.metrics.calls().last(), Some(&IamCall::TailUp(false)));
    advance(TailIamEvents::PARTITIONS_CHECK_EVERY).await;
    assert!(h.round().await.is_ok());

    assert_eq!(h.state().reason, None);
    assert_eq!(h.state().state, IamState::Running);
    assert_eq!(h.metrics.calls().last(), Some(&IamCall::TailUp(true)));
    assert_eq!(
        entries(&logs, "IAM topic invalid, reading partition 0").len(),
        1
    );
    assert_eq!(entries(&logs, "IAM topic valid again").len(), 1);
}

#[tokio::test(start_paused = true)]
async fn the_partition_count_is_not_read_before_the_period_has_passed() {
    let mut h = harness();
    h.script_start(0, 20, Some(10));
    h.reader.push_fetch(Ok(batch(vec![], 10)));
    h.probe.push_watermarks(Ok(marks(0, 20)));
    assert!(h.round().await.is_ok());
    advance(
        TailIamEvents::PARTITIONS_CHECK_EVERY
            .checked_sub(Duration::from_millis(1))
            .unwrap(),
    )
    .await;
    assert!(h.round().await.is_ok());

    let counts = h
        .probe
        .calls()
        .into_iter()
        .filter(|call| *call == ProbeCall::PartitionCount)
        .count();
    assert_eq!(counts, 1);
}

#[tokio::test(start_paused = true)]
async fn a_topic_with_two_partitions_is_down_and_partition_zero_is_still_read() {
    let mut h = harness();
    let (logs, _guard) = LogRecorder::install();
    h.probe.push_partition_count(Ok(Some(2)));
    h.probe.push_watermarks(Ok(marks(0, 20)));
    h.probe.push_offset_at(Ok(Some(Cursor::new(10))));
    h.reader.push_seek(Ok(()));
    h.reader.push_fetch(Ok(batch(
        vec![record(10, 1, Some(session_value("s1", 7)))],
        11,
    )));

    assert!(h.round().await.is_ok());
    assert_eq!(
        h.state().reason,
        Some(IamReason::Fault(TopicFault::Partitions(2)))
    );
    assert_eq!(h.state().state, IamState::Down);
    assert_eq!(h.metrics.calls().last(), Some(&IamCall::TailUp(false)));
    assert!(h.round().await.is_ok());

    assert_eq!(h.closer.calls().len(), 1);
    assert_eq!(h.state().state, IamState::Down);
    let invalid = entries(&logs, "IAM topic invalid, reading partition 0");
    assert_eq!(invalid.len(), 1);
    assert_eq!(invalid[0].field("partitions"), Some("2"));
    assert_eq!(invalid[0].field("topic"), Some("iam.events.v1"));
    assert_eq!(invalid[0].level, tracing::Level::ERROR);
}

#[tokio::test(start_paused = true)]
async fn the_recovery_is_logged_only_when_the_state_becomes_running() {
    let mut h = harness();
    let (logs, _guard) = LogRecorder::install();
    h.probe.push_partition_count(Ok(Some(2)));
    h.probe.push_watermarks(Ok(marks(0, 20)));
    h.probe.push_offset_at(Ok(Some(Cursor::new(10))));
    h.reader.push_seek(Ok(()));
    h.reader.push_fetch(Err(unavailable("down")));
    h.probe.push_partition_count(Ok(Some(2)));
    h.probe.push_watermarks(Ok(marks(0, 20)));
    h.reader.push_seek(Ok(()));

    assert!(h.round().await.is_ok());
    assert!(h.round().await.is_err());
    assert!(h.round().await.is_ok());

    assert_eq!(h.state().state, IamState::Down);
    assert_eq!(entries(&logs, "IAM tail failed").len(), 1);
    assert_eq!(entries(&logs, "IAM tail recovered").len(), 0);

    h.reader.push_fetch(Ok(batch(vec![], 10)));
    h.probe.push_watermarks(Ok(marks(0, 20)));
    h.probe.push_partition_count(Ok(Some(1)));
    advance(TailIamEvents::PARTITIONS_CHECK_EVERY).await;
    assert!(h.round().await.is_ok());

    assert_eq!(h.state().state, IamState::Running);
    assert_eq!(entries(&logs, "IAM tail recovered").len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_missing_topic_is_down_with_its_reason_and_reads_nothing_else() {
    let mut h = harness();
    h.probe.push_partition_count(Ok(None));

    assert!(h.round().await.is_err());

    let state = h.state();
    assert_eq!(state.state, IamState::Down);
    assert_eq!(state.reason, Some(IamReason::Fault(TopicFault::Missing)));
    assert_eq!(h.probe.calls(), vec![ProbeCall::PartitionCount]);
    assert_eq!(h.metrics.calls(), vec![IamCall::TailUp(false)]);
    assert_eq!(
        state.reason.unwrap().to_string(),
        "the topic does not exist"
    );
}

#[tokio::test(start_paused = true)]
async fn an_unreachable_broker_and_a_refused_connection_have_their_reasons() {
    let mut h = harness();
    h.probe.push_partition_count(Err(unavailable("down")));
    h.probe.push_partition_count(Err(refused(Refusal::Tls)));
    h.probe
        .push_partition_count(Err(refused(Refusal::Credentials)));

    assert!(h.round().await.is_err());
    assert_eq!(
        h.state().reason,
        Some(IamReason::Fault(TopicFault::Unreachable))
    );
    assert!(h.round().await.is_err());
    assert_eq!(h.state().reason, Some(IamReason::Refused(Refusal::Tls)));
    assert!(h.round().await.is_err());
    assert_eq!(
        h.state().reason,
        Some(IamReason::Refused(Refusal::Credentials))
    );
    assert_eq!(h.state().state, IamState::Down);
}

#[tokio::test(start_paused = true)]
async fn the_state_is_published_after_every_round_and_the_health_is_logged_once_per_change() {
    let mut h = harness();
    let (logs, _guard) = LogRecorder::install();
    assert_eq!(h.state().state, IamState::Starting);
    assert_eq!(h.state().reason, Some(IamReason::Starting));
    h.probe.push_partition_count(Err(unavailable("down")));
    h.probe.push_partition_count(Err(unavailable("down")));
    h.script_start(0, 20, Some(10));
    h.reader.push_fetch(Err(unavailable("down")));
    h.script_restart(0, 20);

    assert!(h.round().await.is_err());
    assert_eq!(h.state().state, IamState::Down);
    assert!(h.round().await.is_err());
    assert!(h.round().await.is_ok());
    assert_eq!(h.state().state, IamState::Running);
    assert_eq!(h.state().reason, None);
    assert_eq!(h.state().position, Some(Cursor::new(10)));
    assert_eq!(h.state().end, Some(Cursor::new(20)));
    assert!(h.round().await.is_err());
    assert!(h.round().await.is_ok());
    h.reader.push_fetch(Ok(batch(vec![], 10)));
    h.probe.push_watermarks(Ok(marks(0, 20)));
    assert!(h.round().await.is_ok());

    assert_eq!(entries(&logs, "IAM tail failed").len(), 2);
    assert_eq!(entries(&logs, "IAM tail recovered").len(), 2);
    assert_eq!(
        h.metrics
            .calls()
            .into_iter()
            .filter(|call| matches!(call, IamCall::TailUp(_)))
            .count(),
        6
    );
}

#[tokio::test(start_paused = true)]
async fn the_position_is_kept_in_the_shared_part_after_every_record() {
    let mut h = harness();
    h.script_start(0, 20, Some(10));
    h.reader.push_fetch(Ok(batch(
        vec![record(10, 1, Some(session_value("s1", 7)))],
        15,
    )));
    assert_eq!(h.shared.position(), None);

    assert!(h.round().await.is_ok());
    assert_eq!(h.shared.position(), Some(Cursor::new(10)));
    assert!(h.round().await.is_ok());

    assert_eq!(h.shared.position(), Some(Cursor::new(15)));
}

#[tokio::test(start_paused = true)]
async fn the_shared_part_holds_the_position_of_the_record_when_the_closer_panics() {
    let probe = ScriptedTopicProbe::new();
    let reader = ScriptedTopicTail::new();
    let (shared, _states) = IamShared::new(time(0));
    let ports = IamPorts {
        topic: Arc::from("iam.events.v1"),
        probe: Arc::new(probe.clone()),
        tail: Box::new(reader.clone()),
        clock: Arc::new(SettableClock::at(time(0))),
        closer: Arc::new(TestCloser::panicking_on(2)),
    };
    let mut tail = TailIamEvents::new(ports, Arc::clone(&shared), SETTINGS);
    probe.push_partition_count(Ok(Some(1)));
    probe.push_watermarks(Ok(marks(0, 20)));
    probe.push_offset_at(Ok(Some(Cursor::new(10))));
    reader.push_seek(Ok(()));
    reader.push_fetch(Ok(batch(
        vec![
            record(10, 1, Some(session_value("s1", 7))),
            record(11, 1, Some(session_value("s2", 7))),
        ],
        12,
    )));
    assert!(timeout(LIMIT, tail.round()).await.unwrap().is_ok());

    let panicked = std::panic::AssertUnwindSafe(timeout(LIMIT, tail.round()));
    let caught = futures_util::FutureExt::catch_unwind(panicked).await;

    assert!(caught.is_err());
    assert_eq!(shared.position(), Some(Cursor::new(11)));
}

#[tokio::test(start_paused = true)]
async fn a_partition_count_read_that_fails_or_finds_no_topic_changes_nothing() {
    let mut h = harness();
    h.probe.push_partition_count(Ok(Some(1)));
    h.probe.push_watermarks(Ok(marks(0, 20)));
    h.probe.push_offset_at(Ok(Some(Cursor::new(10))));
    h.reader.push_seek(Ok(()));
    assert!(h.round().await.is_ok());
    for answer in [Err(unavailable("down")), Ok(None)] {
        h.reader.push_fetch(Ok(batch(vec![], 10)));
        h.probe.push_watermarks(Ok(marks(0, 20)));
        h.probe.push_partition_count(answer);
        advance(TailIamEvents::PARTITIONS_CHECK_EVERY).await;

        assert!(h.round().await.is_ok());

        assert_eq!(h.state().state, IamState::Running);
        assert_eq!(h.state().reason, None);
    }
}
