//! The supervisor of the tail of the unread counts and the gauge it feeds.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use event_stream_application::{Hub, HubSettings, Window};
use event_stream_domain::{
    Batch, Cursor, EventType, NoMetrics, Offset, StreamMetrics, TopicError, TopicRecord, TopicTail,
    Watermarks,
};
use test_support::clock::SettableClock;
use test_support::fixture::{scope, stored_event};
use test_support::metrics::{MetricCall, RecordingMetrics};
use test_support::topic::{ScriptedTopicProbe, ScriptedTopicTail, TailCall};
use tokio::sync::watch;
use tokio::time::advance;

use super::{Unread, UnreadAdapters, wire};
use crate::cli::{KafkaArgs, ServeArgs, StreamArgs};
use crate::config::Config;
use crate::iam::TailSource;

const RETRY: Duration = Duration::from_secs(5);
const STALE_AFTER: Duration = Duration::from_secs(20);

/// Hands out the readers it was given; the call without one panics, as a bug in the task would.
#[derive(Debug)]
struct Readers(Mutex<VecDeque<ScriptedTopicTail>>);

impl TailSource for Readers {
    fn new_tail(&self) -> Box<dyn TopicTail> {
        Box::new(self.0.lock().unwrap().pop_front().unwrap())
    }
}

/// A reader that panics on its first call.
#[derive(Debug)]
struct Broken;

#[async_trait::async_trait]
impl TopicTail for Broken {
    async fn seek(&mut self, _position: Cursor) -> Result<(), TopicError> {
        panic!("the reader panics")
    }

    async fn fetch(&mut self) -> Result<Batch, TopicError> {
        panic!("the reader panics")
    }
}

/// [`Broken`] first, then the readers of the inner source.
#[derive(Debug)]
struct BrokenOnce(Mutex<bool>, Readers);

impl TailSource for BrokenOnce {
    fn new_tail(&self) -> Box<dyn TopicTail> {
        let first = !std::mem::replace(&mut *self.0.lock().unwrap(), true);
        if first {
            Box::new(Broken)
        } else {
            self.1.new_tail()
        }
    }
}

async fn settle() {
    for _ in 0..32 {
        tokio::task::yield_now().await;
    }
}

fn wired(probe: &ScriptedTopicProbe, tails: Arc<dyn TailSource>) -> Unread {
    let clock: Arc<dyn shared_domain::Clock> = Arc::new(SettableClock::at(SystemTime::UNIX_EPOCH));
    let metrics: Arc<dyn StreamMetrics> = Arc::new(NoMetrics);
    wired_with(probe, tails, &clock, &metrics)
}

fn wired_with(
    probe: &ScriptedTopicProbe,
    tails: Arc<dyn TailSource>,
    clock: &Arc<dyn shared_domain::Clock>,
    metrics: &Arc<dyn StreamMetrics>,
) -> Unread {
    let args = ServeArgs {
        app_env: Some("test".to_owned()),
        streams: StreamArgs {
            tail_stale_after: Some("20s".to_owned()),
            ..StreamArgs::default()
        },
        kafka: KafkaArgs {
            bootstrap_servers: Some("localhost:9092".to_owned()),
            retry_delay: Some("5s".to_owned()),
            ..KafkaArgs::default()
        },
        ..ServeArgs::default()
    };
    let config = Config::from_args(args).unwrap();
    let settings = HubSettings {
        max_subscribers: 1,
        buffer: 1,
    };
    let hub = Hub::new(settings, Arc::clone(clock));
    let adapters = UnreadAdapters {
        topic: Arc::from("counts"),
        probe: Arc::new(probe.clone()),
        tails,
    };
    wire(adapters, &config.streams, &hub, clock, metrics)
}

/// The topic answers a start with 20 001 records.
fn answers_a_start(probe: &ScriptedTopicProbe) {
    probe.push_partition_count(Ok(Some(1)));
    probe.push_watermarks(Ok(Watermarks {
        earliest: Cursor::START,
        end: Cursor::new(20_001),
    }));
}

/// A reader that serves the last record and then waits.
fn reader() -> ScriptedTopicTail {
    let value = br#"{"id":"00000000-0000-4000-8000-000000000001","type":"notification.unread-count","occurredAt":"2026-01-01T00:00:00Z","userId":"u","data":{"unread":1}}"#;
    let tail = ScriptedTopicTail::new();
    tail.push_seek(Ok(()));
    tail.push_fetch(Ok(Batch {
        records: vec![TopicRecord {
            offset: Offset::new(20_000),
            value: Some(value.to_vec()),
            timestamp: SystemTime::UNIX_EPOCH,
            traceparent: None,
        }],
        next: Cursor::new(20_001),
    }));
    tail
}

fn latest(window: &Window) -> Option<u64> {
    let count = EventType::new("notification.unread-count".to_owned()).unwrap();
    window
        .latest(&count, &scope(Some("u"), None))
        .map(|event| event.sequence.value())
}

#[tokio::test(start_paused = true)]
async fn the_tail_starts_ten_thousand_counts_below_the_end_and_fills_the_window() {
    let probe = ScriptedTopicProbe::new();
    answers_a_start(&probe);
    let tail = reader();
    let unread = wired(&probe, Arc::new(Readers(Mutex::new([tail.clone()].into()))));
    let (_stop, stopping) = watch::channel(false);
    assert!(!unread.health.is_ready());

    let _tasks = unread.background.spawn(&stopping);
    settle().await;

    assert_eq!(tail.calls()[0], TailCall::Seek(Cursor::new(10_001)));
    assert_eq!(latest(&unread.window), Some(20_001));
    assert!(unread.health.is_ready());
}

/// Counts of about a mebibyte each: the window keeps seven, because an eighth passes its 8 MiB.
#[test]
fn the_window_holds_eight_mebibytes_of_counts() {
    let unread = wired(
        &ScriptedTopicProbe::new(),
        Arc::new(Readers(Mutex::new([].into()))),
    );
    let json = format!("{{\"pad\":\"{}\"}}", "x".repeat(1_048_576));

    for sequence in 1..=10 {
        let event = stored_event(sequence, "notification.unread-count", &json);
        unread.window.push(Arc::new(event));
    }

    assert_eq!(unread.window.start(), Cursor::new(3));
    assert!(unread.window.bytes() < 8 * 1_048_576);
}

/// A user without the right to read gets empty batches while the end of the topic can be read.
#[tokio::test(start_paused = true)]
async fn the_gauge_falls_when_the_tail_was_not_at_the_end_for_too_long() {
    let probe = ScriptedTopicProbe::new();
    answers_a_start(&probe);
    let clock = Arc::new(SettableClock::at(SystemTime::UNIX_EPOCH));
    let metrics = Arc::new(RecordingMetrics::new());
    let readers = Arc::new(Readers(Mutex::new([reader()].into())));
    let recorder: Arc<dyn StreamMetrics> = Arc::<RecordingMetrics>::clone(&metrics);
    let time: Arc<dyn shared_domain::Clock> = Arc::<SettableClock>::clone(&clock);
    let unread = wired_with(&probe, readers, &time, &recorder);
    let (_stop, stopping) = watch::channel(false);
    let _tasks = unread.background.spawn(&stopping);
    settle().await;

    clock.set(SystemTime::UNIX_EPOCH + STALE_AFTER);
    let at_the_bound = unread.health.is_ready();
    clock.set(SystemTime::UNIX_EPOCH + STALE_AFTER + Duration::from_millis(1));

    assert!(at_the_bound);
    assert!(!unread.health.is_ready());
    let read = MetricCall::EventIn("notification.unread-count".to_owned());
    assert_eq!(metrics.calls(), [read]);
}

#[tokio::test(start_paused = true)]
async fn a_task_that_panicked_is_replaced_after_the_retry_delay() {
    let probe = ScriptedTopicProbe::new();
    answers_a_start(&probe);
    answers_a_start(&probe);
    let tail = reader();
    let readers = Readers(Mutex::new([tail.clone()].into()));
    let unread = wired(&probe, Arc::new(BrokenOnce(Mutex::new(false), readers)));
    let (_stop, stopping) = watch::channel(false);

    let _tasks = unread.background.spawn(&stopping);
    settle().await;
    advance(RETRY.saturating_sub(Duration::from_millis(2))).await;
    settle().await;
    let before = (tail.calls().len(), unread.health.is_ready());
    advance(Duration::from_millis(4)).await;
    settle().await;

    assert_eq!(before, (0, false));
    assert_eq!(latest(&unread.window), Some(20_001));
    assert!(unread.health.is_ready());
}

#[tokio::test(start_paused = true)]
async fn the_supervisor_ends_at_the_stop_also_while_it_waits_to_restart() {
    for broken in [false, true] {
        let probe = ScriptedTopicProbe::new();
        answers_a_start(&probe);
        let readers = Readers(Mutex::new([reader(), reader()].into()));
        let source = BrokenOnce(Mutex::new(!broken), readers);
        let unread = wired(&probe, Arc::new(source));
        let (stop, stopping) = watch::channel(false);
        let mut tasks = unread.background.spawn(&stopping);
        settle().await;

        stop.send_replace(true);
        settle().await;

        assert!(matches!(tasks.try_join_next(), Some(Ok(()))), "{broken}");
    }
}

#[test]
fn the_debug_text_names_no_setting() {
    let tails = Arc::new(Readers(Mutex::default()));
    let unread = wired(&ScriptedTopicProbe::new(), tails);

    assert_eq!(
        format!("{:?}", unread.background),
        "UnreadBackground { .. }"
    );
}
