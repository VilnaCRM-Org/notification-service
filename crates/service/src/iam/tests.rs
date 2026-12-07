//! The wiring of the IAM tail: what each setting builds, the boot instant, and a task that panics
//! and is started again with a reader of its own, from its last position, with the same boot
//! instant.

use std::collections::{BTreeSet, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use event_stream_application::{Hub, HubSettings, IamReason, IamSettings, IamState};
use event_stream_domain::{
    Batch, Cursor, EventType, IamClosureReason, Offset, PolicyVersion, PrincipalText, Scope,
    StreamIdentity, TopicError, TopicRecord, TopicTail, Watermarks,
};
use health_check_domain::{Dependency, HealthProbe as _};
use test_support::clock::SettableClock;
use test_support::log::LogRecorder;
use test_support::metrics::{IamCall, RecordingIamMetrics};
use test_support::topic::{ProbeCall, ScriptedTopicProbe, ScriptedTopicTail, TailCall};
use tokio::sync::watch;
use tokio::time::advance;

use super::{Iam, IamAdapters, IamInputs, TailSource, wire};
use crate::cli::{KafkaArgs, ServeArgs};
use crate::config::{Config, IamEventsConfig};

const RETRY: Duration = Duration::from_secs(5);
const STALE_AFTER: Duration = Duration::from_secs(10);
const SETTINGS: IamSettings = IamSettings {
    lookback: Duration::from_mins(15),
    grace: Duration::from_secs(30),
};

fn at(seconds: u64) -> SystemTime {
    UNIX_EPOCH
        .checked_add(Duration::from_secs(seconds))
        .unwrap()
}

/// The boot instant of the tests.
fn boot() -> SystemTime {
    at(1_700_000_000)
}

fn config(enabled: bool) -> IamEventsConfig {
    IamEventsConfig {
        enabled,
        topic: "iam.events.v1".to_owned(),
        settings: SETTINGS,
        required: false,
    }
}

fn required() -> IamEventsConfig {
    IamEventsConfig {
        required: true,
        ..config(true)
    }
}

async fn settle() {
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
}

/// A reader whose second fetch panics, as a bug in a closure would.
#[derive(Debug)]
struct PanicsOnSecondFetch {
    inner: ScriptedTopicTail,
    fetches: usize,
}

#[async_trait]
impl TopicTail for PanicsOnSecondFetch {
    async fn seek(&mut self, position: Cursor) -> Result<(), TopicError> {
        self.inner.seek(position).await
    }

    async fn fetch(&mut self) -> Result<Batch, TopicError> {
        self.fetches += 1;
        assert!(self.fetches < 2, "the reader panics");
        self.inner.fetch().await
    }
}

/// Hands out the readers it was given, one for each start of the task, and counts the starts.
#[derive(Debug, Default)]
struct Lives {
    readers: Mutex<VecDeque<Box<dyn TopicTail>>>,
    starts: AtomicUsize,
}

impl Lives {
    fn starts(&self) -> usize {
        self.starts.load(Ordering::SeqCst)
    }
}

impl TailSource for Lives {
    fn new_tail(&self) -> Box<dyn TopicTail> {
        self.starts.fetch_add(1, Ordering::SeqCst);
        let next = self
            .readers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front();
        next.unwrap_or_else(|| Box::new(ScriptedTopicTail::new()))
    }
}

struct Rig {
    probe: ScriptedTopicProbe,
    lives: Arc<Lives>,
    metrics: RecordingIamMetrics,
    clock: SettableClock,
    hub: Arc<Hub>,
}

fn rig() -> Rig {
    let clock = SettableClock::at(boot());
    let hub = Hub::new(
        HubSettings {
            max_subscribers: 4,
            buffer: 4,
        },
        Arc::new(clock.clone()),
    );
    Rig {
        probe: ScriptedTopicProbe::new(),
        lives: Arc::new(Lives::default()),
        metrics: RecordingIamMetrics::new(),
        clock,
        hub,
    }
}

impl Rig {
    fn wired(&self, config: &IamEventsConfig) -> Iam {
        let lives = Arc::clone(&self.lives);
        let tails: Arc<dyn TailSource> = lives;
        wire(
            config,
            IamInputs {
                adapters: IamAdapters {
                    probe: Arc::new(self.probe.clone()),
                    tails,
                },
                hub: Arc::clone(&self.hub),
                metrics: Arc::new(self.metrics.clone()),
                clock: Arc::new(self.clock.clone()),
                retry_delay: RETRY,
                stale_after: STALE_AFTER,
            },
        )
    }
}

fn session(offset: u64) -> TopicRecord {
    let value = r#"{"id":"0190f2a8-7b3c-7d4e-8f00-000000000001","type":"iam.session.revoked","occurredAt":"2023-11-14T22:13:20Z","data":{"sessionId":"s1","policyVersion":7}}"#;
    TopicRecord {
        offset: Offset::new(offset),
        value: Some(value.as_bytes().to_vec()),
        timestamp: at(1_700_000_001),
        traceparent: None,
    }
}

const fn marks(end: u64) -> Watermarks {
    Watermarks {
        earliest: Cursor::new(0),
        end: Cursor::new(end),
    }
}

#[tokio::test]
async fn a_disabled_feature_wires_nothing_and_never_asks_for_a_reader() {
    let rig = rig();

    let iam = rig.wired(&IamEventsConfig {
        required: true,
        ..config(false)
    });

    assert!(iam.state.is_none());
    assert!(iam.background.is_none());
    assert!(iam.probe.is_none());
    assert_eq!(rig.lives.starts(), 0);
}

#[rstest::rstest]
#[case::optional(config(true), false)]
#[case::required(required(), true)]
#[tokio::test]
async fn an_enabled_feature_wires_the_state_and_the_task_and_the_probe_only_when_required(
    #[case] config: IamEventsConfig,
    #[case] required: bool,
) {
    let rig = rig();

    let iam = rig.wired(&config);

    assert_eq!(
        iam.state.as_ref().map(|state| state.borrow().state),
        Some(IamState::Starting)
    );
    assert!(iam.background.is_some());
    assert_eq!(iam.probe.is_some(), required);
    if let Some(probe) = iam.probe {
        assert_eq!(probe.dependency(), Dependency::IamEvents);
    }
    assert_eq!(rig.lives.starts(), 0);
}

#[tokio::test(start_paused = true)]
async fn the_first_lookup_is_made_for_the_boot_instant_and_not_for_a_later_one() {
    let rig = rig();
    rig.probe.push_partition_count(Ok(Some(1)));
    rig.probe.push_watermarks(Ok(marks(20)));
    rig.probe.push_offset_at(Ok(Some(Cursor::new(10))));
    let reader = ScriptedTopicTail::new();
    reader.push_seek(Ok(()));
    rig.lives
        .readers
        .lock()
        .unwrap()
        .push_back(Box::new(reader.clone()));
    let iam = rig.wired(&config(true));
    rig.clock.set(at(1_700_003_600));
    let (_stop, stopping) = watch::channel(false);

    let tasks = iam.background.unwrap().spawn(&stopping);
    settle().await;

    let since = boot().checked_sub(SETTINGS.lookback).unwrap();
    assert!(rig.probe.calls().contains(&ProbeCall::OffsetAt(since)));
    assert_eq!(
        reader.calls(),
        vec![TailCall::Seek(Cursor::new(10)), TailCall::Fetch]
    );
    let state = iam.state.unwrap();
    assert_eq!(state.borrow().state, IamState::Running);
    drop(tasks);
}

#[tokio::test(start_paused = true)]
async fn a_panic_starts_the_task_again_with_a_reader_of_its_own_from_the_last_position() {
    let rig = rig();
    let (logs, _guard) = LogRecorder::install();
    rig.probe.push_partition_count(Ok(Some(1)));
    rig.probe.push_watermarks(Ok(marks(20)));
    rig.probe.push_offset_at(Ok(Some(Cursor::new(10))));
    let first = ScriptedTopicTail::new();
    first.push_seek(Ok(()));
    first.push_fetch(Ok(Batch {
        records: vec![session(10)],
        next: Cursor::new(11),
    }));
    rig.lives
        .readers
        .lock()
        .unwrap()
        .push_back(Box::new(PanicsOnSecondFetch {
            inner: first.clone(),
            fetches: 0,
        }));
    rig.probe.push_partition_count(Ok(Some(1)));
    rig.probe.push_watermarks(Ok(marks(20)));
    let second = ScriptedTopicTail::new();
    second.push_seek(Ok(()));
    rig.lives
        .readers
        .lock()
        .unwrap()
        .push_back(Box::new(second.clone()));
    let iam = rig.wired(&config(true));
    let state = iam.state.clone().unwrap();
    let (_stop, stopping) = watch::channel(false);

    let tasks = iam.background.unwrap().spawn(&stopping);
    settle().await;

    assert_eq!(rig.lives.starts(), 1);
    assert_eq!(state.borrow().state, IamState::Down);
    assert_eq!(state.borrow().reason, Some(IamReason::Failed));
    assert_eq!(state.borrow().position, Some(Cursor::new(11)));
    assert!(
        rig.metrics
            .calls()
            .ends_with(&[IamCall::Restarted, IamCall::TailUp(false)])
    );

    advance(RETRY).await;
    settle().await;

    assert_eq!(rig.lives.starts(), 2);
    assert_eq!(
        second.calls(),
        vec![TailCall::Seek(Cursor::new(11)), TailCall::Fetch]
    );
    let lookups = rig
        .probe
        .calls()
        .into_iter()
        .filter(|call| matches!(call, ProbeCall::OffsetAt(_)))
        .count();
    assert_eq!(lookups, 1);
    assert_eq!(state.borrow().state, IamState::Running);
    assert_eq!(state.borrow().reason, None);
    let restarts = rig
        .metrics
        .calls()
        .into_iter()
        .filter(|call| *call == IamCall::Restarted)
        .count();
    assert_eq!(restarts, 1);
    assert_eq!(
        logs.lines()
            .iter()
            .filter(|line| line.message == "IAM tail task died, restarting")
            .count(),
        1
    );
    drop(tasks);
}

#[tokio::test(start_paused = true)]
async fn the_task_closes_the_streams_of_the_hub_it_was_given() {
    let rig = rig();
    rig.probe.push_partition_count(Ok(Some(1)));
    rig.probe.push_watermarks(Ok(marks(20)));
    rig.probe.push_offset_at(Ok(Some(Cursor::new(10))));
    let reader = ScriptedTopicTail::new();
    reader.push_seek(Ok(()));
    reader.push_fetch(Ok(Batch {
        records: vec![session(10)],
        next: Cursor::new(11),
    }));
    rig.lives
        .readers
        .lock()
        .unwrap()
        .push_back(Box::new(reader));
    rig.hub.start(Cursor::new(0));
    let types = BTreeSet::from([EventType::new("user.created".to_owned()).unwrap()]);
    let identity = StreamIdentity::new(
        None,
        Some(PrincipalText::new("s1".to_owned()).unwrap()),
        Some(PolicyVersion::new("6").unwrap()),
    );
    let mut subscriber = rig
        .hub
        .register(&types, &Scope::default(), identity)
        .unwrap();
    let iam = rig.wired(&config(true));
    let (_stop, stopping) = watch::channel(false);

    let tasks = iam.background.unwrap().spawn(&stopping);
    settle().await;

    assert!(subscriber.recv().await.is_none());
    assert_eq!(iam.state.unwrap().borrow().closed_streams, 1);
    assert!(
        rig.metrics
            .calls()
            .contains(&IamCall::StreamsClosed(IamClosureReason::Session, 1))
    );
    drop(tasks);
}

#[test]
fn the_kafka_adapters_name_the_readers_of_the_iam_topic_and_connect_to_nothing() {
    let config = Config::from_args(ServeArgs {
        kafka: KafkaArgs {
            bootstrap_servers: Some("localhost:9092".to_owned()),
            ..KafkaArgs::default()
        },
        ..ServeArgs::default()
    })
    .unwrap();

    let adapters = IamAdapters::kafka(&config);

    assert!(format!("{adapters:?}").contains("KafkaProbe"));
    assert!(format!("{:?}", adapters.tails).contains("iam.events.v1"));
}

#[test]
fn the_background_is_debug_printed_by_its_name_without_its_ports() {
    let rig = rig();
    let background = rig.wired(&config(true)).background.unwrap();

    assert_eq!(format!("{background:?}"), "IamBackground { .. }");
}
