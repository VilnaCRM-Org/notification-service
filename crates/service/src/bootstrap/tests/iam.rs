//! The IAM tail of a node wired by the composition root: the boot instant, the isolation of its
//! failures, the order of the shutdown and its readiness probe.

use std::sync::Mutex as StdMutex;

use async_trait::async_trait;
use event_stream_domain::TopicProbe;
use test_support::topic::PanickingTopicProbe;

use super::wiring::{IAM_FETCH_WAIT, Pacing, iam_probed};
use super::*;
use crate::cli::IamArgs;
use crate::iam::{IamAdapters, TailSource};

/// The configuration of the tests with the IAM tail `enabled` (`required`, `true` or `false`, makes it
/// a readiness condition).
fn config_iam(enabled: &str, required: &str) -> Config {
    let args = ServeArgs {
        app_env: Some("test".to_owned()),
        valkey: crate::cli::ValkeyArgs {
            urls: Some("redis://127.0.0.1:1".to_owned()),
            ..crate::cli::ValkeyArgs::default()
        },
        kafka: crate::cli::KafkaArgs {
            bootstrap_servers: Some("localhost:9092".to_owned()),
            ..crate::cli::KafkaArgs::default()
        },
        iam: IamArgs {
            enabled: Some(enabled.to_owned()),
            required: Some(required.to_owned()),
            ..IamArgs::default()
        },
        ..ServeArgs::default()
    };
    Config::from_args(args).unwrap()
}

/// A node whose IAM topic is read through `probe`; its event tail is the paced one of the tests.
fn node_on(probe: Arc<dyn TopicProbe>) -> Adapters {
    let mut adapters = paced();
    adapters.iam = iam_probed(probe, &StaticTopic::empty());
    adapters
}

/// The probe of an IAM topic that does not exist.
fn missing_topic() -> Arc<dyn TopicProbe> {
    let probe = ScriptedTopicProbe::new();
    for _ in 0..64 {
        probe.push_partition_count(Ok(None));
    }
    Arc::new(probe)
}

/// The `iamEvents` member of the status of the node.
async fn iam_events(app: &Router) -> Value {
    send(app, get("/api/events/status")).await.json()["iamEvents"].clone()
}

/// Polls the status until `iamEvents.state` is `state`, within [`LIMIT`].
async fn until_iam(app: &Router, state: &str) -> Value {
    tokio::time::timeout(LIMIT, async {
        loop {
            let status = iam_events(app).await;
            if status["state"] == state {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the IAM tail reaches the state")
}

#[tokio::test(start_paused = true)]
async fn the_boot_instant_is_read_once_from_the_clock_of_the_adapters_in_application() {
    let clock = SettableClock::at(start_time());
    let probe = ScriptedTopicProbe::new();
    probe.push_partition_count(Ok(Some(1)));
    probe.push_watermarks(Ok(marks(0, 0)));
    probe.push_offset_at(Ok(None));
    let mut adapters = node_on(Arc::new(probe.clone()));
    adapters.clock = Arc::new(clock.clone());
    let config = config_iam("true", "false");
    let lookback = config.iam.settings.lookback;

    let application = application(adapters, &config).unwrap();
    clock.set(start_time().checked_add(Duration::from_hours(1)).unwrap());
    let running = application.background.spawn();
    wait_until(|| {
        probe.calls().iter().any(|call| {
            matches!(call, ProbeCall::OffsetAt(since)
                if *since == start_time().checked_sub(lookback).unwrap())
        })
    })
    .await;
    shut_down(running).await;
}

#[tokio::test(start_paused = true)]
async fn a_disabled_feature_shows_disabled_and_runs_nothing() {
    let probe = ScriptedTopicProbe::new();
    let adapters = node_on(Arc::new(probe.clone()));
    let (app, running) = ready_with(adapters, &config_iam("false", "false")).await;

    let status = iam_events(&app).await;
    let health = send(&app, get("/api/health")).await;
    shut_down(running).await;

    assert_eq!(status["state"], "disabled");
    assert_eq!(status["closedStreams"], "0");
    assert_eq!(health.status, StatusCode::NO_CONTENT);
    assert_eq!(probe.calls(), []);
}

#[tokio::test(start_paused = true)]
async fn a_missing_iam_topic_leaves_the_event_stream_and_the_health_answer_running() {
    let adapters = node_on(missing_topic());
    let (app, running) = ready_with(adapters, &config_iam("true", "false")).await;

    let status = until_iam(&app, "down").await;
    let health = send(&app, get("/api/health")).await;
    let subscription = head(&app, stream("")).await;
    let events = send(&app, get("/api/events/status")).await.json();
    shut_down(running).await;

    assert_eq!(status["reason"], "the topic does not exist");
    assert_eq!(health.status, StatusCode::NO_CONTENT, "{}", health.body);
    assert_eq!(subscription.0, StatusCode::OK);
    assert_eq!(events["state"], "ready");
}

#[tokio::test(start_paused = true)]
async fn a_panicking_iam_task_is_counted_and_restarted_and_the_node_keeps_serving() {
    let adapters = node_on(Arc::new(PanickingTopicProbe));
    let (app, running) = ready_with(adapters, &config_iam("true", "false")).await;

    let status = until_iam(&app, "down").await;
    wait_until_restarted(&app).await;
    let scrape = send(&app, get("/metrics")).await;
    let health = send(&app, get("/api/health")).await;
    shut_down(running).await;

    assert_eq!(status["reason"], "the IAM tail task died");
    assert!(
        scrape
            .body
            .contains("\nnotification_iam_events_tail_up 0\n")
    );
    assert!(
        !scrape
            .body
            .contains("\nnotification_iam_events_restarts_total 0\n")
    );
    assert_eq!(health.status, StatusCode::NO_CONTENT);
}

/// Waits until the scrape counts a restart of the IAM task, within [`LIMIT`].
async fn wait_until_restarted(app: &Router) {
    tokio::time::timeout(LIMIT, async {
        while send(app, get("/metrics"))
            .await
            .body
            .contains("\nnotification_iam_events_restarts_total 0\n")
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the IAM task is restarted");
}

#[tokio::test(start_paused = true)]
async fn the_health_answer_fails_with_the_iam_tail_only_when_it_is_required() {
    let required = ready_with(node_on(missing_topic()), &config_iam("true", "true")).await;
    let optional = ready_with(node_on(missing_topic()), &config_iam("true", "false")).await;
    until_iam(&required.0, "down").await;
    until_iam(&optional.0, "down").await;

    let failing = send(&required.0, get("/api/health")).await;
    let passing = send(&optional.0, get("/api/health")).await;
    shut_down(required.1).await;
    shut_down(optional.1).await;

    assert_eq!(failing.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        failing.json()["failures"],
        serde_json::json!([
            {"dependency": "iam_events", "message": "IAM event stream is not ready"}
        ])
    );
    assert_eq!(passing.status, StatusCode::NO_CONTENT);
}

#[tokio::test(start_paused = true)]
async fn a_running_required_iam_tail_keeps_the_health_answer_green() {
    let topic = StaticTopic::empty();
    let (app, running) = ready_with(node_on(Arc::new(topic)), &config_iam("true", "true")).await;

    until_iam(&app, "running").await;
    let health = send(&app, get("/api/health")).await;
    shut_down(running).await;

    assert_eq!(health.status, StatusCode::NO_CONTENT, "{}", health.body);
}

/// The reader of the IAM topic that records whether the hub was closed when it was dropped.
#[derive(Debug)]
struct Watching {
    inner: Pacing<StaticTopic>,
    hub: Arc<StdMutex<Option<Arc<Hub>>>>,
    closed_at_drop: Arc<StdMutex<Vec<bool>>>,
}

#[async_trait]
impl event_stream_domain::TopicTail for Watching {
    async fn seek(&mut self, position: Cursor) -> Result<(), TopicError> {
        self.inner.seek(position).await
    }

    async fn fetch(&mut self) -> Result<Batch, TopicError> {
        self.inner.fetch().await
    }
}

impl Drop for Watching {
    fn drop(&mut self) {
        let closed = self
            .hub
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|hub| hub.is_closed());
        self.closed_at_drop.lock().unwrap().push(closed);
    }
}

/// Starts [`Watching`] readers over an empty topic.
#[derive(Debug)]
struct WatchingTails {
    hub: Arc<StdMutex<Option<Arc<Hub>>>>,
    closed_at_drop: Arc<StdMutex<Vec<bool>>>,
}

impl TailSource for WatchingTails {
    fn new_tail(&self) -> Box<dyn event_stream_domain::TopicTail> {
        Box::new(Watching {
            inner: Pacing::new(StaticTopic::empty(), IAM_FETCH_WAIT).0,
            hub: Arc::clone(&self.hub),
            closed_at_drop: Arc::clone(&self.closed_at_drop),
        })
    }
}

#[tokio::test(start_paused = true)]
async fn the_iam_task_ends_before_the_hub_closes() {
    let hub = Arc::new(StdMutex::new(None));
    let closed_at_drop = Arc::new(StdMutex::new(Vec::new()));
    let mut adapters = paced();
    adapters.iam = IamAdapters {
        probe: Arc::new(StaticTopic::empty()),
        tails: Arc::new(WatchingTails {
            hub: Arc::clone(&hub),
            closed_at_drop: Arc::clone(&closed_at_drop),
        }),
    };
    let (app, running, node_hub) = ready_with_hub(adapters, &config_iam("true", "false")).await;
    *hub.lock().unwrap() = Some(Arc::clone(&node_hub));
    until_iam(&app, "running").await;

    shut_down(running).await;

    assert!(node_hub.is_closed());
    assert_eq!(*closed_at_drop.lock().unwrap(), [false]);
}
