//! The tail of the unread counts in a wired node (ADR 0035): what `UNREAD_COUNT_TOPIC` builds, a
//! count that reaches the stream of its owner, and a topic that fails without touching the node.

use std::sync::Arc;

use event_stream_domain::TopicProbe;
use test_support::topic::PanickingTopicProbe;

use super::wiring::{IAM_FETCH_WAIT, Pacing};
use super::*;
use crate::cli::{IamArgs, KafkaArgs};
use crate::iam::TailSource;
use crate::unread::UnreadAdapters;

const TOPIC: &str = "notification.unread-counts.v1";
const COUNT: &str = "notification.unread-count";
const READY: &str = "notification_unread_counts_ready";

/// The readers of the topic of the counts, paced like those of the node.
#[derive(Debug)]
struct Readers(StaticTopic);

impl TailSource for Readers {
    fn new_tail(&self) -> Box<dyn event_stream_domain::TopicTail> {
        Box::new(Pacing::new(self.0.clone(), IAM_FETCH_WAIT).0)
    }
}

/// A node whose counts are read from `topic` through `probe`.
fn node_on(probe: Arc<dyn TopicProbe>, topic: &StaticTopic) -> Adapters {
    let mut adapters = paced();
    adapters.unread = Some(UnreadAdapters {
        topic: Arc::from(TOPIC),
        probe,
        tails: Arc::new(Readers(topic.clone())),
    });
    adapters
}

/// The value of a count of the user `user`.
fn count(n: u64, user: &str) -> Vec<u8> {
    let text = format!(
        r#"{{"id":"00000000-0000-4000-8000-{n:012x}","type":"{COUNT}","occurredAt":"2026-01-01T00:00:00Z","userId":"{user}","data":{{"unread":{n}}}}}"#
    );
    text.into_bytes()
}

/// The value of the gauge in the exposition of the node, `None` without the series.
async fn gauge(app: &Router) -> Option<String> {
    let body = send(app, get("/metrics")).await.body;
    body.lines()
        .find_map(|line| line.strip_prefix(READY)?.strip_prefix(' '))
        .map(str::to_owned)
}

async fn until_ready(app: &Router) {
    tokio::time::timeout(LIMIT, async {
        while gauge(app).await.as_deref() != Some("1") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the counts are read");
}

fn kafka(topic: Option<&str>) -> Config {
    let args = ServeArgs {
        app_env: Some("test".to_owned()),
        kafka: KafkaArgs {
            bootstrap_servers: Some("localhost:9092".to_owned()),
            unread_count_topic: topic.map(str::to_owned),
            ..KafkaArgs::default()
        },
        iam: IamArgs::default(),
        ..ServeArgs::default()
    };
    Config::from_args(args).unwrap()
}

#[test]
fn the_production_adapters_exist_only_with_a_topic_and_name_it() {
    assert!(UnreadAdapters::kafka(&kafka(None)).is_none());

    let adapters = UnreadAdapters::kafka(&kafka(Some(TOPIC))).unwrap();

    assert_eq!(&*adapters.topic, TOPIC);
}

#[tokio::test]
async fn a_node_without_the_topic_has_no_gauge() {
    let (app, running) = ready_with(paced(), &config("test")).await;

    assert_eq!(gauge(&app).await, None);

    shut_down(running).await;
}

#[tokio::test]
async fn a_count_of_the_own_topic_reaches_an_open_stream() {
    let topic = StaticTopic::empty();
    let probe: Arc<dyn TopicProbe> = Arc::new(topic.clone());
    let (app, running, hub) = ready_with_hub(node_on(probe, &topic), &config("test")).await;
    until_ready(&app).await;
    let scope = test_support::fixture::scope(Some("u"), None);
    let types = [event_stream_domain::EventType::new(COUNT.to_owned()).unwrap()].into();
    let mut stream = hub
        .register(
            &types,
            &scope,
            event_stream_domain::StreamIdentity::unknown(),
        )
        .unwrap();

    let _offset = topic.append(Some(count(3, "u")));

    let frame = tokio::time::timeout(LIMIT, stream.recv())
        .await
        .expect("the count arrives")
        .unwrap();
    assert_eq!(
        frame
            .sequence_beside()
            .map(event_stream_domain::Sequence::value),
        Some(1)
    );
    drop(stream);
    shut_down(running).await;
}

#[tokio::test]
async fn a_topic_whose_reads_panic_leaves_the_node_ready_and_the_gauge_at_zero() {
    let (log, _guard) = LogRecorder::install();
    let adapters = node_on(Arc::new(PanickingTopicProbe), &StaticTopic::empty());

    let (app, running) = ready_with(adapters, &config("test")).await;

    tokio::time::timeout(LIMIT, async {
        while !(log.lines().iter())
            .any(|line| line.message == "unread count tail failed, restarting")
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the supervisor reports the failure");
    assert_eq!(gauge(&app).await.as_deref(), Some("0"));
    assert_eq!(
        send(&app, get("/api/health")).await.status,
        StatusCode::NO_CONTENT
    );
    shut_down(running).await;
}
