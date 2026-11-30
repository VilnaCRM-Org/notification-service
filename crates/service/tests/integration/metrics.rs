//! `GET /metrics` of `service serve` as a process against the broker of the stack: the series a
//! Prometheus server scrapes, from a node that read, rejected and delivered real records.

use serde_json::json;

use crate::broker::{TYPE, TestTopic, bootstrap_servers, envelopes};
use crate::client::{Sse, get, local, subscription, wait_for};
use crate::support::{Scratch, serve};

/// The sample of `series` in a scrape, as written after the series name.
fn sample<'a>(body: &'a str, series: &str) -> Option<&'a str> {
    body.lines()
        .find_map(|line| line.strip_prefix(series)?.strip_prefix(' '))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scrape_shows_what_a_served_binary_read_rejected_and_delivered() {
    let mut topic = TestTopic::create("serve-metrics", 1).await;
    let scratch = Scratch::new();
    let bootstrap = bootstrap_servers();
    let server = serve(
        &scratch,
        &[
            ("KAFKA_BOOTSTRAP_SERVERS", &bootstrap),
            ("KAFKA_TOPIC", &topic.name),
            ("EVENT_TYPES", TYPE),
            ("MAX_SUBSCRIBERS", "50"),
        ],
    );
    let address = local(server.port);
    wait_for(address, "state", &json!("ready")).await;
    let mut open = Sse::open(address, &subscription(TYPE), None).await;
    topic.produce(&envelopes(1..=2)).await;
    topic.produce(&[b"not an event".to_vec()]).await;
    topic.produce(&envelopes(3..=3)).await;
    let delivered = open.events(3).await;
    wait_for(address, "rejectedRecords", &json!("1")).await;

    let scrape = get(address, "/metrics").await;
    let finished = server.terminate();
    topic.delete().await;
    drop(topic);

    assert_eq!(delivered.len(), 3);
    assert_eq!(scrape.status, 200, "{}", scrape.body);
    assert!(
        scrape
            .head
            .contains("content-type: text/plain; version=0.0.4; charset=utf-8"),
        "{}",
        scrape.head
    );
    assert!(
        scrape.head.contains("cache-control: no-store"),
        "{}",
        scrape.head
    );
    let body = scrape.body.as_str();
    let events = |name: &str| sample(body, &format!("{name}{{event_type=\"{TYPE}\"}}"));
    assert_eq!(events("notification_events_in_total"), Some("3"), "{body}");
    assert_eq!(events("notification_events_delivered_total"), Some("3"));
    assert_eq!(
        sample(
            body,
            "notification_records_rejected_total{reason=\"shape\"}"
        ),
        Some("1")
    );
    assert_eq!(
        sample(body, "notification_subscribers{transport=\"sse\"}"),
        Some("1")
    );
    assert_eq!(
        sample(body, "notification_fan_out_duration_seconds_count"),
        Some("3")
    );
    assert_eq!(sample(body, "notification_event_stream_ready"), Some("1"));
    assert_eq!(sample(body, "notification_broker_reachable"), Some("1"));
    assert_eq!(sample(body, "notification_subscribers_limit"), Some("50"));
    assert_eq!(
        sample(body, "notification_retention_losses_total"),
        Some("0")
    );
    assert_eq!(sample(body, "notification_replay_queue_depth"), Some("0"));
    assert!(sample(body, "notification_tail_lag_offsets").is_some());
    assert!(sample(body, "notification_tail_lag_seconds").is_some());
    assert_eq!(finished.code, Some(0));
    assert_eq!(finished.stderr, "");
}
