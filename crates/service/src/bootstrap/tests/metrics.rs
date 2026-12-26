//! `GET /metrics` of a node wired by the composition root: the series each component records and
//! the gauges read at scrape time.

use super::history::{config_with_history, exporting_adapters};
use super::*;
use std::time::SystemTime;
use test_support::history::ScriptedEventSource;

/// A node with the history enabled, over the fakes, with the Prometheus registry of the history.
async fn history_node() -> (Router, Running) {
    let mut adapters = paced();
    adapters.history = Some(exporting_adapters(&ScriptedEventSource::new()));
    ready_with(adapters, &config_with_history()).await
}

/// The sample of `series` in an exposition, as written after the series name.
fn sample(body: &str, series: &str) -> Option<String> {
    body.lines().find_map(|line| {
        line.strip_prefix(series)
            .and_then(|rest| rest.strip_prefix(' '))
            .map(str::to_owned)
    })
}

fn config_with_catalog() -> Config {
    let args = ServeArgs {
        app_env: Some("test".to_owned()),
        event_types: Some(TYPE.to_owned()),
        valkey: crate::cli::ValkeyArgs {
            urls: Some("redis://127.0.0.1:1".to_owned()),
            ..crate::cli::ValkeyArgs::default()
        },
        kafka: crate::cli::KafkaArgs {
            bootstrap_servers: Some("localhost:9092".to_owned()),
            ..crate::cli::KafkaArgs::default()
        },
        ..ServeArgs::default()
    };
    Config::from_args(args).unwrap()
}

/// A topic of a valid event of [`TYPE`], an event of a type the catalog does not list, a record
/// that is not an event and a record without a value.
fn mixed_topic() -> StaticTopic {
    let record_at = |offset: u64, value: Option<Vec<u8>>| TopicRecord {
        offset: Offset::new(offset),
        value,
        timestamp: SystemTime::UNIX_EPOCH,
        traceparent: None,
    };
    StaticTopic::new(
        vec![
            record_at(0, Some(record(1, TYPE, 0))),
            record_at(1, Some(record(2, "order.paid", 0))),
            record_at(2, Some(b"not an event".to_vec())),
            record_at(3, None),
        ],
        Cursor::START,
        Cursor::new(4),
    )
}

#[tokio::test(start_paused = true)]
async fn a_started_node_counts_what_its_tail_read() {
    let topic = mixed_topic();
    let adapters = paced_on(&topic, config("test").kafka.fetch_wait).0;
    let (app, running) = ready_with(adapters, &config_with_catalog()).await;

    let scrape = send(&app, get("/metrics")).await;
    shut_down(running).await;

    assert_eq!(scrape.status, StatusCode::OK);
    let body = scrape.body;
    let value = |series: &str| sample(&body, series);
    assert_eq!(
        value("notification_events_in_total{event_type=\"user.created\"}").as_deref(),
        Some("1")
    );
    assert_eq!(
        value("notification_events_in_total{event_type=\"(other)\"}").as_deref(),
        Some("1"),
        "a type outside the catalog is one series"
    );
    assert!(!body.contains("order.paid"), "{body}");
    assert_eq!(
        value("notification_records_rejected_total{reason=\"shape\"}").as_deref(),
        Some("1")
    );
    assert_eq!(
        value("notification_records_rejected_total{reason=\"missing_value\"}").as_deref(),
        Some("1")
    );
    assert_eq!(
        value("notification_records_rejected_total{reason=\"invalid_id\"}").as_deref(),
        Some("0")
    );
    assert_eq!(
        value("notification_retention_losses_total").as_deref(),
        Some("0")
    );
    assert_eq!(
        value("notification_event_stream_ready").as_deref(),
        Some("1")
    );
    assert_eq!(value("notification_broker_reachable").as_deref(), Some("1"));
    assert_eq!(
        value("notification_subscribers_limit").as_deref(),
        Some("100000")
    );
    assert_eq!(value("notification_tail_lag_offsets").as_deref(), Some("0"));
    assert_eq!(value("notification_tail_lag_seconds").as_deref(), Some("0"));
    assert_eq!(
        value("notification_replays_capped_total").as_deref(),
        Some("0")
    );
    assert_eq!(
        value(&format!(
            "notification_build_info{{version=\"{}\"}}",
            env!("CARGO_PKG_VERSION")
        ))
        .as_deref(),
        Some("1")
    );
}

#[tokio::test(start_paused = true)]
async fn the_route_answers_the_text_format_without_a_cache() {
    let app = app(adapters());

    let scrape = send(&app, get("/metrics")).await;

    assert_eq!(scrape.status, StatusCode::OK);
    assert_eq!(
        scrape.headers[header::CONTENT_TYPE],
        "text/plain; version=0.0.4; charset=utf-8"
    );
    assert_eq!(scrape.headers[header::CACHE_CONTROL], "no-store");
}

#[tokio::test(start_paused = true)]
async fn a_node_whose_tail_never_ran_is_not_ready_and_reports_no_lag() {
    let app = app(adapters());

    let body = send(&app, get("/metrics")).await.body;

    assert_eq!(
        sample(&body, "notification_event_stream_ready").as_deref(),
        Some("0")
    );
    assert_eq!(
        sample(&body, "notification_broker_reachable").as_deref(),
        Some("0")
    );
    assert_eq!(sample(&body, "notification_tail_lag_offsets"), None);
    assert_eq!(sample(&body, "notification_tail_lag_seconds"), None);
}

#[tokio::test(start_paused = true)]
async fn a_subscriber_is_counted_by_transport_while_it_is_connected() {
    let (app, running) = ready(paced()).await;
    let series = "notification_subscribers{transport=\"sse\"}";

    let before = sample(&send(&app, get("/metrics")).await.body, series);
    let response = open(&app, stream("")).await;
    let during = sample(&send(&app, get("/metrics")).await.body, series);
    drop(response);
    settle().await;
    let after = sample(&send(&app, get("/metrics")).await.body, series);
    shut_down(running).await;

    assert_eq!(before.as_deref(), Some("0"));
    assert_eq!(during.as_deref(), Some("1"));
    assert_eq!(after.as_deref(), Some("0"));
}

#[tokio::test(start_paused = true)]
async fn the_age_of_the_tail_grows_with_the_clock_and_never_goes_below_zero() {
    let clock = SettableClock::at(start_time());
    let probe = ScriptedTopicProbe::new();
    probe.push_partition_count(Ok(Some(1)));
    probe.push_watermarks(Ok(marks(0, 0)));
    let tail = ScriptedTopicTail::new();
    tail.push_seek(Ok(()));
    tail.push_fetch(Ok(Batch {
        records: Vec::new(),
        next: Cursor::START,
    }));
    let (app, running) = ready(scripted(&probe, &tail, &clock)).await;
    let seconds = |body: &str| sample(body, "notification_tail_lag_seconds");

    clock.set(start_time().checked_add(Duration::from_secs(7)).unwrap());
    let later = seconds(&send(&app, get("/metrics")).await.body);
    clock.set(start_time().checked_sub(Duration::from_secs(5)).unwrap());
    let stepped_back = seconds(&send(&app, get("/metrics")).await.body);
    shut_down(running).await;

    assert_eq!(later.as_deref(), Some("7"));
    assert_eq!(stepped_back.as_deref(), Some("0"));
}

#[tokio::test(start_paused = true)]
async fn a_node_whose_tail_is_stale_reports_itself_unready_with_the_growing_age() {
    let clock = SettableClock::at(start_time());
    let probe = ScriptedTopicProbe::new();
    probe.push_partition_count(Ok(Some(1)));
    probe.push_watermarks(Ok(marks(0, 0)));
    let tail = ScriptedTopicTail::new();
    tail.push_seek(Ok(()));
    tail.push_fetch(Ok(Batch {
        records: Vec::new(),
        next: Cursor::START,
    }));
    let stale_after = config("test").streams.stale_after;
    let (app, running) = ready(scripted(&probe, &tail, &clock)).await;
    let ready_gauge = |body: &str| sample(body, "notification_event_stream_ready");

    let fresh = ready_gauge(&send(&app, get("/metrics")).await.body);
    clock.set(
        start_time()
            .checked_add(stale_after)
            .and_then(|time| time.checked_add(Duration::from_secs(1)))
            .unwrap(),
    );
    let stale = send(&app, get("/metrics")).await.body;
    shut_down(running).await;

    assert_eq!(fresh.as_deref(), Some("1"));
    assert_eq!(ready_gauge(&stale).as_deref(), Some("0"));
    assert_eq!(
        sample(&stale, "notification_tail_lag_seconds").as_deref(),
        Some("11")
    );
}

#[tokio::test(start_paused = true)]
async fn a_node_that_is_shutting_down_is_not_ready() {
    let (app, running) = ready(paced()).await;

    shut_down(running).await;
    let body = send(&app, get("/metrics")).await.body;

    assert_eq!(
        sample(&body, "notification_event_stream_ready").as_deref(),
        Some("0")
    );
}

#[tokio::test(start_paused = true)]
async fn failed_reads_of_the_topic_are_counted_by_operation() {
    let clock = SettableClock::at(start_time());
    let probe = ScriptedTopicProbe::new();
    probe.push_partition_count(Ok(Some(1)));
    probe.push_watermarks(Ok(marks(0, 0)));
    probe.push_watermarks(Err(unavailable()));
    let tail = ScriptedTopicTail::new();
    tail.push_seek(Ok(()));
    tail.push_fetch(Ok(Batch {
        records: Vec::new(),
        next: Cursor::START,
    }));
    let (app, running) = ready(scripted(&probe, &tail, &clock)).await;
    wait_until(|| tail.calls().len() == 3).await;

    let body = send(&app, get("/metrics")).await.body;
    shut_down(running).await;

    assert_eq!(
        sample(
            &body,
            "notification_kafka_read_errors_total{operation=\"watermarks\"}"
        )
        .as_deref(),
        Some("1")
    );
    assert_eq!(
        sample(
            &body,
            "notification_kafka_read_errors_total{operation=\"fetch\"}"
        )
        .as_deref(),
        Some("0")
    );
}

#[test]
fn the_delivery_spans_link_to_the_producer_only_with_a_trace_export() {
    use crate::config::TracingConfig;

    let without = format!("{:?}", super::super::trace_link(&config("test")));
    let mut exporting = config("test");
    exporting.tracing = Some(TracingConfig {
        endpoint: "http://collector:4318".to_owned(),
        sample_ratio: 1.0,
    });
    let with = format!("{:?}", super::super::trace_link(&exporting));

    assert_eq!(without, "NoTraceLink");
    assert_eq!(with, "OtelTraceLink");
}

const RULES: &str = include_str!("../../../../../deploy/observability/prometheusrule.yaml");
const DASHBOARD: &str = include_str!("../../../../../deploy/observability/grafana-dashboard.json");
const SERVICE_MONITOR: &str =
    include_str!("../../../../../deploy/observability/servicemonitor.yaml");
const RUNBOOK: &str = include_str!("../../../../../docs/operations.md");

/// Every family a scrape serves and the series names its samples carry.
fn exposed(body: &str) -> (Vec<String>, Vec<String>) {
    let mut families = Vec::new();
    let mut series = Vec::new();
    for line in body.lines() {
        let Some(rest) = line.strip_prefix("# TYPE ") else {
            continue;
        };
        let (name, kind) = rest.split_once(' ').unwrap();
        families.push(name.to_owned());
        if kind == "histogram" {
            series.extend(["_bucket", "_sum", "_count"].map(|suffix| format!("{name}{suffix}")));
        } else {
            series.push(name.to_owned());
        }
    }
    (families, series)
}

/// The series names a text refers to: every word that starts with `notification_`.
fn referenced(text: &str) -> Vec<String> {
    let mut names: Vec<String> = text
        .split(|character: char| !(character.is_ascii_lowercase() || character == '_'))
        .filter(|word| word.starts_with("notification_"))
        .map(str::to_owned)
        .collect();
    names.sort();
    names.dedup();
    names
}

#[tokio::test(start_paused = true)]
async fn the_alerts_and_the_dashboard_name_only_series_the_route_serves() {
    let (app, running) = history_node().await;
    let body = send(&app, get("/metrics")).await.body;
    shut_down(running).await;
    let (_families, series) = exposed(&body);

    for (file, text) in [("rules", RULES), ("dashboard", DASHBOARD)] {
        let names = referenced(text);
        assert!(!names.is_empty(), "{file} names no series");
        for name in names {
            assert!(
                series.contains(&name),
                "{file} names {name}, which /metrics does not serve"
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn every_family_the_route_serves_is_in_the_table_of_the_runbook() {
    let (app, running) = history_node().await;
    let body = send(&app, get("/metrics")).await.body;
    shut_down(running).await;
    let (families, _series) = exposed(&body);

    assert!(families.len() >= 26, "{families:?}");
    for family in families {
        assert!(
            RUNBOOK.contains(&format!("| `{family}` |")),
            "the table of docs/operations.md has no row for {family}"
        );
    }
}

#[test]
fn the_dashboard_is_a_grafana_dashboard_of_panels_with_queries_and_unique_ids() {
    let dashboard: Value = serde_json::from_str(DASHBOARD).unwrap();

    assert_eq!(dashboard["uid"], "notification-service");
    let panels = dashboard["panels"].as_array().unwrap();
    let mut ids: Vec<u64> = panels
        .iter()
        .map(|panel| panel["id"].as_u64().unwrap())
        .collect();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), panels.len(), "panel ids repeat");
    for panel in panels.iter().filter(|panel| panel["type"] != "row") {
        let targets = panel["targets"].as_array().unwrap();
        assert!(!targets.is_empty(), "{}", panel["title"]);
        for target in targets {
            assert!(
                target["expr"].as_str().is_some_and(|expr| !expr.is_empty()),
                "{}",
                panel["title"]
            );
        }
    }
}

#[test]
fn the_dashboard_and_the_rules_use_no_label_a_client_chooses() {
    for forbidden in ["userId", "projectId", "types=", "user_id", "project_id"] {
        assert!(!RULES.contains(forbidden), "rules: {forbidden}");
        assert!(!DASHBOARD.contains(forbidden), "dashboard: {forbidden}");
    }
}

#[test]
fn the_example_scrape_reads_the_metrics_route_often_enough_for_the_alerts() {
    assert!(SERVICE_MONITOR.contains("path: /metrics"));
    assert!(SERVICE_MONITOR.contains("interval: 15s"));
}

#[test]
fn every_alert_has_a_severity_and_the_three_annotations() {
    let alerts = RULES.matches("- alert: ").count();

    assert_eq!(alerts, 10);
    assert_eq!(RULES.matches("severity: ").count(), alerts);
    assert_eq!(RULES.matches("summary: ").count(), alerts);
    assert_eq!(RULES.matches("description: ").count(), alerts);
    assert_eq!(RULES.matches("runbook_url: ").count(), alerts);
}
