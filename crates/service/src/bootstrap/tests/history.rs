//! The notification history of a node wired by the composition root: its status route, its
//! background work and its production adapters.

use std::sync::Arc;

use history_domain::{HistoryError, SourceRecord};
use test_support::history::{
    FakeNotificationRepository, RecordingHistoryMetrics, RecordingUnreadPublisher,
    ScriptedEventSource,
};

use super::*;
use crate::history::{HistoryAdapters, HistoryHealth, SourceFactory, StatusMetrics};

/// A valid record of `order.paid` for the owner `u1`.
fn paid(number: u32) -> SourceRecord {
    let text = format!(
        r#"{{"id":"00000000-0000-4000-8000-{number:012}","type":"order.paid","occurredAt":"2026-11-14T10:00:00Z","userId":"u1","data":{{}}}}"#
    );
    SourceRecord {
        value: Some(text.into_bytes()),
    }
}

/// The configuration of the tests with the history storing `order.paid`.
fn config_with_history() -> Config {
    let mut args = ServeArgs {
        app_env: Some("test".to_owned()),
        kafka: crate::cli::KafkaArgs {
            bootstrap_servers: Some("localhost:9092".to_owned()),
            ..crate::cli::KafkaArgs::default()
        },
        ..ServeArgs::default()
    };
    args.history.types = Some("order.paid".to_owned());
    Config::from_args(args).unwrap()
}

/// History adapters over the fakes: the source `source` for every consumer start.
fn history_adapters(
    source: &ScriptedEventSource,
    repository: &FakeNotificationRepository,
) -> HistoryAdapters {
    let health = Arc::new(HistoryHealth::enabled());
    let source = source.clone();
    HistoryAdapters {
        repository: Arc::new(repository.clone()),
        publisher: Arc::new(RecordingUnreadPublisher::new()),
        source: SourceFactory::new(move || Box::new(source.clone())),
        metrics: Arc::new(StatusMetrics::new(
            Arc::clone(&health),
            Arc::new(RecordingHistoryMetrics::new()),
        )),
        health,
    }
}

/// Polls the status route of the history until `state` shows, within [`LIMIT`] of paused time.
async fn wait_for_state(app: &Router, state: &str) {
    let needle = format!(r#""state":"{state}""#);
    tokio::time::timeout(LIMIT, async {
        while !send(app, get("/api/notifications/status"))
            .await
            .body
            .contains(&needle)
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the history reaches the state");
}

#[tokio::test(start_paused = true)]
async fn the_status_of_a_node_without_a_database_is_degraded_and_its_health_is_unchanged() {
    let (app, running) = ready(paced()).await;

    let status = send(&app, get("/api/notifications/status")).await;
    let health = send(&app, get("/api/health")).await;
    shut_down(running).await;

    assert_eq!(status.status, StatusCode::OK);
    assert_eq!(
        status.json(),
        serde_json::json!({"state": "degraded", "databaseReachable": false, "consumerRunning": false})
    );
    assert_eq!(health.status, StatusCode::NO_CONTENT);
}

#[tokio::test(start_paused = true)]
async fn the_status_of_a_node_with_a_history_turns_ready_once_it_stored_a_batch() {
    let source = ScriptedEventSource::new();
    source.push_poll(Ok(vec![paid(1)]));
    let repository = FakeNotificationRepository::new();
    let mut adapters = paced();
    adapters.history = Some(history_adapters(&source, &repository));

    let (app, running) = ready_with(adapters, &config_with_history()).await;
    wait_for_state(&app, "ready").await;
    let ready_status = send(&app, get("/api/notifications/status")).await.json();
    shut_down(running).await;
    let stopped_status = send(&app, get("/api/notifications/status")).await.json();

    assert_eq!(repository.row_count(), 1);
    assert_eq!(
        ready_status,
        serde_json::json!({"state": "ready", "databaseReachable": true, "consumerRunning": true})
    );
    assert_eq!(
        stopped_status,
        serde_json::json!({"state": "degraded", "databaseReachable": true, "consumerRunning": false}),
        "the shutdown stops the consumer"
    );
}

#[tokio::test(start_paused = true)]
async fn a_history_whose_consumer_fails_never_fails_the_health_or_stops_the_node() {
    let source = ScriptedEventSource::new();
    source.push_poll(Err(HistoryError::Unavailable));
    let repository = FakeNotificationRepository::new();
    repository.set_unavailable(true);
    let mut adapters = paced();
    adapters.history = Some(history_adapters(&source, &repository));

    let (app, running) = ready_with(adapters, &config_with_history()).await;
    wait_for_state(&app, "degraded").await;
    let health = send(&app, get("/api/health")).await;
    let events = send(&app, get("/api/events/status")).await;
    shut_down(running).await;

    assert_eq!(health.status, StatusCode::NO_CONTENT);
    assert!(
        events.body.contains(r#""state":"ready""#),
        "{}",
        events.body
    );
}

#[tokio::test(start_paused = true)]
async fn the_production_wiring_has_history_adapters_exactly_when_a_database_is_configured() {
    let with = config("test");
    let mut without = config("test");
    without.database = None;

    let enabled = Adapters::connect(&with).await.unwrap();
    let disabled = Adapters::connect(&without).await.unwrap();

    assert!(enabled.history.is_some());
    assert!(disabled.history.is_none());
}

#[tokio::test(start_paused = true)]
async fn a_database_url_that_cannot_be_parsed_stops_the_wiring_with_a_bootstrap_error() {
    let mut broken = config("test");
    broken.database.as_mut().unwrap().url = "not a url".to_owned();

    let error = Adapters::connect(&broken).await.unwrap_err();

    assert!(matches!(error, BootstrapError::Database(_)));
}
