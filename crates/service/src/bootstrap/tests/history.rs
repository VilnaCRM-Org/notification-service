//! The notification history of a node wired by the composition root: its status route, its
//! background work and its production adapters.

use std::sync::Arc;

use history_domain::SourceRecord;
use history_infrastructure::PrometheusHistoryMetrics;
use test_support::history::{
    FakeNotificationRepository, RecordingHistoryMetrics, RecordingUnreadPublisher,
    ScriptedEventSource,
};

use super::*;
use crate::history::{HistoryAdapters, HistoryHealth, SourceFactory, StatusMetrics};

/// A valid record of `order.paid` for the owner `u1`.
fn paid(number: u32) -> SourceRecord {
    let text = format!(
        r#"{{"id":"00000000-0000-4000-8000-{number:012}","type":"order.paid","occurredAt":"1970-01-01T00:00:00Z","userId":"u1","data":{{}}}}"#
    );
    SourceRecord {
        value: Some(text.into_bytes()),
        offset: u64::from(number),
    }
}

/// The configuration of the tests with the history storing `order.paid`.
pub(super) fn config_with_history() -> Config {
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
        progress: Arc::new(test_support::history::FakeHistoryProgress::new()),
        source: SourceFactory::new(move || Box::new(source.clone())),
        metrics: Arc::new(StatusMetrics::new(
            Arc::clone(&health),
            Arc::new(RecordingHistoryMetrics::new()),
        )),
        registry: Arc::new(PrometheusHistoryMetrics::new()),
        health,
        store_timeout: Duration::from_secs(7),
        probe: None,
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
    source.push_poll(Ok(vec![paid(1)]));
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
async fn the_production_wiring_has_history_adapters_exactly_when_valkey_urls_are_configured() {
    let with = config("test");
    let mut without = config("test");
    without.valkey = None;

    let enabled = Adapters::connect(&with).await.unwrap();
    let disabled = Adapters::connect(&without).await.unwrap();

    assert!(enabled.history.is_some());
    assert!(disabled.history.is_none());
}

#[tokio::test(start_paused = true)]
async fn valkey_seeds_that_cannot_be_used_stop_the_wiring_with_a_bootstrap_error() {
    let mut broken = config("test");
    broken.valkey.as_mut().unwrap().urls = vec!["not a url".to_owned()];

    let error = Adapters::connect(&broken).await.unwrap_err();

    assert!(matches!(error, BootstrapError::Valkey(_)));
}

/// The unread count of owner `u1` as the router's GraphQL answers it.
async fn graphql_unread(app: &Router) -> Value {
    send(app, graphql(r#"{ unreadNotificationCount(userId: "u1") }"#))
        .await
        .json()
}

/// A history over the fakes with two unread notifications of `u1`, and the router that serves it
/// with the background work not running.
fn router_with_two_unread() -> (Router, FakeNotificationRepository, RecordingUnreadPublisher) {
    let repository = FakeNotificationRepository::new();
    let publisher = RecordingUnreadPublisher::new();
    for number in [1_u32, 2] {
        let record = paid(number);
        let text = String::from_utf8(record.value.unwrap()).unwrap();
        let envelope: Value = serde_json::from_str(&text).unwrap();
        repository.seed(history_domain::Notification {
            id: history_domain::NotificationId::parse(envelope["id"].as_str().unwrap()).unwrap(),
            owner: history_domain::OwnerId::new("u1".to_owned()).unwrap(),
            type_code: history_domain::TypeCode::new("order.paid".to_owned()).unwrap(),
            occurred_at: history_domain::OccurredAt::parse("2026-11-14T10:00:00Z".to_owned())
                .unwrap(),
            parameters: history_domain::Parameters::default(),
            read: false,
            event_id: None,
            project_id: None,
        });
    }
    let health = Arc::new(HistoryHealth::enabled());
    let mut adapters = adapters();
    adapters.history = Some(HistoryAdapters {
        repository: Arc::new(repository.clone()),
        publisher: Arc::new(publisher.clone()),
        progress: Arc::new(test_support::history::FakeHistoryProgress::new()),
        source: SourceFactory::new(|| Box::new(ScriptedEventSource::new())),
        metrics: Arc::new(StatusMetrics::new(
            Arc::clone(&health),
            Arc::new(RecordingHistoryMetrics::new()),
        )),
        registry: Arc::new(PrometheusHistoryMetrics::new()),
        health,
        store_timeout: Duration::from_secs(7),
        probe: None,
    });
    (
        router(adapters, &config_with_history()).unwrap(),
        repository,
        publisher,
    )
}

#[tokio::test]
async fn the_json_transport_runs_the_queries_and_the_mutations_of_the_history() {
    let (app, repository, publisher) = router_with_two_unread();

    let page = send(
        &app,
        graphql(
            r#"{ notifications(userId: "u1") { items { id type occurredAt read parameters } nextCursor } }"#,
        ),
    )
    .await;
    let before = graphql_unread(&app).await;
    let marked = send(
        &app,
        graphql(r#"mutation { markAllNotificationsRead(userId: "u1") }"#),
    )
    .await;
    let after = graphql_unread(&app).await;

    assert_eq!(page.status, StatusCode::OK);
    assert_eq!(
        page.json()["data"]["notifications"]["items"]
            .as_array()
            .unwrap()
            .len(),
        2,
        "{}",
        page.body
    );
    assert!(page.json().get("errors").is_none(), "{}", page.body);
    assert_eq!(before["data"]["unreadNotificationCount"], 2);
    assert_eq!(
        marked.json(),
        serde_json::json!({"data": {"markAllNotificationsRead": true}})
    );
    assert_eq!(after["data"]["unreadNotificationCount"], 0);
    assert!(repository.notifications().iter().all(|n| n.read));
    assert_eq!(publisher.published(), vec![("u1".to_owned(), 0)]);
}

fn event_stream_post(query: &str) -> Request<Body> {
    Request::post("/api/graphql")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, "text/event-stream")
        .body(Body::from(
            serde_json::json!({ "query": query }).to_string(),
        ))
        .unwrap()
}

fn event_stream_get(query: &str) -> Request<Body> {
    let encoded: String = query
        .bytes()
        .map(|byte| {
            if byte.is_ascii_alphanumeric() {
                char::from(byte).to_string()
            } else {
                format!("%{byte:02X}")
            }
        })
        .collect();
    Request::get(format!("/api/graphql?query={encoded}"))
        .header(header::ACCEPT, "text/event-stream")
        .body(Body::empty())
        .unwrap()
}

#[tokio::test]
async fn a_mutation_that_asks_for_an_event_stream_is_refused_as_before_the_root_existed() {
    let (app, repository, publisher) = router_with_two_unread();
    let document = r#"mutation { markAllNotificationsRead(userId: "u1") }"#;

    let posted = send(&app, event_stream_post(document)).await;
    let fetched = send(&app, event_stream_get(document)).await;
    let counted = graphql_unread(&app).await;

    for answer in [&posted, &fetched] {
        assert_eq!(answer.status, StatusCode::OK);
        assert!(
            answer
                .headers
                .get(header::CONTENT_TYPE)
                .is_some_and(|value| value == "text/event-stream"),
            "{:?}",
            answer.headers
        );
        assert!(
            answer
                .body
                .contains(r#""message":"Schema is not configured for mutations.""#),
            "{}",
            answer.body
        );
        assert!(
            answer.body.contains(r#"{"data":null,"errors":["#),
            "{}",
            answer.body
        );
    }
    assert_eq!(counted["data"]["unreadNotificationCount"], 2);
    assert!(repository.notifications().iter().all(|n| !n.read));
    assert_eq!(publisher.published(), Vec::<(String, u64)>::new());
}

#[tokio::test]
async fn a_query_that_asks_for_an_event_stream_runs_and_a_disabled_history_is_unavailable() {
    let (app, _repository, _publisher) = router_with_two_unread();
    let disabled = router(adapters(), &config_with_history()).unwrap();
    let document = r#"{ unreadNotificationCount(userId: "u1") }"#;

    let enabled = send(&app, event_stream_post(document)).await;
    let refused = send(&app, graphql(document)).await;
    let refused_mutation = send(
        &disabled,
        graphql(r#"mutation { markAllNotificationsRead(userId: "u1") }"#),
    )
    .await;

    assert!(
        enabled
            .body
            .contains(r#"{"data":{"unreadNotificationCount":2}}"#),
        "{}",
        enabled.body
    );
    assert_eq!(refused.json()["data"]["unreadNotificationCount"], 2);
    let error = &refused_mutation.json()["errors"][0];
    assert_eq!(error["extensions"]["code"], "SERVICE_UNAVAILABLE");
    assert_eq!(error["message"], "The notification history is unavailable.");
}

/// The sample of `series` in an exposition, as written after the series name.
fn scraped(body: &str, series: &str) -> Option<String> {
    body.lines().find_map(|line| {
        line.strip_prefix(series)
            .and_then(|rest| rest.strip_prefix(' '))
            .map(str::to_owned)
    })
}

/// History adapters whose metrics are the Prometheus registry that the scrape renders.
pub(super) fn exporting_adapters(source: &ScriptedEventSource) -> HistoryAdapters {
    let health = Arc::new(HistoryHealth::enabled());
    let registry = Arc::new(PrometheusHistoryMetrics::new());
    let source = source.clone();
    HistoryAdapters {
        repository: Arc::new(FakeNotificationRepository::new()),
        publisher: Arc::new(RecordingUnreadPublisher::new()),
        progress: Arc::new(test_support::history::FakeHistoryProgress::new()),
        source: SourceFactory::new(move || Box::new(source.clone())),
        metrics: Arc::new(StatusMetrics::new(
            Arc::clone(&health),
            Arc::<PrometheusHistoryMetrics>::clone(&registry),
        )),
        registry,
        health,
        store_timeout: Duration::from_secs(7),
        probe: None,
    }
}

#[tokio::test(start_paused = true)]
async fn the_scrape_of_a_node_with_a_history_exports_its_series_and_no_owner_or_type() {
    let source = ScriptedEventSource::new();
    source.push_poll(Ok(vec![paid(1), paid(1)]));
    let mut adapters = paced();
    adapters.history = Some(exporting_adapters(&source));

    let (app, running) = ready_with(adapters, &config_with_history()).await;
    wait_for_state(&app, "ready").await;
    let body = send(&app, get("/metrics")).await.body;
    shut_down(running).await;

    assert_eq!(
        scraped(&body, "notification_history_stored_total").as_deref(),
        Some("1")
    );
    assert_eq!(
        scraped(
            &body,
            "notification_history_skipped_total{reason=\"duplicate\"}"
        )
        .as_deref(),
        Some("1")
    );
    assert_eq!(
        scraped(&body, "notification_history_database_up").as_deref(),
        Some("1")
    );
    assert_eq!(
        scraped(&body, "notification_history_consumer_running").as_deref(),
        Some("1")
    );
    assert_eq!(
        scraped(&body, "notification_history_restarts_total").as_deref(),
        Some("0")
    );
    let history: Vec<_> = body
        .lines()
        .filter(|line| line.contains("notification_history_"))
        .collect();
    assert!(
        history
            .iter()
            .all(|line| !line.contains("u1") && !line.contains("order.paid"))
    );
}

#[tokio::test(start_paused = true)]
async fn the_scrape_of_a_node_without_a_database_exports_no_history_series() {
    let (app, running) = ready(paced()).await;

    let body = send(&app, get("/metrics")).await.body;
    shut_down(running).await;

    assert!(!body.contains("notification_history_"), "{body}");
}
