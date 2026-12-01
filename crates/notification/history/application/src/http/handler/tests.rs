use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use history_domain::{HistoryState, HistoryStatus};
use http_body_util::BodyExt as _;
use rstest::rstest;
use serde_json::{Value, json};
use tower::ServiceExt as _;

use crate::http::tests::{app, disabled, fixture};

async fn get(app: axum::Router, path: &str) -> (StatusCode, Option<String>, Value) {
    let request = Request::builder().uri(path).body(Body::empty()).unwrap();
    let response = app.oneshot(request).await.unwrap();
    let (parts, body) = response.into_parts();
    let bytes = body.collect().await.unwrap().to_bytes();
    let content_type = parts
        .headers
        .get(header::CONTENT_TYPE)
        .map(|value| value.to_str().unwrap().to_owned());
    (
        parts.status,
        content_type,
        serde_json::from_slice(&bytes).unwrap(),
    )
}

#[rstest]
#[case(HistoryState::Ready, true, true, "ready")]
#[case(HistoryState::Starting, false, false, "starting")]
#[case(HistoryState::Degraded, true, false, "degraded")]
#[tokio::test]
async fn the_status_route_reports_the_state_the_source_gives(
    #[case] state: HistoryState,
    #[case] database_reachable: bool,
    #[case] consumer_running: bool,
    #[case] label: &str,
) {
    let status = HistoryStatus {
        state,
        database_reachable,
        consumer_running,
    };

    let (code, content_type, body) = get(app(fixture(status).api), "/notifications/status").await;

    assert_eq!(code, StatusCode::OK);
    assert_eq!(content_type.as_deref(), Some("application/json"));
    assert_eq!(
        body,
        json!({"state": label, "databaseReachable": database_reachable, "consumerRunning": consumer_running})
    );
}

#[tokio::test]
async fn the_status_route_answers_while_the_history_is_disabled() {
    let (code, _content_type, body) = get(app(disabled()), "/notifications/status").await;

    assert_eq!(code, StatusCode::OK);
    assert_eq!(
        body,
        json!({"state": "degraded", "databaseReachable": false, "consumerRunning": false})
    );
}
