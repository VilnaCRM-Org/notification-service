//! REST handlers of the history.

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use shared_application::http::Problem;

use super::HistoryApi;
use super::dto::HistoryStatusResponse;

/// Retrieves the status of the notification history on the answering instance.
#[utoipa::path(
    get,
    path = "/notifications/status",
    operation_id = "api_notifications_status_get",
    tag = "Notification",
    summary = "Retrieves the notification history status.",
    description = "Returns whether the history is ready on the answering instance, whether its database answered the last call and whether its consumer runs. It holds no owner data and answers while the database is down or when the history is disabled; `GET /api/health` does not depend on it.",
    responses(
        (status = 200, description = "NotificationHistoryStatus resource", body = HistoryStatusResponse,
            example = json!({"state": "ready", "databaseReachable": true, "consumerRunning": true})),
        (status = "default", description = "Problem response.", body = Problem, content_type = "application/problem+json",
            example = json!(Problem::new(StatusCode::INTERNAL_SERVER_ERROR))),
    )
)]
pub async fn history_status(State(api): State<HistoryApi>) -> Json<HistoryStatusResponse> {
    Json(api.status.status().into())
}

#[cfg(test)]
mod tests;
