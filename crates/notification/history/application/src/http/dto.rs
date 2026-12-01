//! Wire shapes of the history: the status of the history on the answering instance.

use history_domain::HistoryStatus;
use serde::Serialize;
use utoipa::ToSchema;

/// The status of the notification history on the answering instance. It holds no owner data.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
#[schema(as = NotificationHistoryStatus)]
pub struct HistoryStatusResponse {
    /// `ready`: the database answers and the consumer runs. `starting`: the history started and
    /// has not yet used the database. `degraded`: the history is disabled, or the database or the
    /// consumer is down.
    #[schema(example = "ready")]
    pub state: String,
    /// Whether the last use of the database succeeded.
    pub database_reachable: bool,
    /// Whether the consumer of the history is running.
    pub consumer_running: bool,
}

impl From<HistoryStatus> for HistoryStatusResponse {
    fn from(status: HistoryStatus) -> Self {
        Self {
            state: status.state.label().to_owned(),
            database_reachable: status.database_reachable,
            consumer_running: status.consumer_running,
        }
    }
}

#[cfg(test)]
mod tests;
