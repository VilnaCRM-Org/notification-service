//! REST adapter of the history: the state its handlers read and the router that registers them.

pub mod dto;
pub mod handler;

use std::sync::Arc;

use axum::extract::FromRef;
use history_domain::{HistoryError, HistoryMetrics, HistoryStatusSource, NotificationRepository};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::catch_up::CatchUpNotifications;
use crate::error::HistoryFailure;
use crate::owner::{
    DeleteNotification, ListNotifications, MarkAllRead, MarkRead, UnreadCountQuery,
};
use crate::state::NotificationStateQuery;
use crate::unread::UnreadNotifier;

/// The use cases of the owner operations, built over one store and one notifier.
#[derive(Debug, Clone)]
pub struct HistoryOperations {
    /// Lists a page of the history.
    pub list: ListNotifications,
    /// Reads the notifications after a cursor or since a time.
    pub catch_up: CatchUpNotifications,
    /// Counts the unread notifications.
    pub unread: UnreadCountQuery,
    /// Reads the state digest.
    pub state: NotificationStateQuery,
    /// Marks one notification read.
    pub mark_read: MarkRead,
    /// Marks every notification read.
    pub mark_all_read: MarkAllRead,
    /// Deletes one notification.
    pub delete: DeleteNotification,
}

impl HistoryOperations {
    /// The use cases over `repository`; the three that change the store tell `notifier` and the two
    /// that list count their requests with `metrics`.
    #[must_use]
    pub fn new(
        repository: &Arc<dyn NotificationRepository>,
        notifier: &UnreadNotifier,
        metrics: &Arc<dyn HistoryMetrics>,
    ) -> Self {
        Self {
            list: ListNotifications::new(Arc::clone(repository), Arc::clone(metrics)),
            catch_up: CatchUpNotifications::new(Arc::clone(repository), Arc::clone(metrics)),
            unread: UnreadCountQuery::new(Arc::clone(repository)),
            state: NotificationStateQuery::new(Arc::clone(repository)),
            mark_read: MarkRead::new(Arc::clone(repository), notifier.clone()),
            mark_all_read: MarkAllRead::new(Arc::clone(repository), notifier.clone()),
            delete: DeleteNotification::new(Arc::clone(repository), notifier.clone()),
        }
    }
}

/// What the handlers of the history need: the owner operations, absent while the history is
/// disabled (`VALKEY_URLS` unset), and the status source.
#[derive(Debug, Clone)]
pub struct HistoryApi {
    /// The owner operations; `None` while the history is disabled.
    pub operations: Option<HistoryOperations>,
    /// Reports the readiness of the history, without owner data.
    pub status: Arc<dyn HistoryStatusSource>,
}

impl HistoryApi {
    /// The owner operations.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`], the 503 problem, while the history is disabled.
    pub fn operations(&self) -> Result<&HistoryOperations, HistoryFailure> {
        self.operations
            .as_ref()
            .ok_or(HistoryFailure(HistoryError::Unavailable))
    }
}

/// The routes of the history, to be nested under `/api`.
///
/// Every route is registered through `routes!`, so it is an operation of the `OpenAPI` document.
/// The static paths `status`, `unread-count` and `mark-all-read` take precedence over `{id}`.
pub fn router<S>() -> OpenApiRouter<S>
where
    S: Clone + Send + Sync + 'static,
    HistoryApi: FromRef<S>,
{
    OpenApiRouter::new()
        .routes(routes!(handler::list_notifications))
        .routes(routes!(handler::unread_count))
        .routes(routes!(handler::notification_state))
        .routes(routes!(handler::history_status))
        .routes(routes!(handler::mark_all_notifications_read))
        .routes(routes!(handler::mark_notification_read))
        .routes(routes!(handler::delete_notification))
}

#[cfg(test)]
pub(crate) mod tests;
