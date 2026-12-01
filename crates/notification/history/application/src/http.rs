//! REST adapter of the history: the state its handlers read and the router that registers them.

pub mod dto;
pub mod handler;

use std::sync::Arc;

use axum::extract::FromRef;
use history_domain::{HistoryError, HistoryStatusSource, NotificationRepository};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::error::HistoryFailure;
use crate::owner::{
    DeleteNotification, ListNotifications, MarkAllRead, MarkRead, UnreadCountQuery,
};
use crate::unread::UnreadNotifier;

/// The use cases of the owner operations, built over one store and one notifier.
#[derive(Debug, Clone)]
pub struct HistoryOperations {
    /// Lists a page of the history.
    pub list: ListNotifications,
    /// Counts the unread notifications.
    pub unread: UnreadCountQuery,
    /// Marks one notification read.
    pub mark_read: MarkRead,
    /// Marks every notification read.
    pub mark_all_read: MarkAllRead,
    /// Deletes one notification.
    pub delete: DeleteNotification,
}

impl HistoryOperations {
    /// The five use cases over `repository`; the three that change the store tell `notifier`.
    #[must_use]
    pub fn new(repository: &Arc<dyn NotificationRepository>, notifier: &UnreadNotifier) -> Self {
        Self {
            list: ListNotifications::new(Arc::clone(repository)),
            unread: UnreadCountQuery::new(Arc::clone(repository)),
            mark_read: MarkRead::new(Arc::clone(repository), notifier.clone()),
            mark_all_read: MarkAllRead::new(Arc::clone(repository), notifier.clone()),
            delete: DeleteNotification::new(Arc::clone(repository), notifier.clone()),
        }
    }
}

/// What the handlers of the history need: the owner operations, absent while the history is
/// disabled (`DATABASE_URL` unset), and the status source.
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
        .routes(routes!(handler::history_status))
        .routes(routes!(handler::mark_all_notifications_read))
        .routes(routes!(handler::mark_notification_read))
        .routes(routes!(handler::delete_notification))
}

#[cfg(test)]
pub(crate) mod tests;
