//! The operations of an owner on their notifications: list, count, mark one, mark all and delete.

use std::sync::Arc;

use history_domain::{
    CatchUpMode, CatchUpResult as RequestResult, CatchUpStart, Epoch, HistoryCursor, HistoryError,
    HistoryMetrics, Notification, NotificationId, NotificationRepository, OwnerId, PageSize,
    SyncCursor, UnreadCount,
};

use crate::unread::UnreadNotifier;

/// A notification of a page with its arrival cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageItem {
    /// The notification.
    pub notification: Notification,
    /// The cursor `n1.<epoch>.<key>` of the notification; `None` for one stored without a key.
    pub sync_cursor: Option<SyncCursor>,
}

/// The cursor that opens the next page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NextCursor {
    /// The score cursor of #17, the `cursor` of the list.
    Score(HistoryCursor),
    /// The arrival cursor of a catch-up, the `after` of the next call.
    Arrival(CatchUpStart),
}

/// One page of the history: newest first in list mode, oldest arrival first in catch-up mode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotificationPage {
    /// The notifications of the page.
    pub items: Vec<PageItem>,
    /// The cursor of the next page when another page exists, `None` on the last page.
    pub next_cursor: Option<NextCursor>,
    /// The cursor to store (decision D6): in list mode the newest cursor of the owner, in
    /// catch-up mode the cursor of the last item, of the last item examined on the last page, or
    /// the given one when nothing was examined.
    pub resume_cursor: Option<CatchUpStart>,
    /// Whether a notification that the client has not seen may be gone; always false in list mode.
    pub retention_gap: bool,
}

/// The arrival cursor of the notification with the key `key` in the index of the epoch of `newest`.
pub(crate) fn sync_cursor_of(epoch: Option<Epoch>, key: Option<u64>) -> Option<SyncCursor> {
    SyncCursor::new(epoch?, key?).ok()
}

/// Lists the notifications of an owner, a page at a time.
#[derive(Debug, Clone)]
pub struct ListNotifications {
    repository: Arc<dyn NotificationRepository>,
    metrics: Arc<dyn HistoryMetrics>,
}

impl ListNotifications {
    /// The use case over the store and the metrics.
    #[must_use]
    pub fn new(
        repository: Arc<dyn NotificationRepository>,
        metrics: Arc<dyn HistoryMetrics>,
    ) -> Self {
        Self {
            repository,
            metrics,
        }
    }

    /// The page of at most `limit` notifications of `owner` that follows `cursor` (the first page
    /// without one). The store is asked for one more than `limit`: a surplus row says that another
    /// page exists, and the cursor of the last item of this page opens it.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when the store cannot be reached.
    pub async fn run(
        &self,
        owner: &OwnerId,
        cursor: Option<HistoryCursor>,
        limit: PageSize,
    ) -> Result<NotificationPage, HistoryError> {
        let size = usize::try_from(limit.get()).unwrap_or(usize::MAX);
        let listing = self
            .repository
            .list(owner, cursor, limit.get().saturating_add(1))
            .await?;
        let epoch = listing.newest.map(SyncCursor::epoch);
        let mut rows = listing.items;
        let more = rows.len() > size;
        rows.truncate(size);
        let next_cursor = rows
            .last()
            .filter(|_last| more)
            .map(|last| NextCursor::Score(last.cursor));
        self.metrics
            .catch_up_request(CatchUpMode::List, RequestResult::Ok);
        Ok(NotificationPage {
            items: rows
                .into_iter()
                .map(|row| PageItem {
                    sync_cursor: sync_cursor_of(epoch, row.notification.event_id),
                    notification: row.notification,
                })
                .collect(),
            next_cursor,
            resume_cursor: listing.newest.map(CatchUpStart::After),
            retention_gap: false,
        })
    }
}

/// Counts the unread notifications of an owner.
#[derive(Debug, Clone)]
pub struct UnreadCountQuery {
    repository: Arc<dyn NotificationRepository>,
}

impl UnreadCountQuery {
    /// The query over the store.
    #[must_use]
    pub fn new(repository: Arc<dyn NotificationRepository>) -> Self {
        Self { repository }
    }

    /// The exact count of the unread, not deleted notifications of `owner`.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when the store cannot be reached.
    pub async fn run(&self, owner: &OwnerId) -> Result<UnreadCount, HistoryError> {
        self.repository.unread_count(owner).await
    }
}

/// Marks one notification of an owner read.
#[derive(Debug, Clone)]
pub struct MarkRead {
    repository: Arc<dyn NotificationRepository>,
    notifier: UnreadNotifier,
}

impl MarkRead {
    /// The use case over the store and the notifier.
    #[must_use]
    pub fn new(repository: Arc<dyn NotificationRepository>, notifier: UnreadNotifier) -> Self {
        Self {
            repository,
            notifier,
        }
    }

    /// Marks the notification read; marking one that is read already succeeds. Afterwards the
    /// owner is told the new unread count, and a failure of that never changes the result.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::NotFound`] when no row matched: the notification does not exist,
    /// is another owner's or is deleted, and the three are not told apart. Returns
    /// [`HistoryError::Unavailable`] when the store cannot be reached.
    pub async fn run(&self, owner: &OwnerId, id: NotificationId) -> Result<(), HistoryError> {
        match self.repository.mark_read(owner, id).await? {
            0 => Err(HistoryError::NotFound),
            _matched => {
                self.notifier.notify(owner).await;
                Ok(())
            }
        }
    }
}

/// Marks every notification of an owner read.
#[derive(Debug, Clone)]
pub struct MarkAllRead {
    repository: Arc<dyn NotificationRepository>,
    notifier: UnreadNotifier,
}

impl MarkAllRead {
    /// The use case over the store and the notifier.
    #[must_use]
    pub fn new(repository: Arc<dyn NotificationRepository>, notifier: UnreadNotifier) -> Self {
        Self {
            repository,
            notifier,
        }
    }

    /// Marks every unread notification of `owner` read and tells the owner the new count.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when the store cannot be reached.
    pub async fn run(&self, owner: &OwnerId) -> Result<(), HistoryError> {
        self.repository.mark_all_read(owner).await?;
        self.notifier.notify(owner).await;
        Ok(())
    }
}

/// Deletes one notification of an owner.
#[derive(Debug, Clone)]
pub struct DeleteNotification {
    repository: Arc<dyn NotificationRepository>,
    notifier: UnreadNotifier,
}

impl DeleteNotification {
    /// The use case over the store and the notifier.
    #[must_use]
    pub fn new(repository: Arc<dyn NotificationRepository>, notifier: UnreadNotifier) -> Self {
        Self {
            repository,
            notifier,
        }
    }

    /// Deletes the notification and tells the owner the new unread count.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::NotFound`] when no row matched, as for [`MarkRead::run`], and
    /// [`HistoryError::Unavailable`] when the store cannot be reached.
    pub async fn run(&self, owner: &OwnerId, id: NotificationId) -> Result<(), HistoryError> {
        match self.repository.delete(owner, id).await? {
            0 => Err(HistoryError::NotFound),
            _matched => {
                self.notifier.notify(owner).await;
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests;
