//! The operations of an owner on their notifications: list, count, mark one, mark all and delete.

use std::sync::Arc;

use history_domain::{
    HistoryCursor, HistoryError, Notification, NotificationId, NotificationRepository, OwnerId,
    PageSize, UnreadCount,
};

use crate::unread::UnreadNotifier;

/// One page of the history, newest first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotificationPage {
    /// The notifications of the page.
    pub items: Vec<Notification>,
    /// The cursor of the next page: the sequence of the last item when another page exists,
    /// `None` on the last page.
    pub next_cursor: Option<HistoryCursor>,
}

/// Lists the notifications of an owner, a page at a time.
#[derive(Debug, Clone)]
pub struct ListNotifications {
    repository: Arc<dyn NotificationRepository>,
}

impl ListNotifications {
    /// The use case over the store.
    #[must_use]
    pub fn new(repository: Arc<dyn NotificationRepository>) -> Self {
        Self { repository }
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
        let mut rows = self
            .repository
            .list(owner, cursor, limit.get().saturating_add(1))
            .await?
            .items;
        let more = rows.len() > size;
        rows.truncate(size);
        let next_cursor = rows.last().filter(|_last| more).map(|last| last.cursor);
        Ok(NotificationPage {
            items: rows.into_iter().map(|row| row.notification).collect(),
            next_cursor,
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
