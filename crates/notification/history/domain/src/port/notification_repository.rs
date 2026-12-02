//! The port of the store of notifications.
//!
//! Rules every adapter keeps:
//!
//! 1. Every operation of an owner reads and changes the rows of that owner only; a notification of
//!    another owner is as absent as one that does not exist.
//! 2. A deleted notification is a tombstone: it stays in the store, with no parameters, until it
//!    expires, so that a replayed event does not bring it back. It is absent for every read and
//!    for [`mark_read`](NotificationRepository::mark_read) and
//!    [`delete`](NotificationRepository::delete).
//! 3. A call never waits without bound: it returns or fails with
//!    [`HistoryError::Unavailable`] within the time limit of the adapter. Nothing else fails.
//! 4. The trait is dyn-compatible and used as `Arc<dyn NotificationRepository>`.

use std::fmt::Debug;
use std::time::SystemTime;

use async_trait::async_trait;

use crate::error::HistoryError;
use crate::notification::{Notification, StoredNotification};
use crate::value_object::history_cursor::HistoryCursor;
use crate::value_object::notification_id::NotificationId;
use crate::value_object::owner_id::OwnerId;
use crate::value_object::unread_count::UnreadCount;

/// What became of one notification of a stored batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreOutcome {
    /// A new row was made.
    Stored,
    /// The owner has a row, or a tombstone, with this id; nothing changed.
    Duplicate,
    /// The event occurred before the oldest time the store keeps; no row was made.
    Expired,
    /// The store refused the notification as data (a value it cannot hold); no row was made and
    /// the rest of the batch was stored.
    Rejected,
}

/// The store of notifications.
#[async_trait]
pub trait NotificationRepository: Debug + Send + Sync {
    /// Stores the batch in one transaction, or, when the store refuses a row as data, row by row,
    /// and answers one outcome per notification, in the
    /// order of the batch. A notification whose event occurred before `not_before` is
    /// [`StoreOutcome::Expired`], whatever else is true of it; one whose owner and id are stored, a
    /// tombstone included, is [`StoreOutcome::Duplicate`]; a notification whose row the store refuses as
    /// data is [`StoreOutcome::Rejected`] and never fails the batch; a pair that occurs twice in the batch is stored once. New
    /// rows are numbered in the order of the batch, above every older row.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when the store cannot be reached; nothing of the
    /// batch is stored then.
    async fn store(
        &self,
        batch: &[Notification],
        not_before: SystemTime,
    ) -> Result<Vec<StoreOutcome>, HistoryError>;

    /// At most `limit` notifications of the owner, newest first, that are not deleted and, when
    /// `before` is given, whose cursor is below it.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when the store cannot be reached.
    async fn list(
        &self,
        owner: &OwnerId,
        before: Option<HistoryCursor>,
        limit: u32,
    ) -> Result<Vec<StoredNotification>, HistoryError>;

    /// The exact number of unread notifications of the owner that are not deleted.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when the store cannot be reached.
    async fn unread_count(&self, owner: &OwnerId) -> Result<UnreadCount, HistoryError>;

    /// Marks one notification read and answers the number of rows it matched: 1, or 0 when the
    /// notification does not exist, is another owner's or is deleted. A notification that is
    /// read already matches and keeps the time it was read.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when the store cannot be reached.
    async fn mark_read(&self, owner: &OwnerId, id: NotificationId) -> Result<u64, HistoryError>;

    /// Marks every unread notification of the owner read.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when the store cannot be reached.
    async fn mark_all_read(&self, owner: &OwnerId) -> Result<(), HistoryError>;

    /// Deletes one notification, leaving a tombstone, and answers the number of rows it matched:
    /// 1, or 0 when the notification does not exist, is another owner's or is deleted already.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when the store cannot be reached.
    async fn delete(&self, owner: &OwnerId, id: NotificationId) -> Result<u64, HistoryError>;

    /// Removes at most `limit` rows, tombstones included, whose event occurred before `before`,
    /// and answers how many it removed.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when the store cannot be reached.
    async fn delete_expired(&self, before: SystemTime, limit: u32) -> Result<u64, HistoryError>;
}

#[cfg(test)]
mod tests;
