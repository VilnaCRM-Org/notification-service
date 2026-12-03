//! The port of the store of notifications.
//!
//! Rules every adapter keeps:
//!
//! 1. Every operation of an owner reads and changes the rows of that owner only; a notification of
//!    another owner is as absent as one that does not exist.
//! 2. A deleted notification is a tombstone: it stays in the store, with no parameters, until it
//!    expires or the cap trims it, so that a replayed event does not bring it back. It is absent for every read and
//!    for [`mark_read`](NotificationRepository::mark_read) and
//!    [`delete`](NotificationRepository::delete).
//! 3. A call never waits without bound: it returns or fails with
//!    [`HistoryError::Unavailable`] within the time limit of the adapter. Nothing else fails.
//! 4. The trait is dyn-compatible and used as `Arc<dyn NotificationRepository>`.
//! 5. A notification lives for the time to live of the adapter, and an owner keeps at most the cap
//!    of the adapter, tombstones included: the newest by score. No read shows a notification whose
//!    event is older than the time to live. There is no sweep.
//! 6. Newest first means by score (decision D9): the time of the event in milliseconds times 2048
//!    plus a tie-break that keeps the arrival order within one millisecond.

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
    /// The owner already keeps the cap of newer notifications, so the new one ranks below them, or
    /// its millisecond is at or below the one that the cap trimmed last, which a replay of a trimmed
    /// notification is; nothing was stored.
    OverCap,
}

/// The store of notifications.
#[async_trait]
pub trait NotificationRepository: Debug + Send + Sync {
    /// Stores the batch and answers one outcome per notification, in the order of the batch. A
    /// notification whose event occurred before `not_before` is [`StoreOutcome::Expired`], whatever
    /// else is true of it; one whose owner and id are stored, a tombstone included, is
    /// [`StoreOutcome::Duplicate`]; a pair that occurs twice in the batch is stored once. After
    /// the batch an owner keeps at most the cap of the newest notifications; a new one that ranks
    /// below them, or whose millisecond is at or below that of the last one the cap removed, is
    /// [`StoreOutcome::OverCap`]. Notifications of the same millisecond rank in the
    /// order of the batch.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when the store cannot be reached. The notifications
    /// of one owner are stored together or not at all; those of another owner of the batch may be
    /// stored already, and a replay of the batch is safe because a stored pair is a duplicate.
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
}

#[cfg(test)]
mod tests;
