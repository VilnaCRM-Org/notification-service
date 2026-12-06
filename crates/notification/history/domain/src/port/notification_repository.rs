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
//! 7. [`catch_up`](NotificationRepository::catch_up) is the arrival order (decisions D1 to D7): the
//!    notifications that carry an arrival key, oldest key first, tombstones skipped. A notification
//!    stored without a key is never returned after the origin or after a cursor; it is returned only
//!    when no start is given, before every keyed one, and its presence sets the retention gap. A
//!    cursor of another epoch than the owner's is unknown, whoever it was made for, and the answer
//!    carries nothing of any owner; a key above the highest key stored is accepted. The floor `f` is
//!    the highest key of a live notification that the cap, the trim, the time to live or the
//!    reconcile removed: a cursor below it has a retention gap. Removing a tombstone raises nothing.

use std::fmt::Debug;
use std::time::SystemTime;

use async_trait::async_trait;

use crate::error::HistoryError;
use crate::notification::{Notification, StoredNotification};
use crate::value_object::catch_up_start::CatchUpStart;
use crate::value_object::epoch::Epoch;
use crate::value_object::history_cursor::HistoryCursor;
use crate::value_object::notification_id::NotificationId;
use crate::value_object::occurred_at::OccurredAt;
use crate::value_object::owner_id::OwnerId;
use crate::value_object::sync_cursor::SyncCursor;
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
    /// it is a replay of one that the cap trimmed; nothing was stored.
    OverCap,
}

/// A page of the list with the newest arrival cursor of the owner, read in the same call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listing {
    /// The notifications, newest first by score.
    pub items: Vec<StoredNotification>,
    /// The cursor `n1.<epoch>.<h>` of the highest key stored when the page was read; `None` for an
    /// owner without an epoch. A client that stores it with the page loses nothing by resuming
    /// from it: what arrived after the read has a higher key.
    pub newest: Option<SyncCursor>,
}

/// The digest of what a client can see of an owner (decision D12), read after the prune and the
/// reconcile of the call. The all-zero digest with no epoch is the digest of an owner with nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Digest {
    /// The epoch of the owner's index, if it has one.
    pub epoch: Option<Epoch>,
    /// The highest arrival key stored.
    pub high: u64,
    /// The retention floor.
    pub floor: u64,
    /// The revision: it changes whenever what a client can see changes.
    pub revision: u64,
    /// The number of unread notifications that are not deleted.
    pub unread: UnreadCount,
}

/// What a catch-up asks (the arguments of [`NotificationRepository::catch_up`] besides the owner,
/// gathered in one value to keep the method within the argument limit of the lint policy).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatchUpQuery {
    /// Where the catch-up starts; `None` starts below every key, notifications without one
    /// included.
    pub start: Option<CatchUpStart>,
    /// The earliest time of an event, when one is asked.
    pub since: Option<OccurredAt>,
    /// The most notifications of the page.
    pub limit: u32,
    /// Whether an owner without an epoch gets one.
    pub ensure_epoch: bool,
}

/// One notification of a catch-up page, with the arrival key and the project the store keeps next
/// to its body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatchUpItem {
    /// The arrival key (the Kafka id); `None` for a notification stored without one, which only a
    /// catch-up without a start returns.
    pub key: Option<u64>,
    /// The `projectId` of the event, when it had one.
    pub project_id: Option<OwnerId>,
    /// The notification with its position in the list order.
    pub stored: StoredNotification,
}

/// A page of a catch-up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatchUpPage {
    /// The notifications, oldest key first.
    pub items: Vec<CatchUpItem>,
    /// Whether more notifications follow the last one of the page.
    pub more: bool,
    /// The key of the last entry that the store answered, bodies that were refused included: 0
    /// for an entry without a key, `None` when it answered no entry. A walk goes on after it, so
    /// that a page whose bodies were all refused still moves it on.
    pub last_key: Option<u64>,
    /// Whether a notification that the client has not seen may be gone (decision D7).
    pub retention_gap: bool,
    /// The epoch of the owner's index; `None` for an owner with nothing stored when the call did
    /// not ask to create it.
    pub epoch: Option<Epoch>,
}

/// The answer of [`NotificationRepository::catch_up`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatchUpOutcome {
    /// The notifications after the start.
    Page(CatchUpPage),
    /// The cursor belongs to no index of this owner: another owner's, a forged one or one of an
    /// epoch that is gone. The three are not told apart.
    CursorUnknown,
}

/// The store of notifications.
#[async_trait]
pub trait NotificationRepository: Debug + Send + Sync {
    /// Stores the batch and answers one outcome per notification, in the order of the batch. A
    /// notification whose event occurred before `not_before` is [`StoreOutcome::Expired`], whatever
    /// else is true of it; one whose owner and id are stored, a tombstone included, is
    /// [`StoreOutcome::Duplicate`]; a pair that occurs twice in the batch is stored once. After
    /// the batch an owner keeps at most the cap of the newest notifications; a new one that ranks
    /// below them, or that replays one that the cap trimmed, is [`StoreOutcome::OverCap`]. Notifications of the same millisecond rank in the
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
    /// `before` is given, whose cursor is below it, with the newest arrival cursor of the owner as
    /// the first call of the read saw it.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when the store cannot be reached.
    async fn list(
        &self,
        owner: &OwnerId,
        before: Option<HistoryCursor>,
        limit: u32,
    ) -> Result<Listing, HistoryError>;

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

    /// The digest of the owner (decision D12): epoch, highest key, floor, revision and unread
    /// count, in one call after the prune and the reconcile. Every change that a client can see
    /// changes it, and a duplicate, a repeated mark or an empty mark-all does not.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when the store cannot be reached.
    async fn digest(&self, owner: &OwnerId) -> Result<Digest, HistoryError>;

    /// At most `query.limit` live notifications of the owner in arrival order, oldest key first, after
    /// `query.start` (rule 7): `Some(Origin)` and `Some(After(..))` return keyed notifications above the
    /// cursor, `None` starts below every key and also returns those stored without one, first. With
    /// `since`, only notifications whose event occurred at or after it. `more` says that another
    /// notification follows the last one of the page; `retention_gap` follows decision D7. With
    /// `ensure_epoch` an owner without an epoch gets one, and the answer carries it.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when the store cannot be reached.
    async fn catch_up(
        &self,
        owner: &OwnerId,
        query: CatchUpQuery,
    ) -> Result<CatchUpOutcome, HistoryError>;
}

#[cfg(test)]
mod tests;
