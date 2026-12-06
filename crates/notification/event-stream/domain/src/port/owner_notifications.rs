//! The port to the stored notifications of one owner, for the catch-up of a stream.
//!
//! The event stream never imports the notification history; the composition root implements this
//! port over the history (decision D16). Rules every adapter keeps, from decisions D8 to D11:
//!
//! 1. [`OwnerNotifications::processed_up_to`] is the progress mark `W` of the history consumer: the
//!    Kafka position up to which every event was stored or refused by the history rules. `None` is
//!    a **missing mark** (the consumer is down or the mark expired): the stream is then *behind*,
//!    which is not an unknown cursor.
//! 2. [`OwnerNotifications::replay`] returns the owner's stored notifications with a key above the
//!    cursor, oldest first, that match the view of the request (the types and the project part, as
//!    live delivery matches them), at most [`ReplayRequest::limit`] of them. A notification
//!    stored without a key is never replayed, the origin included.
//! 3. A cursor that is not valid for the owner's store (another owner's, a forged one, one of
//!    expired keys) is [`Replay::Unknown`], with one answer for all three cases; nothing in it
//!    names an owner.
//! 4. [`ReplayPage::more`] says that another page exists after the last returned event, and
//!    [`ReplayPage::retention_gap`] that a notification the client has not seen was removed.
//! 5. A call never waits without bound: it returns or fails with [`NotificationsError`].
//! 6. The trait is dyn-compatible and used as `Arc<dyn OwnerNotifications>`.
//! 7. No value of a request or an answer, a cursor and an epoch included, reaches a log line, a
//!    metric label or an error message.

use std::fmt::Debug;

use async_trait::async_trait;
use uuid::Uuid;

use crate::value_object::catch_up_cursor::{CatchUpCursor, CatchUpEpoch};
use crate::value_object::cursor::Cursor;
use crate::value_object::event_type::EventType;
use crate::value_object::scope_id::ScopeId;
use crate::value_object::sequence::Sequence;

/// A failed call of the store of the notifications.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum NotificationsError {
    /// The store cannot be reached or did not answer in time.
    #[error("The notification catch-up store is unavailable.")]
    Unavailable,
}

/// What a replay asks for: the owner, the view of the stream and the position.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayRequest {
    /// The owner: the `userId` of the stream.
    pub owner: ScopeId,
    /// The types the stream opened with. Empty selects nothing: a WebSocket opened without
    /// `types` replays nothing.
    pub types: Vec<EventType>,
    /// The `projectId` of the stream, or `None` for a stream without one (the user-only view).
    pub project: Option<ScopeId>,
    /// Where the replay starts: after this cursor, or from the origin.
    pub cursor: CatchUpCursor,
    /// The most events of the page, 1 to [`Self::MAX_LIMIT`].
    pub limit: usize,
}

impl ReplayRequest {
    /// The page size of a replay (decision D13).
    pub const MAX_LIMIT: usize = 100;
}

/// One stored notification as a replay returns it, ready to be written as a frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayedEvent {
    /// The arrival key, which is the wire id of the frame.
    pub wire_id: Sequence,
    /// The id the publisher gave the event: the `id` member of the event object.
    pub id: Uuid,
    /// The type of the event.
    pub event_type: EventType,
    /// The time of the event in UTC with millisecond precision, as the frame writes it.
    pub occurred_at: String,
    /// The stored allow-listed parameters as compact JSON: the `data` member of the frame.
    pub parameters: String,
    /// The `projectId` the event had, if any.
    pub project: Option<ScopeId>,
    /// The cursor after this event.
    pub cursor: CatchUpCursor,
}

/// A page of a replay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayPage {
    /// The events, ascending by wire id.
    pub events: Vec<ReplayedEvent>,
    /// True when another page exists after the last event.
    pub more: bool,
    /// True when a notification the client has not seen was removed, or one without a key lives.
    pub retention_gap: bool,
    /// The epoch of the owner's index, for the cursors of live frames.
    pub epoch: CatchUpEpoch,
}

/// The answer of a replay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Replay {
    /// The cursor is unknown to the owner's store.
    Unknown,
    /// The page after the cursor.
    Page(ReplayPage),
}

/// The stored notifications of one owner, read by the catch-up of a stream.
#[async_trait]
pub trait OwnerNotifications: Debug + Send + Sync {
    /// True when the history keeps events of this type: a live frame of such a type carries a
    /// cursor, a type the history does not keep is live only.
    fn keeps(&self, event_type: &EventType) -> bool;

    /// The progress mark `W` of the history consumer; `None` when no mark exists.
    ///
    /// # Errors
    ///
    /// Returns [`NotificationsError::Unavailable`] when the store cannot be read.
    async fn processed_up_to(&self) -> Result<Option<Cursor>, NotificationsError>;

    /// One page of the owner's notifications after the cursor of the request.
    ///
    /// # Errors
    ///
    /// Returns [`NotificationsError::Unavailable`] when the store cannot be read.
    async fn replay(&self, request: ReplayRequest) -> Result<Replay, NotificationsError>;
}

#[cfg(test)]
mod tests;
