//! The port that tells the owner's streams how many notifications are unread.
//!
//! The adapter writes one `notification.unread-count` record, scoped by the owner, to the event
//! topic. The call never waits without bound. A caller treats a failure as best effort: it logs
//! and counts it and goes on, because the next change publishes the current count. The trait is
//! dyn-compatible and used as `Arc<dyn UnreadPublisher>`.

use std::fmt::Debug;

use async_trait::async_trait;

use crate::error::HistoryError;
use crate::value_object::owner_id::OwnerId;
use crate::value_object::unread_count::UnreadCount;

/// The publisher of the unread count.
#[async_trait]
pub trait UnreadPublisher: Debug + Send + Sync {
    /// Publishes `unread` for `owner`.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when the record could not be written.
    async fn publish(&self, owner: &OwnerId, unread: UnreadCount) -> Result<(), HistoryError>;
}

#[cfg(test)]
mod tests;
