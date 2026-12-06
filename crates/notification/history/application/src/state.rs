//! The state digest of an owner (decision D12).
//!
//! It holds the strong `ETag` that changes whenever what a client can see changes, the newest cursor
//! and the unread count, and matches an `If-None-Match` value against the current tag.
//!
//! The tag is never logged: no entry of this module or of its callers holds one.

use std::sync::Arc;

use history_domain::{
    Digest, HistoryError, NotificationRepository, OwnerId, SyncCursor, UnreadCount,
};

use crate::owner::sync_cursor_of;

/// What a client can see of an owner, in one value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotificationState {
    /// The strong tag `"d1.<epoch>.<h>.<f>.<r>.<unread>"`, quotes included.
    pub etag: String,
    /// The cursor of the highest key stored; `None` for an owner without an epoch.
    pub newest_cursor: Option<SyncCursor>,
    /// The number of the unread notifications that are not deleted.
    pub unread: UnreadCount,
}

impl From<Digest> for NotificationState {
    fn from(digest: Digest) -> Self {
        let epoch = digest
            .epoch
            .map_or_else(|| "0".to_owned(), |epoch| epoch.to_string());
        Self {
            etag: format!(
                "\"d1.{epoch}.{}.{}.{}.{}\"",
                digest.high,
                digest.floor,
                digest.revision,
                digest.unread.value()
            ),
            newest_cursor: sync_cursor_of(digest.epoch, Some(digest.high)),
            unread: digest.unread,
        }
    }
}

/// Whether the `If-None-Match` value `header` holds the tag `current`, by weak comparison.
///
/// A list of tags matches when any of them does, a weak tag (`W/"..."`) is compared by its opaque
/// text, and `*` matches every current tag. An empty value, a value that is no tag and a tag of
/// another owner or revision match nothing.
#[must_use]
pub fn matches_tag(header: &str, current: &str) -> bool {
    header.split(',').map(str::trim).any(|candidate| {
        candidate == "*" || candidate.strip_prefix("W/").unwrap_or(candidate) == current
    })
}

/// The state of an owner and whether the tag of the client is still current.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateAnswer {
    /// The current state.
    pub state: NotificationState,
    /// Whether `If-None-Match` held the current tag.
    pub unchanged: bool,
}

/// Reads the state digest of an owner.
#[derive(Debug, Clone)]
pub struct NotificationStateQuery {
    repository: Arc<dyn NotificationRepository>,
}

impl NotificationStateQuery {
    /// The query over the store.
    #[must_use]
    pub fn new(repository: Arc<dyn NotificationRepository>) -> Self {
        Self { repository }
    }

    /// The state of `owner`, read in one call, with `unchanged` set when `if_none_match` holds
    /// the current tag.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when the store cannot be reached.
    pub async fn run(
        &self,
        owner: &OwnerId,
        if_none_match: Option<&str>,
    ) -> Result<StateAnswer, HistoryError> {
        let state = NotificationState::from(self.repository.digest(owner).await?);
        let unchanged = if_none_match.is_some_and(|header| matches_tag(header, &state.etag));
        Ok(StateAnswer { state, unchanged })
    }
}

#[cfg(test)]
mod tests;
