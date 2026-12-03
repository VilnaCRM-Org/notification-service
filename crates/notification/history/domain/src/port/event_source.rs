//! The port of the source of event records.
//!
//! Rules every adapter keeps:
//!
//! 1. [`poll`](EventSource::poll) returns at most `max_records` records, oldest first, or an empty
//!    list after the wait of the adapter; it never waits without bound.
//! 2. A poll that follows a poll with no [`commit`](EventSource::commit) between them returns the
//!    same records again: nothing is skipped because a batch failed.
//! 3. [`commit`](EventSource::commit) records the position after the records of the last poll, so
//!    that a restart goes on after them.
//! 4. Every failure is [`HistoryError::Unavailable`].
//! 5. The trait is dyn-compatible and used as `Box<dyn EventSource>`.

use std::fmt::Debug;

use async_trait::async_trait;

use crate::error::HistoryError;

/// One record of the event topic; the key and the headers are not carried.
#[derive(Clone, PartialEq, Eq)]
pub struct SourceRecord {
    /// The value; `None` for a record without a value. It is an envelope, which may hold personal
    /// data, so `Debug` shows its size only.
    pub value: Option<Vec<u8>>,
}

impl Debug for SourceRecord {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SourceRecord")
            .field("bytes", &self.value.as_ref().map(Vec::len))
            .finish()
    }
}

/// The reader of the event topic in a consumer group.
#[async_trait]
pub trait EventSource: Debug + Send {
    /// The next records after the last commit.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when the broker cannot be read.
    async fn poll(&mut self, max_records: usize) -> Result<Vec<SourceRecord>, HistoryError>;

    /// Commits the position after the records of the last poll.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when the broker cannot be reached.
    async fn commit(&mut self) -> Result<(), HistoryError>;
}

#[cfg(test)]
mod tests;
