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
//! 6. [`position`](EventSource::position) is the offset up to which the consumer has finished, see
//!    its documentation; it never moves backwards within one adapter and keeps its last value when
//!    a call failed.

use std::fmt::Debug;

use async_trait::async_trait;

use crate::error::HistoryError;

/// One record of the event topic; the key and the headers are not carried.
#[derive(Clone, PartialEq, Eq)]
pub struct SourceRecord {
    /// The value; `None` for a record without a value. It is an envelope, which may hold personal
    /// data, so `Debug` shows its size only.
    pub value: Option<Vec<u8>>,
    /// The offset of the record in its partition. The Kafka id of the record, the arrival key of
    /// the catch-up, is this offset plus one.
    pub offset: u64,
}

impl Debug for SourceRecord {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SourceRecord")
            .field("bytes", &self.value.as_ref().map(Vec::len))
            .finish_non_exhaustive()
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

    /// How far the consumer has finished: the committed offset while a polled batch is not yet
    /// committed; after a poll that returned no records and left no batch pending, the consumer
    /// position, which passes markers and aborted records; it never exceeds the end of the last
    /// committed batch while a batch is pending. `None` until the adapter knows a position; after
    /// a failed call it keeps the last known value.
    fn position(&self) -> Option<u64>;
}

#[cfg(test)]
mod tests;
