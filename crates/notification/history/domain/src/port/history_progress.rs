//! The port of the progress mark of the history consumer (decision D9).
//!
//! The consumer records how far it has finished (see
//! [`EventSource::position`](crate::EventSource::position)); a stream on any node reads the mark and
//! compares it with the position of its hub, to know whether the store has seen what the stream
//! has. Rules every adapter keeps:
//!
//! 1. [`record`](HistoryProgress::record) keeps the **maximum** of the values it was given: a
//!    smaller value, a late write of a slow node included, changes nothing.
//! 2. The mark expires when nobody refreshes it, so a stopped consumer is a missing mark.
//! 3. [`processed`](HistoryProgress::processed) is `None` for a missing mark, which is not an
//!    error: the stream is then *behind*.
//! 4. Two consumer groups never share a mark.
//! 5. A call never waits without bound; every failure is [`HistoryError::Unavailable`].
//! 6. The trait is dyn-compatible and used as `Arc<dyn HistoryProgress>`.

use std::fmt::Debug;

use async_trait::async_trait;

use crate::error::HistoryError;

/// The progress mark of one consumer group.
#[async_trait]
pub trait HistoryProgress: Debug + Send + Sync {
    /// Records that every record below the Kafka position `up_to` was stored or refused, keeping
    /// the highest value, and renews the expiry of the mark.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when the mark could not be written.
    async fn record(&self, up_to: u64) -> Result<(), HistoryError>;

    /// The mark, or `None` when none exists.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when the mark could not be read.
    async fn processed(&self) -> Result<Option<u64>, HistoryError>;
}

#[cfg(test)]
mod tests;
