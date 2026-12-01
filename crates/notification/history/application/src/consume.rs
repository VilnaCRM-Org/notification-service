//! The round of the history consumer: poll a batch, store it, then commit its offsets.

use history_domain::{EventSource, HistoryError};

use crate::store::{StoreNotifications, StoreReport};

/// Reads batches from the source of the consumer group and stores them, committing the offsets
/// only after the store has succeeded (at-least-once, decision D12).
#[derive(Debug)]
pub struct ConsumeHistory {
    source: Box<dyn EventSource>,
    store: StoreNotifications,
    max_records: usize,
}

impl ConsumeHistory {
    /// The consumer over `source` and `store`, which takes at most `max_records` records a round
    /// (`HISTORY_BATCH_MAX_RECORDS`).
    #[must_use]
    pub fn new(
        source: Box<dyn EventSource>,
        store: StoreNotifications,
        max_records: usize,
    ) -> Self {
        Self {
            source,
            store,
            max_records,
        }
    }

    /// One round: polls a batch, stores it, then commits the offsets after the records of the
    /// batch. An empty poll stores and commits nothing. A failed store commits nothing, so the
    /// next poll reads the same records again.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when the poll, the store or the commit fails.
    pub async fn round(&mut self) -> Result<StoreReport, HistoryError> {
        let records = self.source.poll(self.max_records).await?;
        if records.is_empty() {
            return Ok(StoreReport::default());
        }
        let report = self.store.handle(&records).await?;
        self.source.commit().await?;
        Ok(report)
    }
}

#[cfg(test)]
mod tests;
