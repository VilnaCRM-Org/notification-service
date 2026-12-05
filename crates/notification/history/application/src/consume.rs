//! The round of the history consumer: poll a batch, store it, then commit its offsets.

use std::sync::Arc;
use std::time::Duration;

use history_domain::{EventSource, HistoryError, HistoryProgress, WarningBound};
use tokio::time::Instant;

use crate::store::{StoreNotifications, StoreReport};

/// The shortest time between two writes of a changed progress mark (decision D9).
const PROGRESS_COALESCE: Duration = Duration::from_millis(100);

/// The key and the reason of the rate bound of the warning of a failed progress write.
const WARNING_OPERATION: &str = "progress";
const WARNING_REASON: &str = "record";

/// Publishes the position of the consumer to the progress mark, coalesced: a changed position is
/// written at most once per the coalescing period of 100 ms (the position of the moment of the write wins),
/// an unchanged one once per refresh period, which keeps the mark alive.
#[derive(Debug)]
struct ProgressReporter {
    mark: Arc<dyn HistoryProgress>,
    refresh: Duration,
    warnings: Arc<dyn WarningBound>,
    /// The position of the last attempt and when it was made.
    attempted: Option<(u64, Instant)>,
}

impl ProgressReporter {
    /// Writes `position` when a write is due. A failed write is a counted warning with a fixed
    /// text, never an error of the round; it counts as an attempt, so a mark that cannot be
    /// reached is tried at the same pace as a healthy one.
    async fn report(&mut self, position: Option<u64>) {
        let Some(position) = position else {
            return;
        };
        let now = Instant::now();
        if !self.due(position, now) {
            return;
        }
        self.attempted = Some((position, now));
        if self.mark.record(position).await.is_err() {
            self.warn();
        }
    }

    fn due(&self, position: u64, now: Instant) -> bool {
        let Some((last, at)) = self.attempted else {
            return true;
        };
        let waited = now.saturating_duration_since(at);
        if last == position {
            waited >= self.refresh
        } else {
            waited >= PROGRESS_COALESCE
        }
    }

    fn warn(&self) {
        if let Some(suppressed) = self.warnings.admit(WARNING_OPERATION, WARNING_REASON) {
            log_not_written(suppressed);
        }
    }
}

fn log_not_written(suppressed: u64) {
    tracing::warn!(suppressed, "history progress mark was not written");
}

/// Reads batches from the source of the consumer group and stores them, committing the offsets
/// only after the store has succeeded (at-least-once, decision D12).
#[derive(Debug)]
pub struct ConsumeHistory {
    source: Box<dyn EventSource>,
    store: StoreNotifications,
    max_records: usize,
    progress: Option<ProgressReporter>,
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
            progress: None,
        }
    }

    /// The consumer that also publishes its position to `mark` after every round: a changed
    /// position at most once per the coalescing period of 100 ms, an unchanged one once per `refresh`
    /// (`HISTORY_PROGRESS_REFRESH`). A failed write is a warning through `warnings`.
    #[must_use]
    pub fn with_progress(
        mut self,
        mark: Arc<dyn HistoryProgress>,
        refresh: Duration,
        warnings: Arc<dyn WarningBound>,
    ) -> Self {
        self.progress = Some(ProgressReporter {
            mark,
            refresh,
            warnings,
            attempted: None,
        });
        self
    }

    /// One round: polls a batch, stores it, then commits the offsets after the records of the
    /// batch. An empty poll stores and commits nothing. A failed store commits nothing, so the
    /// next poll reads the same records again. A round that ended well, an empty one included,
    /// then publishes the position of the source to the progress mark; a failed round records
    /// nothing.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when the poll, the store or the commit fails.
    pub async fn round(&mut self) -> Result<StoreReport, HistoryError> {
        let report = self.store_batch().await?;
        if let Some(progress) = self.progress.as_mut() {
            progress.report(self.source.position()).await;
        }
        Ok(report)
    }

    async fn store_batch(&mut self) -> Result<StoreReport, HistoryError> {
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
