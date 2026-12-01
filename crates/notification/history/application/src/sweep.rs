//! The retention sweep: removing the notifications older than the retention period, in bounded
//! batches.

use std::sync::Arc;
use std::time::Duration;

use history_domain::{HistoryError, HistoryMetrics, NotificationRepository};
use shared_domain::Clock;
use tokio::sync::watch;

use crate::settings::{RetentionDays, SweepBatch};

/// The settings of [`SweepExpired`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SweepSettings {
    /// How long a notification is kept.
    pub retention: RetentionDays,
    /// The most rows one statement removes.
    pub batch: SweepBatch,
    /// The wait between two statements, so that a long sweep leaves the database room.
    pub pause: Duration,
}

/// Removes expired notifications, tombstones included, one bounded statement at a time.
#[derive(Debug, Clone)]
pub struct SweepExpired {
    repository: Arc<dyn NotificationRepository>,
    metrics: Arc<dyn HistoryMetrics>,
    clock: Arc<dyn Clock>,
    settings: SweepSettings,
}

impl SweepExpired {
    /// The use case over its ports.
    #[must_use]
    pub fn new(
        repository: Arc<dyn NotificationRepository>,
        metrics: Arc<dyn HistoryMetrics>,
        clock: Arc<dyn Clock>,
        settings: SweepSettings,
    ) -> Self {
        Self {
            repository,
            metrics,
            clock,
            settings,
        }
    }

    /// Runs one sweep: a statement that removes at most the batch of rows older than the
    /// retention period, read at the start, then another after the pause, until a statement
    /// removes fewer rows than the batch. Every statement is counted when it ends. The sweep stops
    /// at once, before a statement and during a pause, when `stopping` turns `true` or its sender
    /// is dropped, and then reports what it removed so far.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when a statement fails. What the earlier statements
    /// removed stays removed, and the next sweep repeats the rest.
    pub async fn run(&self, stopping: &mut watch::Receiver<bool>) -> Result<u64, HistoryError> {
        let before = self.settings.retention.cutoff(self.clock.now());
        let batch = self.settings.batch.get();
        let mut total = 0_u64;
        while !*stopping.borrow() {
            let removed = self.statement(before, batch).await?;
            total = total.saturating_add(removed);
            if removed < u64::from(batch) || !pause(stopping, self.settings.pause).await {
                break;
            }
        }
        Ok(total)
    }

    /// One statement, with its metrics.
    async fn statement(
        &self,
        before: std::time::SystemTime,
        batch: u32,
    ) -> Result<u64, HistoryError> {
        let result = self.repository.delete_expired(before, batch).await;
        self.metrics.database_up(result.is_ok());
        let removed = result?;
        if removed > 0 {
            self.metrics.swept(removed);
        }
        Ok(removed)
    }
}

/// Waits for `pause`; `false` when the stop came first.
async fn pause(stopping: &mut watch::Receiver<bool>, pause: Duration) -> bool {
    tokio::select! {
        () = tokio::time::sleep(pause) => true,
        _stopped = stopping.wait_for(|stop| *stop) => false,
    }
}

#[cfg(test)]
mod tests;
