//! Telling the owner's streams the new unread count, best effort.

use std::sync::Arc;

use history_domain::{
    HistoryError, HistoryMetrics, NotificationRepository, OwnerId, PublishOutcome, UnreadCount,
    UnreadPublisher,
};

/// Reads the unread count of an owner and publishes it. A failure is logged and counted, never
/// returned: the next change publishes the current count.
#[derive(Debug, Clone)]
pub struct UnreadNotifier {
    repository: Arc<dyn NotificationRepository>,
    publisher: Arc<dyn UnreadPublisher>,
    metrics: Arc<dyn HistoryMetrics>,
}

impl UnreadNotifier {
    /// A notifier over the three ports.
    #[must_use]
    pub fn new(
        repository: Arc<dyn NotificationRepository>,
        publisher: Arc<dyn UnreadPublisher>,
        metrics: Arc<dyn HistoryMetrics>,
    ) -> Self {
        Self {
            repository,
            publisher,
            metrics,
        }
    }

    /// Publishes the current unread count of `owner`. The log entries never name the owner.
    pub async fn notify(&self, owner: &OwnerId) {
        let outcome = match self.repository.unread_count(owner).await {
            Ok(unread) => self.publish(owner, unread).await,
            Err(error) => {
                log_not_read(error);
                PublishOutcome::Failed
            }
        };
        self.metrics.unread_published(outcome);
    }

    async fn publish(&self, owner: &OwnerId, unread: UnreadCount) -> PublishOutcome {
        match self.publisher.publish(owner, unread).await {
            Ok(()) => PublishOutcome::Published,
            Err(error) => {
                log_not_published(error);
                PublishOutcome::Failed
            }
        }
    }
}

fn log_not_read(error: HistoryError) {
    tracing::warn!(%error, "unread count not read");
}

fn log_not_published(error: HistoryError) {
    tracing::warn!(%error, "unread count not published");
}

#[cfg(test)]
mod tests;
