//! Telling the owner's streams the new unread count, best effort.

use std::sync::Arc;

use history_domain::{
    HistoryError, HistoryMetrics, NotificationRepository, OwnerId, PublishOutcome, UnreadCount,
    UnreadPublisher, WarningBound,
};

/// Reads the unread count of an owner and publishes it.
///
/// A failure is logged and counted, never returned: the next change publishes the current count.
/// The warning is rate bounded per operation and reason by the [`WarningBound`]: while Kafka or the
/// store is down, hundreds of owners fail at once, and one line stands for them.
#[derive(Debug, Clone)]
pub struct UnreadNotifier {
    repository: Arc<dyn NotificationRepository>,
    publisher: Arc<dyn UnreadPublisher>,
    metrics: Arc<dyn HistoryMetrics>,
    warnings: Arc<dyn WarningBound>,
}

impl UnreadNotifier {
    /// A notifier over the four ports.
    #[must_use]
    pub fn new(
        repository: Arc<dyn NotificationRepository>,
        publisher: Arc<dyn UnreadPublisher>,
        metrics: Arc<dyn HistoryMetrics>,
        warnings: Arc<dyn WarningBound>,
    ) -> Self {
        Self {
            repository,
            publisher,
            metrics,
            warnings,
        }
    }

    /// Publishes the current unread count of `owner`. The log entries never name the owner.
    pub async fn notify(&self, owner: &OwnerId) {
        let outcome = match self.repository.unread_count(owner).await {
            Ok(unread) => self.publish(owner, unread).await,
            Err(error) => {
                self.log(NOT_READ, error);
                PublishOutcome::Failed
            }
        };
        self.metrics.unread_published(outcome);
    }

    async fn publish(&self, owner: &OwnerId, unread: UnreadCount) -> PublishOutcome {
        match self.publisher.publish(owner, unread).await {
            Ok(()) => PublishOutcome::Published,
            Err(error) => {
                self.log(NOT_PUBLISHED, error);
                PublishOutcome::Failed
            }
        }
    }

    /// Writes the warning of `failure`, unless the bound leaves it out and counts it.
    fn log(&self, failure: Failure, error: HistoryError) {
        let reason = reason(error);
        if let Some(suppressed) = self.warnings.admit(failure.operation, reason) {
            failure.warn(reason, suppressed);
        }
    }
}

/// What failed: the key of the bound, the log message and the cause in words.
#[derive(Debug, Clone, Copy)]
struct Failure {
    operation: &'static str,
    message: &'static str,
    cause: &'static str,
}

impl Failure {
    /// Writes the warning, which never names the owner.
    fn warn(self, reason: &'static str, suppressed: u64) {
        let Self {
            operation,
            message,
            cause,
        } = self;
        tracing::warn!(operation, reason, suppressed, error = cause, "{message}");
    }
}

const NOT_READ: Failure = Failure {
    operation: "unread read",
    message: "unread count not read",
    cause: "The unread count could not be read from the notification history.",
};

const NOT_PUBLISHED: Failure = Failure {
    operation: "unread publish",
    message: "unread count not published",
    cause: "The unread count could not be published to Kafka.",
};

/// The word of a port error in the key of the bound and in the `reason` field.
const fn reason(error: HistoryError) -> &'static str {
    match error {
        HistoryError::Unavailable => "unavailable",
        HistoryError::NotFound => "not found",
        HistoryError::InvalidInput(_) => "invalid input",
        HistoryError::CursorUnknown => "cursor unknown",
    }
}

#[cfg(test)]
mod tests;
