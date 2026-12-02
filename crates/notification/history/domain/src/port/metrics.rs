//! The metrics port: what the history counts, behind a trait so that the use cases never name an
//! exporter.
//!
//! Every label value is of a fixed set: a [`SkipReason`] or a [`PublishOutcome`]. A value of a
//! notification, an owner id and a type are never labels.

use std::fmt::Debug;

/// Why a record is not stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SkipReason {
    /// The record carries no `userId`.
    NotScoped,
    /// The type is not listed in `HISTORY_EVENT_TYPES`.
    TypeNotStored,
    /// The record is not a valid envelope.
    Invalid,
    /// The record, or its parameters, are larger than the limit.
    TooLarge,
    /// The event occurred before the retention period.
    Expired,
    /// The owner has a notification with this id.
    Duplicate,
    /// The owner keeps the cap of newer notifications, so this one was trimmed at once.
    OverCap,
}

impl SkipReason {
    /// Every reason, in label order.
    pub const ALL: [Self; 7] = [
        Self::Duplicate,
        Self::Expired,
        Self::Invalid,
        Self::NotScoped,
        Self::OverCap,
        Self::TooLarge,
        Self::TypeNotStored,
    ];

    /// The label value of `notification_history_skipped_total`.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::NotScoped => "not_scoped",
            Self::TypeNotStored => "type_not_stored",
            Self::Invalid => "invalid",
            Self::TooLarge => "too_large",
            Self::Expired => "expired",
            Self::Duplicate => "duplicate",
            Self::OverCap => "over_cap",
        }
    }
}

/// How the publication of an unread count ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PublishOutcome {
    /// The record was written.
    Published,
    /// The record could not be written.
    Failed,
}

impl PublishOutcome {
    /// Every outcome, in label order.
    pub const ALL: [Self; 2] = [Self::Failed, Self::Published];

    /// The label value of `notification_history_unread_published_total`.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Published => "published",
            Self::Failed => "failed",
        }
    }
}

/// What the history records. Every method is a plain update that never waits and never fails, so
/// a use case calls it on its hot path.
pub trait HistoryMetrics: Debug + Send + Sync {
    /// `count` notifications were stored.
    fn stored(&self, count: usize);

    /// A record was skipped for this reason.
    fn skipped(&self, reason: SkipReason);

    /// The publication of an unread count ended with this outcome.
    fn unread_published(&self, outcome: PublishOutcome);

    /// The last use of the store (Valkey) succeeded (`true`) or failed (`false`).
    fn database_up(&self, up: bool);

    /// The consumer is `records` records behind the end of the topic.
    fn consumer_lag(&self, records: u64);
}

/// The metrics that record nothing: the default of a node wired without an exporter.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NoMetrics;

impl HistoryMetrics for NoMetrics {
    fn stored(&self, _count: usize) {}

    fn skipped(&self, _reason: SkipReason) {}

    fn unread_published(&self, _outcome: PublishOutcome) {}

    fn database_up(&self, _up: bool) {}

    fn consumer_lag(&self, _records: u64) {}
}

#[cfg(test)]
mod tests;
