//! The metrics port: what the history counts, behind a trait so that the use cases never name an
//! exporter.
//!
//! Every label value is of a fixed set: a [`SkipReason`], a [`PublishOutcome`] or one of the
//! catch-up enums. A value of a notification, an owner id, a cursor and a type are never labels.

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

/// The operation of a catch-up request (decision D14).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CatchUpMode {
    /// The list of the history, newest first.
    List,
    /// The catch-up after a cursor.
    After,
    /// The catch-up since a time.
    Since,
}

impl CatchUpMode {
    /// Every mode, in label order.
    pub const ALL: [Self; 3] = [Self::After, Self::List, Self::Since];

    /// The label value: `list`, `after` or `since`.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::List => "list",
            Self::After => "after",
            Self::Since => "since",
        }
    }
}

/// How a catch-up request ended (decision D14).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CatchUpResult {
    /// The answer holds what the request asked for.
    Ok,
    /// The answer says that a notification the client has not seen may be gone.
    RetentionGap,
    /// The cursor was unknown.
    CursorUnknown,
}

impl CatchUpResult {
    /// Every result, in label order.
    pub const ALL: [Self; 3] = [Self::CursorUnknown, Self::Ok, Self::RetentionGap];

    /// The label value: `ok`, `retention_gap` or `cursor_unknown`.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::RetentionGap => "retention_gap",
            Self::CursorUnknown => "cursor_unknown",
        }
    }
}

/// How a catch-up stream went on after its check and replay (decision D14).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CatchUpStreamOutcome {
    /// The replay finished and the stream resumed live with cursors.
    Live,
    /// The store was behind: the stream went on live without cursors.
    Behind,
    /// The cursor was unknown: the stream ended.
    Reset,
    /// The store could not be read: the stream ended without a frame.
    Unavailable,
}

impl CatchUpStreamOutcome {
    /// Every outcome, in label order.
    pub const ALL: [Self; 4] = [Self::Behind, Self::Live, Self::Reset, Self::Unavailable];

    /// The label value: `live`, `behind`, `reset` or `unavailable`.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Behind => "behind",
            Self::Reset => "reset",
            Self::Unavailable => "unavailable",
        }
    }
}

/// The kind of a frame the replay of a stream counted (decision D14).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CatchUpFrameKind {
    /// A stored notification written as a frame.
    Replayed,
    /// Kept for compatibility, no longer emitted (always 0): since review 6 the replay writes every
    /// stored notification after the cursor, whatever the floor of the connection is. The series
    /// stays registered so that the `kind` label keeps its values.
    FloorDropped,
}

impl CatchUpFrameKind {
    /// Every kind, in label order.
    pub const ALL: [Self; 2] = [Self::FloorDropped, Self::Replayed];

    /// The label value: `replayed` or `floor_dropped`.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Replayed => "replayed",
            Self::FloorDropped => "floor_dropped",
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

    /// A catch-up request of this mode ended with this result.
    fn catch_up_request(&self, mode: CatchUpMode, result: CatchUpResult);

    /// A catch-up stream ended its check and replay with this outcome.
    fn catch_up_stream(&self, outcome: CatchUpStreamOutcome);

    /// The replay of a stream counted `count` frames of this kind.
    fn catch_up_frames(&self, kind: CatchUpFrameKind, count: u64);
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

    fn catch_up_request(&self, _mode: CatchUpMode, _result: CatchUpResult) {}

    fn catch_up_stream(&self, _outcome: CatchUpStreamOutcome) {}

    fn catch_up_frames(&self, _kind: CatchUpFrameKind, _count: u64) {}
}

#[cfg(test)]
mod tests;
