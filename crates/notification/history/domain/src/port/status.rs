//! The port that reports the readiness of the history, without owner data.

use std::fmt::Debug;

/// How ready the history is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistoryState {
    /// The database answers and the consumer runs.
    Ready,
    /// The history started and has not yet checked the database.
    Starting,
    /// The history is disabled, or the database or the consumer is down.
    Degraded,
}

impl HistoryState {
    /// The value of the `state` member of the status answer: `ready`, `starting` or `degraded`.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::Starting => "starting",
            Self::Degraded => "degraded",
        }
    }
}

/// What the status answer of the history says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HistoryStatus {
    /// The readiness.
    pub state: HistoryState,
    /// Whether the last use of the database succeeded.
    pub database_reachable: bool,
    /// Whether the consumer task is running.
    pub consumer_running: bool,
}

/// The source of the status; a plain read that never waits and never fails. The trait is
/// dyn-compatible and used as `Arc<dyn HistoryStatusSource>`.
pub trait HistoryStatusSource: Debug + Send + Sync {
    /// The status now.
    fn status(&self) -> HistoryStatus;
}

#[cfg(test)]
mod tests;
