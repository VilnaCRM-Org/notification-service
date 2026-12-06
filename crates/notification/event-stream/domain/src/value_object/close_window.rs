//! The two durations a closure is applied with.

use std::time::Duration;

/// `IAM_CLOSE_GRACE` and `IAM_EVENTS_LOOKBACK`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CloseWindow {
    /// How long after the effective time of a closure a stream that carries no policy version
    /// still counts as opened before it.
    pub grace: Duration,
    /// How long the hub remembers the version part of a closure for the streams that register
    /// after it.
    pub lookback: Duration,
}

impl CloseWindow {
    /// A window of the given durations.
    #[must_use]
    pub const fn new(grace: Duration, lookback: Duration) -> Self {
        Self { grace, lookback }
    }
}

#[cfg(test)]
mod tests;
