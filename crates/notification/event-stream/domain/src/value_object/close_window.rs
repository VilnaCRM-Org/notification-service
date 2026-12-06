//! The two durations a closure is applied with.

use std::time::{Duration, SystemTime};

/// How far after its apply time the effective time `E'` of a closure is believed.
///
/// IAM's `FUTURE_TOLERANCE` (300 s), the clamp of an `occurredAt` ahead of its clock, plus the largest
/// `JWT_CLOCK_SKEW` (60 s). A later `E'` is a clock error upstream.
pub const MAX_EFFECTIVE_AHEAD: Duration = Duration::from_secs(360);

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

    /// The latest effective time `E'` of a closure applied at `applied` that is believed:
    /// `applied + max(lookback, MAX_EFFECTIVE_AHEAD)`. The hub clamps the `E'` it remembers to it
    /// and the tail clamps the `E'` it reads to it, so both apply the same rule (D10). `applied`
    /// itself when the sum is not a time.
    #[must_use]
    pub fn effective_horizon(&self, applied: SystemTime) -> SystemTime {
        let ahead = self.lookback.max(MAX_EFFECTIVE_AHEAD);
        applied.checked_add(ahead).unwrap_or(applied)
    }
}

#[cfg(test)]
mod tests;
