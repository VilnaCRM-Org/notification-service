//! The rate bound of the warnings of a failed call.
//!
//! It serves `history database call failed`, `history kafka call failed` and
//! `history round failed, retrying`, and, through the [`WarningBound`] port, `unread count not read`
//! and `unread count not published`.
//!
//! While the cluster or the broker is down every call fails, hundreds at a time or twice a second. The first failure of an operation
//! and reason is logged at once; the next ones are only counted, and the first failure after
//! [`INTERVAL`] is logged with the number that were left out. The clock is tokio's, so the tests
//! drive it with paused time.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use history_domain::WarningBound;
use tokio::time::Instant;

/// The least time between two lines of one operation and reason.
pub const INTERVAL: Duration = Duration::from_secs(10);

/// What one operation and reason has logged so far: when, and how many failures since were left out.
#[derive(Debug, Default)]
struct Seen {
    logged_at: Option<Instant>,
    suppressed: u64,
}

impl Seen {
    /// Whether a failure at `now` is to be logged, and with how many that were left out.
    fn admit(&mut self, now: Instant) -> Option<u64> {
        let due = self
            .logged_at
            .is_none_or(|at| now.duration_since(at) >= INTERVAL);
        if !due {
            self.suppressed = self.suppressed.saturating_add(1);
            return None;
        }
        self.logged_at = Some(now);
        Some(std::mem::take(&mut self.suppressed))
    }
}

/// The failures that were logged and left out, by operation and reason.
#[derive(Debug, Default)]
pub struct Bound {
    seen: Mutex<HashMap<(&'static str, &'static str), Seen>>,
}

impl WarningBound for Bound {
    /// Whether this failure is to be logged: `Some(n)` with the `n` failures that were left out since
    /// the last line, or `None` when it is left out and counted.
    fn admit(&self, operation: &'static str, reason: &'static str) -> Option<u64> {
        let now = Instant::now();
        self.seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry((operation, reason))
            .or_default()
            .admit(now)
    }
}

#[cfg(test)]
mod tests;
