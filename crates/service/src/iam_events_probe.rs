//! The optional readiness probe of the IAM tail (FR-11, D9).
//!
//! It exists only with `IAM_EVENTS_REQUIRED=true`: by default a node whose IAM topic cannot be
//! read stays ready and the status route, the metric and the alert report the outage. It lives
//! in the composition root, like [`crate::event_stream_probe`], because the contexts
//! `event-stream` and `health-check` may not depend on each other, and it reads the state the IAM
//! tail publishes and the clock, never the broker.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use event_stream_application::{IamReason, IamState, IamTailState};
use health_check_domain::{Dependency, HealthProbe};
use shared_domain::{BoxError, Clock};
use tokio::sync::watch;

/// Why the IAM tail is not ready; the text is the logged cause of the failing probe, the health
/// answer keeps the fixed message of [`Dependency::IamEvents`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
enum IamEventsNotReady {
    /// The tail is not `running`; the fixed reason it publishes.
    #[error(transparent)]
    NotRunning(IamReason),
    /// The tail runs, but its last successful read of the topic is missing or older than the
    /// staleness bound.
    #[error("the IAM tail has not read the topic recently")]
    Stale,
}

/// Passes while the IAM tail is `running` and its last successful watermark read is at most
/// `stale_after` old, by the clock port.
#[derive(Debug)]
pub struct IamEventsProbe {
    tail: watch::Receiver<IamTailState>,
    clock: Arc<dyn Clock>,
    stale_after: Duration,
}

impl IamEventsProbe {
    /// A probe of the state `tail` publishes, aged by `clock` against `stale_after`
    /// (`EVENT_TAIL_STALE_AFTER`).
    #[must_use]
    pub fn new(
        tail: watch::Receiver<IamTailState>,
        clock: Arc<dyn Clock>,
        stale_after: Duration,
    ) -> Self {
        Self {
            tail,
            clock,
            stale_after,
        }
    }

    /// The readiness rule: the state first, then the age of the last read.
    fn readiness(&self) -> Result<(), IamEventsNotReady> {
        let (state, reason, observed_at) = {
            let tail = self.tail.borrow();
            (tail.state, tail.reason, tail.observed_at)
        };
        match (state, reason) {
            (IamState::Running, _) => self.fresh(observed_at),
            (_, Some(reason)) => Err(IamEventsNotReady::NotRunning(reason)),
            (_, None) => Err(IamEventsNotReady::NotRunning(IamReason::Starting)),
        }
    }

    /// Whether `observed_at` is known and at most `stale_after` old; an instant later than now
    /// (a wall clock stepped back) counts as age 0.
    fn fresh(&self, observed_at: Option<SystemTime>) -> Result<(), IamEventsNotReady> {
        let now = self.clock.now();
        observed_at
            .filter(|at| now.duration_since(*at).unwrap_or(Duration::ZERO) <= self.stale_after)
            .map(|_at| ())
            .ok_or(IamEventsNotReady::Stale)
    }
}

#[async_trait::async_trait]
impl HealthProbe for IamEventsProbe {
    fn dependency(&self) -> Dependency {
        Dependency::IamEvents
    }

    async fn check(&self) -> Result<(), BoxError> {
        // The rule reads a watch channel and the clock port: its answer is ready at once.
        std::future::ready(self.readiness().map_err(BoxError::from)).await
    }
}

#[cfg(test)]
mod tests;
