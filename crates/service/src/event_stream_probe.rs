//! The readiness probe of the event stream (FR-20).
//!
//! It lives in the composition root because the contexts `event-stream` and `health-check` may not
//! depend on each other. It reads the state the tail of this node publishes and the clock, never
//! the broker.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use event_stream_application::{TailState, TopicFault};
use event_stream_domain::Refusal;
use health_check_domain::{Dependency, FailureReason, HealthProbe, ReasonedFailure};
use shared_domain::{BoxError, Clock};
use tokio::sync::watch;

/// Why the event stream of this node is not ready; the text is the logged cause of the failing
/// probe, the health answer keeps the fixed message of [`Dependency::EventStream`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
enum EventStreamNotReady {
    /// The topic cannot be read during start-up, or a started node found a partition count other
    /// than one (ADR 0029); the text of the fault.
    #[error(transparent)]
    Fault(TopicFault),
    /// The tail has not reached its start goal yet.
    #[error("the node is starting")]
    Starting,
    /// The last successful watermark read is missing or older than the staleness bound.
    #[error("the topic is unreachable")]
    Unreachable,
    /// The connection fails in the TLS handshake: the broker certificate does not chain to the
    /// trusted authorities, or those cannot be loaded. Takes the place of `Fault(Unreachable)`
    /// and of `Unreachable`.
    #[error(
        "the TLS handshake with the broker failed: check that KAFKA_TLS_CA_FILE holds the \
         authority that signed the certificate of the broker"
    )]
    TlsRefused,
    /// The connection fails in the SASL exchange. Takes the place of `Fault(Unreachable)` and of
    /// `Unreachable`.
    #[error(
        "the broker rejected the SASL credentials: check KAFKA_SASL_USERNAME, KAFKA_SASL_PASSWORD \
         and KAFKA_SASL_MECHANISM"
    )]
    CredentialsRejected,
    /// The position was last at the end longer ago than the staleness bound, or never.
    #[error("the event tail is behind")]
    Behind,
}

impl EventStreamNotReady {
    /// The reason for a connection that the broker refused for its security.
    const fn refused(refusal: Refusal) -> Self {
        match refusal {
            Refusal::Tls => Self::TlsRefused,
            Refusal::Credentials => Self::CredentialsRejected,
        }
    }

    /// The reason the health answer names, for the two refusals of the broker.
    const fn reason(self) -> Option<FailureReason> {
        match self {
            Self::TlsRefused => Some(FailureReason::TlsHandshake),
            Self::CredentialsRejected => Some(FailureReason::Authentication),
            Self::Fault(_) | Self::Starting | Self::Unreachable | Self::Behind => None,
        }
    }

    /// The error of the probe: the reason wraps the not-ready text without changing it.
    fn into_error(self) -> BoxError {
        self.reason().map_or_else(
            || self.into(),
            |reason| ReasonedFailure::new(reason, Box::new(self)).into(),
        )
    }
}

/// Passes while the node is started and its tail observed the topic and was at its end at most
/// `stale_after` ago, by the clock port.
#[derive(Debug)]
pub struct EventStreamProbe {
    tail: watch::Receiver<TailState>,
    clock: Arc<dyn Clock>,
    stale_after: Duration,
}

impl EventStreamProbe {
    /// A probe of the state `tail` publishes, aged by `clock` against `stale_after`
    /// (`EVENT_TAIL_STALE_AFTER`).
    #[must_use]
    pub fn new(
        tail: watch::Receiver<TailState>,
        clock: Arc<dyn Clock>,
        stale_after: Duration,
    ) -> Self {
        Self {
            tail,
            clock,
            stale_after,
        }
    }

    /// Whether the readiness rule holds now, for the gauge of the metrics route.
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.readiness().is_ok()
    }

    /// The readiness rule: the first reason that holds, in the order fault, starting, unreachable,
    /// behind; [`Self::probe`] and [`Self::is_ready`] are its only callers outside the tests of
    /// this module.
    fn readiness(&self) -> Result<(), EventStreamNotReady> {
        // Copies the five fields the rule reads inside the borrow, so the whole state is never
        // cloned and the read lock of the channel is released before the clock is asked.
        let (fault, refusal, started, observed_at, caught_up_at) = {
            let state = self.tail.borrow();
            (
                state.fault,
                state.refusal,
                state.started,
                state.observed_at,
                state.caught_up_at,
            )
        };
        let now = self.clock.now();
        if let Some(fault) = fault {
            return Err(match (fault, refusal) {
                (TopicFault::Unreachable, Some(refusal)) => EventStreamNotReady::refused(refusal),
                (fault, _) => EventStreamNotReady::Fault(fault),
            });
        }
        if !started {
            return Err(EventStreamNotReady::Starting);
        }
        if !self.fresh(observed_at, now) {
            return Err(refusal.map_or(
                EventStreamNotReady::Unreachable,
                EventStreamNotReady::refused,
            ));
        }
        if !self.fresh(caught_up_at, now) {
            return Err(EventStreamNotReady::Behind);
        }
        Ok(())
    }

    /// Whether `at` is known and at most `stale_after` old at `now`; an instant later than `now`
    /// (a wall clock stepped back) counts as age 0.
    fn fresh(&self, at: Option<SystemTime>, now: SystemTime) -> bool {
        at.is_some_and(|at| now.duration_since(at).unwrap_or(Duration::ZERO) <= self.stale_after)
    }

    /// [`Self::readiness`] as the answer of [`HealthProbe::check`], which delegates to it.
    async fn probe(&self) -> Result<(), BoxError> {
        // The rule reads a watch channel and the clock port: its answer is ready at once.
        std::future::ready(self.readiness().map_err(EventStreamNotReady::into_error)).await
    }
}

#[async_trait::async_trait]
impl HealthProbe for EventStreamProbe {
    fn dependency(&self) -> Dependency {
        Dependency::EventStream
    }

    async fn check(&self) -> Result<(), BoxError> {
        self.probe().await
    }
}

#[cfg(test)]
mod tests;
