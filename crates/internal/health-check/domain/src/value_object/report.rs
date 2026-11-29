//! The outcome of probing every dependency.

use std::fmt;
use std::time::Duration;

use shared_domain::BoxError;

use super::dependency::Dependency;

/// The closed set of reasons a failing probe may name in the health answer.
///
/// The answer carries the fixed text of the variant, never the error behind it, so a caller
/// learns which kind of fault to look for and nothing about the infrastructure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureReason {
    /// The dependency answers, but the TLS handshake with it fails.
    TlsHandshake,
    /// The dependency answers, but it rejects the credentials of the service.
    Authentication,
}

impl FailureReason {
    /// The wire text of the reason; identical in every environment.
    #[must_use]
    pub const fn explanation(self) -> &'static str {
        match self {
            Self::TlsHandshake => "the TLS handshake failed",
            Self::Authentication => "authentication failed",
        }
    }
}

/// The error of a probe that names a [`FailureReason`].
///
/// It is transparent: its text and its source chain are those of the wrapped error, so the logged
/// cause is the same with and without the reason.
#[derive(Debug)]
pub struct ReasonedFailure {
    reason: FailureReason,
    source: BoxError,
}

impl ReasonedFailure {
    /// `source` as a failure that names `reason`.
    #[must_use]
    pub fn new(reason: FailureReason, source: BoxError) -> Self {
        Self { reason, source }
    }

    /// The reason the failure names.
    #[must_use]
    pub const fn reason(&self) -> FailureReason {
        self.reason
    }
}

impl fmt::Display for ReasonedFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.source, formatter)
    }
}

impl std::error::Error for ReasonedFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source.source()
    }
}

/// Why a probe counts as failed.
#[derive(Debug, thiserror::Error)]
pub enum ProbeFailureCause {
    /// The probe returned an error.
    #[error("probe failed")]
    Failed(#[source] BoxError),
    /// The probe did not finish within its deadline.
    #[error("probe timed out after {0:?}")]
    TimedOut(Duration),
}

impl ProbeFailureCause {
    /// The reason a [`ReasonedFailure`] in the error chain names; the first one, outermost first.
    #[must_use]
    pub fn reason(&self) -> Option<FailureReason> {
        let Self::Failed(source) = self else {
            return None;
        };
        let top: &(dyn std::error::Error + 'static) = source.as_ref();
        std::iter::successors(Some(top), |error| error.source())
            .find_map(|error| error.downcast_ref::<ReasonedFailure>())
            .map(ReasonedFailure::reason)
    }
}

/// One dependency that failed its probe.
#[derive(Debug)]
pub struct ProbeFailure {
    /// The failing dependency.
    pub dependency: Dependency,
    /// Why it failed; logged, never returned to the client.
    pub cause: ProbeFailureCause,
}

impl ProbeFailure {
    /// The message the health answer lists: the fixed message of the dependency, followed by the
    /// fixed text of the reason when the cause names one.
    #[must_use]
    pub fn message(&self) -> String {
        let message = self.dependency.failure_message();
        self.cause.reason().map_or_else(
            || message.to_owned(),
            |reason| format!("{message}: {}", reason.explanation()),
        )
    }
}

/// Every failure of one health check, in registration order.
#[derive(Debug, Default)]
pub struct HealthReport {
    failures: Vec<ProbeFailure>,
}

impl HealthReport {
    /// A report that holds `failures`.
    #[must_use]
    pub const fn new(failures: Vec<ProbeFailure>) -> Self {
        Self { failures }
    }

    /// Whether no probe failed.
    #[must_use]
    pub const fn is_healthy(&self) -> bool {
        self.failures.is_empty()
    }

    /// The failures in registration order.
    #[must_use]
    pub fn failures(&self) -> &[ProbeFailure] {
        &self.failures
    }
}

#[cfg(test)]
mod tests;
