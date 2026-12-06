//! The progress mark of the history consumer in the Valkey Cluster (decision D9).
//!
//! One key, `nh:{progress:<group>}`, written by a script that keeps the maximum and reads by `GET`.
//! The group is in the name so that two groups never share a mark. The key expires after three
//! times the refresh period, or after one idle round (the long-poll wait of the consumer) plus one
//! refresh period when that is longer, so that a consumer that is alive never lets its mark lapse
//! between two writes, and a consumer that stopped is a missing mark. No command touches
//! another key, and a call is bounded by the command timeout of the link.

use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use history_domain::{HistoryError, HistoryProgress, MAX_SYNC_KEY, WarningBound as _};

use super::key;
use super::link::{Failure, ValkeyLink};
use super::reply::{self, Mark};
use super::script;
use crate::kafka::ConsumerGroup;
use crate::warning::Bound;

/// How many refresh periods a mark lives without a write.
const LIVES_FOR_REFRESHES: u32 = 3;

/// The message of the warning for a failed call, the one of the store.
const FAILED: &str = "history database call failed";

/// The mark of the progress of one consumer group.
pub struct ValkeyProgress {
    link: ValkeyLink,
    key: String,
    ttl_ms: u64,
    warnings: Bound,
}

impl fmt::Debug for ValkeyProgress {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ValkeyProgress")
            .finish_non_exhaustive()
    }
}

impl ValkeyProgress {
    /// The mark of `group` over `link`, which expires after the longer of three times `refresh` and
    /// `fetch_wait` plus `refresh`: an idle consumer round takes up to `fetch_wait` to come back
    /// and write the mark again.
    #[must_use]
    pub fn new(
        link: ValkeyLink,
        group: &ConsumerGroup,
        refresh: Duration,
        fetch_wait: Duration,
    ) -> Self {
        let ttl = refresh
            .saturating_mul(LIVES_FOR_REFRESHES)
            .max(fetch_wait.saturating_add(refresh));
        Self {
            link,
            key: key::progress(group.as_str()),
            ttl_ms: u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX),
            warnings: Bound::default(),
        }
    }

    /// Logs the failure, at most one line per operation and reason in the interval of the bound.
    fn failed(&self, operation: &'static str, failure: Failure) -> HistoryError {
        let reason = failure.reason();
        if let Some(suppressed) = self.warnings.admit(operation, reason) {
            log_failure(operation, reason, suppressed);
        }
        HistoryError::Unavailable
    }

    /// An answer that is not shaped as the script writes it.
    fn malformed(&self, operation: &'static str) -> HistoryError {
        self.failed(operation, Failure::Server)
    }
}

fn log_failure(operation: &'static str, reason: &'static str, suppressed: u64) {
    tracing::warn!(operation, reason, suppressed, "{FAILED}");
}

#[async_trait]
impl HistoryProgress for ValkeyProgress {
    async fn record(&self, up_to: u64) -> Result<(), HistoryError> {
        let request = script::progress_record(&self.key, up_to.min(MAX_SYNC_KEY), self.ttl_ms);
        let answer = self
            .link
            .call(&request)
            .await
            .map_err(|failure| self.failed("progress_record", failure))?;
        match reply::mark(&answer) {
            Some(Mark::At(_)) => Ok(()),
            Some(Mark::Missing) | None => Err(self.malformed("progress_record")),
        }
    }

    async fn processed(&self) -> Result<Option<u64>, HistoryError> {
        let answer = self
            .link
            .call(&script::progress_read(&self.key))
            .await
            .map_err(|failure| self.failed("progress_read", failure))?;
        match reply::mark(&answer) {
            Some(Mark::Missing) => Ok(None),
            Some(Mark::At(position)) => Ok(Some(position)),
            None => Err(self.malformed("progress_read")),
        }
    }
}

#[cfg(test)]
mod tests;
