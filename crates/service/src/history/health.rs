//! The readiness of the history, as the status route reports it, and the metrics decorator that
//! keeps it up to date.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};

use history_domain::{
    CatchUpFrameKind, CatchUpMode, CatchUpResult, CatchUpStreamOutcome, HistoryMetrics,
    HistoryState, HistoryStatus, HistoryStatusSource, PublishOutcome, SkipReason,
};

/// The database has not been used yet.
const UNKNOWN: u8 = 0;
/// The last use of the database succeeded.
const UP: u8 = 1;
/// The last use of the database failed.
const DOWN: u8 = 2;

/// What the history knows about itself: whether it is enabled, how the last use of the database
/// ended, whether the consumer is running and how often a loop was restarted.
#[derive(Debug)]
pub struct HistoryHealth {
    enabled: bool,
    database: AtomicU8,
    consumer: AtomicBool,
    restarts: AtomicU64,
}

impl HistoryHealth {
    /// The health of a history that runs: no use of the database yet and no consumer yet.
    #[must_use]
    pub const fn enabled() -> Self {
        Self {
            enabled: true,
            database: AtomicU8::new(UNKNOWN),
            consumer: AtomicBool::new(false),
            restarts: AtomicU64::new(0),
        }
    }

    /// The health of a history that is disabled: always `degraded`, database and consumer down.
    #[must_use]
    pub const fn disabled() -> Self {
        Self {
            enabled: false,
            database: AtomicU8::new(UNKNOWN),
            consumer: AtomicBool::new(false),
            restarts: AtomicU64::new(0),
        }
    }

    /// Records how the last use of the database ended.
    pub fn database_up(&self, up: bool) {
        self.database
            .store(if up { UP } else { DOWN }, Ordering::Relaxed);
    }

    /// Records whether the consumer is running.
    pub fn consumer_running(&self, running: bool) {
        self.consumer.store(running, Ordering::Relaxed);
    }

    /// Counts one restart of a loop.
    pub fn restarted(&self) {
        self.restarts.fetch_add(1, Ordering::Relaxed);
    }

    /// How often a loop was restarted since the start.
    #[must_use]
    pub fn restarts(&self) -> u64 {
        self.restarts.load(Ordering::Relaxed)
    }
}

impl HistoryStatusSource for HistoryHealth {
    /// `degraded` while disabled, or when the database or the consumer is down; `starting` until
    /// the database has been used once; `ready` otherwise.
    fn status(&self) -> HistoryStatus {
        if !self.enabled {
            return HistoryStatus {
                state: HistoryState::Degraded,
                database_reachable: false,
                consumer_running: false,
            };
        }
        let database = self.database.load(Ordering::Relaxed);
        let consumer_running = self.consumer.load(Ordering::Relaxed);
        let state = match (database, consumer_running) {
            (UNKNOWN, _consumer) => HistoryState::Starting,
            (UP, true) => HistoryState::Ready,
            _down => HistoryState::Degraded,
        };
        HistoryStatus {
            state,
            database_reachable: database == UP,
            consumer_running,
        }
    }
}

/// Forwards every metric to `inner` and records the state of the database in `health`.
#[derive(Debug)]
pub struct StatusMetrics {
    health: Arc<HistoryHealth>,
    inner: Arc<dyn HistoryMetrics>,
}

impl StatusMetrics {
    /// The decorator of `inner` that feeds `health`.
    #[must_use]
    pub fn new(health: Arc<HistoryHealth>, inner: Arc<dyn HistoryMetrics>) -> Self {
        Self { health, inner }
    }
}

impl HistoryMetrics for StatusMetrics {
    fn stored(&self, count: usize) {
        self.inner.stored(count);
    }

    fn skipped(&self, reason: SkipReason) {
        self.inner.skipped(reason);
    }

    fn unread_published(&self, outcome: PublishOutcome) {
        self.inner.unread_published(outcome);
    }

    fn database_up(&self, up: bool) {
        self.health.database_up(up);
        self.inner.database_up(up);
    }

    fn consumer_lag(&self, records: u64) {
        self.inner.consumer_lag(records);
    }

    fn catch_up_request(&self, mode: CatchUpMode, result: CatchUpResult) {
        self.inner.catch_up_request(mode, result);
    }

    fn catch_up_stream(&self, outcome: CatchUpStreamOutcome) {
        self.inner.catch_up_stream(outcome);
    }

    fn catch_up_frames(&self, kind: CatchUpFrameKind, count: u64) {
        self.inner.catch_up_frames(kind, count);
    }
}

#[cfg(test)]
mod tests;
