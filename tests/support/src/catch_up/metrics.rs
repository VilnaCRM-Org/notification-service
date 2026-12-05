//! A recording double of the port `CatchUpMetrics`.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use event_stream_domain::{CatchUpFrame, CatchUpMetrics, CatchUpOutcome};

#[derive(Debug, Default)]
struct Counts {
    streams: BTreeMap<CatchUpOutcome, u64>,
    frames: BTreeMap<CatchUpFrame, u64>,
}

/// Records every call; a clone shares the counts.
#[derive(Debug, Clone, Default)]
pub struct RecordingCatchUpMetrics {
    counts: Arc<Mutex<Counts>>,
}

impl RecordingCatchUpMetrics {
    /// A recorder that has seen nothing.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn counts(&self) -> MutexGuard<'_, Counts> {
        self.counts.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// How many streams ended their check and replay with `outcome`.
    #[must_use]
    pub fn stream_count(&self, outcome: CatchUpOutcome) -> u64 {
        self.counts().streams.get(&outcome).copied().unwrap_or(0)
    }

    /// How many frames of `kind` the replays counted.
    #[must_use]
    pub fn frame_count(&self, kind: CatchUpFrame) -> u64 {
        self.counts().frames.get(&kind).copied().unwrap_or(0)
    }
}

impl CatchUpMetrics for RecordingCatchUpMetrics {
    fn stream(&self, outcome: CatchUpOutcome) {
        self.counts()
            .streams
            .entry(outcome)
            .and_modify(|seen| *seen = seen.saturating_add(1))
            .or_insert(1);
    }

    fn frames(&self, kind: CatchUpFrame, count: u64) {
        self.counts()
            .frames
            .entry(kind)
            .and_modify(|seen| *seen = seen.saturating_add(count))
            .or_insert(count);
    }
}

#[cfg(test)]
mod tests;
