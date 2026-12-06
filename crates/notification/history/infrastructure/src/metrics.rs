//! The Prometheus adapter of the metrics port: lock-free counters and gauges, rendered in the text
//! exposition format (version 0.0.4).
//!
//! Every series is declared when the registry is built: one per [`SkipReason`], one per
//! [`PublishOutcome`] and one per value of the catch-up enums. No series is ever created from a
//! value of a notification, so an owner id, a cursor, a type and a parameter are never a label, and
//! the number of series is fixed by the code.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use history_domain::{
    CatchUpFrameKind, CatchUpMode, CatchUpResult, CatchUpStreamOutcome, HistoryMetrics,
    PublishOutcome, SkipReason,
};

/// The registry of the history: implements [`HistoryMetrics`] and renders what it recorded.
#[derive(Debug)]
pub struct PrometheusHistoryMetrics {
    stored: AtomicU64,
    skipped: BTreeMap<SkipReason, AtomicU64>,
    unread_published: BTreeMap<PublishOutcome, AtomicU64>,
    database_up: AtomicBool,
    consumer_lag: AtomicU64,
    catch_up_requests: BTreeMap<(CatchUpMode, CatchUpResult), AtomicU64>,
    catch_up_streams: BTreeMap<CatchUpStreamOutcome, AtomicU64>,
    catch_up_frames: BTreeMap<CatchUpFrameKind, AtomicU64>,
}

impl Default for PrometheusHistoryMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl PrometheusHistoryMetrics {
    /// A registry with every series at zero; the database counts as down until a use succeeds.
    #[must_use]
    pub fn new() -> Self {
        Self {
            stored: AtomicU64::new(0),
            skipped: SkipReason::ALL
                .into_iter()
                .map(|reason| (reason, AtomicU64::new(0)))
                .collect(),
            unread_published: PublishOutcome::ALL
                .into_iter()
                .map(|outcome| (outcome, AtomicU64::new(0)))
                .collect(),
            database_up: AtomicBool::new(false),
            consumer_lag: AtomicU64::new(0),
            catch_up_requests: CatchUpMode::ALL
                .into_iter()
                .flat_map(|mode| CatchUpResult::ALL.map(|result| (mode, result)))
                .map(|key| (key, AtomicU64::new(0)))
                .collect(),
            catch_up_streams: CatchUpStreamOutcome::ALL
                .into_iter()
                .map(|outcome| (outcome, AtomicU64::new(0)))
                .collect(),
            catch_up_frames: CatchUpFrameKind::ALL
                .into_iter()
                .map(|kind| (kind, AtomicU64::new(0)))
                .collect(),
        }
    }

    /// The families of the history in the text exposition format.
    #[must_use]
    pub fn render(&self) -> String {
        let skipped: Vec<(String, u64)> = self
            .skipped
            .iter()
            .map(|(reason, counter)| (format!("{{reason=\"{}\"}}", reason.label()), load(counter)))
            .collect();
        let published: Vec<(String, u64)> = self
            .unread_published
            .iter()
            .map(|(outcome, counter)| {
                (
                    format!("{{outcome=\"{}\"}}", outcome.label()),
                    load(counter),
                )
            })
            .collect();
        [
            self.counters(&skipped, &published),
            self.catch_up_counters(),
            self.gauges(),
        ]
        .concat()
    }

    /// The three families of the catch-up (decision D14).
    fn catch_up_counters(&self) -> String {
        let requests: Vec<(String, u64)> = self
            .catch_up_requests
            .iter()
            .map(|((mode, result), counter)| {
                (
                    format!(
                        "{{mode=\"{}\",outcome=\"{}\"}}",
                        mode.label(),
                        result.label()
                    ),
                    load(counter),
                )
            })
            .collect();
        let streams: Vec<(String, u64)> = self
            .catch_up_streams
            .iter()
            .map(|(outcome, counter)| {
                (
                    format!("{{outcome=\"{}\"}}", outcome.label()),
                    load(counter),
                )
            })
            .collect();
        let frames: Vec<(String, u64)> = self
            .catch_up_frames
            .iter()
            .map(|(kind, counter)| (format!("{{kind=\"{}\"}}", kind.label()), load(counter)))
            .collect();
        [
            family(
                "notification_catch_up_requests_total",
                "Catch-up requests of the history, by mode and outcome.",
                "counter",
                &requests,
            ),
            family(
                "notification_catch_up_streams_total",
                "Catch-up streams that finished their check and replay, by outcome.",
                "counter",
                &streams,
            ),
            family(
                "notification_catch_up_frames_total",
                "Frames the replay of a catch-up stream counted, by kind.",
                "counter",
                &frames,
            ),
        ]
        .concat()
    }

    fn counters(&self, skipped: &[(String, u64)], published: &[(String, u64)]) -> String {
        [
            family(
                "notification_history_stored_total",
                "Notifications stored by the history consumer.",
                "counter",
                &[(String::new(), load(&self.stored))],
            ),
            family(
                "notification_history_skipped_total",
                "Records the history consumer did not store, by reason.",
                "counter",
                skipped,
            ),
            family(
                "notification_history_unread_published_total",
                "Unread-count records written to the topic, by outcome.",
                "counter",
                published,
            ),
        ]
        .concat()
    }

    fn gauges(&self) -> String {
        [
            family(
                "notification_history_database_up",
                "1 while the last use of the history database succeeded.",
                "gauge",
                &[(
                    String::new(),
                    u64::from(self.database_up.load(Ordering::Relaxed)),
                )],
            ),
            family(
                "notification_history_consumer_lag",
                "Records the history consumer is behind the end of the topic.",
                "gauge",
                &[(String::new(), load(&self.consumer_lag))],
            ),
        ]
        .concat()
    }
}

fn load(counter: &AtomicU64) -> u64 {
    counter.load(Ordering::Relaxed)
}

/// One family: its HELP and TYPE lines, then a line per `(labels, value)` sample.
fn family(name: &str, help: &str, kind: &str, samples: &[(String, u64)]) -> String {
    let lines = samples
        .iter()
        .map(|(labels, value)| format!("{name}{labels} {value}\n"))
        .collect::<Vec<_>>()
        .concat();
    format!("# HELP {name} {help}\n# TYPE {name} {kind}\n{lines}")
}

impl HistoryMetrics for PrometheusHistoryMetrics {
    fn stored(&self, count: usize) {
        let count = u64::try_from(count).unwrap_or(u64::MAX);
        self.stored.fetch_add(count, Ordering::Relaxed);
    }

    fn skipped(&self, reason: SkipReason) {
        // Every reason is declared in `new`, so the lookup cannot miss.
        self.skipped.get(&reason).into_iter().for_each(|counter| {
            counter.fetch_add(1, Ordering::Relaxed);
        });
    }

    fn unread_published(&self, outcome: PublishOutcome) {
        // Every outcome is declared in `new`, so the lookup cannot miss.
        self.unread_published
            .get(&outcome)
            .into_iter()
            .for_each(|counter| {
                counter.fetch_add(1, Ordering::Relaxed);
            });
    }

    fn database_up(&self, up: bool) {
        self.database_up.store(up, Ordering::Relaxed);
    }

    fn consumer_lag(&self, records: u64) {
        self.consumer_lag.store(records, Ordering::Relaxed);
    }

    fn catch_up_request(&self, mode: CatchUpMode, result: CatchUpResult) {
        // Every pair is declared in `new`, so the lookup cannot miss.
        self.catch_up_requests
            .get(&(mode, result))
            .into_iter()
            .for_each(|counter| {
                counter.fetch_add(1, Ordering::Relaxed);
            });
    }

    fn catch_up_stream(&self, outcome: CatchUpStreamOutcome) {
        // Every outcome is declared in `new`, so the lookup cannot miss.
        self.catch_up_streams
            .get(&outcome)
            .into_iter()
            .for_each(|counter| {
                counter.fetch_add(1, Ordering::Relaxed);
            });
    }

    fn catch_up_frames(&self, kind: CatchUpFrameKind, count: u64) {
        // Every kind is declared in `new`, so the lookup cannot miss.
        self.catch_up_frames
            .get(&kind)
            .into_iter()
            .for_each(|counter| {
                counter.fetch_add(count, Ordering::Relaxed);
            });
    }
}

#[cfg(test)]
mod tests;
