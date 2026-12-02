//! The Prometheus adapter of the metrics port: lock-free counters and gauges, rendered in the text
//! exposition format (version 0.0.4).
//!
//! Every series is declared when the registry is built: one per [`SkipReason`] and one per
//! [`PublishOutcome`]. No series is ever created from a value of a notification, so an owner id, a
//! type and a parameter are never a label, and the number of series is fixed by the code.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use history_domain::{HistoryMetrics, PublishOutcome, SkipReason};

/// The registry of the history: implements [`HistoryMetrics`] and renders what it recorded.
#[derive(Debug)]
pub struct PrometheusHistoryMetrics {
    stored: AtomicU64,
    skipped: BTreeMap<SkipReason, AtomicU64>,
    swept: AtomicU64,
    unread_published: BTreeMap<PublishOutcome, AtomicU64>,
    database_up: AtomicBool,
    consumer_lag: AtomicU64,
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
            swept: AtomicU64::new(0),
            unread_published: PublishOutcome::ALL
                .into_iter()
                .map(|outcome| (outcome, AtomicU64::new(0)))
                .collect(),
            database_up: AtomicBool::new(false),
            consumer_lag: AtomicU64::new(0),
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
        [self.counters(&skipped, &published), self.gauges()].concat()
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
                "notification_history_swept_total",
                "Expired notifications removed by the retention sweep.",
                "counter",
                &[(String::new(), load(&self.swept))],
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

    fn swept(&self, count: u64) {
        self.swept.fetch_add(count, Ordering::Relaxed);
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
}

#[cfg(test)]
mod tests;
