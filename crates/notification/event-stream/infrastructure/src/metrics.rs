//! The Prometheus adapter of the metrics port: lock-free counters and one histogram, rendered in
//! the text exposition format.
//!
//! Every series is declared when the registry is built: one per event type of the catalog plus
//! `(other)` for any other type, one per [`Transport`], one per [`ReadOperation`] and one per
//! reject reason. No series is ever created from a value a client chose, so the number of series
//! is bounded by the configuration and the code.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use event_stream_domain::{
    EventType, IamClosureReason, IamHeader, IamMetrics, IamOutcome, ReadOperation, StreamMetrics,
    Transport,
};

use self::iam::IamRegistry;

pub use self::exposition::{CONTENT_TYPE, Exposition, Kind};

mod exposition;
mod iam;

/// The label value of every event type that is not in the catalog.
pub const OTHER_TYPE: &str = "(other)";

/// The upper bounds of the fan-out histogram, in nanoseconds, with the text of their `le` label.
const BUCKETS: [(u64, &str); 14] = [
    (50_000, "0.00005"),
    (100_000, "0.0001"),
    (250_000, "0.00025"),
    (500_000, "0.0005"),
    (1_000_000, "0.001"),
    (2_500_000, "0.0025"),
    (5_000_000, "0.005"),
    (10_000_000, "0.01"),
    (25_000_000, "0.025"),
    (50_000_000, "0.05"),
    (100_000_000, "0.1"),
    (250_000_000, "0.25"),
    (500_000_000, "0.5"),
    (1_000_000_000, "1"),
];

const NANOS_PER_SECOND: u64 = 1_000_000_000;

/// The text of `nanos` as seconds with nine decimals, without a float.
fn seconds(nanos: u64) -> String {
    format!(
        "{}.{:09}",
        nanos / NANOS_PER_SECOND,
        nanos % NANOS_PER_SECOND
    )
}

/// Counters of a fixed key set.
#[derive(Debug)]
struct Counters<K: Ord>(BTreeMap<K, AtomicU64>);

impl<K: Ord + Copy> Counters<K> {
    fn new(keys: impl IntoIterator<Item = K>) -> Self {
        Self(
            keys.into_iter()
                .map(|key| (key, AtomicU64::new(0)))
                .collect(),
        )
    }

    fn add(&self, key: K, count: u64) {
        if let Some(counter) = self.0.get(&key) {
            counter.fetch_add(count, Ordering::Relaxed);
        }
    }
}

/// Counters per event type of the catalog and one for every other type.
#[derive(Debug)]
struct TypeCounters {
    known: BTreeMap<String, AtomicU64>,
    other: AtomicU64,
}

impl TypeCounters {
    fn new(types: &[EventType]) -> Self {
        Self {
            known: types
                .iter()
                .map(|event_type| (event_type.as_str().to_owned(), AtomicU64::new(0)))
                .collect(),
            other: AtomicU64::new(0),
        }
    }

    fn add(&self, event_type: &EventType, count: u64) {
        let counter = self.known.get(event_type.as_str()).unwrap_or(&self.other);
        counter.fetch_add(count, Ordering::Relaxed);
    }

    fn write(&self, out: &mut Exposition, name: &str, help: &str) {
        out.family(name, help, Kind::Counter);
        for (event_type, counter) in &self.known {
            out.sample(
                name,
                &[("event_type", event_type)],
                &counter.load(Ordering::Relaxed),
            );
        }
        out.sample(
            name,
            &[("event_type", OTHER_TYPE)],
            &self.other.load(Ordering::Relaxed),
        );
    }
}

/// The histogram of the fan-out time: one counter per bucket (not cumulative), the sum in
/// nanoseconds and the count.
#[derive(Debug)]
struct Histogram {
    buckets: [AtomicU64; BUCKETS.len()],
    over: AtomicU64,
    sum_nanos: AtomicU64,
    count: AtomicU64,
}

impl Histogram {
    fn new() -> Self {
        Self {
            buckets: std::array::from_fn(|_index| AtomicU64::new(0)),
            over: AtomicU64::new(0),
            sum_nanos: AtomicU64::new(0),
            count: AtomicU64::new(0),
        }
    }

    fn observe(&self, elapsed: Duration) {
        let nanos = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        let slot = BUCKETS
            .iter()
            .position(|(bound, _label)| nanos <= *bound)
            .and_then(|index| self.buckets.get(index))
            .unwrap_or(&self.over);
        slot.fetch_add(1, Ordering::Relaxed);
        self.sum_nanos.fetch_add(nanos, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
    }

    fn write(&self, out: &mut Exposition, name: &str, help: &str) {
        out.family(name, help, Kind::Histogram);
        let bucket = format!("{name}_bucket");
        let mut cumulative = 0_u64;
        for ((_bound, label), count) in BUCKETS.iter().zip(&self.buckets) {
            cumulative = cumulative.saturating_add(count.load(Ordering::Relaxed));
            out.sample(&bucket, &[("le", label)], &cumulative);
        }
        let total = cumulative.saturating_add(self.over.load(Ordering::Relaxed));
        out.sample(&bucket, &[("le", "+Inf")], &total);
        out.sample(
            &format!("{name}_sum"),
            &[],
            &seconds(self.sum_nanos.load(Ordering::Relaxed)),
        );
        out.sample(&format!("{name}_count"), &[], &total);
    }
}

/// The registry of the event stream: implements [`StreamMetrics`] and writes the exposition of
/// what it recorded.
#[derive(Debug)]
pub struct PrometheusMetrics {
    events_in: TypeCounters,
    events_delivered: TypeCounters,
    fan_out: Histogram,
    behind: AtomicU64,
    rejected: Mutex<BTreeMap<&'static str, u64>>,
    retention_losses: AtomicU64,
    slow_disconnects: Counters<Transport>,
    read_errors: Counters<ReadOperation>,
    connections: BTreeMap<Transport, AtomicI64>,
    replays_waiting: AtomicI64,
    iam: IamRegistry,
}

impl PrometheusMetrics {
    /// A registry with a series for each of `event_types` (the catalog) and for each of
    /// `reject_reasons`.
    #[must_use]
    pub fn new(event_types: &[EventType], reject_reasons: &[&'static str]) -> Self {
        Self {
            events_in: TypeCounters::new(event_types),
            events_delivered: TypeCounters::new(event_types),
            fan_out: Histogram::new(),
            behind: AtomicU64::new(0),
            rejected: Mutex::new(reject_reasons.iter().map(|reason| (*reason, 0)).collect()),
            retention_losses: AtomicU64::new(0),
            slow_disconnects: Counters::new(Transport::ALL),
            read_errors: Counters::new(ReadOperation::ALL),
            connections: Transport::ALL
                .into_iter()
                .map(|transport| (transport, AtomicI64::new(0)))
                .collect(),
            replays_waiting: AtomicI64::new(0),
            iam: IamRegistry::new(),
        }
    }

    /// Writes every family this registry records.
    pub fn write(&self, out: &mut Exposition) {
        self.events_in.write(
            out,
            "notification_events_in_total",
            "Valid events the tail read, by event type of the catalog.",
        );
        self.events_delivered.write(
            out,
            "notification_events_delivered_total",
            "Frames queued for subscribers, by event type of the catalog.",
        );
        self.fan_out.write(
            out,
            "notification_fan_out_duration_seconds",
            "Time one event took to reach the queues of every subscriber of its type.",
        );
        out.single(
            "notification_subscribers_fell_behind_total",
            "Subscribers that fell more than their buffer behind with an event.",
            Kind::Counter,
            &self.behind.load(Ordering::Relaxed),
        );
        self.write_rejected(out);
        out.single(
            "notification_retention_losses_total",
            "Times retention overtook the tail, which jumped to the log start.",
            Kind::Counter,
            &self.retention_losses.load(Ordering::Relaxed),
        );
        write_labelled(
            out,
            "notification_slow_client_disconnects_total",
            "Connections closed because the client did not take its data in time.",
            "transport",
            self.slow_disconnects
                .0
                .iter()
                .map(|(transport, count)| (transport.label(), count.load(Ordering::Relaxed))),
        );
        write_labelled(
            out,
            "notification_kafka_read_errors_total",
            "Failed reads of the topic, by operation.",
            "operation",
            self.read_errors
                .0
                .iter()
                .map(|(operation, count)| (operation.label(), count.load(Ordering::Relaxed))),
        );
        self.write_gauges(out);
        self.iam.write(out);
    }

    fn write_rejected(&self, out: &mut Exposition) {
        let rejected = self
            .rejected
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        write_labelled(
            out,
            "notification_records_rejected_total",
            "Records the tail skipped because they are not valid events, by reason.",
            "reason",
            rejected.iter().map(|(reason, count)| (*reason, *count)),
        );
    }

    fn write_gauges(&self, out: &mut Exposition) {
        out.family(
            "notification_subscribers",
            "Registered streaming connections, by transport.",
            Kind::Gauge,
        );
        for (transport, count) in &self.connections {
            out.sample(
                "notification_subscribers",
                &[("transport", transport.label())],
                &count.load(Ordering::Relaxed).max(0),
            );
        }
        out.single(
            "notification_replay_queue_depth",
            "Replays waiting for a permit to read Kafka.",
            Kind::Gauge,
            &self.replays_waiting.load(Ordering::Relaxed).max(0),
        );
    }
}

/// A counter family with one label.
fn write_labelled<'a>(
    out: &mut Exposition,
    name: &str,
    help: &str,
    label: &str,
    samples: impl Iterator<Item = (&'a str, u64)>,
) {
    out.family(name, help, Kind::Counter);
    for (value, count) in samples {
        out.sample(name, &[(label, value)], &count);
    }
}

impl StreamMetrics for PrometheusMetrics {
    fn event_in(&self, event_type: &EventType) {
        self.events_in.add(event_type, 1);
    }

    fn event_delivered(&self, event_type: &EventType, subscribers: usize) {
        let count = u64::try_from(subscribers).unwrap_or(u64::MAX);
        self.events_delivered.add(event_type, count);
    }

    fn fan_out(&self, elapsed: Duration) {
        self.fan_out.observe(elapsed);
    }

    fn subscribers_behind(&self, count: usize) {
        let count = u64::try_from(count).unwrap_or(u64::MAX);
        self.behind.fetch_add(count, Ordering::Relaxed);
    }

    fn record_rejected(&self, reason: &'static str) {
        let mut rejected = self.rejected.lock().unwrap_or_else(PoisonError::into_inner);
        rejected
            .entry(reason)
            .and_modify(|count| *count = count.saturating_add(1))
            .or_insert(1);
        drop(rejected);
    }

    fn retention_loss(&self) {
        self.retention_losses.fetch_add(1, Ordering::Relaxed);
    }

    fn slow_client_disconnected(&self, transport: Transport) {
        self.slow_disconnects.add(transport, 1);
    }

    fn kafka_read_failed(&self, operation: ReadOperation) {
        self.read_errors.add(operation, 1);
    }

    fn connection_opened(&self, transport: Transport) {
        if let Some(count) = self.connections.get(&transport) {
            count.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn connection_closed(&self, transport: Transport) {
        if let Some(count) = self.connections.get(&transport) {
            count.fetch_sub(1, Ordering::Relaxed);
        }
    }

    fn replay_queued(&self) {
        self.replays_waiting.fetch_add(1, Ordering::Relaxed);
    }

    fn replay_dequeued(&self) {
        self.replays_waiting.fetch_sub(1, Ordering::Relaxed);
    }
}

impl IamMetrics for PrometheusMetrics {
    fn iam_event(&self, outcome: IamOutcome) {
        self.iam.iam_event(outcome);
    }

    fn iam_streams_closed(&self, reason: IamClosureReason, count: usize) {
        self.iam.iam_streams_closed(reason, count);
    }

    fn iam_tail_up(&self, up: bool) {
        self.iam.iam_tail_up(up);
    }

    fn iam_lag(&self, records: u64) {
        self.iam.iam_lag(records);
    }

    fn iam_close_duration(&self, elapsed: Duration) {
        self.iam.iam_close_duration(elapsed);
    }

    fn iam_restarted(&self) {
        self.iam.iam_restarted();
    }

    fn iam_header_invalid(&self, header: IamHeader) {
        self.iam.iam_header_invalid(header);
    }
}

#[cfg(test)]
mod tests;
