//! The IAM families of the registry: what the tail of the IAM topic records, every series
//! declared at construction from the fixed label sets of the port.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use event_stream_domain::{IamClosureReason, IamHeader, IamMetrics, IamOutcome};

use super::{Counters, Exposition, Histogram, Kind, write_labelled};

/// The counters, the two gauges and the histogram of the IAM tail.
#[derive(Debug)]
pub(super) struct IamRegistry {
    events: Counters<IamOutcome>,
    closed: Counters<IamClosureReason>,
    up: AtomicBool,
    lag: AtomicU64,
    close_duration: Histogram,
    restarts: AtomicU64,
    invalid_headers: Counters<IamHeader>,
}

impl IamRegistry {
    pub(super) fn new() -> Self {
        Self {
            events: Counters::new(IamOutcome::ALL),
            closed: Counters::new(IamClosureReason::ALL),
            up: AtomicBool::new(false),
            lag: AtomicU64::new(0),
            close_duration: Histogram::new(),
            restarts: AtomicU64::new(0),
            invalid_headers: Counters::new(IamHeader::ALL),
        }
    }

    /// Writes the seven families.
    pub(super) fn write(&self, out: &mut Exposition) {
        write_labelled(
            out,
            "notification_iam_events_in_total",
            "Records of the IAM topic the tail handled, by outcome.",
            "outcome",
            self.events
                .0
                .iter()
                .map(|(outcome, count)| (outcome.label(), count.load(Ordering::Relaxed))),
        );
        write_labelled(
            out,
            "notification_iam_streams_closed_total",
            "Streams closed by a record of the IAM topic, by reason.",
            "reason",
            self.closed
                .0
                .iter()
                .map(|(reason, count)| (reason.label(), count.load(Ordering::Relaxed))),
        );
        self.write_state(out);
        write_labelled(
            out,
            "notification_iam_identity_headers_invalid_total",
            "Identity headers that were present but not valid, by header.",
            "header",
            self.invalid_headers
                .0
                .iter()
                .map(|(header, count)| (header.label(), count.load(Ordering::Relaxed))),
        );
    }

    fn write_state(&self, out: &mut Exposition) {
        out.single(
            "notification_iam_events_tail_up",
            "1 while the IAM tail is reading its topic, 0 otherwise.",
            Kind::Gauge,
            &u8::from(self.up.load(Ordering::Relaxed)),
        );
        out.single(
            "notification_iam_events_lag",
            "Records between the IAM tail and the end of its topic.",
            Kind::Gauge,
            &self.lag.load(Ordering::Relaxed),
        );
        self.close_duration.write(
            out,
            "notification_iam_close_duration_seconds",
            "Time from the read of an IAM record to the return of the closing call for it.",
        );
        out.single(
            "notification_iam_events_restarts_total",
            "Restarts of the IAM task after a panic.",
            Kind::Counter,
            &self.restarts.load(Ordering::Relaxed),
        );
    }
}

impl IamMetrics for IamRegistry {
    fn iam_event(&self, outcome: IamOutcome) {
        self.events.add(outcome, 1);
    }

    fn iam_streams_closed(&self, reason: IamClosureReason, count: usize) {
        self.closed
            .add(reason, u64::try_from(count).unwrap_or(u64::MAX));
    }

    fn iam_tail_up(&self, up: bool) {
        self.up.store(up, Ordering::Relaxed);
    }

    fn iam_lag(&self, records: u64) {
        self.lag.store(records, Ordering::Relaxed);
    }

    fn iam_close_duration(&self, elapsed: Duration) {
        self.close_duration.observe(elapsed);
    }

    fn iam_restarted(&self) {
        self.restarts.fetch_add(1, Ordering::Relaxed);
    }

    fn iam_header_invalid(&self, header: IamHeader) {
        self.invalid_headers.add(header, 1);
    }
}

#[cfg(test)]
mod tests;
