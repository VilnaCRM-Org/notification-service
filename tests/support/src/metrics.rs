//! A [`StreamMetrics`] double that records every call, in order.
//!
//! The double is a shared handle: a clone sees the same calls, so a test keeps a clone after it
//! hands the double to the code under test.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use event_stream_domain::{EventType, ReadOperation, StreamMetrics, Transport};

/// One call made to a [`RecordingMetrics`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetricCall {
    /// `event_in` with the type name.
    EventIn(String),
    /// `event_delivered` with the type name and the number of subscribers.
    EventDelivered(String, usize),
    /// `fan_out`; the time itself is not compared.
    FanOut,
    /// `subscribers_behind`.
    SubscribersBehind(usize),
    /// `record_rejected`.
    RecordRejected(&'static str),
    /// `retention_loss`.
    RetentionLoss,
    /// `slow_client_disconnected`.
    SlowClientDisconnected(Transport),
    /// `kafka_read_failed`.
    KafkaReadFailed(ReadOperation),
    /// `connection_opened`.
    ConnectionOpened(Transport),
    /// `connection_closed`.
    ConnectionClosed(Transport),
    /// `replay_queued`.
    ReplayQueued,
    /// `replay_dequeued`.
    ReplayDequeued,
}

/// A [`StreamMetrics`] that appends every call to a list.
#[derive(Debug, Clone, Default)]
pub struct RecordingMetrics {
    calls: Arc<Mutex<Vec<MetricCall>>>,
}

impl RecordingMetrics {
    /// A double without calls.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Every call so far, oldest first.
    #[must_use]
    pub fn calls(&self) -> Vec<MetricCall> {
        self.locked().clone()
    }

    /// How many calls equal `call`.
    #[must_use]
    pub fn count(&self, call: &MetricCall) -> usize {
        self.locked().iter().filter(|seen| *seen == call).count()
    }

    fn push(&self, call: MetricCall) {
        self.locked().push(call);
    }

    fn locked(&self) -> MutexGuard<'_, Vec<MetricCall>> {
        self.calls.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl StreamMetrics for RecordingMetrics {
    fn event_in(&self, event_type: &EventType) {
        self.push(MetricCall::EventIn(event_type.as_str().to_owned()));
    }

    fn event_delivered(&self, event_type: &EventType, subscribers: usize) {
        self.push(MetricCall::EventDelivered(
            event_type.as_str().to_owned(),
            subscribers,
        ));
    }

    fn fan_out(&self, _elapsed: Duration) {
        self.push(MetricCall::FanOut);
    }

    fn subscribers_behind(&self, count: usize) {
        self.push(MetricCall::SubscribersBehind(count));
    }

    fn record_rejected(&self, reason: &'static str) {
        self.push(MetricCall::RecordRejected(reason));
    }

    fn retention_loss(&self) {
        self.push(MetricCall::RetentionLoss);
    }

    fn slow_client_disconnected(&self, transport: Transport) {
        self.push(MetricCall::SlowClientDisconnected(transport));
    }

    fn kafka_read_failed(&self, operation: ReadOperation) {
        self.push(MetricCall::KafkaReadFailed(operation));
    }

    fn connection_opened(&self, transport: Transport) {
        self.push(MetricCall::ConnectionOpened(transport));
    }

    fn connection_closed(&self, transport: Transport) {
        self.push(MetricCall::ConnectionClosed(transport));
    }

    fn replay_queued(&self) {
        self.push(MetricCall::ReplayQueued);
    }

    fn replay_dequeued(&self) {
        self.push(MetricCall::ReplayDequeued);
    }
}

#[cfg(test)]
mod tests;
