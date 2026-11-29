//! The metrics port: what the node counts about its event stream, behind a trait so that the
//! use cases never name an exporter.
//!
//! Every label value is of a fixed set: a [`Transport`], a [`ReadOperation`], a static reject
//! reason or an event type of the catalog (the adapter maps any other type to one `other`
//! series). A value a client chooses, such as the types a subscriber asks for, a user id or a
//! project id, is never a label.

use std::fmt::Debug;
use std::time::Duration;

use crate::value_object::event_type::EventType;

/// The transport of a streaming connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Transport {
    /// Server-Sent Events on `/api/events/stream`.
    Sse,
    /// WebSocket on `/api/events/ws`.
    Ws,
    /// GraphQL subscription over Server-Sent Events on `/api/graphql`.
    GraphqlSse,
}

impl Transport {
    /// Every transport, in label order.
    pub const ALL: [Self; 3] = [Self::GraphqlSse, Self::Sse, Self::Ws];

    /// The label value and the transport field of the log entries: `sse`, `ws` or `graphql-sse`.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Sse => "sse",
            Self::Ws => "ws",
            Self::GraphqlSse => "graphql-sse",
        }
    }
}

/// The read of the topic that failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ReadOperation {
    /// The metadata read that checks the topic and its partition count.
    Metadata,
    /// The read of the log start and the last stable offset.
    Watermarks,
    /// The long poll of the tail.
    Fetch,
    /// The reader refused a seek.
    Seek,
    /// The page read of a replay.
    Replay,
}

impl ReadOperation {
    /// Every operation, in label order.
    pub const ALL: [Self; 5] = [
        Self::Fetch,
        Self::Metadata,
        Self::Replay,
        Self::Seek,
        Self::Watermarks,
    ];

    /// The label value: `metadata`, `watermarks`, `fetch`, `seek` or `replay`.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Metadata => "metadata",
            Self::Watermarks => "watermarks",
            Self::Fetch => "fetch",
            Self::Seek => "seek",
            Self::Replay => "replay",
        }
    }
}

/// What the event stream records. Every method is a plain update that never waits and never
/// fails, so a use case calls it on its hot path.
pub trait StreamMetrics: Debug + Send + Sync {
    /// The tail read a valid event of this type.
    fn event_in(&self, event_type: &EventType);

    /// The hub queued an event of this type for `subscribers` connections.
    fn event_delivered(&self, event_type: &EventType, subscribers: usize);

    /// One event took `elapsed` to reach the queues of every subscriber of its type.
    fn fan_out(&self, elapsed: Duration);

    /// `count` subscribers fell more than their buffer behind with one event.
    fn subscribers_behind(&self, count: usize);

    /// The tail skipped a record that is not a valid event, for this fixed reason.
    fn record_rejected(&self, reason: &'static str);

    /// Retention overtook the tail, which jumped to the log start.
    fn retention_loss(&self);

    /// A connection of this transport was closed because it did not take its data in time.
    fn slow_client_disconnected(&self, transport: Transport);

    /// A read of the topic failed.
    fn kafka_read_failed(&self, operation: ReadOperation);

    /// A connection of this transport was registered.
    fn connection_opened(&self, transport: Transport);

    /// A connection of this transport ended.
    fn connection_closed(&self, transport: Transport);

    /// A replay began to wait for a permit to read Kafka.
    fn replay_queued(&self);

    /// A replay left the wait: it got its permit or it was dropped.
    fn replay_dequeued(&self);
}

/// The metrics that record nothing: the default of a node wired without an exporter.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NoMetrics;

impl StreamMetrics for NoMetrics {
    fn event_in(&self, _event_type: &EventType) {}

    fn event_delivered(&self, _event_type: &EventType, _subscribers: usize) {}

    fn fan_out(&self, _elapsed: Duration) {}

    fn subscribers_behind(&self, _count: usize) {}

    fn record_rejected(&self, _reason: &'static str) {}

    fn retention_loss(&self) {}

    fn slow_client_disconnected(&self, _transport: Transport) {}

    fn kafka_read_failed(&self, _operation: ReadOperation) {}

    fn connection_opened(&self, _transport: Transport) {}

    fn connection_closed(&self, _transport: Transport) {}

    fn replay_queued(&self) {}

    fn replay_dequeued(&self) {}
}

#[cfg(test)]
mod tests;
