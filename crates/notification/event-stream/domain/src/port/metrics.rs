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

/// What the tail did with one record of the IAM topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum IamOutcome {
    /// The record closed streams or was recorded as a closure.
    Applied,
    /// The record is valid but concerns nothing this node closes.
    Ignored,
    /// The record is not a valid IAM event and was skipped.
    Rejected,
}

impl IamOutcome {
    /// Every outcome, in label order.
    pub const ALL: [Self; 3] = [Self::Applied, Self::Ignored, Self::Rejected];

    /// The label value: `applied`, `ignored` or `rejected`.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Applied => "applied",
            Self::Ignored => "ignored",
            Self::Rejected => "rejected",
        }
    }
}

/// Why streams were closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum IamClosureReason {
    /// A session was revoked.
    Session,
    /// Every session of a user was revoked.
    User,
    /// Every stream of the node was closed.
    Global,
    /// The tail lost records, so every stream was closed.
    Gap,
}

impl IamClosureReason {
    /// Every reason, in label order.
    pub const ALL: [Self; 4] = [Self::Gap, Self::Global, Self::Session, Self::User];

    /// The label value: `session`, `user`, `global` or `gap`.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Session => "session",
            Self::User => "user",
            Self::Global => "global",
            Self::Gap => "gap",
        }
    }
}

/// The identity header that was present but not valid.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum IamHeader {
    /// The subject.
    Subject,
    /// The kind of the subject.
    SubjectKind,
    /// The session.
    Session,
    /// The policy version.
    PolicyVersion,
}

impl IamHeader {
    /// Every header, in label order.
    pub const ALL: [Self; 4] = [
        Self::PolicyVersion,
        Self::Session,
        Self::Subject,
        Self::SubjectKind,
    ];

    /// The label value: `subject`, `subject_kind`, `session` or `policy_version`.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Subject => "subject",
            Self::SubjectKind => "subject_kind",
            Self::Session => "session",
            Self::PolicyVersion => "policy_version",
        }
    }
}

/// What the IAM tail records. Every label is of a fixed set, so no value of a record, a user or
/// a session is ever a label. Every method is a plain update that never waits and never fails.
pub trait IamMetrics: Debug + Send + Sync {
    /// The tail handled one record with this outcome.
    fn iam_event(&self, outcome: IamOutcome);

    /// `count` streams were closed for this reason.
    fn iam_streams_closed(&self, reason: IamClosureReason, count: usize);

    /// Whether the tail is reading the topic.
    fn iam_tail_up(&self, up: bool);

    /// The records between the tail and the end of the topic.
    fn iam_lag(&self, records: u64);

    /// One record took `elapsed` from its read to the return of the closing call.
    fn iam_close_duration(&self, elapsed: Duration);

    /// The IAM task restarted after a panic.
    fn iam_restarted(&self);

    /// A request carried an identity header that is not valid.
    fn iam_header_invalid(&self, header: IamHeader);
}

/// The IAM metrics that record nothing: the default of a node wired without an exporter.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NoIamMetrics;

impl IamMetrics for NoIamMetrics {
    fn iam_event(&self, _outcome: IamOutcome) {}

    fn iam_streams_closed(&self, _reason: IamClosureReason, _count: usize) {}

    fn iam_tail_up(&self, _up: bool) {}

    fn iam_lag(&self, _records: u64) {}

    fn iam_close_duration(&self, _elapsed: Duration) {}

    fn iam_restarted(&self) {}

    fn iam_header_invalid(&self, _header: IamHeader) {}
}

#[cfg(test)]
mod tests;
