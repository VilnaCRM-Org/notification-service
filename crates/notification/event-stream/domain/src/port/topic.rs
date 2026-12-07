//! The topic ports: the one-partition event topic, read without a consumer group.
//!
//! Rules every adapter of these ports keeps:
//!
//! 1. [`Batch::records`] holds only offsets at or above the requested position, ascending, and
//!    [`Batch::next`] is at least the requested position and at least the last offset plus 1.
//! 2. A call never waits without bound: it returns or fails with [`TopicError::Unavailable`] within
//!    the adapter's time limit.
//! 3. A position below the log start is reported as [`TopicError::BelowEarliest`], never skipped.
//! 4. The three traits are dyn-compatible and used as `Arc<dyn TopicProbe>`,
//!    `Box<dyn TopicTail>` and `Arc<dyn TopicReplay>`.
//! 5. A record batch the client cannot decode is [`TopicError::Unavailable`]: nothing is skipped.
//! 6. A connection the broker or the client refused for its security is still
//!    [`TopicError::Unavailable`]; the adapter names the [`Refusal`] in the error chain, which
//!    [`TopicError::refusal`] finds.

use std::error::Error;
use std::fmt::Debug;
use std::time::SystemTime;

use async_trait::async_trait;
use shared_domain::BoxError;

use crate::value_object::cursor::Cursor;
use crate::value_object::offset::Offset;
use crate::value_object::trace_parent::TraceParent;
use crate::value_object::watermarks::Watermarks;

/// A failed read of the topic.
#[derive(Debug, thiserror::Error)]
pub enum TopicError {
    /// The broker could not be read: connect, request, time-out, or any other client error.
    #[error("the topic is unavailable")]
    Unavailable(#[source] BoxError),
    /// The requested position is below the log start; `earliest` is the log start read just now.
    #[error("the position is below the earliest retained offset")]
    BelowEarliest {
        /// The log start offset.
        earliest: Cursor,
    },
}

impl TopicError {
    /// Why the broker refused the connection, when the error chain of an
    /// [`Unavailable`](Self::Unavailable) names a [`Refused`]; `None` for every other failure.
    #[must_use]
    pub fn refusal(&self) -> Option<Refusal> {
        let Self::Unavailable(source) = self else {
            return None;
        };
        let mut current: Option<&(dyn Error + 'static)> = Some(source.as_ref());
        while let Some(error) = current {
            if let Some(refused) = error.downcast_ref::<Refused>() {
                return Some(refused.refusal);
            }
            current = error.source();
        }
        None
    }
}

/// Why a connection was refused for its security rather than lost.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Refusal {
    /// The TLS handshake failed: the certificate of the broker does not chain to a trusted
    /// authority, the trusted authorities cannot be loaded, or the broker rejected a client
    /// certificate.
    #[error("the TLS handshake failed")]
    Tls,
    /// The broker rejected the SASL credentials.
    #[error("the SASL credentials were rejected")]
    Credentials,
}

/// The security refusal of a connection with the client's own error as its source, so that the
/// logged chain keeps the detail while [`TopicError::refusal`] finds the kind.
#[derive(Debug, thiserror::Error)]
#[error("{refusal}")]
pub struct Refused {
    /// The kind of the refusal.
    pub refusal: Refusal,
    /// The error of the client.
    #[source]
    pub source: BoxError,
}

/// One record of the partition; the key and every header but `traceparent` are not carried.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicRecord {
    /// The offset of the record.
    pub offset: Offset,
    /// The value; `None` for a record without a value.
    pub value: Option<Vec<u8>>,
    /// The Kafka timestamp of the record: the create time the producer set, or the append time
    /// of the broker, whichever the topic is configured with. Kafka's `-1` ("no timestamp") and
    /// any other timestamp before the Unix epoch is the epoch, so the effective time `E'` of a
    /// closure then falls back to its own effective time `E`.
    pub timestamp: SystemTime,
    /// The trace context the producer put in the `traceparent` header; `None` when the record has
    /// none or it is not a valid one of version `00`.
    pub traceparent: Option<TraceParent>,
}

/// Records at or above the requested position, in offset order, and the reader position after
/// them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Batch {
    /// The records, ascending by offset.
    pub records: Vec<TopicRecord>,
    /// The position to read next.
    pub next: Cursor,
}

/// The metadata reads of the topic.
#[async_trait]
pub trait TopicProbe: Debug + Send + Sync {
    /// The partition count of the topic; `None` when the metadata answer holds no such topic.
    ///
    /// # Errors
    ///
    /// Returns [`TopicError::Unavailable`] when the broker cannot be read.
    async fn partition_count(&self) -> Result<Option<u32>, TopicError>;

    /// The log start offset and the last stable offset of partition 0.
    ///
    /// # Errors
    ///
    /// Returns [`TopicError::Unavailable`] when the broker cannot be read.
    async fn watermarks(&self) -> Result<Watermarks, TopicError>;

    /// The first offset of partition 0 whose Kafka timestamp is at or after `time`; `None` when
    /// no record is that new (an empty topic included). A time before the Unix epoch is the
    /// epoch.
    ///
    /// # Errors
    ///
    /// Returns [`TopicError::Unavailable`] when the broker cannot be read, the topic does not
    /// exist or the connection is refused for its security.
    async fn offset_at(&self, time: SystemTime) -> Result<Option<Cursor>, TopicError>;
}

/// The reader of the tail of the topic, owned by one loop.
#[async_trait]
pub trait TopicTail: Debug + Send {
    /// Sets the reader position; always calls the client's seek, which also clears its fetch
    /// backoff.
    ///
    /// # Errors
    ///
    /// Returns [`TopicError::Unavailable`] when the client refuses the seek.
    async fn seek(&mut self, position: Cursor) -> Result<(), TopicError>;

    /// One long poll from the reader position; returns early with records, or empty after the
    /// wait.
    ///
    /// # Errors
    ///
    /// Returns [`TopicError::BelowEarliest`] when the position is below the log start and
    /// [`TopicError::Unavailable`] when the broker cannot be read.
    async fn fetch(&mut self) -> Result<Batch, TopicError>;
}

/// The reader of pages of older records, shared by the replays.
#[async_trait]
pub trait TopicReplay: Debug + Send + Sync {
    /// One page of records at positions at or above `from`: a seek, then one short poll.
    ///
    /// # Errors
    ///
    /// Returns [`TopicError::BelowEarliest`] when `from` is below the log start and
    /// [`TopicError::Unavailable`] when the broker cannot be read.
    async fn page(&self, from: Cursor) -> Result<Batch, TopicError>;
}

#[cfg(test)]
mod tests;
