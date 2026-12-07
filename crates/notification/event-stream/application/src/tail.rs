//! The tail of the event topic and its use case [`TailEvents`].
//!
//! [`TailEvents`] reads the topic into the memory window and the hub; this module also holds the
//! trait through which it reaches the hub, its settings and ports, the faults of the topic and the
//! state it publishes after every round.

use std::fmt::Debug;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use event_stream_domain::{
    Batch, Cursor, NoMetrics, Offset, ReadOperation, Refusal, StoredEvent, StreamMetrics,
    TopicError, TopicProbe, TopicRecord, TopicTail, TraceParent, Watermarks,
};
use shared_domain::{Clock, error_chain};
use tokio::sync::watch;
use tokio::time::Instant;

use crate::envelope::{RejectReason, parse_event};
use crate::trace::{NoTraceLink, TraceLink, delivery_span};
use crate::window::Window;

/// The receiver of the events the tail reads: the hub of this node.
pub trait EventPublisher: Debug + Send + Sync {
    /// The node reached its start goal: from now on the publisher accepts subscribers. Called once.
    fn started(&self, position: Cursor);

    /// Hands one event to the local subscribers. Never waits. Returns how many fell behind with it.
    fn publish(&self, event: &StoredEvent) -> usize;

    /// The tail passed offsets without a valid event (markers, invalid records): the position
    /// becomes the max of the current one and `position`.
    fn advance(&self, position: Cursor);
}

/// The settings of the tail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TailSettings {
    /// The largest record value the tail accepts, in bytes.
    pub max_data_bytes: usize,
    /// How many of the most recent offsets the node reads before it is ready (FR-20).
    pub start_events: u64,
}

/// The ports the tail uses; one struct so that its constructor stays under five arguments.
#[derive(Debug)]
pub struct TailPorts {
    /// The name of the topic the ports read; the log entries about the topic name it.
    pub topic: Arc<str>,
    /// The metadata reads of the topic.
    pub probe: Arc<dyn TopicProbe>,
    /// The reader of the tail of the topic.
    pub tail: Box<dyn TopicTail>,
    /// The source of the times the state records.
    pub clock: Arc<dyn Clock>,
}

/// Why a node cannot read its topic (design brief 3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TopicFault {
    /// The broker could not be read.
    #[error("the topic is unreachable")]
    Unreachable,
    /// The broker answered without the topic.
    #[error("the topic does not exist")]
    Missing,
    /// The topic has this number of partitions instead of one.
    #[error("the topic must have exactly one partition, it has {0}")]
    Partitions(u32),
}

/// What the tail publishes after every round (a `tokio::sync::watch` value; the tail drops the
/// sender when it stops).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TailState {
    /// Why the topic cannot be read, `None` when it can. A started node sets it to `Partitions`
    /// when a later check finds more than one partition (ADR 0029); it keeps reading partition 0.
    pub fault: Option<TopicFault>,
    /// Why the broker refused the connection of the last failed round for its security (a TLS or a
    /// credential failure); `None` after a round that succeeded or failed for another reason.
    pub refusal: Option<Refusal>,
    /// The position reached the start goal once (FR-20); never reset.
    pub started: bool,
    /// The reader position P; `None` before the first seek.
    pub position: Option<Cursor>,
    /// The log start L of the last successful watermark read.
    pub earliest: Option<Cursor>,
    /// The end E of the last successful watermark read.
    pub end: Option<Cursor>,
    /// The last watermark read succeeded.
    pub broker_reachable: bool,
    /// Successful watermark reads since the process started.
    pub observations: u64,
    /// The time of the last successful watermark read (from the `Clock` port).
    pub observed_at: Option<SystemTime>,
    /// The time of the last batch after which the position reached the goal (from the `Clock`
    /// port).
    pub caught_up_at: Option<SystemTime>,
    /// Invalid records skipped by the tail.
    pub rejected: u64,
    /// Jumps to the log start because retention overtook the tail.
    pub retention_losses: u64,
}

/// A round of the tail failed; the loop pauses before the next one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the round failed")]
pub struct RoundFailed;

/// Why a round failed: a read of the topic, or a topic that cannot be used (start-up only).
#[derive(Debug, thiserror::Error)]
pub(crate) enum RoundError {
    /// A read of the topic failed.
    #[error(transparent)]
    Read(#[from] TopicError),
    /// The broker answered, but the topic does not exist or has another partition count.
    #[error(transparent)]
    Fault(TopicFault),
}

impl RoundError {
    /// The fault of the topic that a failed start-up round shows.
    pub(crate) const fn fault(&self) -> TopicFault {
        match self {
            Self::Read(_) => TopicFault::Unreachable,
            Self::Fault(fault) => *fault,
        }
    }

    /// The security refusal behind a failed read, if there is one.
    pub(crate) fn refusal(&self) -> Option<Refusal> {
        match self {
            Self::Read(error) => error.refusal(),
            Self::Fault(_) => None,
        }
    }
}

/// The first error of a tail round; the later steps of the round still run.
#[derive(Debug, Default)]
struct FirstError(Option<TopicError>);

impl FirstError {
    /// Keeps the error of `result` unless an earlier step already failed.
    fn keep(&mut self, result: Result<(), TopicError>) {
        if let Err(error) = result
            && self.0.is_none()
        {
            self.0 = Some(error);
        }
    }

    /// The outcome of the round: the position it reached, or its first error.
    fn into_result(self, position: Cursor) -> Result<Cursor, RoundError> {
        self.0
            .map_or(Ok(position), |error| Err(RoundError::Read(error)))
    }
}

/// What the fetch of a tail round gave.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fetched {
    /// A batch with at least one record.
    Records,
    /// A batch without records.
    Empty,
    /// The position was below the log start and jumped to it.
    Jumped,
    /// The topic was unavailable.
    Failed,
}

/// What the watermark observation of a tail round gave.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Observed {
    /// The round did not need the watermarks.
    Skipped,
    /// The read failed.
    Failed,
    /// The read passed; `after_failure` when the read before it had failed.
    Read {
        /// The end of the topic.
        end: Cursor,
        /// The previous watermark read had failed.
        after_failure: bool,
    },
}

/// Whether the rounds of the tail have succeeded, for the transition log entries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Health {
    /// No round has succeeded yet.
    Unproven,
    /// The last round succeeded.
    Succeeding,
    /// The rounds fail since one that succeeded; `event tail failed` was written.
    Failing,
}

/// Reads the topic into the memory window and the publisher, one round at a time: the start-up
/// steps until the first seek, then tail rounds ("Algorithms" 1 and 2 of the design).
///
/// The loop around [`TailEvents::round`] pauses after a failed round and stops the tail; every
/// log entry of the tail is written here (NFR-15). Times come only from the clock port. The
/// sender of the published [`TailState`] is dropped with the tail.
#[derive(Debug)]
pub struct TailEvents {
    probe: Arc<dyn TopicProbe>,
    tail: Box<dyn TopicTail>,
    clock: Arc<dyn Clock>,
    window: Arc<Window>,
    publisher: Arc<dyn EventPublisher>,
    sender: watch::Sender<TailState>,
    state: TailState,
    settings: TailSettings,
    metrics: Arc<dyn StreamMetrics>,
    trace_link: Arc<dyn TraceLink>,
    goal: Cursor,
    last_attempt: Instant,
    health: Health,
    last_fault: Option<TopicFault>,
    topic: Arc<str>,
    last_partition_check: Instant,
    partitions_entry: Option<PartitionsEntry>,
}

/// The log entry a round writes, once it has published the state, about a change of the partition
/// count of a started node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PartitionsEntry {
    /// The topic has this number of partitions instead of one.
    Invalid(u32),
    /// The topic has one partition again.
    Recovered,
}

impl TailEvents {
    /// The watermark period of the tail rounds (FR-21).
    pub const OBSERVE_EVERY: Duration = Duration::from_secs(1);

    /// How often a started node reads the partition count of the topic again (ADR 0029): a
    /// partition added while the node runs fails its readiness within this period.
    pub const PARTITIONS_CHECK_EVERY: Duration = Duration::from_secs(10);

    /// The tail and the receiver of the state it publishes after every round.
    #[must_use]
    pub fn new(
        ports: TailPorts,
        window: Arc<Window>,
        publisher: Arc<dyn EventPublisher>,
        settings: TailSettings,
    ) -> (Self, watch::Receiver<TailState>) {
        let (sender, receiver) = watch::channel(TailState::default());
        let events = Self {
            probe: ports.probe,
            tail: ports.tail,
            clock: ports.clock,
            window,
            publisher,
            sender,
            state: TailState::default(),
            settings,
            metrics: Arc::new(NoMetrics),
            trace_link: Arc::new(NoTraceLink),
            goal: Cursor::START,
            last_attempt: Instant::now(),
            health: Health::Unproven,
            last_fault: None,
            topic: ports.topic,
            last_partition_check: Instant::now(),
            partitions_entry: None,
        };
        (events, receiver)
    }

    /// The tail with its counts recorded in `metrics`: events in, rejected records per reason,
    /// jumps because of retention and failed reads of the topic per operation.
    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<dyn StreamMetrics>) -> Self {
        self.metrics = metrics;
        self
    }

    /// The tail whose delivery spans are children of the producer's trace through `link`: an event
    /// whose record carries a valid `traceparent` is held and published inside the span
    /// `event.deliver`.
    #[must_use]
    pub fn with_trace_link(mut self, link: Arc<dyn TraceLink>) -> Self {
        self.trace_link = link;
        self
    }

    /// One round: the start-up steps until the first seek, then a tail round. The state is
    /// published at the end of every round. The entries of a change of the fault, of readiness
    /// or of health (`event topic invalid`, `event topic unreachable`, `event tail ready`,
    /// `event tail failed`, `event tail recovered`) are written only after it, so that whoever
    /// reads one of them already finds the state it describes on the status route (FR-17,
    /// FR-20). The entries of single records and jumps (`event record rejected`,
    /// `events lost to retention`, `subscribers fell behind`) are written while the round reads,
    /// so the first two can come before the published state holds the `rejected` and
    /// `retention_losses` counts they add to.
    ///
    /// # Errors
    ///
    /// Returns [`RoundFailed`] when a step of the round failed; the loop pauses before the next
    /// round.
    pub async fn round(&mut self) -> Result<(), RoundFailed> {
        let was_started = self.state.started;
        let (result, fault_changed) = match self.state.position {
            None => self.start_up().await,
            Some(position) => (self.tail_round(position).await, false),
        };
        self.state.refusal = result.as_ref().err().and_then(RoundError::refusal);
        self.sender.send_replace(self.state.clone());
        if fault_changed && let Err(error) = &result {
            log_fault(&self.topic, error);
        }
        self.log_partitions();
        self.log_ready(was_started);
        self.note_health(&result);
        if result.is_ok() {
            Ok(())
        } else {
            Err(RoundFailed)
        }
    }

    /// The start-up steps; a fault is recorded, and the round learns whether it changed.
    async fn start_up(&mut self) -> (Result<Cursor, RoundError>, bool) {
        let result = self.first_seek().await;
        let changed = result.as_ref().is_err_and(|error| self.note_fault(error));
        (result, changed)
    }

    /// The metadata check, the first observation, the start position and the first seek.
    async fn first_seek(&mut self) -> Result<Cursor, RoundError> {
        check_topic(self.probe.as_ref(), self.metrics.as_ref()).await?;
        let watermarks = self.observe().await?;
        let start = watermarks
            .earliest
            .max(watermarks.end.rewound_by(self.settings.start_events));
        self.window.restart(start);
        self.seek(start).await?;
        self.state.position = Some(start);
        self.state.fault = None;
        self.last_fault = None;
        self.last_partition_check = Instant::now();
        self.catch_up(start);
        Ok(start)
    }

    /// Moves the reader to `position`; a refused seek is counted.
    async fn seek(&mut self, position: Cursor) -> Result<(), TopicError> {
        let sought = self.tail.seek(position).await;
        if sought.is_err() {
            self.metrics.kafka_read_failed(ReadOperation::Seek);
        }
        sought
    }

    /// Records the fault of a failed start-up round; returns whether it differs from the last, so
    /// that the round logs it once it has published it.
    fn note_fault(&mut self, error: &RoundError) -> bool {
        let fault = error.fault();
        if fault == TopicFault::Unreachable {
            self.state.broker_reachable = false;
        }
        self.state.fault = Some(fault);
        let changed = self.last_fault != Some(fault);
        self.last_fault = Some(fault);
        changed
    }

    /// The fetch, the observation when it is due and the re-seek when it is due.
    async fn tail_round(&mut self, from: Cursor) -> Result<Cursor, RoundError> {
        let mut errors = FirstError::default();
        let (position, fetched) = match self.tail.fetch().await {
            Ok(batch) => self.take_batch(&batch),
            Err(TopicError::BelowEarliest { earliest }) => (
                self.jump(from, earliest, &mut errors).await,
                Fetched::Jumped,
            ),
            Err(error) => {
                self.metrics.kafka_read_failed(ReadOperation::Fetch);
                errors.keep(Err(error));
                (from, Fetched::Failed)
            }
        };
        self.state.position = Some(position);
        let observed = self.observe_when_due(fetched, &mut errors).await;
        if reseek_due(fetched, observed, position) {
            errors.keep(self.seek(position).await);
        }
        self.recheck_partitions().await;
        errors.into_result(position)
    }

    /// Reads the partition count again when [`Self::PARTITIONS_CHECK_EVERY`] has passed since the
    /// last read: a count other than one is the fault `Partitions`, which fails the readiness probe
    /// while the node keeps reading partition 0; one partition again clears it. A topic that is
    /// missing or a read that fails changes nothing, because the watermark reads report it.
    async fn recheck_partitions(&mut self) {
        if self.last_partition_check.elapsed() < Self::PARTITIONS_CHECK_EVERY {
            return;
        }
        self.last_partition_check = Instant::now();
        let Ok(Some(count)) = self.probe.partition_count().await else {
            return;
        };
        let fault = (count != 1).then_some(TopicFault::Partitions(count));
        if self.last_fault == fault {
            return;
        }
        self.last_fault = fault;
        self.state.fault = fault;
        self.partitions_entry = Some(fault.map_or(PartitionsEntry::Recovered, |_| {
            PartitionsEntry::Invalid(count)
        }));
    }

    /// Writes the entry of a change of the partition count that the round found, once the state
    /// is published.
    fn log_partitions(&mut self) {
        match self.partitions_entry.take() {
            Some(PartitionsEntry::Invalid(count)) => log_partitions_invalid(&self.topic, count),
            Some(PartitionsEntry::Recovered) => log_partitions_recovered(&self.topic),
            None => {}
        }
    }

    /// Hands the records of the batch to the window and, once started, to the publisher; the
    /// position becomes the batch's next position.
    fn take_batch(&mut self, batch: &Batch) -> (Cursor, Fetched) {
        let fetched = if batch.records.is_empty() {
            Fetched::Empty
        } else {
            Fetched::Records
        };
        let behind = batch
            .records
            .iter()
            .map(|record| self.take_record(record))
            .fold(0, usize::saturating_add);
        self.publisher.advance(batch.next);
        if behind > 0 {
            log_fell_behind(behind);
        }
        self.catch_up(batch.next);
        (batch.next, fetched)
    }

    /// One record: a valid event is held, an invalid record is counted and logged. Returns how
    /// many subscribers fell behind with it.
    fn take_record(&mut self, record: &TopicRecord) -> usize {
        let value = record.value.as_deref();
        match parse_event(record.offset, value, self.settings.max_data_bytes) {
            Ok(event) => {
                self.metrics.event_in(&event.event_type);
                self.hold(event, record.traceparent.as_ref())
            }
            Err(reason) => {
                self.reject(record.offset, reason);
                0
            }
        }
    }

    /// Pushes the event to the window first and then, once started, publishes it; all inside the
    /// span of its delivery when the record carried a trace.
    fn hold(&self, event: StoredEvent, traceparent: Option<&TraceParent>) -> usize {
        let span = delivery_span(&event, traceparent, self.trace_link.as_ref());
        let _delivery = span.enter();
        let event = Arc::new(event);
        self.window.push(Arc::clone(&event));
        let behind = if self.state.started {
            self.publisher.publish(&event)
        } else {
            0
        };
        span.record("subscribers.behind", behind);
        behind
    }

    fn reject(&mut self, offset: Offset, reason: RejectReason) {
        self.state.rejected = self.state.rejected.saturating_add(1);
        self.metrics.record_rejected(reason.label());
        log_record_rejected(offset, reason);
    }

    /// Retention overtook the position: it jumps to the log start.
    async fn jump(&mut self, from: Cursor, earliest: Cursor, errors: &mut FirstError) -> Cursor {
        log_lost_to_retention(from, earliest);
        self.state.retention_losses = self.state.retention_losses.saturating_add(1);
        self.metrics.retention_loss();
        errors.keep(self.seek(earliest).await);
        self.publisher.advance(earliest);
        earliest
    }

    /// Reads the watermarks when the fetch brought no record or the last attempt is
    /// [`Self::OBSERVE_EVERY`] old.
    async fn observe_when_due(&mut self, fetched: Fetched, errors: &mut FirstError) -> Observed {
        if fetched == Fetched::Records && self.last_attempt.elapsed() < Self::OBSERVE_EVERY {
            return Observed::Skipped;
        }
        let after_failure = !self.state.broker_reachable;
        match self.observe().await {
            Ok(watermarks) => Observed::Read {
                end: watermarks.end,
                after_failure,
            },
            Err(error) => {
                errors.keep(Err(error));
                Observed::Failed
            }
        }
    }

    /// One watermark read, recorded in the state.
    async fn observe(&mut self) -> Result<Watermarks, TopicError> {
        self.last_attempt = Instant::now();
        let read = self.probe.watermarks().await;
        match &read {
            Ok(watermarks) => self.note_watermarks(*watermarks),
            Err(_) => self.note_watermarks_failed(),
        }
        read
    }

    fn note_watermarks_failed(&mut self) {
        self.state.broker_reachable = false;
        self.metrics.kafka_read_failed(ReadOperation::Watermarks);
    }

    fn note_watermarks(&mut self, watermarks: Watermarks) {
        self.goal = watermarks.end;
        self.state.broker_reachable = true;
        self.state.earliest = Some(watermarks.earliest);
        self.state.end = Some(watermarks.end);
        self.state.observations = self.state.observations.saturating_add(1);
        self.state.observed_at = Some(self.clock.now());
    }

    /// At or above the goal: the node caught up now and, the first time, it is started; the round
    /// logs `event tail ready` once it has published that.
    fn catch_up(&mut self, position: Cursor) {
        if position < self.goal {
            return;
        }
        self.state.caught_up_at = Some(self.clock.now());
        if !self.state.started {
            self.state.started = true;
            self.publisher.started(position);
        }
    }

    /// Logs `event tail ready` when the round started the node, at the position it started at.
    fn log_ready(&self, was_started: bool) {
        if !was_started
            && self.state.started
            && let Some(position) = self.state.position
        {
            log_tail_ready(position);
        }
    }

    /// Logs the first failed round after a success and the first success after a logged failure;
    /// called after the round published its state.
    fn note_health(&mut self, result: &Result<Cursor, RoundError>) {
        self.health = match (self.health, result) {
            (Health::Failing, Ok(position)) => {
                log_tail_recovered(*position);
                Health::Succeeding
            }
            (Health::Unproven | Health::Succeeding, Ok(_)) => Health::Succeeding,
            (Health::Succeeding, Err(error)) => {
                log_tail_failed(error);
                Health::Failing
            }
            (health @ (Health::Unproven | Health::Failing), Err(_)) => health,
        };
    }
}

/// The topic must exist with exactly one partition; the node never creates it (FR-17). A failed
/// metadata read is counted in `metrics`, a topic that cannot be used is not.
async fn check_topic(
    probe: &dyn TopicProbe,
    metrics: &dyn StreamMetrics,
) -> Result<(), RoundError> {
    match probe.partition_count().await {
        Ok(Some(1)) => Ok(()),
        Ok(Some(count)) => Err(RoundError::Fault(TopicFault::Partitions(count))),
        Ok(None) => Err(RoundError::Fault(TopicFault::Missing)),
        Err(error) => {
            metrics.kafka_read_failed(ReadOperation::Metadata);
            Err(error.into())
        }
    }
}

/// The re-seek of a tail round clears the client's fetch backoff (FR-21): after a failed fetch,
/// after a successful watermark read that follows a failed one, and after an empty fetch below
/// the end.
fn reseek_due(fetched: Fetched, observed: Observed, position: Cursor) -> bool {
    let fetch_failed = fetched == Fetched::Failed;
    match observed {
        Observed::Read { end, after_failure } => {
            fetch_failed || after_failure || (fetched == Fetched::Empty && end > position)
        }
        Observed::Skipped | Observed::Failed => fetch_failed,
    }
}

fn log_fault(topic: &str, error: &RoundError) {
    match error.fault() {
        TopicFault::Unreachable => log_topic_unreachable(error),
        TopicFault::Missing => log_topic_missing(topic),
        TopicFault::Partitions(count) => log_partitions_invalid(topic, count),
    }
}

fn log_topic_unreachable(error: &RoundError) {
    tracing::warn!(error = %error_chain(error), "event topic unreachable");
}

fn log_topic_missing(topic: &str) {
    tracing::error!(reason = "topic-not-found", topic, "event topic invalid");
}

/// The entry names the topic and the number of partitions it has, so that an operator sees what
/// to fix without reading the broker.
fn log_partitions_invalid(topic: &str, partitions: u32) {
    let reason = "partition-count";
    tracing::error!(reason, topic, partitions, "event topic invalid");
}

fn log_partitions_recovered(topic: &str) {
    tracing::info!(topic, partitions = 1_u32, "event topic valid again");
}

fn log_tail_ready(position: Cursor) {
    tracing::info!(position = position.value(), "event tail ready");
}

fn log_tail_failed(error: &RoundError) {
    tracing::warn!(error = %error_chain(error), "event tail failed");
}

fn log_tail_recovered(position: Cursor) {
    tracing::info!(position = position.value(), "event tail recovered");
}

fn log_lost_to_retention(from: Cursor, to: Cursor) {
    let distance = to.distance_from(from);
    let (from, to) = (from.value(), to.value());
    tracing::error!(from, to, distance, "events lost to retention");
}

fn log_record_rejected(offset: Offset, reason: RejectReason) {
    tracing::warn!(offset = offset.value(), reason = %reason, "event record rejected");
}

fn log_fell_behind(count: usize) {
    tracing::warn!(count, "subscribers fell behind");
}

#[cfg(test)]
mod tests;
