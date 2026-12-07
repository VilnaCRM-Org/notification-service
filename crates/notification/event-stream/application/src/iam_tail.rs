//! The tail of the IAM topic and its use case [`TailIamEvents`] (D1, D5 to D7, D9).
//!
//! [`TailIamEvents`] reads the topic `IAM_EVENTS_TOPIC` with the ports of the event tail and no
//! consumer group, maps each record to a closure ([`parse_iam_record`]) and hands it, in offset
//! order and from its own task, to the [`StreamCloser`]. It never touches the window, the
//! publisher or the start goal of delivery, and nothing it does can stop delivery (NFR-2). The
//! position, the boot instant and the published state live in [`IamShared`], so that a restarted
//! task goes on from the last position without a second boot lookup.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use event_stream_domain::{
    Batch, Closure, ClosureTarget, Cursor, EventType, IamClosureReason, IamMetrics, IamOutcome,
    NoIamMetrics, Offset, TopicError, TopicProbe, TopicRecord, TopicTail, Watermarks,
};
use shared_domain::{Clock, error_chain};
use tokio::sync::watch;
use tokio::time::Instant;

use crate::http::hub::StreamCloser;
use crate::iam::{IamRecord, IamRejectReason, parse_iam_record};
use crate::tail::{RoundError, RoundFailed, TailEvents, TopicFault};

mod state;
mod supervisor;

pub use state::{IamReason, IamSettings, IamShared, IamState, IamTailState};
pub use supervisor::{MakeTail, supervise_iam};

/// The ports the IAM tail uses; one struct so that its constructor stays under five arguments.
#[derive(Debug)]
pub struct IamPorts {
    /// The name of the topic the ports read; the log entries name it.
    pub topic: Arc<str>,
    /// The metadata reads of the topic.
    pub probe: Arc<dyn TopicProbe>,
    /// The reader of the tail of the topic; it is the tail's own and is sought by it.
    pub tail: Box<dyn TopicTail>,
    /// The source of the times the closures and the state record.
    pub clock: Arc<dyn Clock>,
    /// The hub, which ends the streams.
    pub closer: Arc<dyn StreamCloser>,
}

/// Whether the reader of the tail stands at its position.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reader {
    /// A round has to look the topic over and seek the reader.
    Adrift,
    /// The reader was sought and no round failed since.
    Positioned,
}

/// Whether the last round failed, for the transition log entries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Health {
    /// The last round succeeded, or none has run.
    Well,
    /// The last round failed; `IAM tail failed` was written.
    Failing,
}

/// What the fetch of a tail round gave.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fetched {
    /// A batch with at least one record.
    Records,
    /// A batch without records, or a jump to the log start.
    Quiet,
}

/// Reads the IAM topic and ends the streams its records revoke, one round at a time.
///
/// The loop around [`TailIamEvents::round`] is [`TailIamEvents::run`]; it pauses after a failed
/// round. Times come only from the clock port.
#[derive(Debug)]
pub struct TailIamEvents {
    probe: Arc<dyn TopicProbe>,
    tail: Box<dyn TopicTail>,
    clock: Arc<dyn Clock>,
    closer: Arc<dyn StreamCloser>,
    metrics: Arc<dyn IamMetrics>,
    shared: Arc<IamShared>,
    settings: IamSettings,
    topic: Arc<str>,
    state: IamTailState,
    /// The next offset to read; meaningful once `positioned`.
    position: Cursor,
    /// The boot lookup was made, in this life or in an earlier one.
    positioned: bool,
    /// Whether the reader stands at `position`.
    reader: Reader,
    /// The number of partitions of the topic when it is not one.
    partitions: Option<u32>,
    health: Health,
    last_attempt: Instant,
    last_partition_check: Instant,
}

impl TailIamEvents {
    /// How often a started tail reads the partition count of the topic again.
    pub const PARTITIONS_CHECK_EVERY: Duration = TailEvents::PARTITIONS_CHECK_EVERY;

    /// A tail that starts where `shared` says, or looks up `B - lookback` when it says nothing.
    #[must_use]
    pub fn new(ports: IamPorts, shared: Arc<IamShared>, settings: IamSettings) -> Self {
        Self {
            probe: ports.probe,
            tail: ports.tail,
            clock: ports.clock,
            closer: ports.closer,
            metrics: Arc::new(NoIamMetrics),
            position: shared.position().unwrap_or(Cursor::START),
            positioned: shared.position().is_some(),
            state: shared.state(),
            shared,
            settings,
            topic: ports.topic,
            reader: Reader::Adrift,
            partitions: None,
            health: Health::Well,
            last_attempt: Instant::now(),
            last_partition_check: Instant::now(),
        }
    }

    /// The tail with its counts recorded in `metrics`.
    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<dyn IamMetrics>) -> Self {
        self.metrics = metrics;
        self
    }

    /// Rounds until `stop` is set, pausing `retry_delay` after a failed one. Every wait and every
    /// round ends at once when the flag is set, and the task yields after every round so that a
    /// reader that never waits cannot starve the runtime. A panic ends the task early;
    /// [`supervise_iam`] starts it again.
    pub async fn run(mut self, retry_delay: Duration, mut stop: watch::Receiver<bool>) {
        loop {
            let Some(outcome) = until_stopped(&mut stop, self.round()).await else {
                return;
            };
            if outcome.is_err()
                && until_stopped(&mut stop, tokio::time::sleep(retry_delay))
                    .await
                    .is_none()
            {
                return;
            }
            tokio::task::yield_now().await;
        }
    }

    /// One round: the start-up steps until the reader stands at the position, then a tail round.
    /// The state is published at the end of every round; a failed round leaves the reader to be
    /// sought again by the next one, which keeps the position.
    ///
    /// # Errors
    ///
    /// Returns [`RoundFailed`] when a step of the round failed; the loop pauses before the next.
    pub async fn round(&mut self) -> Result<(), RoundFailed> {
        let result = match self.reader {
            Reader::Positioned => self.tail_round().await,
            Reader::Adrift => self.start_up().await,
        };
        self.finish(result)
    }

    /// The metadata check, the first watermarks, the position and the seek.
    async fn start_up(&mut self) -> Result<(), RoundError> {
        self.check_topic().await?;
        let watermarks = self.observe().await?;
        let position = if self.positioned {
            self.position
        } else {
            first_position(self.probe.as_ref(), self.boot_lookup(), watermarks).await?
        };
        self.move_to(position);
        self.note_lag(watermarks.end);
        self.tail.seek(position).await?;
        self.reader = Reader::Positioned;
        self.last_partition_check = Instant::now();
        Ok(())
    }

    /// The topic must exist; more than one partition is a fault that is reported while partition
    /// 0 is still read.
    async fn check_topic(&mut self) -> Result<(), RoundError> {
        let count = self
            .probe
            .partition_count()
            .await?
            .ok_or(RoundError::Fault(TopicFault::Missing))?;
        self.set_partitions(wrong_count(count));
        Ok(())
    }

    /// The instant of the first lookup: the boot instant minus the lookback; `None` when that is
    /// not a time.
    fn boot_lookup(&self) -> Option<SystemTime> {
        self.shared.boot().checked_sub(self.settings.lookback)
    }

    /// The fetch, the jump of a gap, the observation when it is due and the partition check.
    async fn tail_round(&mut self) -> Result<(), RoundError> {
        let fetched = match self.tail.fetch().await {
            Ok(batch) => self.take_batch(&batch),
            Err(TopicError::BelowEarliest { earliest }) => {
                self.jump(earliest).await?;
                Fetched::Quiet
            }
            Err(error) => return Err(error.into()),
        };
        self.observe_when_due(fetched).await?;
        self.recheck_partitions().await;
        Ok(())
    }

    /// Applies the records of the batch in offset order; the position becomes the batch's next.
    fn take_batch(&mut self, batch: &Batch) -> Fetched {
        let read_at = Instant::now();
        for record in &batch.records {
            self.apply(record, read_at);
        }
        self.move_to(batch.next);
        if batch.records.is_empty() {
            Fetched::Quiet
        } else {
            Fetched::Records
        }
    }

    /// One record: a closure is applied, an ignored record and an invalid one are counted.
    fn apply(&mut self, record: &TopicRecord, read_at: Instant) {
        match parse_iam_record(record.value.as_deref()) {
            Ok(IamRecord::Close {
                closure,
                event_type,
            }) => self.apply_closure(closure, &event_type, record, read_at),
            Ok(IamRecord::Ignored) => self.metrics.iam_event(IamOutcome::Ignored),
            Err(reason) => self.reject(record.offset, reason),
        }
        self.move_to(after(record.offset));
    }

    /// Ends the streams of a closure whose effective time is `E' = max(E, timestamp)`, clamped to
    /// the horizon of the window like the hub clamps the mark it keeps (D5, D10), and writes the
    /// entry `iam event applied` (FR-17).
    fn apply_closure(
        &self,
        closure: Closure,
        event_type: &EventType,
        record: &TopicRecord,
        read_at: Instant,
    ) {
        let horizon = self.settings.window().effective_horizon(self.clock.now());
        let closure = Closure::new(
            closure.target,
            closure.effective.max(record.timestamp).min(horizon),
            closure.policy_version,
        );
        let ended = self.close(&closure, closure_reason(&closure.target), read_at);
        self.metrics.iam_event(IamOutcome::Applied);
        log_event_applied(event_type, record.offset, ended);
    }

    /// Calls the closer from this task, like `publish`: the closures stay in order and the
    /// observed duration holds no scheduling of a blocking pool.
    /// Returns the number of streams the closure ended; the count is kept in the shared part at
    /// once, so a panic of a later record does not lose it.
    fn close(&self, closure: &Closure, reason: IamClosureReason, read_at: Instant) -> usize {
        let ended = self.closer.close_streams(closure, self.settings.window());
        self.metrics.iam_close_duration(read_at.elapsed());
        self.metrics.iam_streams_closed(reason, ended);
        self.shared.add_closed(ended);
        ended
    }

    fn reject(&self, offset: Offset, reason: IamRejectReason) {
        self.shared.add_rejected();
        self.metrics.iam_event(IamOutcome::Rejected);
        log_record_rejected(offset, reason);
    }

    /// Retention overtook the position (D7): every stream registered now ends once, the position
    /// jumps to the log start. The position moves before the seek, so a refused seek does not end
    /// the streams a second time.
    async fn jump(&mut self, earliest: Cursor) -> Result<(), RoundError> {
        let read_at = Instant::now();
        log_lost_to_retention(self.position, earliest);
        let closure = Closure::new(ClosureTarget::All, self.clock.now(), None);
        let _ended = self.close(&closure, IamClosureReason::Gap, read_at);
        self.move_to(earliest);
        self.tail.seek(earliest).await?;
        Ok(())
    }

    /// Reads the watermarks when the fetch brought no record or the last attempt is
    /// [`TailEvents::OBSERVE_EVERY`] old.
    async fn observe_when_due(&mut self, fetched: Fetched) -> Result<(), RoundError> {
        if fetched == Fetched::Records && self.last_attempt.elapsed() < TailEvents::OBSERVE_EVERY {
            return Ok(());
        }
        let watermarks = self.observe().await?;
        self.note_lag(watermarks.end);
        Ok(())
    }

    /// One watermark read, recorded in the state.
    async fn observe(&mut self) -> Result<Watermarks, RoundError> {
        self.last_attempt = Instant::now();
        let watermarks = self.probe.watermarks().await?;
        self.state.end = Some(watermarks.end);
        self.state.observed_at = Some(self.clock.now());
        Ok(watermarks)
    }

    fn note_lag(&self, end: Cursor) {
        self.metrics.iam_lag(end.distance_from(self.position));
    }

    /// Reads the partition count again when [`Self::PARTITIONS_CHECK_EVERY`] has passed since the
    /// last read; a topic that is missing or a read that fails changes nothing, because the
    /// watermark reads report it.
    async fn recheck_partitions(&mut self) {
        if self.last_partition_check.elapsed() < Self::PARTITIONS_CHECK_EVERY {
            return;
        }
        self.last_partition_check = Instant::now();
        if let Ok(Some(count)) = self.probe.partition_count().await {
            self.set_partitions(wrong_count(count));
        }
    }

    /// Records the partition count when it is not one and logs a change of it.
    fn set_partitions(&mut self, partitions: Option<u32>) {
        if self.partitions != partitions {
            self.partitions = partitions;
            partitions.map_or_else(
                || log_partitions_valid(&self.topic),
                |count| log_partitions_invalid(&self.topic, count),
            );
        }
    }

    /// Moves the position, here and in the part a restart reads.
    fn move_to(&mut self, position: Cursor) {
        self.position = position;
        self.positioned = true;
        self.state.position = Some(position);
        self.shared.set_position(position);
    }

    /// Publishes the state of the round and logs the change of health; a failed round leaves the
    /// reader to be sought again. A topic with more than one partition is `Down` with its reason
    /// although the round succeeded and partition 0 is still read: records of the other
    /// partitions are never applied, which the probe and the alert must show (D9).
    fn finish(&mut self, result: Result<(), RoundError>) -> Result<(), RoundFailed> {
        match &result {
            Ok(()) => match self.partitions {
                None => {
                    self.state.state = IamState::Running;
                    self.state.reason = None;
                }
                Some(count) => {
                    self.state.state = IamState::Down;
                    self.state.reason = Some(IamReason::Fault(TopicFault::Partitions(count)));
                }
            },
            Err(error) => {
                self.reader = Reader::Adrift;
                self.state.state = IamState::Down;
                self.state.reason = Some(reason_of(error));
            }
        }
        self.metrics
            .iam_tail_up(result.is_ok() && self.partitions.is_none());
        let counts = self.shared.counts();
        self.state.rejected = counts.rejected;
        self.state.closed_streams = counts.closed_streams;
        self.shared.publish(self.state.clone());
        self.note_health(&result);
        result.map_err(|_error| RoundFailed)
    }

    /// Logs the first failed round after a success and the first success after a failure, when the
    /// state becomes `Running`: a round that succeeds on a topic with a wrong partition count leaves
    /// the state `Down`, so it is no recovery.
    fn note_health(&mut self, result: &Result<(), RoundError>) {
        self.health = match (self.health, result) {
            (Health::Well, Err(error)) => {
                log_tail_failed(error);
                Health::Failing
            }
            (Health::Failing, Ok(())) if self.partitions.is_none() => {
                log_tail_recovered();
                Health::Well
            }
            (health, _) => health,
        };
    }
}

/// The first position (D6): the first record at or after `since`, looked up after the watermarks
/// were read; no record that new means the end offset read before the lookup, so a record
/// committed in between is read. A `since` that is not a time has every record in range.
async fn first_position(
    probe: &dyn TopicProbe,
    since: Option<SystemTime>,
    watermarks: Watermarks,
) -> Result<Cursor, RoundError> {
    let Some(since) = since else {
        return Ok(watermarks.earliest);
    };
    let found = probe.offset_at(since).await?;
    Ok(found.unwrap_or(watermarks.end))
}

/// `count` when it is not the one partition the topic must have.
fn wrong_count(count: u32) -> Option<u32> {
    (count != 1).then_some(count)
}

/// The reason a failed round shows: the security refusal when there is one, else the fault.
fn reason_of(error: &RoundError) -> IamReason {
    error
        .refusal()
        .map_or_else(|| IamReason::Fault(error.fault()), IamReason::Refused)
}

/// `work`, unless the stop flag is set first (biased: the flag is checked before every poll of
/// `work`); `None` when stopped, also when the flag's sender is gone.
async fn until_stopped<F: Future + Send>(
    stop: &mut watch::Receiver<bool>,
    work: F,
) -> Option<F::Output> {
    tokio::select! {
        biased;
        _stopped = stop.wait_for(|stopped| *stopped) => None,
        output = work => Some(output),
    }
}

/// The label of the closures of a target.
const fn closure_reason(target: &ClosureTarget) -> IamClosureReason {
    match target {
        ClosureTarget::Session(_) => IamClosureReason::Session,
        ClosureTarget::User(_) => IamClosureReason::User,
        ClosureTarget::All => IamClosureReason::Global,
    }
}

/// The position after the record at `offset`.
const fn after(offset: Offset) -> Cursor {
    Cursor::new(offset.value()).advanced_by(1)
}

fn log_event_applied(event_type: &EventType, offset: Offset, closed: usize) {
    let offset = offset.value();
    tracing::info!(r#type = %event_type, offset, closed, "iam event applied");
}

fn log_record_rejected(offset: Offset, reason: IamRejectReason) {
    tracing::warn!(offset = offset.value(), reason = %reason, "IAM record rejected");
}

fn log_lost_to_retention(from: Cursor, to: Cursor) {
    let distance = to.distance_from(from);
    let (from, to) = (from.value(), to.value());
    tracing::warn!(from, to, distance, "IAM events lost to retention");
}

fn log_partitions_invalid(topic: &str, partitions: u32) {
    tracing::error!(topic, partitions, "IAM topic invalid, reading partition 0");
}

fn log_partitions_valid(topic: &str) {
    tracing::info!(topic, partitions = 1_u32, "IAM topic valid again");
}

fn log_tail_failed(error: &RoundError) {
    tracing::warn!(error = %error_chain(error), "IAM tail failed");
}

fn log_tail_recovered() {
    tracing::info!("IAM tail recovered");
}

#[cfg(test)]
mod tests;
