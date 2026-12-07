//! The settings of the IAM tail, the state it publishes and the part of it that survives the
//! restart of its task (D6, D9).

use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime};

use event_stream_domain::{CloseWindow, Cursor, Refusal};
use tokio::sync::watch;

use crate::tail::TopicFault;

/// `IAM_EVENTS_LOOKBACK` and `IAM_CLOSE_GRACE`. The bound of a record value is the fixed
/// [`MAX_IAM_RECORD_BYTES`](crate::iam::MAX_IAM_RECORD_BYTES) of D3, not a setting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IamSettings {
    /// How far before the boot instant the first read starts (D6), and how long the hub remembers
    /// the version part of a closure.
    pub lookback: Duration,
    /// How long after the effective time of a closure a stream without a policy version still
    /// counts as opened before it.
    pub grace: Duration,
}

impl IamSettings {
    /// The window every closure of the tail is applied with.
    #[must_use]
    pub const fn window(&self) -> CloseWindow {
        CloseWindow::new(self.grace, self.lookback)
    }
}

/// Where the IAM tail stands (D9).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IamState {
    /// No round has succeeded or failed yet.
    Starting,
    /// The last round succeeded.
    Running,
    /// The last round failed, the task died, or the topic has more than one partition (partition
    /// 0 is still read, but the records of the others are never applied).
    Down,
}

/// Why the IAM tail is not plainly running: a fixed text, never a value of a record (D9).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum IamReason {
    /// No round has finished yet.
    #[error("the IAM tail is starting")]
    Starting,
    /// The topic cannot be read, does not exist or has more than one partition.
    #[error(transparent)]
    Fault(#[from] TopicFault),
    /// The broker refused the connection for its security.
    #[error(transparent)]
    Refused(#[from] Refusal),
    /// The task of the tail panicked and waits to be started again.
    #[error("the IAM tail task died")]
    Failed,
}

/// What the IAM tail publishes after every round (a `tokio::sync::watch` value).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IamTailState {
    /// Where the tail stands.
    pub state: IamState,
    /// Why it is not plainly running, `None` when it is. More than one partition is a reason of
    /// a state `Down` although partition 0 is still read.
    pub reason: Option<IamReason>,
    /// The next offset to read; `None` before the first lookup.
    pub position: Option<Cursor>,
    /// The end of the topic at the last successful watermark read.
    pub end: Option<Cursor>,
    /// The time of the last successful watermark read.
    pub observed_at: Option<SystemTime>,
    /// Records skipped as invalid, since the process started.
    pub rejected: u64,
    /// Streams the tail ended, since the process started.
    pub closed_streams: u64,
}

impl Default for IamTailState {
    fn default() -> Self {
        Self {
            state: IamState::Starting,
            reason: Some(IamReason::Starting),
            position: None,
            end: None,
            observed_at: None,
            rejected: 0,
            closed_streams: 0,
        }
    }
}

/// The counts of the IAM tail since the process started.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Counts {
    /// Records skipped as invalid.
    pub(super) rejected: u64,
    /// Streams the tail ended.
    pub(super) closed_streams: u64,
}

/// What every start of the IAM task shares.
///
/// The boot instant `B`, the last position, the counts and the published state, so that a restart
/// neither repeats the boot lookup for a later instant nor skips or re-reads a record, and loses
/// no count of a record applied before a panic (D6, D9). The supervisor owns it and hands it to
/// each task.
#[derive(Debug)]
pub struct IamShared {
    boot: SystemTime,
    position: Mutex<Option<Cursor>>,
    counts: Mutex<Counts>,
    state: watch::Sender<IamTailState>,
}

impl IamShared {
    /// The shared part for a node that booted at `boot`, and the receiver of the state.
    #[must_use]
    pub fn new(boot: SystemTime) -> (Arc<Self>, watch::Receiver<IamTailState>) {
        let (state, receiver) = watch::channel(IamTailState::default());
        let shared = Arc::new(Self {
            boot,
            position: Mutex::new(None),
            counts: Mutex::new(Counts::default()),
            state,
        });
        (shared, receiver)
    }

    /// The boot instant `B` of the node.
    #[must_use]
    pub const fn boot(&self) -> SystemTime {
        self.boot
    }

    /// The position the last life of the task reached; `None` before the boot lookup.
    pub(super) fn position(&self) -> Option<Cursor> {
        *self.position.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Records the position reached.
    pub(super) fn set_position(&self, position: Cursor) {
        *self.position.lock().unwrap_or_else(PoisonError::into_inner) = Some(position);
    }

    /// The counts of the records applied so far, in every life of the task.
    pub(super) fn counts(&self) -> Counts {
        *self.counts.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Adds `ended` streams to the count of the streams the tail ended.
    pub(super) fn add_closed(&self, ended: usize) {
        let ended = u64::try_from(ended).unwrap_or(u64::MAX);
        let mut counts = self.counts.lock().unwrap_or_else(PoisonError::into_inner);
        counts.closed_streams = counts.closed_streams.saturating_add(ended);
    }

    /// Counts one record skipped as invalid.
    pub(super) fn add_rejected(&self) {
        let mut counts = self.counts.lock().unwrap_or_else(PoisonError::into_inner);
        counts.rejected = counts.rejected.saturating_add(1);
    }

    /// The state published last.
    pub(super) fn state(&self) -> IamTailState {
        self.state.borrow().clone()
    }

    /// Publishes `state`, also when nobody watches.
    pub(super) fn publish(&self, state: IamTailState) {
        self.state.send_replace(state);
    }

    /// The task died: the state is `Down` with the reason `the IAM tail task died`, and its position
    /// and counts are those of the last record applied, not those of the last finished round.
    pub(super) fn died(&self) {
        let mut state = self.state();
        state.state = IamState::Down;
        state.reason = Some(IamReason::Failed);
        state.position = self.position();
        let counts = self.counts();
        state.rejected = counts.rejected;
        state.closed_streams = counts.closed_streams;
        self.publish(state);
    }
}

#[cfg(test)]
mod tests;
