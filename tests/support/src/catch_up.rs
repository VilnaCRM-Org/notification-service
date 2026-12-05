//! An in-memory double of the port `OwnerNotifications` of the event stream.
//!
//! The double keeps the rules of the port: replay returns the owner's notifications above the
//! cursor, oldest first, that match the view of the request (through the matcher of the shared
//! kernel), a cursor of another epoch is unknown, and a notification without a key never exists.
//! Switches make it hold the progress mark back, leave it missing, fail, answer `Unknown`, report a
//! retention gap and insert a notification between two pages.
//!
//! The double is a shared handle: a clone sees the same state, so a test keeps a clone after it
//! hands the double to the code under test.

pub mod metrics;

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use event_stream_domain::{
    CatchUpCursor, CatchUpEpoch, Cursor, EventType, NotificationsError, OwnerNotifications, Replay,
    ReplayPage, ReplayRequest, ReplayedEvent, ScopeId, Sequence,
};
use shared_domain::{ProjectScope, TypeFilter, View, matches};
use uuid::Uuid;

/// A stored notification of the double.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FakeNotification {
    /// The arrival key, which is the wire id.
    pub key: u64,
    /// The type of the event.
    pub event_type: EventType,
    /// The `projectId` of the event, if any.
    pub project: Option<ScopeId>,
}

impl FakeNotification {
    /// A notification of `key` and `event_type` without a project.
    ///
    /// # Panics
    ///
    /// Panics when `event_type` is no event type name: this is test code.
    #[must_use]
    pub fn new(key: u64, event_type: &str) -> Self {
        Self {
            key,
            event_type: EventType::new(event_type.to_owned()).expect("a valid event type"),
            project: None,
        }
    }

    /// The same notification scoped to `project`.
    ///
    /// # Panics
    ///
    /// Panics when `project` is no scope id: this is test code.
    #[must_use]
    pub fn in_project(mut self, project: &str) -> Self {
        self.project = Some(ScopeId::new(project.to_owned()).expect("a valid project id"));
        self
    }

    fn event(&self, epoch: &CatchUpEpoch) -> ReplayedEvent {
        ReplayedEvent {
            wire_id: Sequence::new(self.key).expect("a key of 1 or more"),
            id: Uuid::from_u128(u128::from(self.key)),
            event_type: self.event_type.clone(),
            occurred_at: "2026-12-05T10:00:00.000Z".to_owned(),
            parameters: "{}".to_owned(),
            project: self.project.clone(),
            cursor: CatchUpCursor::at(epoch, self.key).expect("a key below 2^53"),
        }
    }
}

/// What a replay answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Answer {
    Pages,
    Unknown,
}

#[derive(Debug)]
struct State {
    epoch: CatchUpEpoch,
    kept: Vec<EventType>,
    items: Vec<FakeNotification>,
    mark: Option<Cursor>,
    failing: bool,
    answer: Answer,
    retention_gap: bool,
    replay_calls: usize,
    scheduled: Vec<(usize, FakeNotification)>,
    requests: Vec<ReplayRequest>,
}

/// An in-memory `OwnerNotifications` of one owner.
#[derive(Debug, Clone)]
pub struct FakeOwnerNotifications {
    state: Arc<Mutex<State>>,
}

impl FakeOwnerNotifications {
    /// A store with the epoch `0123456789abcdef`, no notification, a mark at 0 and no kept type.
    ///
    /// # Panics
    ///
    /// Never: the epoch is a valid constant.
    #[must_use]
    pub fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(State {
                epoch: CatchUpEpoch::new("0123456789abcdef".to_owned()).expect("a valid epoch"),
                kept: Vec::new(),
                items: Vec::new(),
                mark: Some(Cursor::START),
                failing: false,
                answer: Answer::Pages,
                retention_gap: false,
                replay_calls: 0,
                scheduled: Vec::new(),
                requests: Vec::new(),
            })),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The epoch the double returns and expects in cursors.
    #[must_use]
    pub fn epoch(&self) -> CatchUpEpoch {
        self.state().epoch.clone()
    }

    /// Makes the history keep these event types.
    ///
    /// # Panics
    ///
    /// Panics when a name is no event type: this is test code.
    pub fn keep(&self, types: &[&str]) {
        self.state().kept = types
            .iter()
            .map(|name| EventType::new((*name).to_owned()).expect("a valid event type"))
            .collect();
    }

    /// Stores a notification, in key order.
    pub fn insert(&self, notification: FakeNotification) {
        insert_sorted(&mut self.state().items, notification);
    }

    /// Stores `notification` right after the `call`-th replay call (1 is the first) has answered:
    /// it lands between two pages of a walk.
    pub fn insert_after_replay_call(&self, call: usize, notification: FakeNotification) {
        self.state().scheduled.push((call, notification));
    }

    /// Sets the progress mark; `None` leaves it missing, a lower value holds it back.
    pub fn set_mark(&self, mark: Option<Cursor>) {
        self.state().mark = mark;
    }

    /// Makes every call fail with [`NotificationsError::Unavailable`].
    pub fn set_failing(&self, failing: bool) {
        self.state().failing = failing;
    }

    /// Makes every replay answer [`Replay::Unknown`].
    pub fn set_unknown(&self, unknown: bool) {
        self.state().answer = if unknown {
            Answer::Unknown
        } else {
            Answer::Pages
        };
    }

    /// Makes every page report a retention gap.
    pub fn set_retention_gap(&self, gap: bool) {
        self.state().retention_gap = gap;
    }

    /// The number of replay calls so far.
    #[must_use]
    pub fn replay_calls(&self) -> usize {
        self.state().replay_calls
    }

    /// The requests of the replay calls so far, oldest first.
    #[must_use]
    pub fn requests(&self) -> Vec<ReplayRequest> {
        self.state().requests.clone()
    }
}

impl Default for FakeOwnerNotifications {
    fn default() -> Self {
        Self::new()
    }
}

fn insert_sorted(items: &mut Vec<FakeNotification>, notification: FakeNotification) {
    let at = items.partition_point(|held| held.key < notification.key);
    items.insert(at, notification);
}

/// The key a cursor of `epoch` names: the origin is 0; `None` when it belongs to another epoch.
fn key_of(cursor: &CatchUpCursor, epoch: &CatchUpEpoch) -> Option<u64> {
    if cursor.is_origin() {
        return Some(0);
    }
    let rest = cursor.as_str().strip_prefix("n1.")?;
    let (cursor_epoch, key) = rest.split_once('.')?;
    if cursor_epoch != epoch.as_str() {
        return None;
    }
    key.parse().ok()
}

#[async_trait]
impl OwnerNotifications for FakeOwnerNotifications {
    fn keeps(&self, event_type: &EventType) -> bool {
        self.state().kept.contains(event_type)
    }

    async fn processed_up_to(&self) -> Result<Option<Cursor>, NotificationsError> {
        let state = self.state();
        if state.failing {
            return Err(NotificationsError::Unavailable);
        }
        Ok(state.mark)
    }

    async fn replay(&self, request: ReplayRequest) -> Result<Replay, NotificationsError> {
        let mut state = self.state();
        state.replay_calls = state.replay_calls.saturating_add(1);
        let call = state.replay_calls;
        state.requests.push(request.clone());
        if state.failing {
            return Err(NotificationsError::Unavailable);
        }
        let answer = answer(&state, &request);
        let (due, later): (Vec<_>, Vec<_>) = std::mem::take(&mut state.scheduled)
            .into_iter()
            .partition(|(after, _)| *after == call);
        state.scheduled = later;
        for (_, notification) in due {
            insert_sorted(&mut state.items, notification);
        }
        drop(state);
        Ok(answer)
    }
}

fn answer(state: &State, request: &ReplayRequest) -> Replay {
    let Some(after) =
        key_of(&request.cursor, &state.epoch).filter(|_| state.answer == Answer::Pages)
    else {
        return Replay::Unknown;
    };
    let types: Vec<&str> = request.types.iter().map(EventType::as_str).collect();
    let project = request
        .project
        .as_ref()
        .map_or(ProjectScope::UserOnly, |id| {
            ProjectScope::Project(id.as_str())
        });
    let view = View {
        types: TypeFilter::Only(&types),
        project,
    };
    let mut selected = state.items.iter().filter(|item| {
        item.key > after
            && matches(
                &view,
                item.event_type.as_str(),
                item.project.as_ref().map(ScopeId::as_str),
            )
    });
    let events: Vec<ReplayedEvent> = selected
        .by_ref()
        .take(request.limit)
        .map(|item| item.event(&state.epoch))
        .collect();
    Replay::Page(ReplayPage {
        events,
        more: selected.next().is_some(),
        retention_gap: state.retention_gap,
        epoch: state.epoch.clone(),
    })
}

#[cfg(test)]
mod tests;
