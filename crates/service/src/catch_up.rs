//! The adapter between the two contexts for the catch-up of a stream (decision D16).
//!
//! The event stream reads the stored notifications of an owner through its port
//! `OwnerNotifications`, and this composition root implements it over the history's repository,
//! progress mark and stored types, so that the contexts never import each other.
//!
//! With `VALKEY_URLS` unset no adapter is built: the history is disabled and so is the catch-up,
//! the state that a request naming a notification cursor meets (stories 4.5 and 4.6).

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use event_stream_application::StoreWait;
use event_stream_application::http::catch_up::CatchUpState;
use event_stream_domain::{
    CatchUpCursor, CatchUpEpoch, CatchUpFrame, CatchUpMetrics, CatchUpOutcome as StreamOutcome,
    Cursor, EventType, NotificationsError, OwnerNotifications, Replay, ReplayPage, ReplayRequest,
    ReplayedEvent, ScopeId, Sequence,
};
use history_application::HistoryTypes;
use history_domain::{
    CatchUpFrameKind, CatchUpItem, CatchUpOutcome, CatchUpPage, CatchUpQuery, CatchUpStart,
    CatchUpStreamOutcome, Epoch, HistoryMetrics, HistoryProgress, NotificationRepository, OwnerId,
    SyncCursor, TypeCode,
};
use shared_domain::{ProjectScope, TypeFilter, View, matches};
use tokio::sync::Mutex;
use tokio::time::Instant;

use crate::config::Config;
use crate::history::HistoryAdapters;

/// How long a read of the progress mark is reused: a catch-up stream polls the mark every 50 ms
/// while it waits for the store, and any number of waiters cost the store one read in that time.
const MARK_REUSE: Duration = Duration::from_millis(50);

/// What a node needs to serve a catch-up stream, present while the history is enabled.
#[derive(Debug, Clone)]
pub struct CatchUp {
    /// The stored notifications of an owner.
    pub store: Arc<dyn OwnerNotifications>,
    /// How long a stream waits for the progress mark (`CATCH_UP_STORE_WAIT`).
    pub wait: StoreWait,
    /// The metrics of the replay of a stream.
    pub metrics: Arc<dyn CatchUpMetrics>,
}

impl From<CatchUp> for CatchUpState {
    fn from(catch_up: CatchUp) -> Self {
        Self {
            store: catch_up.store,
            wait: catch_up.wait,
            metrics: catch_up.metrics,
        }
    }
}

/// The catch-up of a node over the adapters of its enabled history; a node without them has none.
#[must_use]
pub fn wire(adapters: &HistoryAdapters, config: &Config) -> CatchUp {
    CatchUp {
        store: Arc::new(HistoryNotifications::new(
            Arc::clone(&adapters.repository),
            Arc::clone(&adapters.progress),
            config.history.types.clone(),
        )),
        wait: config.streams.store_wait,
        metrics: Arc::new(StreamMetrics::new(Arc::clone(&adapters.metrics))),
    }
}

/// The progress mark with the last answer of the store kept for [`MARK_REUSE`].
///
/// The lock is held across the read, so the waiters that arrive while it runs share its answer,
/// and a failed read is the answer of all of them.
#[derive(Debug)]
struct CachedMark {
    progress: Arc<dyn HistoryProgress>,
    last: Mutex<Option<(Instant, Reading)>>,
}

/// What a read of the mark answered: the mark, or none, or the failure.
type Reading = Result<Option<u64>, NotificationsError>;

impl CachedMark {
    fn new(progress: Arc<dyn HistoryProgress>) -> Self {
        Self {
            progress,
            last: Mutex::new(None),
        }
    }

    /// The mark: the last answer when it is younger than [`MARK_REUSE`], else a new read.
    async fn read(&self) -> Result<Option<Cursor>, NotificationsError> {
        let mut last = self.last.lock().await;
        let answer = match *last {
            Some((read_at, answer)) if read_at.elapsed() < MARK_REUSE => answer,
            _ => {
                let answer = self
                    .progress
                    .processed()
                    .await
                    .map_err(|_error| NotificationsError::Unavailable);
                *last = Some((Instant::now(), answer));
                answer
            }
        };
        drop(last);
        answer.map(|mark| mark.map(Cursor::new))
    }
}

/// The stored notifications of the owners of the history, as the event stream reads them.
#[derive(Debug)]
pub struct HistoryNotifications {
    repository: Arc<dyn NotificationRepository>,
    types: HistoryTypes,
    mark: CachedMark,
}

impl HistoryNotifications {
    /// The adapter over the repository, the progress mark and the types the history stores.
    #[must_use]
    pub fn new(
        repository: Arc<dyn NotificationRepository>,
        progress: Arc<dyn HistoryProgress>,
        types: HistoryTypes,
    ) -> Self {
        Self {
            repository,
            types,
            mark: CachedMark::new(progress),
        }
    }
}

#[async_trait]
impl OwnerNotifications for HistoryNotifications {
    fn keeps(&self, event_type: &EventType) -> bool {
        TypeCode::new(event_type.as_str().to_owned())
            .is_ok_and(|code| self.types.members_of(&code).is_some())
    }

    async fn processed_up_to(&self) -> Result<Option<Cursor>, NotificationsError> {
        self.mark.read().await
    }

    /// Reads pages of the history until `request.limit` notifications of the view are found or the
    /// owner has no more, and never returns one without a key. An empty page that says more
    /// follow ends the walk with what it holds: no key can advance it.
    async fn replay(&self, request: ReplayRequest) -> Result<Replay, NotificationsError> {
        // The two grammars are the same, so a value that does not convert cannot occur; the store
        // could not serve it.
        let owner = OwnerId::new(request.owner.as_str().to_owned())
            .ok()
            .ok_or(NotificationsError::Unavailable)?;
        let mut start = CatchUpStart::parse(request.cursor.as_str())
            .ok()
            .ok_or(NotificationsError::Unavailable)?;
        let types: Vec<&str> = request.types.iter().map(EventType::as_str).collect();
        let mut walk = Walk::new(&request, &types);
        loop {
            let query = CatchUpQuery {
                start: Some(start),
                since: None,
                limit: walk.page_size(),
                ensure_epoch: true,
            };
            let outcome = self
                .repository
                .catch_up(&owner, query)
                .await
                .map_err(|_error| NotificationsError::Unavailable)?;
            let CatchUpOutcome::Page(page) = outcome else {
                return Ok(Replay::Unknown);
            };
            match walk.take(&page)? {
                Next::After(cursor) => start = CatchUpStart::After(cursor),
                Next::Done { more } => return Ok(Replay::Page(walk.finish(more)?)),
            }
        }
    }
}

/// What to do after a page of the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Next {
    /// Read the page after this cursor.
    After(SyncCursor),
    /// The replay is complete; `more` says that notifications follow the last one.
    Done { more: bool },
}

/// The replay of one request: what it selects and what it found so far.
struct Walk<'a> {
    view: View<'a>,
    limit: usize,
    events: Vec<ReplayedEvent>,
    epoch: Option<Epoch>,
    retention_gap: bool,
}

impl<'a> Walk<'a> {
    fn new(request: &'a ReplayRequest, types: &'a [&'a str]) -> Self {
        Self {
            view: View {
                types: TypeFilter::Only(types),
                project: request
                    .project
                    .as_ref()
                    .map_or(ProjectScope::UserOnly, |project| {
                        ProjectScope::Project(project.as_str())
                    }),
            },
            limit: request.limit,
            events: Vec::new(),
            epoch: None,
            retention_gap: false,
        }
    }

    /// How many notifications one call of the store asks for: the limit of the replay.
    fn page_size(&self) -> u32 {
        u32::try_from(self.limit.min(ReplayRequest::MAX_LIMIT)).unwrap_or(u32::MAX)
    }

    /// Takes the notifications of `page` that belong to the view and says how to go on.
    ///
    /// # Errors
    ///
    /// Returns [`NotificationsError::Unavailable`] when the page has no epoch although one was
    /// asked for.
    fn take(&mut self, page: &CatchUpPage) -> Result<Next, NotificationsError> {
        let epoch = page.epoch.ok_or(NotificationsError::Unavailable)?;
        let catch_up_epoch = epoch_of(epoch)?;
        self.epoch = Some(epoch);
        self.retention_gap |= page.retention_gap;
        for (index, item) in page.items.iter().enumerate() {
            let event = self.event_of(item, &catch_up_epoch);
            self.events.extend(event);
            if self.events.len() == self.limit {
                let more = index.saturating_add(1) < page.items.len() || page.more;
                return Ok(Next::Done { more });
            }
        }
        if !page.more {
            return Ok(Next::Done { more: false });
        }
        // After the last entry the store answered, a refused body included, so that a page whose
        // bodies were all refused still moves the replay on.
        let last = page.last_key.filter(|key| *key > 0);
        Ok(last
            .and_then(|key| SyncCursor::new(epoch, key).ok())
            .map_or(Next::Done { more: true }, Next::After))
    }

    /// The frame of `item`, or `None` when it is outside the view or has no usable key.
    fn event_of(&self, item: &CatchUpItem, epoch: &CatchUpEpoch) -> Option<ReplayedEvent> {
        let notification = &item.stored.notification;
        let project = item.project_id.as_ref().map(OwnerId::as_str);
        if !matches(&self.view, notification.type_code.as_str(), project) {
            return None;
        }
        let key = item.key?;
        let project = match &item.project_id {
            Some(project) => Some(ScopeId::new(project.as_str().to_owned()).ok()?),
            None => None,
        };
        Some(ReplayedEvent {
            wire_id: Sequence::new(key).ok()?,
            id: notification.id.as_uuid(),
            event_type: EventType::new(notification.type_code.as_str().to_owned()).ok()?,
            occurred_at: notification.occurred_at.to_string(),
            parameters: notification.parameters.to_json(),
            project,
            cursor: CatchUpCursor::at(epoch, key).ok()?,
        })
    }

    /// The page the walk found.
    fn finish(self, more: bool) -> Result<ReplayPage, NotificationsError> {
        let epoch = self.epoch.ok_or(NotificationsError::Unavailable)?;
        Ok(ReplayPage {
            events: self.events,
            more,
            retention_gap: self.retention_gap,
            epoch: epoch_of(epoch)?,
        })
    }
}

/// The epoch as the event stream writes it: 16 lower-case hexadecimal digits.
fn epoch_of(epoch: Epoch) -> Result<CatchUpEpoch, NotificationsError> {
    CatchUpEpoch::new(epoch.to_string())
        .ok()
        .ok_or(NotificationsError::Unavailable)
}

/// The metrics port of the event stream over the metrics of the history (decision D14): the
/// outcomes and kinds are fixed sets on both sides, mapped one to one.
#[derive(Debug)]
pub struct StreamMetrics(Arc<dyn HistoryMetrics>);

impl StreamMetrics {
    /// The metrics of the replay of a stream, kept with those of the history.
    #[must_use]
    pub fn new(metrics: Arc<dyn HistoryMetrics>) -> Self {
        Self(metrics)
    }
}

impl CatchUpMetrics for StreamMetrics {
    fn stream(&self, outcome: StreamOutcome) {
        self.0.catch_up_stream(match outcome {
            StreamOutcome::Live => CatchUpStreamOutcome::Live,
            StreamOutcome::Behind => CatchUpStreamOutcome::Behind,
            StreamOutcome::Reset => CatchUpStreamOutcome::Reset,
            StreamOutcome::Unavailable => CatchUpStreamOutcome::Unavailable,
        });
    }

    fn frames(&self, kind: CatchUpFrame, count: u64) {
        self.0.catch_up_frames(
            match kind {
                CatchUpFrame::Replayed => CatchUpFrameKind::Replayed,
                CatchUpFrame::FloorDropped => CatchUpFrameKind::FloorDropped,
            },
            count,
        );
    }
}

#[cfg(test)]
mod tests;
