//! The feed of a catch-up stream: it replays the stored notifications of the owner, then resumes
//! the live subscription from the right point (decisions D8 to D11).
//!
//! The feed owns the [`Subscription`] of the connection and runs four phases before the first
//! live frame:
//!
//! 1. **Wait**: it reads the progress mark `W` of the history until `W >= P`, the hub position at
//!    the start, or until the store wait has passed.
//! 2. **Check**: a missing mark, or `B = min(W, P)` below the floor of the window (the cap of a
//!    replay included, see [`Subscription::resume_floor`]), means the store is
//!    behind: the feed yields [`Signal::Behind`] with the given cursor and goes on live from `P`
//!    without cursors.
//! 3. **Replay**: pages of [`ReplayRequest::MAX_LIMIT`] notifications; it yields every frame whose
//!    key is above the cursor and at or below `B`, whatever the floor `L` of the connection is (a
//!    reconnect may repeat a notification, which the envelope `id` removes, and never loses one),
//!    and stops at the first key above `B`.
//! 4. **Live**: it moves the subscription and yields [`Signal::Live`] with the cursor of the last
//!    replayed notification, or the given one. The subscription moves to the floor `L` of the
//!    connection when `L` is below `B`, so that the events in `(L, B]` that the store does not keep
//!    are written, and the live frames that are stored notifications of the owner at or below `B`,
//!    which the replay wrote, are left out; otherwise it moves to `B`. When no replay permit is
//!    free for that, it moves the subscription to `P` and yields [`Signal::Behind`].
//!
//! Every frame of the subscription of a kept type that is for the owner then gets its cursor, built
//! for this connection; every other frame is the shared one. After `behind`, a view change or a
//! skip the frames have neither a cursor nor an SSE `id` line, so the `Last-Event-ID` of a browser
//! stays at the last frame written in order.

use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use event_stream_domain::{
    CatchUpCursor, CatchUpEpoch, CatchUpFrame, CatchUpMetrics, CatchUpOutcome, Cursor, EventType,
    NotificationsError, OwnerNotifications, Replay, ReplayPage, ReplayRequest, ReplayedEvent,
    Scope, ScopeId,
};
use tokio::task::coop::consume_budget;
use tokio::time::{sleep, timeout};

use crate::http::frame::Frame;
use crate::http::subscription::{EndReason, NoReplayPermit, Step, Subscription};
use crate::settings::StoreWait;

/// How often the feed reads the progress mark while it waits for the store.
const MARK_POLL: Duration = Duration::from_millis(50);

/// What a node needs to serve a catch-up stream: present while the notification history is
/// enabled, absent otherwise.
#[derive(Debug, Clone)]
pub struct CatchUpState {
    /// The stored notifications of an owner.
    pub store: Arc<dyn OwnerNotifications>,
    /// How long a stream waits for the progress mark of the history.
    pub wait: StoreWait,
    /// The metrics of the replay of a stream.
    pub metrics: Arc<dyn CatchUpMetrics>,
}

impl CatchUpState {
    /// The feed of a catch-up stream over `subscription`, which must be fresh (see
    /// [`CatchUpFeed::new`]).
    #[must_use]
    pub fn feed(&self, subscription: Subscription, request: CatchUpRequest) -> CatchUpFeed {
        CatchUpFeed::new(
            subscription,
            Arc::clone(&self.store),
            request,
            self.wait,
            Arc::clone(&self.metrics),
        )
    }
}

/// The text of the 409 problem of an unknown cursor.
///
/// The GraphQL error result of the same case carries it: the text of `HistoryError::CursorUnknown` of the history, which the service tests keep
/// equal to this one.
pub const CURSOR_UNKNOWN_TEXT: &str = "The cursor does not belong to this user or is no longer valid; list the notifications from scratch.";

/// What a catch-up stream asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatchUpRequest {
    /// The owner: the `userId` of the stream.
    pub owner: ScopeId,
    /// The types the stream opened with; empty replays nothing.
    pub types: Vec<EventType>,
    /// The `projectId` of the stream, or `None` for the user-only view.
    pub project: Option<ScopeId>,
    /// The notification cursor the client holds.
    pub cursor: CatchUpCursor,
    /// The floor `L` of the connection, or the start when it has none. The replay of the store
    /// ignores it; a stream that is behind drops the live frames at or below it, and a stream that
    /// is not resumes its live part after it when it is below the bound of the replay (decision
    /// D10).
    pub floor: Cursor,
}

impl CatchUpRequest {
    /// The request of the stream of `owner` for the `types` and the project of `scope`: the
    /// floor is the Kafka cursor of the request, or the start.
    #[must_use]
    pub fn new(
        owner: ScopeId,
        types: &BTreeSet<EventType>,
        scope: &Scope,
        cursor: CatchUpCursor,
        floor: Option<Cursor>,
    ) -> Self {
        Self {
            owner,
            types: types.iter().cloned().collect(),
            project: scope.project.clone(),
            cursor,
            floor: floor.unwrap_or(Cursor::START),
        }
    }
}

/// The `CatchUp` signal of a stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Signal {
    /// The replay is complete and the stream is live.
    Live {
        /// True when a notification the client has not seen was removed.
        retention_gap: bool,
        /// The cursor after the last replayed notification.
        cursor: CatchUpCursor,
    },
    /// The store is behind: the stream is live without cursors and the client retries later.
    Behind {
        /// The cursor to keep: the last replayed one, or the given one.
        cursor: CatchUpCursor,
    },
    /// The cursor is unknown to the store: the stream ends.
    Reset,
}

impl Signal {
    /// The members of the signal in the order of the wire: `status`, `retentionGap`, `cursor`.
    fn body(&self) -> String {
        match self {
            Self::Live {
                retention_gap,
                cursor,
            } => {
                format!(r#"{{"status":"live","retentionGap":{retention_gap},"cursor":"{cursor}"}}"#)
            }
            Self::Behind { cursor } => format!(r#"{{"status":"behind","cursor":"{cursor}"}}"#),
            Self::Reset => r#"{"status":"reset"}"#.to_owned(),
        }
    }

    /// The body as the `data` of a GraphQL `Event` of the type `CatchUp`.
    #[must_use]
    pub fn graphql_data(&self) -> async_graphql::Value {
        serde_json::from_str(&self.body()).unwrap_or_default()
    }

    /// The SSE block: `event: CatchUp` and the body as the one `data` line, without an `id`.
    #[must_use]
    pub fn sse_block(&self) -> String {
        format!("event: CatchUp\ndata: {}\n\n", self.body())
    }

    /// The WebSocket text: `{"catchUp":<body>}`.
    #[must_use]
    pub fn ws_text(&self) -> String {
        format!(r#"{{"catchUp":{}}}"#, self.body())
    }
}

/// What the feed yields to a transport.
#[derive(Debug, Clone)]
pub enum FeedItem {
    /// A frame to write.
    Frame(Arc<Frame>),
    /// A signal to write.
    Signal(Signal),
}

impl FeedItem {
    /// The frame of the item for the byte transports: a signal is a frame of its own kind that
    /// no subscriber shares.
    #[must_use]
    pub fn into_frame(self) -> Arc<Frame> {
        match self {
            Self::Frame(frame) => frame,
            Self::Signal(signal) => Arc::new(Frame::signal(&signal)),
        }
    }
}

/// Why a feed ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeedEnd {
    /// The cursor was unknown; the [`Signal::Reset`] was yielded before.
    Reset,
    /// The store could not be read; no frame was written.
    Unavailable,
    /// The subscription ended.
    Subscription(EndReason),
}

impl FeedEnd {
    /// The reason a transport ends its connection for: a store that cannot be read ends like a
    /// replay that cannot read Kafka.
    #[must_use]
    pub const fn reason(self) -> EndReason {
        match self {
            Self::Reset => EndReason::CatchUpReset,
            Self::Unavailable => EndReason::TopicFailed,
            Self::Subscription(reason) => reason,
        }
    }
}

/// What one [`CatchUpFeed::step`] did.
#[derive(Debug)]
pub enum FeedStep {
    /// A frame or a signal to write.
    Item(FeedItem),
    /// The step moved the subscription without anything to write.
    Idle,
    /// The feed ended.
    End(FeedEnd),
}

/// Where the feed is.
#[derive(Debug)]
enum Phase {
    /// Nothing happened yet.
    Start,
    /// The replay reads pages.
    Replay,
    /// The subscription is live; cursors are attached while `epoch` is set.
    Live { epoch: Option<CatchUpEpoch> },
    /// The feed ended.
    Done(FeedEnd),
}

/// The state of a replay between two pages.
#[derive(Debug)]
struct Walk {
    /// The settled bound: `min(W, P)`.
    bound: Cursor,
    /// The cursor the next page starts after.
    after: CatchUpCursor,
    /// The epoch the first page returned.
    epoch: Option<CatchUpEpoch>,
    /// Whether any page reported a retention gap.
    retention_gap: bool,
}

/// The feed of one catch-up stream.
#[derive(Debug)]
pub struct CatchUpFeed {
    subscription: Subscription,
    store: Arc<dyn OwnerNotifications>,
    request: CatchUpRequest,
    wait: StoreWait,
    metrics: Arc<dyn CatchUpMetrics>,
    phase: Phase,
    walk: Walk,
    queue: VecDeque<Queued>,
    /// Set when the view of the connection changed, in any phase (decision D10): from then on no
    /// frame the feed writes carries a cursor.
    view_changed: bool,
}

/// What waits in the queue of the feed: an item that is ready, a replayed notification, or a
/// `Live` or `Behind` signal. The last two are built when they are taken, so that a view that
/// changed in between is applied to them: a replayed notification is encoded for the types held
/// then, and a signal carries the cursor the client gave once the view has changed.
#[derive(Debug)]
enum Queued {
    Item(FeedItem),
    Replayed(ReplayedEvent),
    Live {
        retention_gap: bool,
        cursor: CatchUpCursor,
    },
    Behind {
        cursor: CatchUpCursor,
    },
}

impl CatchUpFeed {
    /// A feed over `subscription`, which must be fresh: no frame of it was taken, and it was
    /// opened without a cursor, so that its position is the hub position `P`.
    #[must_use]
    pub fn new(
        subscription: Subscription,
        store: Arc<dyn OwnerNotifications>,
        request: CatchUpRequest,
        wait: StoreWait,
        metrics: Arc<dyn CatchUpMetrics>,
    ) -> Self {
        let walk = Walk {
            bound: Cursor::START,
            after: request.cursor.clone(),
            epoch: None,
            retention_gap: false,
        };
        Self {
            subscription,
            store,
            request,
            wait,
            metrics,
            phase: Phase::Start,
            walk,
            queue: VecDeque::new(),
            view_changed: false,
        }
    }

    /// The subscription of the connection, for the transport's commands and its failure text.
    #[must_use]
    pub const fn subscription(&self) -> &Subscription {
        &self.subscription
    }

    /// The subscription of the connection, for the transport's commands.
    pub const fn subscription_mut(&mut self) -> &mut Subscription {
        &mut self.subscription
    }

    /// Stops attaching cursors to live frames: the view of the connection changed (decision D10).
    ///
    /// It acts in every phase: the replay frames that are still to be written are filtered by the
    /// types the connection holds then and lose their cursor, and the live phase starts without
    /// cursors.
    pub fn disable_cursors(&mut self) {
        self.view_changed = true;
        if let Phase::Live { epoch } = &mut self.phase {
            *epoch = None;
        }
    }

    /// Steps until an item (`Some`) or the end (`None`).
    pub async fn next(&mut self) -> Option<FeedItem> {
        loop {
            match self.step().await {
                FeedStep::Item(item) => return Some(item),
                FeedStep::Idle => consume_budget().await,
                FeedStep::End(_end) => return None,
            }
        }
    }

    /// One step: the queued items first, then the work of the phase.
    pub async fn step(&mut self) -> FeedStep {
        if let Some(item) = self.queued() {
            return FeedStep::Item(item);
        }
        match self.phase {
            Phase::Start => {
                self.phase = self.start().await;
                FeedStep::Idle
            }
            Phase::Replay => {
                self.phase = self.page().await;
                FeedStep::Idle
            }
            Phase::Live { .. } => self.live().await,
            Phase::Done(end) => FeedStep::End(end),
        }
    }

    /// True while the next step reads the store or Kafka: a turn that no inbound frame may
    /// interrupt (see [`Subscription::replaying`]).
    #[must_use]
    pub fn replaying(&self) -> bool {
        match self.phase {
            Phase::Start | Phase::Replay => true,
            Phase::Live { .. } => self.queue.is_empty() && self.subscription.replaying(),
            Phase::Done(_end) => false,
        }
    }

    /// One step that never reads the store or Kafka, for a turn that inbound frames may cancel:
    /// the queued items, then a live step of the subscription (see `Subscription::step_live`).
    pub async fn live_step(&mut self) -> FeedStep {
        if let Some(item) = self.queued() {
            return FeedStep::Item(item);
        }
        match self.phase {
            Phase::Live { .. } => match self.subscription.step_live().await {
                Step::Frame(frame) => self.item_of(frame),
                Step::Idle => FeedStep::Idle,
                Step::End(reason) => FeedStep::End(FeedEnd::Subscription(reason)),
            },
            Phase::Start | Phase::Replay => FeedStep::Idle,
            Phase::Done(end) => FeedStep::End(end),
        }
    }

    /// The next item that is ready without awaiting anything, or `None`.
    pub fn try_next(&mut self) -> Option<FeedItem> {
        if let Some(item) = self.queued() {
            return Some(item);
        }
        if !matches!(self.phase, Phase::Live { .. }) {
            return None;
        }
        loop {
            let frame = self.subscription.try_next()?;
            if let Some(frame) = self.decorate(frame) {
                return Some(FeedItem::Frame(frame));
            }
        }
    }

    /// The next queued item: a replayed notification is encoded now, for the view of the
    /// connection now, and left out when its type is no longer held; a `Live` or `Behind` signal
    /// takes its cursor now: the one the client gave when the view changed, else the one the
    /// replay reached.
    fn queued(&mut self) -> Option<FeedItem> {
        loop {
            match self.queue.pop_front()? {
                Queued::Item(item) => return Some(item),
                Queued::Replayed(event) if self.subscription.holds(&event.event_type) => {
                    let frame = Frame::replayed(&event, &self.request.owner, !self.view_changed);
                    return Some(FeedItem::Frame(Arc::new(frame)));
                }
                Queued::Replayed(_removed) => {}
                Queued::Live {
                    retention_gap,
                    cursor,
                } => {
                    let cursor = self.signal_cursor_now(cursor);
                    return Some(FeedItem::Signal(Signal::Live {
                        retention_gap,
                        cursor,
                    }));
                }
                Queued::Behind { cursor } => {
                    let cursor = self.signal_cursor_now(cursor);
                    return Some(FeedItem::Signal(Signal::Behind { cursor }));
                }
            }
        }
    }

    /// Phases 1 and 2: waits for the store, then replays or goes on behind; the phase to go on in.
    async fn start(&mut self) -> Phase {
        let position = self.subscription.position();
        let mark = match self.wait_for_store(position).await {
            Ok(mark) => mark,
            Err(NotificationsError::Unavailable) => return self.finish(FeedEnd::Unavailable),
        };
        let bound = mark.map(|mark| mark.min(position));
        match bound {
            Some(bound) if bound >= self.subscription.resume_floor() => {
                self.walk.bound = bound;
                Phase::Replay
            }
            _ => self.behind(self.request.cursor.clone()),
        }
    }

    /// Reads the mark until it reaches `position` or the wait has passed; the last mark read.
    async fn wait_for_store(&self, position: Cursor) -> Result<Option<Cursor>, NotificationsError> {
        let mut last = None;
        let reached = timeout(self.wait.get(), async {
            loop {
                let mark = self.store.processed_up_to().await?;
                last = mark;
                if mark.is_some_and(|mark| mark >= position) {
                    return Ok(mark);
                }
                sleep(MARK_POLL).await;
            }
        })
        .await;
        reached.unwrap_or(Ok(last))
    }

    /// Phase 3: one page of the replay; the phase to go on in.
    async fn page(&mut self) -> Phase {
        let request = ReplayRequest {
            owner: self.request.owner.clone(),
            types: self.request.types.clone(),
            project: self.request.project.clone(),
            cursor: self.walk.after.clone(),
            limit: ReplayRequest::MAX_LIMIT,
        };
        match self.store.replay(request).await {
            Err(NotificationsError::Unavailable) => self.finish(FeedEnd::Unavailable),
            Ok(Replay::Unknown) => {
                self.queue
                    .push_back(Queued::Item(FeedItem::Signal(Signal::Reset)));
                self.finish(FeedEnd::Reset)
            }
            Ok(Replay::Page(page)) => self.write_page(page),
        }
    }

    /// Writes the frames of `page` that are in range and goes on with the next page or the live
    /// phase; the phase to go on in.
    fn write_page(&mut self, page: ReplayPage) -> Phase {
        let walk = &mut self.walk;
        walk.epoch.get_or_insert(page.epoch);
        walk.retention_gap |= page.retention_gap;
        let (mut written, mut stopped) = (0_u64, false);
        let (more, empty) = (page.more, page.events.is_empty());
        for event in page.events {
            let key = event.wire_id.value();
            if key > walk.bound.value() {
                stopped = true;
                break;
            }
            walk.after = event.cursor.clone();
            written = written.saturating_add(1);
            self.queue.push_back(Queued::Replayed(event));
        }
        self.metrics.frames(CatchUpFrame::Replayed, written);
        if stopped || !more || empty {
            self.resume()
        } else {
            Phase::Replay
        }
    }

    /// The cursor a signal carries when it is taken from the queue: a view that changed since the
    /// replay (also after the last page was queued) signals the cursor the client gave, because
    /// the walk saw only the opening view, so its keys prove nothing for the new one.
    fn signal_cursor_now(&self, replayed: CatchUpCursor) -> CatchUpCursor {
        if self.view_changed {
            self.request.cursor.clone()
        } else {
            replayed
        }
    }

    /// Phase 4: moves the subscription behind the replay and queues the signal; the phase to go
    /// on in. The signal takes its cursor when it is taken (see [`Self::queued`]).
    fn resume(&mut self) -> Phase {
        let cursor = self.signal_cursor();
        let retention_gap = self.walk.retention_gap;
        let epoch = self.walk.epoch.clone().filter(|_epoch| !self.view_changed);
        if self.rewind_live().is_ok() {
            self.metrics.stream(CatchUpOutcome::Live);
            self.queue.push_back(Queued::Live {
                retention_gap,
                cursor,
            });
            Phase::Live { epoch }
        } else {
            // A resume that needs Kafka found no free permit and changed nothing: the stream is
            // behind and the subscription is still at the hub position.
            self.behind(cursor)
        }
    }

    /// Moves the subscription to where its live part starts. The replay writes every stored
    /// notification of the owner after the cursor, up to the bound `B`, whatever the floor `L` of
    /// the connection is, so a reconnect may repeat what it held and never loses a notification
    /// (decision D10). The events that are not stored notifications, which the replay does not
    /// write, resume after `L`: when `L` is below `B` the subscription moves to `L` and
    /// [`Self::decorate`] leaves out the stored notifications of the owner at or below `B`. With
    /// no `L`, an `L` at or above `B`, or an `L` that needs a replay permit when none is free, the
    /// live part starts after `B`, so that events in `(L, B]` that are not stored notifications
    /// are then not written (the normal rules of a resume).
    fn rewind_live(&mut self) -> Result<(), NoReplayPermit> {
        let bound = self.walk.bound;
        let floor = self.request.floor;
        let start = if floor > Cursor::START {
            floor.min(bound)
        } else {
            bound
        };
        self.subscription
            .rewind(start)
            .or_else(|_no_permit| self.subscription.rewind(bound))
    }

    /// The cursor after the replay: the cursor of the last replayed notification, or the given
    /// cursor when nothing was replayed. The floor of the connection never raises it.
    fn signal_cursor(&self) -> CatchUpCursor {
        self.walk.after.clone()
    }

    /// Goes on live without cursors and yields [`Signal::Behind`]; the phase to go on in. The
    /// subscription is at the hub position `P`; it moves on to the floor `L` of the connection
    /// when that is higher, which needs no permit, so that no frame at or below `L` is written
    /// (decision D10).
    fn behind(&mut self, cursor: CatchUpCursor) -> Phase {
        self.metrics.stream(CatchUpOutcome::Behind);
        // A cursor at or above the hub position needs no permit, so the result is always Ok.
        let settled = self.request.floor.max(self.subscription.position());
        let _no_permit_needed = self.subscription.rewind(settled);
        self.queue.push_back(Queued::Behind { cursor });
        Phase::Live { epoch: None }
    }

    /// Ends the feed; a store error is counted; the phase to go on in.
    fn finish(&self, end: FeedEnd) -> Phase {
        if end == FeedEnd::Unavailable {
            self.metrics.stream(CatchUpOutcome::Unavailable);
        }
        if end == FeedEnd::Reset {
            self.metrics.stream(CatchUpOutcome::Reset);
        }
        Phase::Done(end)
    }

    /// One live step of the subscription.
    async fn live(&mut self) -> FeedStep {
        match self.subscription.step().await {
            Step::Frame(frame) => self.item_of(frame),
            Step::Idle => FeedStep::Idle,
            Step::End(reason) => FeedStep::End(FeedEnd::Subscription(reason)),
        }
    }

    /// The step of a live frame: the frame for this connection, or an idle step when the replay
    /// wrote it already.
    fn item_of(&self, frame: Arc<Frame>) -> FeedStep {
        self.decorate(frame).map_or(FeedStep::Idle, |frame| {
            FeedStep::Item(FeedItem::Frame(frame))
        })
    }

    /// The frame for this connection, or `None` when the replay wrote it already: a stored
    /// notification of the owner at or below the bound `B` of the replay, which only a live part
    /// that was rewound to a floor below `B` can reach (see [`Self::rewind_live`]). Its `Last-Event-ID` moves only over frames that follow
    /// one another with nothing left out, so that a reconnect repeats at worst and never loses
    /// (decision D10): while the stream is complete the frame gets its cursor when the type is
    /// kept and the event is for the owner, and otherwise it is the shared frame with its id;
    /// once the stream is behind, its view changed or the subscription has skipped an event,
    /// the frame has no `id` line and no cursor, because either would claim events never written.
    fn decorate(&self, frame: Arc<Frame>) -> Option<Arc<Frame>> {
        let stored = self.is_stored(&frame);
        if stored && frame.sequence().value() <= self.walk.bound.value() {
            return None;
        }
        let Phase::Live { epoch: Some(epoch) } = &self.phase else {
            return Some(Arc::new(frame.without_id()));
        };
        if self.subscription.skipped() {
            return Some(Arc::new(frame.without_id()));
        }
        if !stored {
            return Some(frame);
        }
        Some(match CatchUpCursor::at(epoch, frame.sequence().value()) {
            Ok(cursor) => Arc::new(frame.with_cursor(&cursor)),
            Err(_beyond_the_grammar) => frame,
        })
    }

    /// True when the frame is a stored notification of the owner: an event for the owner of a
    /// kept type.
    fn is_stored(&self, frame: &Frame) -> bool {
        frame.user() == Some(&self.request.owner) && self.store.keeps(frame.event_type())
    }
}

#[cfg(test)]
mod tests;
