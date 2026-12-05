//! The feed of a catch-up stream: it replays the stored notifications of the owner, then resumes
//! the live subscription from the right point (decisions D8 to D11).
//!
//! The feed owns the [`Subscription`] of the connection and runs four phases before the first
//! live frame:
//!
//! 1. **Wait**: it reads the progress mark `W` of the history until `W >= P`, the hub position at
//!    the start, or until the store wait has passed.
//! 2. **Check**: a missing mark, or `B = min(W, P)` below the floor of the window, means the store is
//!    behind: the feed yields [`Signal::Behind`] with the given cursor and goes on live from `P`
//!    without cursors.
//! 3. **Replay**: pages of [`ReplayRequest::MAX_LIMIT`] notifications; it yields the frames whose
//!    key is at or below `B` and above the floor `L` of the connection, and stops at the first key
//!    above `B`.
//! 4. **Live**: it moves the subscription to `max(B, L)` and yields [`Signal::Live`]. When no replay
//!    permit is free for that, it moves the subscription to `P` and yields [`Signal::Behind`].
//!
//! Every frame of the subscription of a kept type that is for the owner then gets its cursor, built
//! for this connection; every other frame is the shared one.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use event_stream_domain::{
    CatchUpCursor, CatchUpEpoch, CatchUpFrame, CatchUpMetrics, CatchUpOutcome, Cursor, EventType,
    NotificationsError, OwnerNotifications, Replay, ReplayPage, ReplayRequest, ScopeId,
};
use tokio::task::coop::consume_budget;
use tokio::time::{sleep, timeout};

use crate::http::frame::Frame;
use crate::http::subscription::{EndReason, Step, Subscription};
use crate::settings::StoreWait;

/// How often the feed reads the progress mark while it waits for the store.
const MARK_POLL: Duration = Duration::from_millis(50);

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
    /// The floor `L` of the connection: no frame at or below it is written.
    pub floor: Cursor,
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

/// What the feed yields to a transport.
#[derive(Debug, Clone)]
pub enum FeedItem {
    /// A frame to write.
    Frame(Arc<Frame>),
    /// A signal to write.
    Signal(Signal),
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
    /// The hub position at the start.
    position: Cursor,
    /// The settled bound: `min(W, P)`.
    bound: Cursor,
    /// The cursor the next page starts after.
    after: CatchUpCursor,
    /// The epoch the first page returned.
    epoch: Option<CatchUpEpoch>,
    /// The highest key written, dropped by the floor included, never below the given cursor.
    top: u64,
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
    queue: VecDeque<FeedItem>,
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
            position: Cursor::START,
            bound: Cursor::START,
            after: request.cursor.clone(),
            epoch: None,
            top: key_of(&request.cursor),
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
    pub fn disable_cursors(&mut self) {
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
        if let Some(item) = self.queue.pop_front() {
            return FeedStep::Item(item);
        }
        match self.phase {
            Phase::Start => {
                self.start().await;
                FeedStep::Idle
            }
            Phase::Replay => {
                self.page().await;
                FeedStep::Idle
            }
            Phase::Live { .. } => self.live().await,
            Phase::Done(end) => FeedStep::End(end),
        }
    }

    /// The next item that is ready without awaiting anything, or `None`.
    pub fn try_next(&mut self) -> Option<FeedItem> {
        if let Some(item) = self.queue.pop_front() {
            return Some(item);
        }
        if !matches!(self.phase, Phase::Live { .. }) {
            return None;
        }
        let frame = self.subscription.try_next()?;
        Some(FeedItem::Frame(self.decorate(frame)))
    }

    /// Phases 1 and 2: waits for the store, then replays or goes on behind.
    async fn start(&mut self) {
        let position = self.subscription.position();
        let mark = match self.wait_for_store(position).await {
            Ok(mark) => mark,
            Err(NotificationsError::Unavailable) => return self.finish(FeedEnd::Unavailable),
        };
        let bound = mark.map(|mark| mark.min(position));
        match bound {
            Some(bound) if bound >= self.subscription.window_start() => {
                self.walk.position = position;
                self.walk.bound = bound;
                self.phase = Phase::Replay;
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

    /// Phase 3: one page of the replay.
    async fn page(&mut self) {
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
                self.queue.push_back(FeedItem::Signal(Signal::Reset));
                self.finish(FeedEnd::Reset);
            }
            Ok(Replay::Page(page)) => self.write_page(&page),
        }
    }

    /// Writes the frames of `page` that are in range and goes on with the next page or the live
    /// phase.
    fn write_page(&mut self, page: &ReplayPage) {
        let walk = &mut self.walk;
        walk.epoch.get_or_insert_with(|| page.epoch.clone());
        walk.retention_gap |= page.retention_gap;
        let floor = self.request.floor.value();
        let (mut written, mut dropped, mut stopped) = (0_u64, 0_u64, false);
        for event in &page.events {
            let key = event.wire_id.value();
            if key > walk.bound.value() {
                stopped = true;
                break;
            }
            walk.after = event.cursor.clone();
            walk.top = walk.top.max(key);
            if key <= floor {
                dropped = dropped.saturating_add(1);
            } else {
                written = written.saturating_add(1);
                self.queue
                    .push_back(FeedItem::Frame(Arc::new(Frame::replayed(
                        event,
                        &self.request.owner,
                    ))));
            }
        }
        self.metrics.frames(CatchUpFrame::Replayed, written);
        self.metrics.frames(CatchUpFrame::FloorDropped, dropped);
        if stopped || !page.more || page.events.is_empty() {
            self.resume();
        }
    }

    /// Phase 4: moves the subscription behind the replay and yields the signal.
    fn resume(&mut self) {
        let cursor = self.signal_cursor();
        let retention_gap = self.walk.retention_gap;
        let epoch = self.walk.epoch.clone();
        let (position, bound) = (self.walk.position, self.walk.bound);
        let settled = bound.max(self.request.floor);
        if self.subscription.rewind(settled).is_ok() {
            self.metrics.stream(CatchUpOutcome::Live);
            self.queue.push_back(FeedItem::Signal(Signal::Live {
                retention_gap,
                cursor,
            }));
            self.phase = Phase::Live { epoch };
        } else {
            // A resume that needs Kafka found no free permit: the stream is behind. Moving to the
            // hub position always succeeds.
            let moved = self.subscription.rewind(position);
            debug_assert!(
                moved.is_ok(),
                "a rewind to the hub position needs no permit"
            );
            self.behind(cursor);
        }
    }

    /// The cursor after the replay: `n1.<epoch>.<max(top, L)>`, or the given cursor when that key
    /// is the given one.
    fn signal_cursor(&self) -> CatchUpCursor {
        let key = self.walk.top.max(self.request.floor.value());
        if key == key_of(&self.request.cursor) {
            return self.request.cursor.clone();
        }
        self.walk
            .epoch
            .as_ref()
            .and_then(|epoch| CatchUpCursor::at(epoch, key).ok())
            .unwrap_or_else(|| self.request.cursor.clone())
    }

    /// Goes on live without cursors and yields [`Signal::Behind`].
    fn behind(&mut self, cursor: CatchUpCursor) {
        self.metrics.stream(CatchUpOutcome::Behind);
        self.queue
            .push_back(FeedItem::Signal(Signal::Behind { cursor }));
        self.phase = Phase::Live { epoch: None };
    }

    /// Ends the feed; a store error is counted.
    fn finish(&mut self, end: FeedEnd) {
        if end == FeedEnd::Unavailable {
            self.metrics.stream(CatchUpOutcome::Unavailable);
        }
        if end == FeedEnd::Reset {
            self.metrics.stream(CatchUpOutcome::Reset);
        }
        self.phase = Phase::Done(end);
    }

    /// One live step of the subscription.
    async fn live(&mut self) -> FeedStep {
        match self.subscription.step().await {
            Step::Frame(frame) => FeedStep::Item(FeedItem::Frame(self.decorate(frame))),
            Step::Idle => FeedStep::Idle,
            Step::End(reason) => FeedStep::End(FeedEnd::Subscription(reason)),
        }
    }

    /// The frame for this connection: with its cursor when the stream is not behind, the type is
    /// kept and the event is for the owner; otherwise the shared frame.
    fn decorate(&self, frame: Arc<Frame>) -> Arc<Frame> {
        let Phase::Live { epoch: Some(epoch) } = &self.phase else {
            return frame;
        };
        let for_owner = frame.user() == Some(&self.request.owner);
        if !for_owner || !self.store.keeps(frame.event_type()) {
            return frame;
        }
        match CatchUpCursor::at(epoch, frame.sequence().value()) {
            Ok(cursor) => Arc::new(frame.with_cursor(&cursor)),
            Err(_beyond_the_grammar) => frame,
        }
    }
}

/// The key a cursor names: 0 for the origin.
fn key_of(cursor: &CatchUpCursor) -> u64 {
    cursor
        .as_str()
        .rsplit('.')
        .next()
        .and_then(|key| key.parse().ok())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests;
