//! The subscription of one streaming connection, read by position (FR-12 to FR-15, FR-23,
//! FR-24).
//!
//! Without a cursor it is live from the node's position. With a cursor it replays from the
//! window inside it, from Kafka below it (under the replay permits, in pages of at most 500
//! records) and waits for the tail ahead of it, clamped to the topic end; then it is live. After
//! falling behind it catches up by the same path on the same connection.
//!
//! The floor is the highest id settled for the connection: every wanted event at or below it was
//! written or deliberately skipped. Every written frame becomes the floor and a queued frame at or
//! below it is dropped, so ids on a connection strictly increase, no offset is written twice and
//! no id at or below the cursor is written. Run-time `subscribe` gives a new type the hub position
//! as its since, so no replay writes an older event of that type.
//!
//! The scope of the request (a user id and a project id, both optional) holds for the whole
//! connection: the hub hands it only the live events whose scope reaches it, and a replay, from
//! the window and from Kafka alike, keeps only such events, so a reconnect never replays the
//! events of another user or project.
//!
//! A frame of the unread-count topic (ADR 0035) is no event of the event topic: it repeats the
//! position of the stream as its id and moves no floor. It is written when its own sequence is
//! above the last one written. Such an event is never replayed; when a stream resumes, from a
//! cursor or after it fell behind, the latest count of its user follows the replay.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::iter;
use std::mem;
use std::sync::Arc;

use event_stream_domain::{
    Batch, Cursor, EventType, NoMetrics, PageLimit, ReadOperation, Scope, Sequence, StoredEvent,
    StreamIdentity, StreamMetrics, TopicError, TopicRecord, TopicReplay, Transport,
};
use shared_domain::error_chain;
use tokio::sync::{Semaphore, watch};
use tokio::task::coop::consume_budget;

use crate::envelope::parse_event;
use crate::http::frame::Frame;
use crate::http::hub::{Hub, HubError, RevocationSignal, Revoked, Subscriber};
use crate::tail::TailState;
use crate::unread::UNREAD_COUNT;
use crate::window::{Interest, Window, WindowRead};

/// What a streaming request asks for, on both routes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriptionRequest {
    /// The event types of the subscription.
    pub types: BTreeSet<EventType>,
    /// The cursor of a resume; `None` asks for live events only.
    pub cursor: Option<Cursor>,
    /// The transport of the connection, for the metrics.
    pub transport: Transport,
    /// The user id and the project id of the subscription; an event is delivered when its scope
    /// reaches this one ([`Scope::reaches`]).
    pub scope: Scope,
    /// Who the stream belongs to, as the gateway stated; [`StreamIdentity::unknown`] when it
    /// stated nothing.
    pub identity: StreamIdentity,
}

/// The bounds of the replays of this node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplaySettings {
    /// How far below the node's position a replay reaches (`EVENT_REPLAY_MAX_EVENTS`).
    pub max_events: u64,
    /// The largest record value a replay accepts, in bytes (`EVENT_MAX_DATA_BYTES`).
    pub max_data_bytes: usize,
    /// How many replays read Kafka at the same time (`EVENT_REPLAY_PERMITS`).
    pub permits: usize,
}

/// Opens the subscriptions of this node.
#[derive(Debug)]
pub struct Subscriptions {
    hub: Arc<Hub>,
    window: Arc<Window>,
    replay: Arc<dyn TopicReplay>,
    tail: watch::Receiver<TailState>,
    permits: Arc<Semaphore>,
    settings: ReplaySettings,
    metrics: Arc<dyn StreamMetrics>,
    counts: Option<Arc<Window>>,
}

impl Subscriptions {
    /// Creates the semaphore of `settings.permits` permits, shared by every subscription it opens.
    #[must_use]
    pub fn new(
        hub: Arc<Hub>,
        window: Arc<Window>,
        replay: Arc<dyn TopicReplay>,
        tail: watch::Receiver<TailState>,
        settings: ReplaySettings,
    ) -> Self {
        let permits = settings.permits.min(Semaphore::MAX_PERMITS);
        Self {
            hub,
            window,
            replay,
            tail,
            permits: Arc::new(Semaphore::new(permits)),
            settings,
            metrics: Arc::new(NoMetrics),
            counts: None,
        }
    }

    /// The subscriptions whose streams get the latest unread count of their user from `counts`,
    /// the window of the unread-count topic, when they resume.
    #[must_use]
    pub fn with_counts(mut self, counts: Arc<Window>) -> Self {
        self.counts = Some(counts);
        self
    }

    /// The subscriptions with their connections counted by transport, their replays that wait
    /// for a permit counted and their failed page reads counted in `metrics`.
    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<dyn StreamMetrics>) -> Self {
        self.metrics = metrics;
        self
    }

    /// Registers a subscriber of the requested types in the hub, at the hub position `p`. Without
    /// a cursor the subscription is live above `p`; with a cursor its first step decides where it
    /// reads. No broker read, nothing awaited.
    ///
    /// # Errors
    ///
    /// The refusal of the hub: `Closed`, `NotReady` or `AtCapacity`.
    pub fn open(&self, request: SubscriptionRequest) -> Result<Subscription, HubError> {
        let subscriber = self
            .hub
            .register(&request.types, &request.scope, request.identity)?;
        let signal = subscriber.signal();
        let position = subscriber.position();
        let (floor, target) = request
            .cursor
            .map_or((position, Some(position)), |cursor| (cursor, None));
        Ok(Subscription {
            subscriber,
            signal,
            window: Arc::clone(&self.window),
            replay: Arc::clone(&self.replay),
            tail: self.tail.clone(),
            permits: Arc::clone(&self.permits),
            settings: self.settings,
            connection: Connection::open(Arc::clone(&self.metrics), request.transport),
            types: request
                .types
                .into_iter()
                .map(|event_type| (event_type, Cursor::START))
                .collect(),
            scope: request.scope,
            floor,
            target,
            pending: VecDeque::new(),
            stalls: 0,
            ahead_since: None,
            skipped: false,
            counts: self.counts.clone(),
            count_due: false,
            counted: Cursor::START,
            failure: None,
        })
    }
}

/// Why a subscription ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndReason {
    /// The node is shutting down, or its tail stopped.
    HubClosed,
    /// A replay could not read Kafka (FR-14), or the store of a catch-up could not be read.
    TopicFailed,
    /// The notification cursor of a catch-up was unknown: its signal was written and the stream
    /// ends normally.
    CatchUpReset,
    /// IAM revoked the session or the user's access: the stream ends without a final frame and the
    /// client reconnects through the gateway.
    Revoked,
}

/// What one [`Subscription::step`] did.
#[derive(Debug)]
pub enum Step {
    /// A frame to write.
    Frame(Arc<Frame>),
    /// The step moved the subscription without a frame to write.
    Idle,
    /// The subscription ended.
    End(EndReason),
}

/// Three Kafka page reads in a row without a record and without progress (the wording of the
/// failure table of the architecture).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("three page reads in a row without a record and without progress")]
struct ReplayStalled;

/// A rewind that needs to read Kafka while every replay permit is taken (decision D8).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("no replay permit is free")]
pub struct NoReplayPermit;

/// A command would raise the types of a connection above [`Subscription::MAX_TYPES`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{}", Self::MESSAGE)]
pub struct TooManyTypes;

impl TooManyTypes {
    /// The text of the error, also the reason of the WebSocket error frame of such a command.
    pub(crate) const MESSAGE: &str = "a connection subscribes to at most 100 event types";
}

/// Whether a step that reaches below the window floor reads Kafka.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KafkaRead {
    /// It waits for a permit and reads one Kafka page.
    Allowed,
    /// It returns [`Step::Idle`] at once, without a permit and without a read.
    Deferred,
}

/// One connection in the gauge of subscribers by transport: counted when opened, uncounted when
/// dropped.
#[derive(Debug)]
struct Connection {
    metrics: Arc<dyn StreamMetrics>,
    transport: Transport,
}

impl Connection {
    fn open(metrics: Arc<dyn StreamMetrics>, transport: Transport) -> Self {
        metrics.connection_opened(transport);
        Self { metrics, transport }
    }

    fn slow(&self) {
        self.metrics.slow_client_disconnected(self.transport);
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.metrics.connection_closed(self.transport);
    }
}

/// One replay in the queue for a permit; a replay whose step is dropped leaves the queue too.
#[derive(Debug)]
struct Queued(Arc<dyn StreamMetrics>);

impl Queued {
    fn enter(metrics: &Arc<dyn StreamMetrics>) -> Self {
        metrics.replay_queued();
        Self(Arc::clone(metrics))
    }
}

impl Drop for Queued {
    fn drop(&mut self) {
        self.0.replay_dequeued();
    }
}

/// The subscription of one connection. See the module documentation for its rules.
#[derive(Debug)]
pub struct Subscription {
    subscriber: Subscriber,
    /// The revocation signal of the connection, read without the registry mutex.
    signal: Arc<RevocationSignal>,
    window: Arc<Window>,
    replay: Arc<dyn TopicReplay>,
    tail: watch::Receiver<TailState>,
    permits: Arc<Semaphore>,
    settings: ReplaySettings,
    /// Counts the connection in the metrics while the subscription lives.
    connection: Connection,
    /// Type -> since: only events above it are written.
    types: BTreeMap<EventType, Cursor>,
    /// The scope of the connection: only events whose scope reaches it are written.
    scope: Scope,
    /// Everything at or below it is settled for this connection.
    floor: Cursor,
    /// `None`: a replay must start; `Some(t)`: replay while the floor is below `t`, else live.
    target: Option<Cursor>,
    /// The rest of the last page.
    pending: VecDeque<Arc<StoredEvent>>,
    /// Kafka pages in a row without a record and without progress.
    stalls: u8,
    /// `TailState::observations` when the wait of a cursor ahead began.
    ahead_since: Option<u64>,
    /// Set when the subscription raised its floor over events it did not write: the cap of
    /// `max_events` or the start of the log. From then on a cursor of the stream proves nothing.
    skipped: bool,
    /// The window of the unread-count topic, when the node reads one.
    counts: Option<Arc<Window>>,
    /// Set by a resume: the latest unread count follows the replay.
    count_due: bool,
    /// The highest sequence of the unread-count topic written on this connection.
    counted: Cursor,
    /// The error chain of the read that ended the replay with [`EndReason::TopicFailed`].
    failure: Option<String>,
}

impl Subscription {
    /// The most event types one connection holds.
    pub const MAX_TYPES: usize = 100;
    /// The bounds of one replay page: 500 events and 1 MiB of event objects.
    pub const REPLAY_PAGE: PageLimit = PageLimit {
        rows: 500,
        bytes: 1_048_576,
    };
    /// Kafka pages in a row without a record and without progress that end a replay.
    const MAX_STALLS: u8 = 3;

    /// One step, the first that applies of: the rest of the last page, the start of a replay,
    /// a page of the window or of Kafka, the live queue.
    pub async fn step(&mut self) -> Step {
        self.step_with(KafkaRead::Allowed).await
    }

    /// One step that never reads Kafka, for a caller that may drop it at any await: where
    /// [`Self::step`] would wait for a permit and read a Kafka page, because the window evicted
    /// past the floor after [`Self::replaying`] answered false, it returns [`Step::Idle`] without
    /// awaiting, and the next [`Self::replaying`] answers true.
    pub(crate) async fn step_live(&mut self) -> Step {
        self.step_with(KafkaRead::Deferred).await
    }

    async fn step_with(&mut self, kafka: KafkaRead) -> Step {
        if self.check_revoked() {
            return Step::End(EndReason::Revoked);
        }
        if let Some(event) = self.pending.pop_front() {
            return self.drain(event);
        }
        match self.target {
            None => self.start().await,
            Some(target) if self.floor < target => self.page(target, kafka).await,
            Some(_) => match self.latest_count() {
                Some(frame) => Step::Frame(frame),
                None => self.live().await,
            },
        }
    }

    /// Once after a resume, when the replay is done: the latest unread count of the user of this
    /// connection, unless it was written already.
    fn latest_count(&mut self) -> Option<Arc<Frame>> {
        if !mem::take(&mut self.count_due) {
            return None;
        }
        let counts = self.counts.as_ref()?;
        let held = self
            .types
            .keys()
            .find(|event_type| event_type.as_str() == UNREAD_COUNT)?;
        let latest = counts.latest(held, &self.scope)?;
        let own = Cursor::from(latest.sequence);
        if own <= self.counted {
            return None;
        }
        self.counted = own;
        Some(Arc::new(Frame::beside(&latest, self.floor)))
    }

    /// Steps until a frame (`Some`) or the end (`None`). Every [`Step::Idle`] spends one unit of
    /// the task's cooperative budget, so a chain of steps that awaits nothing still hands the
    /// thread back to the scheduler once the budget is spent instead of holding it in one poll.
    pub async fn next(&mut self) -> Option<Arc<Frame>> {
        loop {
            match self.step().await {
                Step::Frame(frame) => return Some(frame),
                Step::Idle => consume_budget().await,
                Step::End(_reason) => return None,
            }
        }
    }

    /// The next frame that is ready without awaiting anything: from the rest of the last page, or,
    /// once live, from the queue, under the same floor and type rules as [`Self::step`]. `None`
    /// when no frame is ready: the page and the queue are empty, the queue ended or a page must be
    /// read; the next [`Self::step`] then waits, re-arms or reads. A transport calls it after a
    /// frame to write the frames that are already queued in the same write.
    pub fn try_next(&mut self) -> Option<Arc<Frame>> {
        if self.check_revoked() {
            return None;
        }
        loop {
            let step = if let Some(event) = self.pending.pop_front() {
                self.drain(event)
            } else if self.target.is_some_and(|target| self.floor >= target) {
                if let Some(frame) = self.latest_count() {
                    return Some(frame);
                }
                let frame = self.subscriber.try_recv()?;
                self.take_frame(frame)
            } else {
                return None;
            };
            if let Step::Frame(frame) = step {
                return Some(frame);
            }
        }
    }

    /// True when the connection was revoked; the first time it is seen the rest of the page and
    /// the queued frames are dropped, so no frame is written after the revocation.
    pub(crate) fn check_revoked(&mut self) -> bool {
        if !self.signal.is_revoked() {
            return false;
        }
        self.pending = VecDeque::new();
        self.subscriber.discard_queue();
        true
    }

    /// Runs `await_` unless the connection is revoked (see [`RevocationSignal::race`]).
    pub(crate) async fn race<T, F: Future<Output = T>>(&self, await_: F) -> Result<T, Revoked> {
        self.signal.race(await_).await
    }

    /// The end of a step that found the connection revoked.
    fn revoked_end(&mut self) -> Step {
        self.check_revoked();
        Step::End(EndReason::Revoked)
    }

    /// True when the next step reads Kafka: a permit wait and one page read. When it is false the
    /// window may still evict past the floor before the next step reads it: the live step of the
    /// WebSocket pump then idles and leaves the read to a step taken after this answers true.
    #[must_use]
    pub fn replaying(&self) -> bool {
        self.pending.is_empty()
            && self.target.is_some_and(|target| self.floor < target)
            && self.floor < self.window.start()
    }

    /// Moves the subscription to `cursor`: the floor becomes the cursor and the next step resumes
    /// through the path of a request with a cursor, with the window first, then Kafka under the
    /// replay permits, then the queue (decision D8). The catch-up feed calls it once, before any
    /// frame of the subscription was taken, with the highest id that the replay of the stored
    /// notifications settled. A cursor at the hub position, which is the floor of a subscription
    /// that has not moved, always succeeds and leaves it live; a cursor above it waits for the
    /// tail like the cursor of a request.
    ///
    /// # Errors
    ///
    /// [`NoReplayPermit`] when the resume must read Kafka and no permit is free at this moment;
    /// nothing changes.
    pub fn rewind(&mut self, cursor: Cursor) -> Result<(), NoReplayPermit> {
        if self.needs_kafka(cursor) && self.permits.available_permits() == 0 {
            return Err(NoReplayPermit);
        }
        self.floor = cursor;
        self.target = None;
        self.pending = VecDeque::new();
        self.stalls = 0;
        self.ahead_since = None;
        Ok(())
    }

    /// True when resuming at `cursor` reads below the window floor, the cap of `max_events` below
    /// the hub position included.
    fn needs_kafka(&self, cursor: Cursor) -> bool {
        let position = self.subscriber.position();
        if cursor >= position || self.types.is_empty() {
            return false;
        }
        cursor.max(position.rewound_by(self.settings.max_events)) < self.window.start()
    }

    /// Adds the types that are new, each with the hub position at this moment as its since; a
    /// held type keeps its since.
    ///
    /// # Errors
    ///
    /// `TooManyTypes` when the new types would raise the set above [`Self::MAX_TYPES`]; nothing
    /// changes.
    pub fn subscribe(&mut self, types: BTreeSet<EventType>) -> Result<(), TooManyTypes> {
        let added: BTreeSet<EventType> = types
            .into_iter()
            .filter(|event_type| !self.types.contains_key(event_type))
            .collect();
        if self.types.len().saturating_add(added.len()) > Self::MAX_TYPES {
            return Err(TooManyTypes);
        }
        let since = self.subscriber.subscribe(&added);
        self.types
            .extend(added.into_iter().map(|event_type| (event_type, since)));
        Ok(())
    }

    /// Removes the types from the hub entry and from the set; an absent type changes nothing.
    pub fn unsubscribe(&mut self, types: &BTreeSet<EventType>) {
        self.subscriber.unsubscribe(types);
        self.types
            .retain(|event_type, _since| !types.contains(event_type));
    }

    /// Counts the connection as closed because its client did not take its data in time.
    pub fn note_slow_disconnect(&self) {
        self.connection.slow();
    }

    /// The number of types held.
    #[must_use]
    pub fn type_count(&self) -> usize {
        self.types.len()
    }

    /// The floor: the highest id settled for this connection.
    #[must_use]
    pub const fn position(&self) -> Cursor {
        self.floor
    }

    /// The floor of the window of this node: the lowest cursor it serves completely. The catch-up
    /// feed compares the history progress with it (decision D8).
    #[must_use]
    pub fn window_start(&self) -> Cursor {
        self.window.start()
    }

    /// The lowest cursor from which a resume is served completely: the floor of the window, or the
    /// position `max_events` below the hub position when that is higher, because a replay never
    /// reaches further back than the cap. The catch-up feed compares the history progress with it
    /// (decision D8).
    #[must_use]
    pub fn resume_floor(&self) -> Cursor {
        self.window.start().max(
            self.subscriber
                .position()
                .rewound_by(self.settings.max_events),
        )
    }

    /// True when the connection holds the type.
    #[must_use]
    pub fn holds(&self, event_type: &EventType) -> bool {
        self.types.contains_key(event_type)
    }

    /// True once the subscription skipped events silently: it capped a replay at `max_events`
    /// below the hub position, or continued from the start of the log. A catch-up stream stops
    /// attaching cursors to its frames then (decisions D8 and D10).
    #[must_use]
    pub const fn skipped(&self) -> bool {
        self.skipped
    }

    /// The error chain of the read that ended the replay, once a step returned
    /// [`EndReason::TopicFailed`]; the transports write it in `replay failed` (NFR-15).
    #[must_use]
    pub fn failure(&self) -> Option<&str> {
        self.failure.as_deref()
    }

    /// Takes events from the front of the last page until one is wanted; a page that ran empty
    /// is replaced by a new deque, so its memory goes.
    fn drain(&mut self, first: Arc<StoredEvent>) -> Step {
        let types = &self.types;
        let pending = &mut self.pending;
        let found = iter::once(first)
            .chain(iter::from_fn(|| pending.pop_front()))
            .find(|event| wanted(types, &event.event_type, event.sequence));
        if self.pending.is_empty() {
            self.pending = VecDeque::new();
        }
        found.map_or(Step::Idle, |event| {
            Step::Frame(Arc::new(Frame::encode(&event)))
        })
    }

    /// Decides the floor of a replay up to the subscriber's position `p`: the wait of a cursor
    /// ahead, live at once without a type, else the cap of `max_events` below `p`.
    async fn start(&mut self) -> Step {
        if self.subscriber.hub_closed() {
            return Step::End(EndReason::HubClosed);
        }
        self.count_due = true;
        let position = self.subscriber.position();
        if self.floor > position {
            return self.wait_ahead(position).await;
        }
        if self.types.is_empty() {
            self.floor = position;
        } else {
            self.cap(position);
        }
        self.target = Some(position);
        Step::Idle
    }

    /// Waits until the tail published two more observations than when the wait began, then
    /// clamps the floor to the end of that observation (FR-15). The starting count is kept, so
    /// a step future dropped and polled again does not restart the wait.
    async fn wait_ahead(&mut self, position: Cursor) -> Step {
        let tail = &self.tail;
        let since = *self
            .ahead_since
            .get_or_insert_with(|| tail.borrow().observations);
        let wait = async {
            self.tail
                .wait_for(|state| state.observations >= since.saturating_add(2))
                .await
                .map(|state| state.end)
        };
        let end = match self.signal.race(wait).await {
            Ok(Ok(end)) => end,
            Ok(Err(_closed)) => return Step::End(EndReason::HubClosed),
            Err(Revoked) => return self.revoked_end(),
        };
        self.floor = end.map_or(self.floor, |end| self.floor.min(end));
        self.ahead_since = None;
        self.target = Some(position);
        Step::Idle
    }

    /// Raises a floor more than `max_events` below `position` to that cap (FR-14).
    fn cap(&mut self, position: Cursor) {
        let capped = position.rewound_by(self.settings.max_events);
        if self.floor < capped {
            log_replay_capped(self.floor, capped);
            self.floor = capped;
            self.skipped = true;
            self.subscriber.note_replay_capped();
        }
    }

    /// One page of the window, or of Kafka when the floor is below the window floor and `kafka`
    /// allows the read. It is called below `target` only: a page at its target settles nothing, and
    /// the caller would idle forever.
    async fn page(&mut self, target: Cursor, kafka: KafkaRead) -> Step {
        debug_assert!(self.floor < target);
        if self.subscriber.hub_closed() {
            return Step::End(EndReason::HubClosed);
        }
        match self.window.read(
            self.floor,
            target,
            Interest {
                types: &self.types,
                scope: &self.scope,
            },
            Self::REPLAY_PAGE,
        ) {
            WindowRead::Page { events, settled } => self.window_page(events, settled).await,
            WindowRead::Evicted => match kafka {
                KafkaRead::Allowed => self.kafka_page(target).await,
                KafkaRead::Deferred => Step::Idle,
            },
        }
    }

    /// Settles the floor and keeps the events before it awaits anything, so a dropped step loses
    /// nothing; a page without an event yields.
    async fn window_page(&mut self, events: Vec<Arc<StoredEvent>>, settled: Cursor) -> Step {
        self.floor = settled;
        let empty = events.is_empty();
        self.pending.extend(events);
        if empty {
            tokio::task::yield_now().await;
        }
        Step::Idle
    }

    /// Reads one Kafka page from the floor under a permit, granted in arrival order and held to
    /// the end of the read.
    async fn kafka_page(&mut self, target: Cursor) -> Step {
        match self.read_page().await {
            Ok(Ok(batch)) => self.take_batch(batch, target),
            Ok(Err(TopicError::BelowEarliest { earliest })) => self.skip_to(earliest),
            Ok(Err(error @ TopicError::Unavailable(_))) => {
                self.connection
                    .metrics
                    .kafka_read_failed(ReadOperation::Replay);
                self.fail(&error)
            }
            Err(EndReason::Revoked) => self.revoked_end(),
            Err(reason) => Step::End(reason),
        }
    }

    /// The permit wait and the page read, each through the revocation signal; the reason the
    /// stream ends for when either did not complete.
    async fn read_page(&self) -> Result<Result<Batch, TopicError>, EndReason> {
        let queued = Queued::enter(&self.connection.metrics);
        let permit = self
            .signal
            .race(Arc::clone(&self.permits).acquire_owned())
            .await;
        drop(queued);
        let permit = permit
            .map_err(|_revoked| EndReason::Revoked)?
            .map_err(|_closed| EndReason::HubClosed)?;
        if self.subscriber.hub_closed() {
            return Err(EndReason::HubClosed);
        }
        let answer = self.signal.race(self.replay.page(self.floor)).await;
        drop(permit);
        answer.map_err(|_revoked| EndReason::Revoked)
    }

    /// Keeps the wanted events of the page and moves the floor to the end of the page, never
    /// back; three pages in a row without an event kept and without progress end the replay.
    fn take_batch(&mut self, batch: Batch, target: Cursor) -> Step {
        let end = page_end(&batch).min(target).max(self.floor);
        let kept = self.keep(batch.records, target);
        if end == self.floor && kept.is_empty() {
            self.stalls = self.stalls.saturating_add(1);
            return if self.stalls < Self::MAX_STALLS {
                Step::Idle
            } else {
                self.fail(&ReplayStalled)
            };
        }
        self.stalls = 0;
        self.floor = end;
        self.pending = kept;
        Step::Idle
    }

    /// The events of the first [`Self::REPLAY_PAGE`] rows of records that are above the floor,
    /// at or below the target, parse, are wanted and reach the scope of the connection. An invalid
    /// record is skipped without a log entry or a count: the tail counted it when it passed it.
    fn keep(&self, records: Vec<TopicRecord>, target: Cursor) -> VecDeque<Arc<StoredEvent>> {
        records
            .into_iter()
            .take(Self::REPLAY_PAGE.rows)
            .filter(|record| {
                let id = Cursor::from(record.offset.sequence());
                self.floor < id && id <= target
            })
            .filter_map(|record| {
                parse_event(
                    record.offset,
                    record.value.as_deref(),
                    self.settings.max_data_bytes,
                )
                .ok()
            })
            .filter(|event| wanted(&self.types, &event.event_type, event.sequence))
            .filter(|event| event.scope.reaches(&self.scope))
            .map(Arc::new)
            .collect()
    }

    /// Keeps the error chain of the failed replay and ends the subscription.
    fn fail(&mut self, error: &(dyn std::error::Error + 'static)) -> Step {
        self.failure = Some(error_chain(error));
        Step::End(EndReason::TopicFailed)
    }

    /// The floor is below the log start: it continues from the log start, or from the window
    /// floor when that is lower (FR-14).
    fn skip_to(&mut self, earliest: Cursor) -> Step {
        self.floor = self.floor.max(earliest.min(self.window.start()));
        self.skipped = true;
        self.stalls = 0;
        Step::Idle
    }

    /// The next queued frame: dropped at or below the floor, else it becomes the floor and is
    /// written when wanted. An ended queue re-arms the subscriber at the hub position and starts
    /// the catch-up (FR-24).
    async fn live(&mut self) -> Step {
        match self.signal.race(self.subscriber.recv()).await {
            Ok(Some(frame)) => self.take_frame(frame),
            Ok(None) => self.rearm(),
            Err(Revoked) => self.revoked_end(),
        }
    }

    /// A queued frame of the unread-count topic: written when it is newer than the last one and its
    /// type is still held; the floor stays. A stream resumed above the position of the hub has a floor
    /// above the wire id of the frame: the frame then takes the floor as its id, because a lower one
    /// would move the client back.
    fn take_beside(&mut self, frame: Arc<Frame>, own: Cursor) -> Step {
        if own <= self.counted || !self.holds(frame.event_type()) {
            return Step::Idle;
        }
        self.counted = own;
        let id = Cursor::from(frame.sequence());
        let safe = id.max(self.floor);
        if safe == id {
            return Step::Frame(frame);
        }
        Step::Frame(Arc::new(frame.placed_at(safe)))
    }

    fn take_frame(&mut self, frame: Arc<Frame>) -> Step {
        if let Some(own) = frame.sequence_beside() {
            return self.take_beside(frame, Cursor::from(own));
        }
        let id = Cursor::from(frame.sequence());
        if id <= self.floor {
            return Step::Idle;
        }
        self.floor = id;
        if wanted(&self.types, frame.event_type(), frame.sequence()) {
            Step::Frame(frame)
        } else {
            Step::Idle
        }
    }

    fn rearm(&mut self) -> Step {
        match self.subscriber.resume() {
            Ok(_position) => {
                self.target = None;
                Step::Idle
            }
            Err(HubError::Revoked) => self.revoked_end(),
            Err(_closed) => Step::End(EndReason::HubClosed),
        }
    }
}

/// The position after a page: the offset of the first record beyond the page limit, else the
/// position the batch reports.
fn page_end(batch: &Batch) -> Cursor {
    batch
        .records
        .get(Subscription::REPLAY_PAGE.rows)
        .map_or(batch.next, |left| Cursor::new(left.offset.value()))
}

/// True when the type is held with a since below the id.
fn wanted(types: &BTreeMap<EventType, Cursor>, event_type: &EventType, id: Sequence) -> bool {
    types
        .get(event_type)
        .is_some_and(|since| *since < Cursor::from(id))
}

fn log_replay_capped(from: Cursor, to: Cursor) {
    tracing::info!(from = from.value(), to = to.value(), "replay capped");
}

/// Writes `replay failed` (warn, NFR-15) for a stream of `transport` (`sse` or `ws`) that a replay
/// ended, with the error chain of [`Subscription::failure`].
pub(crate) fn log_replay_failed(transport: &'static str, error: &str) {
    tracing::warn!(transport, error = %error, "replay failed");
}

#[cfg(test)]
mod tests;
