//! The hub of this node, which hands every event to the queues of its local subscribers.
//!
//! It never waits, encodes the frame once per event and shares it, hands an event only to the
//! subscribers whose scope it reaches, counts the connections against the subscriber cap and lets
//! a subscriber whose queue overflowed fall behind and re-arm on the same connection (FR-24,
//! FR-25, NFR-1, NFR-2, NFR-10). `advance` is the method of [`EventPublisher`] and
//! `replay_capped` the method of [`SubscriberCount`], so that each name has one definition.
//!
//! Every method that reads or changes the registry is one synchronous section under the registry
//! mutex; no lock is held across an await, and a poisoned mutex is taken over. The count of
//! subscribers and whether the hub closed are also published outside the mutex, so the status
//! reads and the steps of a subscription never wait for it.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::SystemTime;

use axum::http::StatusCode;
use event_stream_domain::{
    CloseWindow, Closure, ClosureTarget, Cursor, EventType, NoMetrics, PrincipalText, Scope,
    ScopeId, StoredEvent, StreamIdentity, StreamMetrics,
};
use shared_application::http::Problem;
use shared_domain::Clock;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

use crate::http::frame::Frame;
use crate::status::SubscriberCount;
use crate::tail::EventPublisher;

mod marks;
mod revocation;

use marks::{Marks, RecentMark};
pub use revocation::{RevocationSignal, Revoked};

/// The bounds of the hub.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HubSettings {
    /// The largest number of connections the node holds (`MAX_SUBSCRIBERS`).
    pub max_subscribers: usize,
    /// The number of frames a subscriber's queue holds (`SUBSCRIBER_BUFFER`); at least 1 is used.
    pub buffer: usize,
}

/// Why the hub refused a subscriber (FR-25).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum HubError {
    /// The node has not reached its start goal yet.
    #[error("the node is starting")]
    NotReady,
    /// The node holds `max_subscribers` connections.
    #[error("the node is at its subscriber capacity")]
    AtCapacity,
    /// The node is shutting down.
    #[error("the node is shutting down")]
    Closed,
    /// The connection was revoked: it is not armed again. It arises only after a stream opened.
    #[error("the stream was revoked")]
    Revoked,
}

impl From<HubError> for Problem {
    /// The 503 problem with the text of the error as detail, logged at `warn` as
    /// `subscription rejected` (NFR-15).
    fn from(error: HubError) -> Self {
        let detail = error.to_string();
        log_subscription_rejected(&detail);
        Self::new(StatusCode::SERVICE_UNAVAILABLE).with_detail(detail)
    }
}

fn log_subscription_rejected(detail: &str) {
    tracing::warn!(detail = %detail, "subscription rejected");
}

/// What one [`Hub::deliver`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Delivery {
    /// The subscribers whose queue took the frame.
    pub delivered: usize,
    /// The subscribers whose queue was full: they fell behind with this event.
    pub behind: usize,
}

type FrameSender = mpsc::Sender<Arc<Frame>>;

/// The queue of one connection under one of its types, with the scope that its events must reach.
#[derive(Debug)]
struct Route {
    scope: Arc<Scope>,
    sender: FrameSender,
}

/// One connection: its queue (`None` while it is behind, after the hub closed or once it was
/// revoked), its types and its scope, which a connection keeps for its whole life, and who it
/// belongs to.
#[derive(Debug)]
struct Entry {
    sender: Option<FrameSender>,
    types: BTreeSet<EventType>,
    scope: Arc<Scope>,
    identity: StreamIdentity,
    opened_at: SystemTime,
    signal: Arc<RevocationSignal>,
}

impl Entry {
    /// True when `closure` ends this connection: it is not revoked yet and the rule of D5 holds.
    fn ended_by(&self, closure: &Closure, window: CloseWindow) -> bool {
        !self.signal.is_revoked()
            && closure.applies_to(&self.identity, &self.scope, self.opened_at, window)
    }
}

/// The state behind the mutex of [`Hub`].
///
/// `by_type` holds one route, a clone of an entry's sender with the entry's scope, under each of
/// the entry's types and under no other key, only while the entry has a sender; it has no empty
/// map. It is only read and written by key.
///
/// `by_user` and `by_session` hold the ids of the connections that are not revoked, under the
/// subject and the `userId` scope (users) and under the session id; they have no empty set.
#[derive(Debug, Default)]
struct Registry {
    closed: bool,
    position: Option<Cursor>,
    next_id: u64,
    subscribers: BTreeMap<u64, Entry>,
    by_type: HashMap<EventType, BTreeMap<u64, Route>>,
    by_user: HashMap<String, BTreeSet<u64>>,
    by_session: HashMap<String, BTreeSet<u64>>,
    marks: Marks,
}

impl Registry {
    /// `Closed`, then `NotReady`, then `AtCapacity`; else the position a new subscriber gets.
    fn admit(&self, max_subscribers: usize) -> Result<Cursor, HubError> {
        if self.closed {
            return Err(HubError::Closed);
        }
        let position = self.position.ok_or(HubError::NotReady)?;
        if self.subscribers.len() >= max_subscribers {
            return Err(HubError::AtCapacity);
        }
        Ok(position)
    }

    /// The id of the next connection and the instant it opens, read from `clock` under the mutex,
    /// so the instant is never older than the registration.
    fn stamp(&mut self, clock: &dyn Clock) -> (u64, SystemTime) {
        let id = self.next_id;
        self.next_id = id.wrapping_add(1);
        (id, clock.now())
    }

    /// True when a remembered closure ends a stream of `identity` and `scope` opened at `opened_at`.
    fn marked(&self, identity: &StreamIdentity, scope: &Scope, opened_at: SystemTime) -> bool {
        self.marks.ends(identity, scope.user.as_ref(), opened_at)
    }

    /// Puts `id` under the subject, the `userId` scope and the session of the connection.
    fn index_principals(&mut self, id: u64, identity: &StreamIdentity, scope: &Scope) {
        for user in users_of(identity, scope) {
            self.by_user.entry(user.to_owned()).or_default().insert(id);
        }
        if let Some(session) = &identity.session {
            self.by_session
                .entry(session.as_str().to_owned())
                .or_default()
                .insert(id);
        }
    }

    /// Takes `id` from under the principals of the connection; a set left empty goes.
    fn unindex_principals(&mut self, id: u64, identity: &StreamIdentity, scope: &Scope) {
        for user in users_of(identity, scope) {
            unindex_id(&mut self.by_user, user, id);
        }
        if let Some(session) = &identity.session {
            unindex_id(&mut self.by_session, session.as_str(), id);
        }
    }

    /// The ids a closure of `target` examines: the index entries of the target, or every id.
    fn candidates(&self, target: &ClosureTarget) -> Vec<u64> {
        match target {
            ClosureTarget::All => self.subscribers.keys().copied().collect(),
            ClosureTarget::User(user) => ids_of(&self.by_user, user.as_str()),
            ClosureTarget::Session(session) => ids_of(&self.by_session, session.as_str()),
        }
    }

    /// Revokes the connections `closure` ends: their flag is set and woken, their sender and routes
    /// go. Returns how many ended.
    fn revoke(&mut self, closure: &Closure, window: CloseWindow) -> usize {
        let ended: BTreeSet<u64> = self
            .candidates(&closure.target)
            .into_iter()
            .filter(|id| {
                self.subscribers
                    .get(id)
                    .is_some_and(|entry| entry.ended_by(closure, window))
            })
            .collect();
        for id in &ended {
            if let Some(entry) = self.subscribers.get_mut(id) {
                entry.signal.revoke();
                entry.sender = None;
            }
        }
        if matches!(closure.target, ClosureTarget::All) {
            self.unindex_ended(&ended);
        } else {
            for id in &ended {
                self.unindex_entry(*id);
            }
        }
        ended.len()
    }

    /// Takes one connection from every index.
    fn unindex_entry(&mut self, id: u64) {
        let held = self.subscribers.get(&id).map(|entry| {
            (
                entry.types.clone(),
                entry.identity.clone(),
                Arc::clone(&entry.scope),
            )
        });
        if let Some((types, identity, scope)) = held {
            self.unindex(id, &types);
            self.unindex_principals(id, &identity, &scope);
        }
    }

    /// Takes the ended connections from every index in one pass over each, not entry by entry; when
    /// every connection ended the indices are cleared.
    fn unindex_ended(&mut self, ended: &BTreeSet<u64>) {
        if ended.len() == self.subscribers.len() {
            self.by_type.clear();
            self.by_user.clear();
            self.by_session.clear();
            return;
        }
        self.by_type.retain(|_type, routes| {
            routes.retain(|id, _route| !ended.contains(id));
            !routes.is_empty()
        });
        for index in [&mut self.by_user, &mut self.by_session] {
            index.retain(|_key, ids| {
                ids.retain(|id| !ended.contains(id));
                !ids.is_empty()
            });
        }
    }

    /// Puts a route of `sender` and `scope` under each of `types`.
    fn index(
        &mut self,
        id: u64,
        types: &BTreeSet<EventType>,
        sender: &FrameSender,
        scope: &Arc<Scope>,
    ) {
        for event_type in types {
            self.by_type.entry(event_type.clone()).or_default().insert(
                id,
                Route {
                    scope: Arc::clone(scope),
                    sender: sender.clone(),
                },
            );
        }
    }

    /// Takes the clones of subscriber `id` from under each of `types`; a map left empty goes.
    fn unindex(&mut self, id: u64, types: &BTreeSet<EventType>) {
        for event_type in types {
            if let Some(senders) = self.by_type.get_mut(event_type) {
                senders.remove(&id);
                if senders.is_empty() {
                    self.by_type.remove(event_type);
                }
            }
        }
    }

    /// The subscriber fell behind: its sender goes, its entry and its types stay.
    fn fall_behind(&mut self, id: u64) {
        if let Some(entry) = self.subscribers.get_mut(&id) {
            entry.sender = None;
            let types = entry.types.clone();
            self.unindex(id, &types);
        }
    }
}

/// The user ids a connection belongs to: its subject and its `userId` scope.
fn users_of<'a>(identity: &'a StreamIdentity, scope: &'a Scope) -> impl Iterator<Item = &'a str> {
    identity
        .subject
        .iter()
        .map(PrincipalText::as_str)
        .chain(scope.user.iter().map(ScopeId::as_str))
}

fn unindex_id(index: &mut HashMap<String, BTreeSet<u64>>, key: &str, id: u64) {
    if let Some(ids) = index.get_mut(key) {
        ids.remove(&id);
        if ids.is_empty() {
            index.remove(key);
        }
    }
}

fn ids_of(index: &HashMap<String, BTreeSet<u64>>, key: &str) -> Vec<u64> {
    index
        .get(key)
        .map_or_else(Vec::new, |ids| ids.iter().copied().collect())
}

/// The clock of a hub that was given none: every reading is the epoch, so no mark of a closure is
/// ever current. Production builds the hub with [`Hub::with_clock`].
#[derive(Debug)]
struct EpochClock;

impl Clock for EpochClock {
    fn now(&self) -> SystemTime {
        SystemTime::UNIX_EPOCH
    }
}

/// Ends the streams of a session, of a user or of the whole node (D10).
pub trait StreamCloser: std::fmt::Debug + Send + Sync {
    /// Ends the streams that `closure` reaches under the rule of D5 and returns how many ended
    /// now; the closure is remembered for the streams that register after it.
    fn close_streams(&self, closure: &Closure, window: CloseWindow) -> usize;
}

/// The hub of this node. See the module documentation for its rules.
#[derive(Debug)]
pub struct Hub {
    settings: HubSettings,
    registry: Mutex<Registry>,
    count: watch::Sender<usize>,
    /// Set with [`Registry::closed`], under the mutex; read without it.
    closed: AtomicBool,
    replay_capped: AtomicU64,
    recent_closures_evicted: AtomicU64,
    revoked_at_registration: AtomicU64,
    clock: Arc<dyn Clock>,
    metrics: Arc<dyn StreamMetrics>,
}

impl Hub {
    /// An empty hub without a position: it refuses subscribers until [`Hub::start`].
    #[must_use]
    pub fn new(settings: HubSettings) -> Arc<Self> {
        Self::with_metrics(settings, Arc::new(NoMetrics))
    }

    /// An empty hub that records, for every event it queues, the frames delivered by type, the
    /// subscribers that fell behind and the time the fan-out took.
    #[must_use]
    pub fn with_metrics(settings: HubSettings, metrics: Arc<dyn StreamMetrics>) -> Arc<Self> {
        Self::with_clock(settings, metrics, Arc::new(EpochClock))
    }

    /// A hub that reads `clock` when it applies a closure, so that the closures it remembers
    /// expire with the same clock as the registrations they are checked against.
    #[must_use]
    pub fn with_clock(
        settings: HubSettings,
        metrics: Arc<dyn StreamMetrics>,
        clock: Arc<dyn Clock>,
    ) -> Arc<Self> {
        Arc::new(Self {
            settings,
            registry: Mutex::new(Registry::default()),
            count: watch::Sender::new(0),
            closed: AtomicBool::new(false),
            replay_capped: AtomicU64::new(0),
            recent_closures_evicted: AtomicU64::new(0),
            revoked_at_registration: AtomicU64::new(0),
            clock,
            metrics,
        })
    }

    /// The clock of the hub.
    #[must_use]
    pub fn clock(&self) -> Arc<dyn Clock> {
        Arc::clone(&self.clock)
    }

    /// The marks of recent closures that were evicted into the floor.
    #[must_use]
    pub fn recent_closures_evicted(&self) -> u64 {
        self.recent_closures_evicted.load(Ordering::Relaxed)
    }

    /// The registrations that a remembered closure ended at once.
    #[must_use]
    pub fn revoked_at_registration(&self) -> u64 {
        self.revoked_at_registration.load(Ordering::Relaxed)
    }

    /// Under one lock, in this order: `Closed`, `NotReady`, `AtCapacity` (FR-25's precedence),
    /// then registers a subscriber of `types`, `scope` and `identity` at the hub position and
    /// publishes the new count. The subscriber receives the events of its types whose scope reaches
    /// `scope`. The instant it opened is read from `clock` under the lock; a closure that the hub
    /// remembers and that reaches the stream registers it revoked.
    ///
    /// # Errors
    ///
    /// The first of `Closed`, `NotReady` and `AtCapacity` that applies; nothing is registered.
    pub fn register(
        self: &Arc<Self>,
        types: &BTreeSet<EventType>,
        scope: &Scope,
        identity: StreamIdentity,
        clock: &dyn Clock,
    ) -> Result<Subscriber, HubError> {
        let mut registry = self.lock();
        let position = registry.admit(self.settings.max_subscribers)?;
        let (id, opened_at) = registry.stamp(clock);
        let revoked = registry.marked(&identity, scope, opened_at);
        let (sender, receiver) = mpsc::channel(self.buffer());
        let signal = Arc::new(if revoked {
            RevocationSignal::fired()
        } else {
            RevocationSignal::new()
        });
        let entry = Entry {
            sender: (!revoked).then_some(sender),
            types: types.clone(),
            scope: Arc::new(scope.clone()),
            identity,
            opened_at,
            signal: Arc::clone(&signal),
        };
        if let Some(sender) = &entry.sender {
            registry.index(id, &entry.types, sender, &entry.scope);
            registry.index_principals(id, &entry.identity, &entry.scope);
        }
        registry.subscribers.insert(id, entry);
        self.count.send_replace(registry.subscribers.len());
        drop(registry);
        if revoked {
            self.revoked_at_registration.fetch_add(1, Ordering::Relaxed);
        }
        Ok(Subscriber {
            id,
            position,
            receiver,
            signal,
            hub: Arc::clone(self),
        })
    }

    /// Sets the position when the hub has none; a second call changes nothing.
    pub fn start(&self, position: Cursor) {
        self.lock().position.get_or_insert(position);
    }

    /// Sets the position to the event's sequence, also when no subscriber wants the event; then
    /// queues one shared frame for every subscriber of its type whose scope the event's scope
    /// reaches, with `try_send`. `None` when no subscriber of the type is reached: nothing is
    /// encoded, and the position has still moved. Before [`Hub::start`] the position stays unset.
    pub fn deliver(&self, event: &StoredEvent) -> Option<Delivery> {
        let started = Instant::now();
        let mut registry = self.lock();
        if let Some(position) = registry.position.as_mut() {
            *position = Cursor::from(event.sequence);
        }
        let routes = registry.by_type.get(&event.event_type)?;
        let mut frame: Option<Arc<Frame>> = None;
        let mut reached = 0_usize;
        let mut behind = Vec::new();
        for (id, route) in routes {
            if !event.scope.reaches(&route.scope) {
                continue;
            }
            reached = reached.saturating_add(1);
            let frame = frame.get_or_insert_with(|| Arc::new(Frame::encode(event)));
            if route.sender.try_send(Arc::clone(frame)).is_err() {
                behind.push(*id);
            }
        }
        if reached == 0 {
            return None;
        }
        for id in &behind {
            registry.fall_behind(*id);
        }
        drop(registry);
        let delivery = Delivery {
            delivered: reached.saturating_sub(behind.len()),
            behind: behind.len(),
        };
        self.record(event, delivery, started);
        Some(delivery)
    }

    /// Counts what one delivery did and how long it took since `started`.
    fn record(&self, event: &StoredEvent, delivery: Delivery, started: Instant) {
        self.metrics
            .event_delivered(&event.event_type, delivery.delivered);
        self.metrics.subscribers_behind(delivery.behind);
        self.metrics.fan_out(started.elapsed());
    }

    /// Refuses every later subscriber and ends every queue after its queued frames; the entries
    /// stay, so the count and [`Hub::drained`] follow the connections.
    pub fn close(&self) {
        let mut registry = self.lock();
        registry.closed = true;
        self.closed.store(true, Ordering::Release);
        registry.by_type.clear();
        for entry in registry.subscribers.values_mut() {
            entry.sender = None;
        }
        drop(registry);
    }

    /// True once [`Hub::close`] ran; read without the registry mutex.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// The number of connections registered, as last published under the registry mutex; read
    /// without it.
    #[must_use]
    pub fn subscriber_count(&self) -> usize {
        *self.count.borrow()
    }

    /// The number of event types with at least one armed subscriber.
    #[must_use]
    pub fn type_count(&self) -> usize {
        self.lock().by_type.len()
    }

    /// Completes when no subscriber is registered.
    pub async fn drained(&self) {
        let mut count = self.count.subscribe();
        drop(count.wait_for(|subscribers| *subscribers == 0).await);
    }

    fn buffer(&self) -> usize {
        self.settings.buffer.max(1)
    }

    /// Counts the eviction of a mark into the floor and logs it with counts only.
    fn note_eviction(&self, tracked: usize) {
        self.recent_closures_evicted.fetch_add(1, Ordering::Relaxed);
        tracing::warn!(evicted = 1_u8, tracked, "recent closures evicted");
    }

    /// The identity registered for connection `id`.
    #[cfg(test)]
    pub(crate) fn identity_of(&self, id: u64) -> Option<StreamIdentity> {
        self.lock()
            .subscribers
            .get(&id)
            .map(|entry| entry.identity.clone())
    }

    /// The instant connection `id` opened.
    #[cfg(test)]
    pub(crate) fn opened_at_of(&self, id: u64) -> Option<SystemTime> {
        self.lock()
            .subscribers
            .get(&id)
            .map(|entry| entry.opened_at)
    }

    fn lock(&self) -> MutexGuard<'_, Registry> {
        self.registry.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl EventPublisher for Hub {
    fn started(&self, position: Cursor) {
        self.start(position);
    }

    fn publish(&self, event: &StoredEvent) -> usize {
        self.deliver(event).map_or(0, |delivery| delivery.behind)
    }

    /// The position becomes the max of the current one and `position`; no effect before
    /// [`Hub::start`].
    fn advance(&self, position: Cursor) {
        let mut registry = self.lock();
        if let Some(current) = registry.position.as_mut() {
            *current = (*current).max(position);
        }
        drop(registry);
    }
}

impl StreamCloser for Hub {
    /// One section under the registry mutex: the connections of the target that the rule of D5
    /// reaches are revoked and unindexed, then the closure is remembered, so a registration is
    /// either found in an index or finds the mark (D10).
    fn close_streams(&self, closure: &Closure, window: CloseWindow) -> usize {
        let applied = self.clock.now();
        let mut registry = self.lock();
        let ended = registry.revoke(closure, window);
        let evicted = RecentMark::of(closure, applied, window)
            .is_some_and(|mark| registry.marks.remember(&closure.target, mark, applied));
        let tracked = registry.marks.len();
        drop(registry);
        if evicted {
            self.note_eviction(tracked);
        }
        ended
    }
}

impl SubscriberCount for Hub {
    fn closed(&self) -> bool {
        self.is_closed()
    }

    fn count(&self) -> usize {
        self.subscriber_count()
    }

    /// Replays whose floor the cap of `EVENT_REPLAY_MAX_EVENTS` raised (no lock).
    fn replay_capped(&self) -> u64 {
        self.replay_capped.load(Ordering::Relaxed)
    }
}

/// One connection registered in the hub; dropping it frees its slot.
#[derive(Debug)]
pub struct Subscriber {
    id: u64,
    position: Cursor,
    receiver: mpsc::Receiver<Arc<Frame>>,
    signal: Arc<RevocationSignal>,
    hub: Arc<Hub>,
}

impl Subscriber {
    /// The revocation signal of the connection, shared with its hub entry.
    #[must_use]
    pub fn signal(&self) -> Arc<RevocationSignal> {
        Arc::clone(&self.signal)
    }

    /// Closes the queue and drops the frames left in it: a revoked connection writes none.
    pub fn discard_queue(&mut self) {
        self.receiver.close();
        while self.receiver.try_recv().is_ok() {}
    }

    /// Runs `await_` unless the connection is revoked (see [`RevocationSignal::race`]).
    ///
    /// # Errors
    ///
    /// [`Revoked`] when the connection was revoked before, during or after the await.
    pub async fn race<T, F: Future<Output = T>>(&self, await_: F) -> Result<T, Revoked> {
        self.signal.race(await_).await
    }

    /// The hub position at the last arming (registration or resume).
    #[must_use]
    pub const fn position(&self) -> Cursor {
        self.position
    }

    /// The next queued frame; `None` when the queue ended, because the subscriber fell behind or
    /// the hub closed.
    pub async fn recv(&mut self) -> Option<Arc<Frame>> {
        self.receiver.recv().await
    }

    /// The next queued frame without waiting; `None` when the queue is empty or ended, which
    /// [`Subscriber::recv`] then tells apart.
    pub fn try_recv(&mut self) -> Option<Arc<Frame>> {
        self.receiver.try_recv().ok()
    }

    /// A new, empty queue after [`Subscriber::recv`] returned `None`, indexed under the current
    /// types; returns and stores the hub position at re-arming.
    ///
    /// # Errors
    ///
    /// `Closed` when the hub closed and `Revoked` when the connection was revoked; nothing changes.
    pub fn resume(&mut self) -> Result<Cursor, HubError> {
        let mut registry = self.hub.lock();
        if registry.closed {
            return Err(HubError::Closed);
        }
        if self.signal.is_revoked() {
            return Err(HubError::Revoked);
        }
        let position = registry.position.unwrap_or(self.position);
        let (sender, receiver) = mpsc::channel(self.hub.buffer());
        if let Some(entry) = registry.subscribers.get_mut(&self.id) {
            entry.sender = Some(sender.clone());
            let types = entry.types.clone();
            let scope = Arc::clone(&entry.scope);
            registry.index(self.id, &types, &sender, &scope);
        }
        drop(registry);
        self.receiver = receiver;
        self.position = position;
        Ok(position)
    }

    /// Adds the types; returns the hub position at that moment. While the subscriber is behind or
    /// the hub is closed, only its type set changes; a revoked subscriber changes nothing.
    #[must_use]
    pub fn subscribe(&self, types: &BTreeSet<EventType>) -> Cursor {
        let mut registry = self.hub.lock();
        let position = registry.position.unwrap_or(self.position);
        let revoked = self.signal.is_revoked();
        let armed = registry
            .subscribers
            .get_mut(&self.id)
            .filter(|_entry| !revoked)
            .and_then(|entry| {
                entry.types.extend(types.iter().cloned());
                let scope = Arc::clone(&entry.scope);
                entry.sender.clone().map(|sender| (sender, scope))
            });
        if let Some((sender, scope)) = armed {
            registry.index(self.id, types, &sender, &scope);
        }
        drop(registry);
        position
    }

    /// Removes the types; a type left without a subscriber leaves the index.
    pub fn unsubscribe(&self, types: &BTreeSet<EventType>) {
        let mut registry = self.hub.lock();
        registry
            .subscribers
            .entry(self.id)
            .and_modify(|entry| entry.types.retain(|event_type| !types.contains(event_type)));
        registry.unindex(self.id, types);
        drop(registry);
    }

    /// True once the hub closed.
    #[must_use]
    pub fn hub_closed(&self) -> bool {
        self.hub.is_closed()
    }

    /// Raises the hub's counter of capped replays by one.
    pub fn note_replay_capped(&self) {
        self.hub.replay_capped.fetch_add(1, Ordering::Relaxed);
    }
}

impl Drop for Subscriber {
    /// Removes the entry and its queues and publishes the new count.
    fn drop(&mut self) {
        let mut registry = self.hub.lock();
        if let Some(entry) = registry.subscribers.remove(&self.id) {
            registry.unindex(self.id, &entry.types);
            registry.unindex_principals(self.id, &entry.identity, &entry.scope);
        }
        self.hub.count.send_replace(registry.subscribers.len());
        drop(registry);
    }
}

#[cfg(test)]
mod tests;
