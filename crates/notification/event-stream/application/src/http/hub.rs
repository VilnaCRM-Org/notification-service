//! The hub of this node, which hands every event to the queues of its local subscribers.
//!
//! It never waits, encodes the frame once per event and shares it, hands an event only to the
//! subscribers whose scope it reaches, counts the connections against the subscriber cap and lets
//! a subscriber whose queue overflowed fall behind and re-arm on the same connection (FR-24,
//! FR-25, NFR-1, NFR-2, NFR-10). `advance` is the method of [`EventPublisher`] and
//! `replay_capped`, `recent_closures_evicted` and `revoked_at_registration` the methods of
//! [`SubscriberCount`], so that each name has one definition.
//!
//! Every method that reads or changes the registry is one synchronous section under the registry
//! mutex; no lock is held across an await, and a poisoned mutex is taken over. The count of
//! subscribers and whether the hub closed are also published outside the mutex, so the status
//! reads and the steps of a subscription never wait for it.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::mem;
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
#[cfg(test)]
pub(crate) mod recording_closer;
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

/// The queue of one connection under one of its types, with the scope that its events must reach
/// and the connection's revocation signal, which `deliver` reads under the mutex: a route whose
/// signal fired is dead and gets nothing.
#[derive(Debug, Clone)]
struct Route {
    scope: Arc<Scope>,
    sender: FrameSender,
    signal: Arc<RevocationSignal>,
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
    /// The route of this connection's queue, or `None` while it has no queue.
    fn armed(&self) -> Option<Route> {
        self.sender.clone().map(|sender| self.route_to(sender))
    }

    /// The route of `sender`, a queue of this connection.
    fn route_to(&self, sender: FrameSender) -> Route {
        Route {
            scope: Arc::clone(&self.scope),
            sender,
            signal: Arc::clone(&self.signal),
        }
    }

    /// True when `closure` ends this connection: it is not revoked yet and the rule of D5 holds.
    fn ended_by(&self, closure: &Closure, window: CloseWindow) -> bool {
        !self.signal.is_revoked()
            && closure.applies_to(&self.identity, &self.scope, self.opened_at, window)
    }
}

/// The state behind the mutex of [`Hub`].
///
/// `by_type` holds one route, a clone of an entry's sender with the entry's scope and signal, under
/// each of the entry's types and under no other key, while the entry has a sender or until the
/// dead routes of a global closure are pruned (below); it has no empty map. It is only read and
/// written by key.
///
/// `by_user` and `by_session` hold the ids of the connections, under the subject and the `userId`
/// scope (users) and under the session id; they have no empty set.
///
/// A session or user closure removes the streams it ends from the three indices at once. A global
/// closure does not touch them (D10), except when it ends every connection, when it takes the three
/// indices whole: it only sets the flags in one pass over `subscribers`, so
/// until the next `deliver` of a type prunes it or the subscriber drops, `by_type` may hold dead
/// routes (their signal fired), and `by_user` and `by_session` may hold revoked ids, which
/// `ended_by` skips. Every dead route is removed by one of the two, so a stream holds at most one
/// index entry per key until it is dropped, and no delivery reaches a dead route.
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
    /// The connections a closure examined, in all: what the work of a closure is proportional to.
    #[cfg(test)]
    examined: usize,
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

    /// The id of the next connection and the instant it opens, `now`, which the caller read from
    /// the hub's clock under the mutex, so the instant is never older than the registration.
    const fn stamp(&mut self, now: SystemTime) -> (u64, SystemTime) {
        let id = self.next_id;
        self.next_id = id.wrapping_add(1);
        (id, now)
    }

    /// True when a remembered closure ends a stream of `identity` and `scope` opened at
    /// `opened_at`.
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

    /// Revokes the connections `closure` ends and returns how many. A global closure is
    /// [`Registry::revoke_all`]; a session or user closure examines only the index entries of its
    /// target ([`Registry::revoke_listed`]).
    fn revoke(&mut self, closure: &Closure, window: CloseWindow, ended: &mut Ended) -> usize {
        let ids = match &closure.target {
            ClosureTarget::All => return self.revoke_all(closure, window, ended),
            ClosureTarget::User(user) => ids_of(&self.by_user, user.as_str()),
            ClosureTarget::Session(session) => ids_of(&self.by_session, session.as_str()),
        };
        self.revoke_listed(ids, closure, window)
    }

    /// Revokes the listed connections that `closure` ends: their flag is set and woken, their
    /// sender and routes go, and they leave the principal indices. Returns how many ended.
    fn revoke_listed(&mut self, ids: Vec<u64>, closure: &Closure, window: CloseWindow) -> usize {
        let mut held = Vec::new();
        for id in ids {
            #[cfg(test)]
            {
                self.examined = self.examined.saturating_add(1);
            }
            if let Some(entry) = self
                .subscribers
                .get_mut(&id)
                .filter(|entry| entry.ended_by(closure, window))
            {
                entry.signal.revoke();
                entry.sender = None;
                held.push((
                    id,
                    entry.types.clone(),
                    entry.identity.clone(),
                    Arc::clone(&entry.scope),
                ));
            }
        }
        let ended = held.len();
        for (id, types, identity, scope) in held {
            self.unindex(id, &types);
            self.unindex_principals(id, &identity, &scope);
        }
        ended
    }

    /// A global closure: one pass over the connections that sets the flag of each one `closure`
    /// ends and takes its sender. The signals to wake and the senders to drop are collected in
    /// `ended` for after the mutex; the indices stay as they are (see [`Registry`]). Returns how
    /// many ended.
    fn revoke_all(&mut self, closure: &Closure, window: CloseWindow, ended: &mut Ended) -> usize {
        let mut every = true;
        for entry in self.subscribers.values_mut() {
            #[cfg(test)]
            {
                self.examined = self.examined.saturating_add(1);
            }
            if entry.ended_by(closure, window) {
                entry.signal.set();
                ended.signals.push(Arc::clone(&entry.signal));
                ended.senders.extend(entry.sender.take());
            } else {
                every = false;
            }
        }
        if every {
            // Every connection ended: no index entry is live, so the indices go whole, in O(1)
            // under the mutex, and are dropped after it, and no later delivery has a route to prune.
            ended.indices = Some(Box::new(Indices {
                routes: mem::take(&mut self.by_type),
                users: mem::take(&mut self.by_user),
                sessions: mem::take(&mut self.by_session),
            }));
        }
        ended.signals.len()
    }

    /// Takes the dead routes (their signal fired) from under `event_type`; a map left empty goes.
    /// The routes are handed back so that the caller drops them after the mutex. The map is
    /// rebuilt from the live routes, which come in id order and are built in bulk, so the cost
    /// follows the size of the map and not the number of removals: no threshold, no second path.
    fn prune(&mut self, event_type: &EventType) -> Vec<Route> {
        let routes = self.by_type.remove(event_type).unwrap_or_default();
        let (live, dead): (Vec<_>, Vec<_>) = routes
            .into_iter()
            .partition(|(_id, route)| !route.signal.is_revoked());
        if !live.is_empty() {
            self.by_type
                .insert(event_type.clone(), live.into_iter().collect());
        }
        dead.into_iter().map(|(_id, route)| route).collect()
    }

    /// Puts a clone of `route` under each of `types`.
    fn index(&mut self, id: u64, types: &BTreeSet<EventType>, route: &Route) {
        for event_type in types {
            self.by_type
                .entry(event_type.clone())
                .or_default()
                .insert(id, route.clone());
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

/// What the queueing of one event under its type did.
struct FanOut {
    /// The live routes whose scope the event reaches.
    reached: usize,
    /// The connections whose queue was full.
    behind: Vec<u64>,
    /// True when a dead route was met.
    dead: bool,
}

impl FanOut {
    /// Queues one shared frame, made by `encode` on first use, to every live route that `event` reaches; a
    /// dead route (its signal fired) is skipped and noted, before its scope is read.
    fn queue(
        routes: &BTreeMap<u64, Route>,
        event: &StoredEvent,
        encode: impl Fn() -> Frame,
    ) -> Self {
        let mut frame: Option<Arc<Frame>> = None;
        let mut fan_out = Self {
            reached: 0,
            behind: Vec::new(),
            dead: false,
        };
        for (id, route) in routes {
            if route.signal.is_revoked() {
                fan_out.dead = true;
            } else if event.scope.reaches(&route.scope) {
                fan_out.reached = fan_out.reached.saturating_add(1);
                let frame = frame.get_or_insert_with(|| Arc::new(encode()));
                if route.sender.try_send(Arc::clone(frame)).is_err() {
                    fan_out.behind.push(*id);
                }
            }
        }
        fan_out
    }
}

/// The three indices of the registry, taken whole by a global closure that ended every connection.
#[derive(Debug)]
#[expect(
    dead_code,
    reason = "the fields are only held, so that their drop runs after the mutex"
)]
struct Indices {
    routes: HashMap<EventType, BTreeMap<u64, Route>>,
    users: HashMap<String, BTreeSet<u64>>,
    sessions: HashMap<String, BTreeSet<u64>>,
}

/// What a global closure hands back from under the mutex: the signals to wake, the senders to
/// drop and, when every connection ended, the indices. All of it is done after the mutex is
/// released, so that neither the notifications nor the release of 100 000 queues holds the
/// registry (D10). Dropping the value does it, also when the pass panicked after it set some
/// flags: the flags set are always woken.
#[derive(Debug, Default)]
struct Ended {
    signals: Vec<Arc<RevocationSignal>>,
    senders: Vec<FrameSender>,
    indices: Option<Box<Indices>>,
}

impl Drop for Ended {
    /// Wakes every signal; the fields drop after it, the senders and the indices last.
    fn drop(&mut self) {
        for signal in &self.signals {
            signal.wake();
        }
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
    /// The writer gate of [`Hub::close_streams`]: a closure holds it from before it asks for the
    /// registry until it has the registry, and [`Hub::deliver`] passes through it first. The
    /// registry mutex is not fair: a deliverer that relocks at once beats a waiter parked on it,
    /// so without the gate a busy tail starves a closure for longer than its bound (NFR-1).
    closing: Mutex<()>,
    clock: Arc<dyn Clock>,
    metrics: Arc<dyn StreamMetrics>,
}

impl Hub {
    /// An empty hub without a position: it refuses subscribers until [`Hub::start`]. `clock` stamps
    /// the instant every connection opens and the instant every closure is applied, so the two are
    /// compared on one clock.
    #[must_use]
    pub fn new(settings: HubSettings, clock: Arc<dyn Clock>) -> Arc<Self> {
        Self::with_metrics(settings, Arc::new(NoMetrics), clock)
    }

    /// An empty hub that records, for every event it queues, the frames delivered by type, the
    /// subscribers that fell behind and the time the fan-out took, and that reads `clock` as
    /// [`Hub::new`] says.
    #[must_use]
    pub fn with_metrics(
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
            closing: Mutex::new(()),
            clock,
            metrics,
        })
    }

    /// Under one lock, in this order: `Closed`, `NotReady`, `AtCapacity` (FR-25's precedence),
    /// then registers a subscriber of `types`, `scope` and `identity` at the hub position and
    /// publishes the new count. The subscriber receives the events of its types whose scope reaches
    /// `scope`. The instant it opened is read from the clock of the hub under the lock; a closure
    /// that the hub remembers and that reaches the stream registers it revoked.
    ///
    /// # Errors
    ///
    /// The first of `Closed`, `NotReady` and `AtCapacity` that applies; nothing is registered.
    pub fn register(
        self: &Arc<Self>,
        types: &BTreeSet<EventType>,
        scope: &Scope,
        identity: StreamIdentity,
    ) -> Result<Subscriber, HubError> {
        let mut registry = self.lock();
        let position = registry.admit(self.settings.max_subscribers)?;
        let (id, opened_at) = registry.stamp(self.clock.now());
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
        if let Some(route) = entry.armed() {
            registry.index(id, &entry.types, &route);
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
        let mut registry = self.turn();
        if let Some(position) = registry.position.as_mut() {
            *position = Cursor::from(event.sequence);
        }
        self.fan_out(registry, event, || Frame::encode(event), started)
    }

    /// Queues an event of another topic (ADR 0035) for the same subscribers as [`Hub::deliver`].
    /// The position stays: the frame repeats it as its wire id, and every event up to it was queued
    /// before the frame, so it is a safe cursor. `None` when no subscriber is reached, also before
    /// [`Hub::start`].
    pub fn deliver_beside(&self, event: &StoredEvent) -> Option<Delivery> {
        let started = Instant::now();
        let registry = self.turn();
        let position = registry.position?;
        self.fan_out(registry, event, || Frame::beside(event, position), started)
    }

    /// The registry, once a waiting closure has had its turn (see `closing`).
    fn turn(&self) -> MutexGuard<'_, Registry> {
        drop(self.closing.lock().unwrap_or_else(PoisonError::into_inner));
        self.lock()
    }

    /// Queues the frame that `encode` makes of `event` and counts what that did.
    fn fan_out(
        &self,
        mut registry: MutexGuard<'_, Registry>,
        event: &StoredEvent,
        encode: impl Fn() -> Frame,
        started: Instant,
    ) -> Option<Delivery> {
        let routes = registry.by_type.get(&event.event_type)?;
        let FanOut {
            reached,
            behind,
            dead,
        } = FanOut::queue(routes, event, encode);
        let garbage = if dead {
            registry.prune(&event.event_type)
        } else {
            Vec::new()
        };
        for id in &behind {
            registry.fall_behind(*id);
        }
        drop(registry);
        drop(garbage);
        if reached == 0 {
            return None;
        }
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

    /// The number of event types with at least one armed subscriber; after a global closure it
    /// also counts the types whose dead routes the next delivery or the drops have not pruned.
    #[must_use]
    pub fn type_count(&self) -> usize {
        self.lock().by_type.len()
    }

    /// Completes when no subscriber is registered.
    pub async fn drained(&self) {
        let mut count = self.count.subscribe();
        drop(count.wait_for(|subscribers| *subscribers == 0).await);
    }

    /// Counts an event that reached the node through another topic.
    pub(crate) fn note_event_in(&self, event_type: &EventType) {
        self.metrics.event_in(event_type);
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
    /// reaches are revoked, then the closure is remembered, so a registration is either found in
    /// an index or finds the mark (D10). A session or user closure also unindexes what it ends; a
    /// global one only sets the flags in one pass, and wakes the awaits and drops the senders
    /// after the mutex is released. The gate keeps a busy deliverer from starving the section.
    fn close_streams(&self, closure: &Closure, window: CloseWindow) -> usize {
        let gate = self.closing.lock().unwrap_or_else(PoisonError::into_inner);
        let mut registry = self.lock();
        drop(gate);
        let applied = self.clock.now();
        let mut released = Ended::default();
        let ended = registry.revoke(closure, window, &mut released);
        let evicted = RecentMark::of(closure, applied, window)
            .is_some_and(|mark| registry.marks.remember(&closure.target, mark, applied));
        let tracked = registry.marks.len();
        drop(registry);
        drop(released);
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

    /// The marks of recent closures that were evicted into the floor (no lock).
    fn recent_closures_evicted(&self) -> u64 {
        self.recent_closures_evicted.load(Ordering::Relaxed)
    }

    /// The registrations that a remembered closure ended at once (no lock).
    fn revoked_at_registration(&self) -> u64 {
        self.revoked_at_registration.load(Ordering::Relaxed)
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
            let route = entry.route_to(sender);
            registry.index(self.id, &types, &route);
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
                entry.armed()
            });
        if let Some(route) = armed {
            registry.index(self.id, types, &route);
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
