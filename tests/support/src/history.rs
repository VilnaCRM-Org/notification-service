//! Doubles of the ports of the notification history: an in-memory store with the rules of the
//! Valkey one, a scripted event source, a recording publisher, recording metrics and a fixed
//! status.
//!
//! Each double is a shared handle: a clone sees the same state, so a test keeps a clone after it
//! hands the double to the code under test.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use history_domain::value_object::history_cursor::MAX_TIE_BREAK;
use history_domain::{
    CatchUpFrameKind, CatchUpItem, CatchUpMode, CatchUpOutcome, CatchUpPage, CatchUpQuery,
    CatchUpResult, CatchUpStart, CatchUpStreamOutcome, Digest, Epoch, EventSource, HistoryCursor,
    HistoryError, HistoryMetrics, HistoryProgress, HistoryStatus, HistoryStatusSource, Listing,
    Notification, NotificationId, NotificationRepository, OccurredAt, OwnerId, Parameters,
    PublishOutcome, SkipReason, SourceRecord, StoreOutcome, StoredNotification, SyncCursor,
    UnreadCount, UnreadPublisher, WarningBound,
};
use shared_domain::Clock;

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// An ordered list of the calls that several doubles share, to assert the order between them.
#[derive(Debug, Clone, Default)]
pub struct CallLog(Arc<Mutex<Vec<String>>>);

impl CallLog {
    /// An empty log.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends an entry.
    pub fn push(&self, entry: &str) {
        locked(&self.0).push(entry.to_owned());
    }

    /// The entries, oldest first.
    #[must_use]
    pub fn entries(&self) -> Vec<String> {
        locked(&self.0).clone()
    }
}

#[derive(Debug)]
struct Row {
    score: i64,
    notification: Notification,
    deleted: bool,
}

/// The time to live, the cap and the clock of the store: the rules that make a store forget.
#[derive(Debug, Clone)]
struct Policy {
    cap: usize,
    ttl: Option<Duration>,
    clock: Option<Arc<dyn Clock>>,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            cap: 100,
            ttl: None,
            clock: None,
        }
    }
}

/// What the store keeps of the arrival index of one owner: the epoch (none once it expired), the
/// highest key stored, the floor and the highest score that the cap or the time to live removed.
#[derive(Debug, Clone, Copy, Default)]
struct Index {
    epoch: Option<Epoch>,
    high: u64,
    floor: u64,
    watermark: Option<i64>,
    revision: u64,
}

#[derive(Debug, Default)]
struct StoreState {
    rows: Vec<Row>,
    indexes: Vec<(OwnerId, Index)>,
    epochs_made: u64,
    calls: usize,
    fail_after: Option<usize>,
    last_not_before: Option<SystemTime>,
    log: Option<CallLog>,
    hung: Vec<&'static str>,
    policy: Policy,
    scripted: VecDeque<CatchUpOutcome>,
    queries: Vec<CatchUpQuery>,
}

/// An in-memory [`NotificationRepository`] with the rules of the port.
///
/// Owner scoping, tombstones, idempotent stores, newest-first pages by score, the cap of each owner
/// and, once a clock is given, the time to live on every call.
#[derive(Debug, Clone, Default)]
pub struct FakeNotificationRepository(Arc<Mutex<StoreState>>);

impl FakeNotificationRepository {
    /// An empty store with the cap 100 and no time to live.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the cap of each owner, and the time to live read against `clock` on every call.
    #[must_use]
    pub fn with_policy(self, cap: usize, ttl: Duration, clock: Arc<dyn Clock>) -> Self {
        locked(&self.0).policy = Policy {
            cap,
            ttl: Some(ttl),
            clock: Some(clock),
        };
        self
    }

    /// Writes `store`, `unread_count`, ... to `log` at every call.
    #[must_use]
    pub fn with_log(self, log: CallLog) -> Self {
        locked(&self.0).log = Some(log);
        self
    }

    /// Makes every call fail with `Unavailable` once `calls` calls have been made; 0 fails all.
    pub fn fail_after(&self, calls: usize) {
        locked(&self.0).fail_after = Some(calls);
    }

    /// Makes every call fail with `Unavailable` (or stop failing, with `false`).
    pub fn set_unavailable(&self, unavailable: bool) {
        locked(&self.0).fail_after = unavailable.then_some(0);
    }

    /// Makes `store` (named by `call`) wait for ever, once it is called; the call is counted.
    /// Dropping the future of the call ends the wait.
    pub fn hang(&self, call: &'static str) {
        locked(&self.0).hung.push(call);
    }

    /// Adds a row without a call, scored like a stored one and never trimmed.
    pub fn seed(&self, notification: Notification) {
        let mut state = locked(&self.0);
        state.insert(notification);
    }

    /// Queues `outcome` as the answer of the next catch-up call that no earlier script answers; a
    /// call without a script answers by the rules of the port. Every catch-up query is recorded.
    pub fn script_catch_up(&self, outcome: CatchUpOutcome) {
        locked(&self.0).scripted.push_back(outcome);
    }

    /// The queries of the catch-up calls so far, oldest first.
    #[must_use]
    pub fn catch_up_queries(&self) -> Vec<CatchUpQuery> {
        locked(&self.0).queries.clone()
    }

    /// Makes the epoch of the owner expire, as its meta hash does: the next call that needs one makes
    /// a new epoch, and every cursor of the old one is unknown.
    pub fn expire_epoch(&self, owner: &OwnerId) {
        let mut state = locked(&self.0);
        let index = state.index_mut(owner);
        index.epoch = None;
        index.high = 0;
        index.floor = 0;
        index.revision = 0;
        drop(state);
    }

    /// The score of the newest row of the store, 0 for an empty store.
    #[must_use]
    pub fn last_score(&self) -> i64 {
        locked(&self.0)
            .rows
            .iter()
            .map(|row| row.score)
            .max()
            .unwrap_or(0)
    }

    /// The notifications that are not deleted, in insertion order.
    #[must_use]
    pub fn notifications(&self) -> Vec<Notification> {
        locked(&self.0)
            .rows
            .iter()
            .filter(|row| !row.deleted)
            .map(|row| row.notification.clone())
            .collect()
    }

    /// The number of rows, tombstones included.
    #[must_use]
    pub fn row_count(&self) -> usize {
        locked(&self.0).rows.len()
    }

    /// How many calls were made, failed ones included.
    #[must_use]
    pub fn calls(&self) -> usize {
        locked(&self.0).calls
    }

    /// The `not_before` of the last `store`.
    #[must_use]
    pub fn last_not_before(&self) -> Option<SystemTime> {
        locked(&self.0).last_not_before
    }

    /// Waits for ever when `call` was made to hang; counts the call first.
    async fn wait_if_hung(&self, call: &'static str) {
        let hung = {
            let mut state = locked(&self.0);
            let hung = state.hung.contains(&call);
            if hung {
                state.calls = state.calls.saturating_add(1);
            }
            hung
        };
        if hung {
            std::future::pending::<()>().await;
        }
    }

    /// Counts the call, writes it to the log, removes the rows older than the time to live and runs
    /// `action` on the state, or fails when the failure point was passed.
    fn with<T>(
        &self,
        name: &str,
        action: impl FnOnce(&mut StoreState) -> T,
    ) -> Result<T, HistoryError> {
        let mut state = locked(&self.0);
        state.calls = state.calls.saturating_add(1);
        if let Some(log) = &state.log {
            log.push(name);
        }
        if state.fail_after.is_some_and(|limit| state.calls > limit) {
            return Err(HistoryError::Unavailable);
        }
        state.expire();
        let result = action(&mut state);
        drop(state);
        Ok(result)
    }
}

fn find<'a>(rows: &'a mut [Row], owner: &OwnerId, id: NotificationId) -> Option<&'a mut Row> {
    rows.iter_mut()
        .find(|row| row.notification.owner == *owner && row.notification.id == id)
}

#[async_trait]
impl NotificationRepository for FakeNotificationRepository {
    async fn store(
        &self,
        batch: &[Notification],
        not_before: SystemTime,
    ) -> Result<Vec<StoreOutcome>, HistoryError> {
        self.wait_if_hung("store").await;
        self.with("store", |state| {
            state.last_not_before = Some(not_before);
            let outcomes: Vec<StoreOutcome> = batch
                .iter()
                .map(|notification| state.store_one(notification, not_before))
                .collect();
            let mut changed: Vec<&OwnerId> = Vec::new();
            for (notification, outcome) in batch.iter().zip(&outcomes) {
                if *outcome == StoreOutcome::Stored && !changed.contains(&&notification.owner) {
                    changed.push(&notification.owner);
                }
            }
            for owner in changed {
                state.bump(owner);
            }
            outcomes
        })
    }

    async fn list(
        &self,
        owner: &OwnerId,
        before: Option<HistoryCursor>,
        limit: u32,
    ) -> Result<Listing, HistoryError> {
        self.with("list", |state| {
            let newest = state.newest(owner);
            let mut rows: Vec<&Row> = state
                .rows
                .iter()
                .filter(|row| !row.deleted && row.notification.owner == *owner)
                .filter(|row| before.is_none_or(|cursor| row.score < cursor.value()))
                .collect();
            rows.sort_by_key(|row| std::cmp::Reverse(row.score));
            let items = rows
                .into_iter()
                .take(usize::try_from(limit).unwrap_or(usize::MAX))
                .filter_map(|row| {
                    Some(StoredNotification {
                        cursor: HistoryCursor::new(row.score).ok()?,
                        notification: row.notification.clone(),
                    })
                })
                .collect();
            Listing { items, newest }
        })
    }

    async fn unread_count(&self, owner: &OwnerId) -> Result<UnreadCount, HistoryError> {
        self.with("unread_count", |state| {
            let count = state
                .rows
                .iter()
                .filter(|row| {
                    !row.deleted && !row.notification.read && row.notification.owner == *owner
                })
                .count();
            UnreadCount::new(u64::try_from(count).unwrap_or(u64::MAX))
        })
    }

    async fn mark_read(&self, owner: &OwnerId, id: NotificationId) -> Result<u64, HistoryError> {
        self.with("mark_read", |state| {
            let flipped = match find(&mut state.rows, owner, id).filter(|row| !row.deleted) {
                Some(row) => {
                    let was_unread = !row.notification.read;
                    row.notification.read = true;
                    (1, was_unread)
                }
                None => (0, false),
            };
            if flipped.1 {
                state.bump(owner);
            }
            flipped.0
        })
    }

    async fn mark_all_read(&self, owner: &OwnerId) -> Result<(), HistoryError> {
        self.with("mark_all_read", |state| {
            let mut cleared = false;
            for row in &mut state.rows {
                if !row.deleted && row.notification.owner == *owner {
                    cleared = cleared || !row.notification.read;
                    row.notification.read = true;
                }
            }
            if cleared {
                state.bump(owner);
            }
        })
    }

    async fn delete(&self, owner: &OwnerId, id: NotificationId) -> Result<u64, HistoryError> {
        self.with("delete", |state| {
            let matched = match find(&mut state.rows, owner, id).filter(|row| !row.deleted) {
                Some(row) => {
                    row.deleted = true;
                    row.notification.parameters = Parameters::default();
                    1
                }
                None => 0,
            };
            if matched == 1 {
                state.bump(owner);
            }
            matched
        })
    }

    async fn digest(&self, owner: &OwnerId) -> Result<Digest, HistoryError> {
        self.with("digest", |state| state.digest(owner))
    }

    async fn catch_up(
        &self,
        owner: &OwnerId,
        query: CatchUpQuery,
    ) -> Result<CatchUpOutcome, HistoryError> {
        self.with("catch_up", |state| state.catch_up(owner, query))
    }
}

impl StoreState {
    /// The index of the owner, made empty when there is none.
    fn index_mut(&mut self, owner: &OwnerId) -> &mut Index {
        let place = self
            .indexes
            .iter()
            .position(|(known, _)| known == owner)
            .unwrap_or_else(|| {
                self.indexes.push((owner.clone(), Index::default()));
                self.indexes.len().saturating_sub(1)
            });
        &mut self.indexes[place].1
    }

    /// Raises the revision of the owner by one, giving it an epoch first when it has none.
    fn bump(&mut self, owner: &OwnerId) {
        self.ensure_epoch(owner);
        let index = self.index_mut(owner);
        index.revision = index.revision.saturating_add(1);
    }

    /// The cursor of the highest key of the owner, read as a call reads the meta hash.
    fn newest(&mut self, owner: &OwnerId) -> Option<SyncCursor> {
        let index = self.read_index(owner);
        SyncCursor::new(index.epoch?, index.high).ok()
    }

    /// The index as the prelude of a call leaves it: an owner with rows has an epoch.
    fn read_index(&mut self, owner: &OwnerId) -> Index {
        if self.rows.iter().any(|row| row.notification.owner == *owner) {
            self.ensure_epoch(owner)
        } else {
            *self.index_mut(owner)
        }
    }

    /// The digest of the owner.
    fn digest(&mut self, owner: &OwnerId) -> Digest {
        let index = self.read_index(owner);
        let unread = self
            .rows
            .iter()
            .filter(|row| {
                !row.deleted && !row.notification.read && row.notification.owner == *owner
            })
            .count();
        Digest {
            epoch: index.epoch,
            high: index.high,
            floor: index.floor,
            revision: index.revision,
            unread: UnreadCount::new(u64::try_from(unread).unwrap_or(u64::MAX)),
        }
    }

    /// The highest key that the owner holds in its rows or its index.
    fn high_of(&self, owner: &OwnerId) -> u64 {
        let top = self
            .rows
            .iter()
            .filter(|row| row.notification.owner == *owner)
            .filter_map(|row| row.notification.event_id)
            .max()
            .unwrap_or(0);
        self.indexes
            .iter()
            .find(|(known, _)| known == owner)
            .map_or(top, |(_, index)| index.high.max(top))
    }

    /// Gives the owner an epoch when it has none, and the highest key of its rows.
    fn ensure_epoch(&mut self, owner: &OwnerId) -> Index {
        let top = self.high_of(owner);
        let next = self.epochs_made.saturating_add(1);
        let made = self.index_mut(owner).epoch.is_none();
        if made {
            self.epochs_made = next;
        }
        let index = self.index_mut(owner);
        if made {
            index.epoch = Some(Epoch::new(0xFA4E_0000_0000_0000_u64.saturating_add(next)));
        }
        index.high = index.high.max(top);
        *index
    }

    /// Records that `row` left the store through the cap or the time to live: a live notification
    /// with a key raises the floor, and the score raises the watermark.
    fn removed(&mut self, row: &Row) {
        let owner = row.notification.owner.clone();
        if !row.deleted {
            self.bump(&owner);
        }
        let live_key = row
            .notification
            .event_id
            .filter(|_| !row.deleted)
            .unwrap_or(0);
        let index = self.index_mut(&owner);
        index.floor = index.floor.max(live_key);
        index.watermark = index.watermark.max(Some(row.score));
    }

    /// The arrival key of a row, 0 for none.
    fn key_of(row: &Row) -> u64 {
        row.notification.event_id.unwrap_or(0)
    }

    /// Whether `since` reaches below what the time to live or the trim keeps.
    fn since_gap(&self, index: Index, since: &OccurredAt) -> bool {
        let millis = since.unix_millis();
        let behind_ttl =
            self.policy
                .ttl
                .zip(self.policy.clock.as_ref())
                .is_some_and(|(ttl, clock)| {
                    let cutoff = clock.now().checked_sub(ttl).unwrap_or(UNIX_EPOCH);
                    since.is_before(cutoff)
                });
        let trimmed = index.watermark.is_some_and(|mark| {
            mark >= i64::try_from(millis)
                .unwrap_or(i64::MAX)
                .saturating_mul(2048)
        });
        behind_ttl || trimmed
    }

    /// Whether a notification that the client has not seen may be gone (decision D7).
    fn gap(
        &self,
        live: &[&Row],
        index: Index,
        start: Option<CatchUpStart>,
        since: Option<&OccurredAt>,
    ) -> bool {
        let keyless = live.iter().any(|row| Self::key_of(row) == 0);
        let below_floor =
            matches!(start, Some(CatchUpStart::After(cursor)) if index.floor > cursor.key());
        keyless || below_floor || since.is_some_and(|time| self.since_gap(index, time))
    }

    /// The matching rows after `start`, oldest key first, cut to `limit`, and whether more follow.
    fn select(
        live: Vec<&Row>,
        start: Option<CatchUpStart>,
        since: Option<&OccurredAt>,
        limit: u32,
    ) -> (Vec<CatchUpItem>, bool) {
        let above = match start {
            None => None,
            Some(CatchUpStart::Origin) => Some(0),
            Some(CatchUpStart::After(cursor)) => Some(cursor.key()),
        };
        let mut matching: Vec<&Row> = live
            .into_iter()
            .filter(|row| above.is_none_or(|key| Self::key_of(row) > key))
            .filter(|row| {
                since.is_none_or(|time| {
                    row.notification.occurred_at.unix_millis() >= time.unix_millis()
                })
            })
            .collect();
        matching.sort_by_key(|row| (Self::key_of(row), row.notification.id.as_uuid().as_u128()));
        let wanted = usize::try_from(limit).unwrap_or(usize::MAX);
        let more = matching.len() > wanted;
        let items = matching
            .into_iter()
            .take(wanted)
            .filter_map(|row| {
                Some(CatchUpItem {
                    key: Some(Self::key_of(row)).filter(|key| *key > 0),
                    project_id: row.notification.project_id.clone(),
                    stored: StoredNotification {
                        cursor: HistoryCursor::new(row.score).ok()?,
                        notification: row.notification.clone(),
                    },
                })
            })
            .collect();
        (items, more)
    }

    fn catch_up(&mut self, owner: &OwnerId, query: CatchUpQuery) -> CatchUpOutcome {
        self.queries.push(query.clone());
        if let Some(outcome) = self.scripted.pop_front() {
            return outcome;
        }
        let CatchUpQuery {
            start,
            since,
            limit,
            ensure_epoch,
        } = query;
        let index = if ensure_epoch {
            self.ensure_epoch(owner)
        } else {
            self.read_index(owner)
        };
        if let Some(CatchUpStart::After(cursor)) = start
            && index.epoch != Some(cursor.epoch())
        {
            return CatchUpOutcome::CursorUnknown;
        }
        let live: Vec<&Row> = self
            .rows
            .iter()
            .filter(|row| !row.deleted && row.notification.owner == *owner)
            .collect();
        let retention_gap = self.gap(&live, index, start, since.as_ref());
        let (items, more) = Self::select(live, start, since.as_ref(), limit);
        CatchUpOutcome::Page(CatchUpPage {
            last_key: items.last().map(|item| item.key.unwrap_or(0)),
            items,
            more,
            retention_gap,
            epoch: index.epoch,
        })
    }

    /// Removes the rows whose event is older than the time to live, when there is one.
    fn expire(&mut self) {
        let Some((ttl, clock)) = self.policy.ttl.zip(self.policy.clock.as_ref()) else {
            return;
        };
        let cutoff = clock.now().checked_sub(ttl).unwrap_or(UNIX_EPOCH);
        let (kept, gone): (Vec<Row>, Vec<Row>) = std::mem::take(&mut self.rows)
            .into_iter()
            .partition(|row| !row.notification.occurred_at.is_before(cutoff));
        self.rows = kept;
        for row in &gone {
            self.removed(row);
        }
    }

    /// Adds a row with the first free score of its millisecond for its owner and answers the score.
    fn insert(&mut self, notification: Notification) -> i64 {
        let millis = notification.occurred_at.unix_millis();
        let taken: Vec<i64> = self
            .rows
            .iter()
            .filter(|row| row.notification.owner == notification.owner)
            .map(|row| row.score)
            .collect();
        let score = (0..=MAX_TIE_BREAK)
            .filter_map(|tie_break| HistoryCursor::from_score(millis, tie_break).ok())
            .map(HistoryCursor::value)
            .find(|score| !taken.contains(score))
            .unwrap_or_default();
        self.rows.push(Row {
            score,
            notification,
            deleted: false,
        });
        score
    }

    /// Keeps the newest `cap` rows of the owner; answers whether the row with `score` was trimmed.
    fn trim(&mut self, owner: &OwnerId, score: i64) -> bool {
        let mut scores: Vec<i64> = self
            .rows
            .iter()
            .filter(|row| row.notification.owner == *owner)
            .map(|row| row.score)
            .collect();
        scores.sort_unstable_by_key(|kept| std::cmp::Reverse(*kept));
        let Some(lowest_kept) = scores.get(self.policy.cap.saturating_sub(1)).copied() else {
            return false;
        };
        let (kept, gone): (Vec<Row>, Vec<Row>) = std::mem::take(&mut self.rows)
            .into_iter()
            .partition(|row| row.notification.owner != *owner || row.score >= lowest_kept);
        self.rows = kept;
        let own = score < lowest_kept;
        for row in gone.iter().filter(|row| row.score != score) {
            self.removed(row);
        }
        own
    }

    /// Stores one notification of a batch, or tells why it is not stored.
    fn store_one(&mut self, notification: &Notification, not_before: SystemTime) -> StoreOutcome {
        if notification.occurred_at.is_before(not_before) {
            return StoreOutcome::Expired;
        }
        let exists = self.rows.iter().any(|row| {
            row.notification.owner == notification.owner && row.notification.id == notification.id
        });
        if exists {
            return StoreOutcome::Duplicate;
        }
        let prior_high = self.high_of(&notification.owner);
        let score = self.insert(notification.clone());
        if self.trim(&notification.owner, score) {
            return StoreOutcome::OverCap;
        }
        self.ensure_epoch(&notification.owner);
        if notification.event_id.is_some_and(|key| key < prior_high) {
            let index = self.index_mut(&notification.owner);
            index.floor = index.floor.max(prior_high.saturating_add(1));
        }
        StoreOutcome::Stored
    }
}

#[derive(Debug, Default)]
struct SourceState {
    polls: VecDeque<Result<Vec<SourceRecord>, HistoryError>>,
    commits: VecDeque<Result<(), HistoryError>>,
    requested: Vec<usize>,
    committed: usize,
    position: Option<u64>,
}

/// An [`EventSource`] that answers from a script of polls and a script of commits. A poll with an
/// empty script waits for ever; a commit with an empty script succeeds.
#[derive(Debug, Clone, Default)]
pub struct ScriptedEventSource(Arc<Mutex<SourceState>>);

impl ScriptedEventSource {
    /// A source with empty scripts.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Queues the answer of the next poll.
    pub fn push_poll(&self, answer: Result<Vec<SourceRecord>, HistoryError>) {
        locked(&self.0).polls.push_back(answer);
    }

    /// Queues the answer of the next commit.
    pub fn push_commit(&self, answer: Result<(), HistoryError>) {
        locked(&self.0).commits.push_back(answer);
    }

    /// Sets the value that [`EventSource::position`] answers; `None` is a source that knows none.
    pub fn set_position(&self, position: Option<u64>) {
        locked(&self.0).position = position;
    }

    /// The `max_records` of every poll so far.
    #[must_use]
    pub fn requested(&self) -> Vec<usize> {
        locked(&self.0).requested.clone()
    }

    /// How many commits were made, failed ones included.
    #[must_use]
    pub fn commits(&self) -> usize {
        locked(&self.0).committed
    }
}

#[async_trait]
impl EventSource for ScriptedEventSource {
    async fn poll(&mut self, max_records: usize) -> Result<Vec<SourceRecord>, HistoryError> {
        let next = {
            let mut state = locked(&self.0);
            state.requested.push(max_records);
            state.polls.pop_front()
        };
        match next {
            Some(answer) => answer,
            None => std::future::pending().await,
        }
    }

    async fn commit(&mut self) -> Result<(), HistoryError> {
        let mut state = locked(&self.0);
        state.committed = state.committed.saturating_add(1);
        state.commits.pop_front().unwrap_or(Ok(()))
    }

    fn position(&self) -> Option<u64> {
        locked(&self.0).position
    }
}

#[derive(Debug, Default)]
struct ProgressState {
    mark: Option<u64>,
    /// Whether the mark is held back, and the value readers see while it is.
    held: bool,
    snapshot: Option<u64>,
    failing: bool,
    records: Vec<u64>,
}

/// A [`HistoryProgress`] in memory: it keeps the maximum, can be held back (readers keep the value
/// of the moment the hold began while writes go on), can lose its mark (as the expiry does) and can
/// fail.
#[derive(Debug, Clone, Default)]
pub struct FakeHistoryProgress(Arc<Mutex<ProgressState>>);

impl FakeHistoryProgress {
    /// A mark that does not exist yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// A mark that holds `position`.
    #[must_use]
    pub fn at(position: u64) -> Self {
        let progress = Self::default();
        locked(&progress.0).mark = Some(position);
        progress
    }

    /// While `held`, readers keep seeing the value they saw when the hold began, whatever is
    /// recorded; with `false` they see the latest again.
    pub fn hold_back(&self, held: bool) {
        let mut state = locked(&self.0);
        state.held = held;
        state.snapshot = state.mark;
    }

    /// Removes the mark, as an expiry does; the next record creates it again.
    pub fn expire(&self) {
        let mut state = locked(&self.0);
        state.mark = None;
        state.snapshot = None;
    }

    /// Makes every call fail with `Unavailable` (or stop failing, with `false`).
    pub fn set_failing(&self, failing: bool) {
        locked(&self.0).failing = failing;
    }

    /// Every value that [`HistoryProgress::record`] was given, in order, failed calls excluded.
    #[must_use]
    pub fn recorded(&self) -> Vec<u64> {
        locked(&self.0).records.clone()
    }
}

#[async_trait]
impl HistoryProgress for FakeHistoryProgress {
    async fn record(&self, up_to: u64) -> Result<(), HistoryError> {
        let failing = {
            let mut state = locked(&self.0);
            if !state.failing {
                state.records.push(up_to);
                state.mark = Some(state.mark.map_or(up_to, |mark| mark.max(up_to)));
            }
            state.failing
        };
        if failing {
            Err(HistoryError::Unavailable)
        } else {
            Ok(())
        }
    }

    async fn processed(&self) -> Result<Option<u64>, HistoryError> {
        let state = locked(&self.0);
        if state.failing {
            return Err(HistoryError::Unavailable);
        }
        Ok(if state.held {
            state.snapshot
        } else {
            state.mark
        })
    }
}

#[derive(Debug, Default)]
struct PublisherState {
    published: Vec<(String, u64)>,
    failing: bool,
    log: Option<CallLog>,
}

/// An [`UnreadPublisher`] that records `(owner, count)` pairs.
#[derive(Debug, Clone, Default)]
pub struct RecordingUnreadPublisher(Arc<Mutex<PublisherState>>);

impl RecordingUnreadPublisher {
    /// A publisher that succeeds and has published nothing.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Writes `publish` to `log` at every call.
    #[must_use]
    pub fn with_log(self, log: CallLog) -> Self {
        locked(&self.0).log = Some(log);
        self
    }

    /// Makes every publish fail with `Unavailable` (or stop failing, with `false`).
    pub fn set_failing(&self, failing: bool) {
        locked(&self.0).failing = failing;
    }

    /// The records that were written, as `(owner id, unread)`.
    #[must_use]
    pub fn published(&self) -> Vec<(String, u64)> {
        locked(&self.0).published.clone()
    }
}

#[async_trait]
impl UnreadPublisher for RecordingUnreadPublisher {
    async fn publish(&self, owner: &OwnerId, unread: UnreadCount) -> Result<(), HistoryError> {
        let (failing, log) = {
            let state = locked(&self.0);
            (state.failing, state.log.clone())
        };
        if let Some(log) = log {
            log.push("publish");
        }
        if failing {
            return Err(HistoryError::Unavailable);
        }
        locked(&self.0)
            .published
            .push((owner.as_str().to_owned(), unread.value()));
        Ok(())
    }
}

/// A [`WarningBound`] with a script: each call takes the next answer, and once the script is used
/// up every call is admitted with nothing left out. It records `(operation, reason)` pairs.
#[derive(Debug, Clone, Default)]
pub struct ScriptedWarningBound(Arc<Mutex<BoundState>>);

#[derive(Debug, Default)]
struct BoundState {
    answers: VecDeque<Option<u64>>,
    asked: Vec<(String, String)>,
}

impl ScriptedWarningBound {
    /// A bound that admits every failure with nothing left out.
    #[must_use]
    pub fn admitting() -> Self {
        Self::default()
    }

    /// A bound that gives `answers` to the first calls, then admits.
    #[must_use]
    pub fn with_answers(answers: impl IntoIterator<Item = Option<u64>>) -> Self {
        let bound = Self::default();
        locked(&bound.0).answers.extend(answers);
        bound
    }

    /// The `(operation, reason)` of every call so far.
    #[must_use]
    pub fn asked(&self) -> Vec<(String, String)> {
        locked(&self.0).asked.clone()
    }
}

impl WarningBound for ScriptedWarningBound {
    fn admit(&self, operation: &'static str, reason: &'static str) -> Option<u64> {
        let mut state = locked(&self.0);
        state.asked.push((operation.to_owned(), reason.to_owned()));
        state.answers.pop_front().unwrap_or(Some(0))
    }
}

/// One call made to a [`RecordingHistoryMetrics`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistoryMetricCall {
    /// `stored`.
    Stored(usize),
    /// `skipped`.
    Skipped(SkipReason),
    /// `unread_published`.
    UnreadPublished(PublishOutcome),
    /// `database_up`.
    DatabaseUp(bool),
    /// `consumer_lag`.
    ConsumerLag(u64),
    /// `catch_up_request`.
    CatchUpRequest(CatchUpMode, CatchUpResult),
    /// `catch_up_stream`.
    CatchUpStream(CatchUpStreamOutcome),
    /// `catch_up_frames`.
    CatchUpFrames(CatchUpFrameKind, u64),
}

/// A [`HistoryMetrics`] that appends every call to a list.
#[derive(Debug, Clone, Default)]
pub struct RecordingHistoryMetrics(Arc<Mutex<Vec<HistoryMetricCall>>>);

impl RecordingHistoryMetrics {
    /// A double without calls.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Every call so far, oldest first.
    #[must_use]
    pub fn calls(&self) -> Vec<HistoryMetricCall> {
        locked(&self.0).clone()
    }

    /// How many calls equal `call`.
    #[must_use]
    pub fn count(&self, call: HistoryMetricCall) -> usize {
        locked(&self.0).iter().filter(|seen| **seen == call).count()
    }

    fn push(&self, call: HistoryMetricCall) {
        locked(&self.0).push(call);
    }
}

impl HistoryMetrics for RecordingHistoryMetrics {
    fn stored(&self, count: usize) {
        self.push(HistoryMetricCall::Stored(count));
    }

    fn skipped(&self, reason: SkipReason) {
        self.push(HistoryMetricCall::Skipped(reason));
    }

    fn unread_published(&self, outcome: PublishOutcome) {
        self.push(HistoryMetricCall::UnreadPublished(outcome));
    }

    fn database_up(&self, up: bool) {
        self.push(HistoryMetricCall::DatabaseUp(up));
    }

    fn consumer_lag(&self, records: u64) {
        self.push(HistoryMetricCall::ConsumerLag(records));
    }

    fn catch_up_request(&self, mode: CatchUpMode, result: CatchUpResult) {
        self.push(HistoryMetricCall::CatchUpRequest(mode, result));
    }

    fn catch_up_stream(&self, outcome: CatchUpStreamOutcome) {
        self.push(HistoryMetricCall::CatchUpStream(outcome));
    }

    fn catch_up_frames(&self, kind: CatchUpFrameKind, count: u64) {
        self.push(HistoryMetricCall::CatchUpFrames(kind, count));
    }
}

/// A [`HistoryStatusSource`] that always answers the same status.
#[derive(Debug, Clone, Copy)]
pub struct StaticHistoryStatus(pub HistoryStatus);

impl HistoryStatusSource for StaticHistoryStatus {
    fn status(&self) -> HistoryStatus {
        self.0
    }
}

#[cfg(test)]
mod tests;
