//! The store of notifications in a Valkey Cluster.
//!
//! One owner is one hash slot: every call runs one script on
//! the keys of that owner. A batch with several owners runs one ingest per owner, at most
//! [`OWNERS_IN_FLIGHT`] at a time (decision D12). The adapter owns the gauge `notification_history_database_up`: it is set after every
//! call, so the gauge never lags behind the last use of the cluster. An error is logged as a fixed
//! reason word, never as the message of the client, which can hold an address.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use history_domain::{
    CatchUpOutcome, CatchUpQuery, Digest, Epoch, HistoryCursor, HistoryError, HistoryMetrics,
    Listing, Notification, NotificationId, NotificationRepository, OwnerId, SkipReason,
    StoreOutcome, StoredNotification, UnreadCount,
};
use redis::Value;
use shared_domain::port::clock::Clock;

use super::codec;
use super::fanout;
use super::key::OwnerKeys;
use super::link::{Failure, Request, ValkeyLink};
use super::reply;
use super::script::{self, Item, Query, Window};
use crate::warning::Bound;
use history_domain::WarningBound as _;

/// The most owners of one batch whose ingest runs at the same time (decision D12, NFR-6).
pub const OWNERS_IN_FLIGHT: usize = 64;

/// The store of notifications in the keys `nh:{<owner>}:z|b|u|w|s|k|n`.
pub struct ValkeyNotificationRepository {
    core: Arc<Core>,
    epochs: EpochSource,
}

/// What the calls share, behind one `Arc` so that the ingests of several owners can run as tasks.
struct Core {
    link: ValkeyLink,
    ttl: Duration,
    cap: u32,
    clock: Arc<dyn Clock>,
    metrics: Arc<dyn HistoryMetrics>,
    warnings: Bound,
}

/// Where the candidate epoch of a call comes from.
pub type EpochSource = Arc<dyn Fn() -> Epoch + Send + Sync>;

/// A random epoch from the operating system, through a version 4 UUID.
#[expect(
    clippy::disallowed_methods,
    reason = "the adapter that owns the random epoch of the arrival index (decision D3)"
)]
fn random_epoch() -> Epoch {
    let bytes = *uuid::Uuid::new_v4().as_bytes();
    let mut head = [0_u8; 8];
    head.copy_from_slice(&bytes[..8]);
    Epoch::random(head)
}

impl fmt::Debug for ValkeyNotificationRepository {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ValkeyNotificationRepository")
            .finish_non_exhaustive()
    }
}

/// The milliseconds of a time since the epoch; a time before it is 0.
fn millis(time: SystemTime) -> u64 {
    let elapsed = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
}

/// The notifications of a batch that go to one owner, with their places in the batch.
struct Group {
    owner: OwnerId,
    places: Vec<usize>,
    items: Vec<Item>,
}

impl ValkeyNotificationRepository {
    /// The store over `link`, which connects on first use.
    #[must_use]
    pub fn new(
        link: ValkeyLink,
        ttl: Duration,
        cap: u32,
        clock: Arc<dyn Clock>,
        metrics: Arc<dyn HistoryMetrics>,
    ) -> Self {
        Self {
            core: Arc::new(Core {
                link,
                ttl,
                cap,
                clock,
                metrics,
                warnings: Bound::default(),
            }),
            epochs: Arc::new(random_epoch),
        }
    }

    /// The store with a chosen source of epoch candidates, for the tests of the epoch.
    #[must_use]
    pub fn with_epochs(mut self, epochs: EpochSource) -> Self {
        self.epochs = epochs;
        self
    }

    /// Checks that the cluster answers: a `PING`, which feeds the gauge like every call.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when the cluster does not answer in time.
    pub async fn probe(&self) -> Result<(), HistoryError> {
        self.core.run("probe", &script::ping()).await.map(drop)
    }

    /// The notifications of the batch that can be stored, by owner in order of first appearance.
    /// An event before `not_before`, or later than a score can hold, is expired and is in no group.
    fn groups(
        batch: &[Notification],
        not_before: SystemTime,
        results: &mut BTreeMap<usize, StoreOutcome>,
    ) -> Vec<Group> {
        let mut groups: Vec<Group> = Vec::new();
        for (place, notification) in batch.iter().enumerate() {
            let Some(base) = Self::base_score(notification, not_before) else {
                results.insert(place, StoreOutcome::Expired);
                continue;
            };
            let item = Item {
                id: notification.id.as_uuid().to_string(),
                base_score: base,
                body: codec::encode(notification),
                read: notification.read,
                key: notification.event_id.unwrap_or(0),
                project: notification
                    .project_id
                    .as_ref()
                    .map_or_else(String::new, |project| project.as_str().to_owned()),
            };
            let owner = &notification.owner;
            if let Some(group) = groups.iter_mut().find(|group| group.owner == *owner) {
                group.places.push(place);
                group.items.push(item);
            } else {
                groups.push(Group {
                    owner: owner.clone(),
                    places: vec![place],
                    items: vec![item],
                });
            }
        }
        groups
    }

    /// The base score of a notification that is stored: `None` for an event before `not_before` or
    /// later than a score can hold.
    fn base_score(notification: &Notification, not_before: SystemTime) -> Option<u64> {
        if notification.occurred_at.is_before(not_before) {
            return None;
        }
        let score = HistoryCursor::from_score(notification.occurred_at.unix_millis(), 0).ok()?;
        u64::try_from(score.value()).ok()
    }
}

impl Core {
    fn window(&self, epoch: Epoch) -> Window {
        Window {
            now_ms: millis(self.clock.now()),
            ttl_ms: u64::try_from(self.ttl.as_millis()).unwrap_or(u64::MAX),
            cap: self.cap,
            epoch,
        }
    }

    /// Sends a request and records its outcome in the gauge and the log.
    async fn run(&self, operation: &'static str, request: &Request) -> Result<Value, HistoryError> {
        let answer = self.link.call(request).await;
        self.metrics.database_up(answer.is_ok());
        match answer {
            Ok(value) => Ok(value),
            Err(failure) => Err(self.failed(operation, failure.reason())),
        }
    }

    /// Logs the failure, at most one line per operation and reason in [`INTERVAL`](crate::warning::INTERVAL),
    /// with the number of the failures that the line stands for beyond itself.
    fn failed(&self, operation: &'static str, reason: &'static str) -> HistoryError {
        if let Some(suppressed) = self.warnings.admit(operation, reason) {
            log_failure(operation, reason, suppressed);
        }
        HistoryError::Unavailable
    }

    /// An answer that is not shaped as the script writes it.
    fn malformed(&self, operation: &'static str) -> HistoryError {
        self.metrics.database_up(false);
        self.failed(operation, Failure::Server.reason())
    }

    /// The integer that a script answered.
    fn count_of(&self, operation: &'static str, value: &Value) -> Result<i64, HistoryError> {
        reply::integer(value).ok_or_else(|| self.malformed(operation))
    }

    /// The ingest of the notifications of one owner: one outcome per notification.
    async fn ingest(&self, group: &Group, epoch: Epoch) -> Result<Vec<StoreOutcome>, HistoryError> {
        let keys = OwnerKeys::of(&group.owner);
        let request = script::ingest(&keys, self.window(epoch), &group.items);
        let value = self.run("store", &request).await?;
        let Some(outcomes) = reply::outcomes(&value, group.places.len()) else {
            return Err(self.malformed("store"));
        };
        Ok(outcomes)
    }

    /// One page as the script answers it; the bodies that were left out are counted.
    async fn fetch_page(
        &self,
        owner: &OwnerId,
        after: Option<i64>,
        wanted: u32,
        epoch: Epoch,
    ) -> Result<reply::Page, HistoryError> {
        let request = script::page(&OwnerKeys::of(owner), self.window(epoch), after, wanted);
        let value = self.run("list", &request).await?;
        let Some(page) = reply::page(owner, &value) else {
            return Err(self.malformed("list"));
        };
        for _ in 0..page.invalid {
            self.metrics.skipped(SkipReason::Invalid);
        }
        Ok(page)
    }
}

/// The message of the warning for a failed call.
const FAILED: &str = "history database call failed";

fn log_failure(operation: &'static str, reason: &'static str, suppressed: u64) {
    tracing::warn!(operation, reason, suppressed, "{FAILED}");
}

/// The ingest of one owner as a task of its own: the places of the notifications and their outcomes.
async fn ingest_owner(
    core: Arc<Core>,
    group: Group,
    epoch: Epoch,
) -> Result<(Vec<usize>, Vec<StoreOutcome>), HistoryError> {
    let outcomes = core.ingest(&group, epoch).await?;
    Ok((group.places, outcomes))
}

#[async_trait]
impl NotificationRepository for ValkeyNotificationRepository {
    async fn store(
        &self,
        batch: &[Notification],
        not_before: SystemTime,
    ) -> Result<Vec<StoreOutcome>, HistoryError> {
        let mut results = BTreeMap::new();
        let groups = Self::groups(batch, not_before, &mut results);
        let jobs: Vec<_> = groups
            .into_iter()
            .map(|group| ingest_owner(Arc::clone(&self.core), group, (self.epochs)()))
            .collect();
        for (places, outcomes) in fanout::run(OWNERS_IN_FLIGHT, jobs).await? {
            results.extend(places.into_iter().zip(outcomes));
        }
        Ok((0..batch.len())
            .map(|place| {
                results
                    .get(&place)
                    .copied()
                    .unwrap_or(StoreOutcome::Expired)
            })
            .collect())
    }

    async fn list(
        &self,
        owner: &OwnerId,
        before: Option<HistoryCursor>,
        limit: u32,
    ) -> Result<Listing, HistoryError> {
        let wanted = usize::try_from(limit).unwrap_or(usize::MAX);
        let mut items: Vec<StoredNotification> = Vec::new();
        let mut newest = None;
        let mut snapshot_taken = false;
        let mut after = before.map(HistoryCursor::value);
        let mut asked = limit;
        loop {
            let page = self
                .core
                .fetch_page(owner, after, asked, (self.epochs)())
                .await?;
            let (raw, last_score) = (page.raw, page.last_score);
            if !snapshot_taken {
                // The newest cursor of the first call goes with the page: a later call of the
                // refill may see a higher key, and a client that resumes from the older one only
                // gets a notification twice, never loses one.
                newest = page.newest;
                snapshot_taken = true;
            }
            items.extend(page.items);
            // A body that was left out must not hide an older notification: the walk goes on behind
            // the last entry that the script answered until the page is full or the history ends.
            let ended = raw < usize::try_from(asked).unwrap_or(usize::MAX);
            if ended || items.len() >= wanted {
                items.truncate(wanted);
                return Ok(Listing { items, newest });
            }
            let Some(last) = last_score else {
                return Err(self.core.malformed("list"));
            };
            after = Some(last);
            // A refill reads the whole history that is left (it holds at most `cap` entries), so
            // a page takes two round trips at most however many bodies were left out.
            asked = self.core.cap;
        }
    }

    async fn unread_count(&self, owner: &OwnerId) -> Result<UnreadCount, HistoryError> {
        let request = script::count(&OwnerKeys::of(owner), self.core.window((self.epochs)()));
        let value = self.core.run("unread_count", &request).await?;
        self.core
            .count_of("unread_count", &value)
            .map(UnreadCount::from_signed)
    }

    async fn mark_read(&self, owner: &OwnerId, id: NotificationId) -> Result<u64, HistoryError> {
        let text = id.as_uuid().to_string();
        let request = script::mark(
            &OwnerKeys::of(owner),
            self.core.window((self.epochs)()),
            &text,
        );
        let value = self.core.run("mark_read", &request).await?;
        self.core
            .count_of("mark_read", &value)
            .map(|matched| u64::try_from(matched).unwrap_or_default())
    }

    async fn mark_all_read(&self, owner: &OwnerId) -> Result<(), HistoryError> {
        let request = script::mark_all(&OwnerKeys::of(owner), self.core.window((self.epochs)()));
        self.core.run("mark_all_read", &request).await.map(drop)
    }

    async fn delete(&self, owner: &OwnerId, id: NotificationId) -> Result<u64, HistoryError> {
        let text = id.as_uuid().to_string();
        let request = script::delete(
            &OwnerKeys::of(owner),
            self.core.window((self.epochs)()),
            &text,
        );
        let value = self.core.run("delete", &request).await?;
        self.core
            .count_of("delete", &value)
            .map(|matched| u64::try_from(matched).unwrap_or_default())
    }

    async fn digest(&self, owner: &OwnerId) -> Result<Digest, HistoryError> {
        let request = script::digest(&OwnerKeys::of(owner), self.core.window((self.epochs)()));
        let value = self.core.run("digest", &request).await?;
        reply::digest(&value).ok_or_else(|| self.core.malformed("digest"))
    }

    async fn catch_up(
        &self,
        owner: &OwnerId,
        query: CatchUpQuery,
    ) -> Result<CatchUpOutcome, HistoryError> {
        let query = Query {
            start: query.start,
            since_ms: query.since.map(|time| time.unix_millis()),
            limit: query.limit,
            ensure_epoch: query.ensure_epoch,
        };
        let request = script::catch_up(
            &OwnerKeys::of(owner),
            self.core.window((self.epochs)()),
            query,
        );
        let value = self.core.run("catch_up", &request).await?;
        let Some(answer) = reply::catch_up(owner, &value) else {
            return Err(self.core.malformed("catch_up"));
        };
        for _ in 0..answer.invalid {
            self.core.metrics.skipped(SkipReason::Invalid);
        }
        Ok(answer.outcome)
    }
}

#[cfg(test)]
mod tests;
