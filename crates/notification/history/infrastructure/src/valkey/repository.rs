//! The store of notifications in a Valkey Cluster.
//!
//! One owner is one hash slot: every call runs one script (or the single-key `DEL` of mark-all) on
//! the keys of that owner. A batch with several owners runs one ingest per owner, one after the
//! other. The adapter owns the gauge `notification_history_database_up`: it is set after every
//! call, so the gauge never lags behind the last use of the cluster. An error is logged as a fixed
//! reason word, never as the message of the client, which can hold an address.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use history_domain::{
    HistoryCursor, HistoryError, HistoryMetrics, Notification, NotificationId,
    NotificationRepository, OwnerId, SkipReason, StoreOutcome, StoredNotification, UnreadCount,
};
use redis::Value;
use shared_domain::port::clock::Clock;

use super::codec;
use super::key::OwnerKeys;
use super::link::{Failure, Request, ValkeyLink};
use super::reply;
use super::script::{self, Item, Window};

/// The store of notifications in the keys `nh:{<owner>}:z|b|u`.
pub struct ValkeyNotificationRepository {
    link: ValkeyLink,
    ttl: Duration,
    cap: u32,
    clock: Arc<dyn Clock>,
    metrics: Arc<dyn HistoryMetrics>,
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
struct Group<'a> {
    owner: &'a OwnerId,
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
            link,
            ttl,
            cap,
            clock,
            metrics,
        }
    }

    /// Checks that the cluster answers: a `PING`, which feeds the gauge like every call.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when the cluster does not answer in time.
    pub async fn probe(&self) -> Result<(), HistoryError> {
        self.run("probe", &script::ping()).await.map(drop)
    }

    fn window(&self) -> Window {
        Window {
            now_ms: millis(self.clock.now()),
            ttl_ms: u64::try_from(self.ttl.as_millis()).unwrap_or(u64::MAX),
        }
    }

    /// Sends a request and records its outcome in the gauge and the log.
    async fn run(&self, operation: &'static str, request: &Request) -> Result<Value, HistoryError> {
        let answer = self.link.call(request).await;
        self.metrics.database_up(answer.is_ok());
        match answer {
            Ok(value) => Ok(value),
            Err(failure) => Err(Self::failed(operation, failure.reason())),
        }
    }

    fn failed(operation: &'static str, reason: &'static str) -> HistoryError {
        tracing::warn!(operation, reason, "history database call failed");
        HistoryError::Unavailable
    }

    /// An answer that is not shaped as the script writes it.
    fn malformed(&self, operation: &'static str) -> HistoryError {
        self.metrics.database_up(false);
        Self::failed(operation, Failure::Server.reason())
    }

    /// The integer that a script answered.
    fn count_of(&self, operation: &'static str, value: &Value) -> Result<i64, HistoryError> {
        reply::integer(value).ok_or_else(|| self.malformed(operation))
    }

    /// The notifications of the batch that can be stored, by owner in order of first appearance.
    /// An event before `not_before`, or later than a score can hold, is expired and is in no group.
    fn groups<'a>(
        batch: &'a [Notification],
        not_before: SystemTime,
        results: &mut BTreeMap<usize, StoreOutcome>,
    ) -> Vec<Group<'a>> {
        let mut groups: Vec<Group<'a>> = Vec::new();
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
            };
            let owner = &notification.owner;
            if let Some(group) = groups.iter_mut().find(|group| group.owner == owner) {
                group.places.push(place);
                group.items.push(item);
            } else {
                groups.push(Group {
                    owner,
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

    async fn ingest(
        &self,
        group: &Group<'_>,
        results: &mut BTreeMap<usize, StoreOutcome>,
    ) -> Result<(), HistoryError> {
        let keys = OwnerKeys::of(group.owner);
        let request = script::ingest(&keys, self.window(), self.cap, &group.items);
        let value = self.run("store", &request).await?;
        let Some(answers) = reply::outcomes(&value, group.places.len()) else {
            return Err(self.malformed("store"));
        };
        results.extend(group.places.iter().copied().zip(answers));
        Ok(())
    }

    /// One page as the script answers it; the bodies that were left out are counted.
    async fn fetch_page(
        &self,
        owner: &OwnerId,
        after: Option<i64>,
        wanted: u32,
    ) -> Result<reply::Page, HistoryError> {
        let request = script::page(&OwnerKeys::of(owner), self.window(), after, wanted);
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

#[async_trait]
impl NotificationRepository for ValkeyNotificationRepository {
    async fn store(
        &self,
        batch: &[Notification],
        not_before: SystemTime,
    ) -> Result<Vec<StoreOutcome>, HistoryError> {
        let mut results = BTreeMap::new();
        let groups = Self::groups(batch, not_before, &mut results);
        for group in &groups {
            self.ingest(group, &mut results).await?;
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
    ) -> Result<Vec<StoredNotification>, HistoryError> {
        let mut items: Vec<StoredNotification> = Vec::new();
        let mut after = before.map(HistoryCursor::value);
        loop {
            let wanted = limit.saturating_sub(u32::try_from(items.len()).unwrap_or(u32::MAX));
            let page = self.fetch_page(owner, after, wanted).await?;
            let (raw, last_score) = (page.raw, page.last_score);
            items.extend(page.items);
            // A body that was left out must not hide an older notification: the walk goes on behind
            // the last entry that the script answered until the page is full or the history ends.
            let ended = raw < usize::try_from(wanted).unwrap_or(usize::MAX);
            if ended || items.len() >= usize::try_from(limit).unwrap_or(usize::MAX) {
                return Ok(items);
            }
            let Some(last) = last_score else {
                return Err(self.malformed("list"));
            };
            after = Some(last);
        }
    }

    async fn unread_count(&self, owner: &OwnerId) -> Result<UnreadCount, HistoryError> {
        let request = script::count(&OwnerKeys::of(owner), self.window());
        let value = self.run("unread_count", &request).await?;
        self.count_of("unread_count", &value)
            .map(UnreadCount::from_signed)
    }

    async fn mark_read(&self, owner: &OwnerId, id: NotificationId) -> Result<u64, HistoryError> {
        let text = id.as_uuid().to_string();
        let request = script::mark(&OwnerKeys::of(owner), self.window(), &text);
        let value = self.run("mark_read", &request).await?;
        self.count_of("mark_read", &value)
            .map(|matched| u64::try_from(matched).unwrap_or_default())
    }

    async fn mark_all_read(&self, owner: &OwnerId) -> Result<(), HistoryError> {
        let request = script::mark_all(&OwnerKeys::of(owner));
        self.run("mark_all_read", &request).await.map(drop)
    }

    async fn delete(&self, owner: &OwnerId, id: NotificationId) -> Result<u64, HistoryError> {
        let text = id.as_uuid().to_string();
        let request = script::delete(&OwnerKeys::of(owner), self.window(), &text);
        let value = self.run("delete", &request).await?;
        self.count_of("delete", &value)
            .map(|matched| u64::try_from(matched).unwrap_or_default())
    }
}

#[cfg(test)]
mod tests;
