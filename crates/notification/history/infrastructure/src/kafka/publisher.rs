//! The writer of the unread count.
//!
//! [`UnreadProducer`] writes one `notification.unread-count` record per call to the topic, scoped
//! by the owner (`userId`), so that the existing tail of every node delivers it to the streams of
//! that owner. The record is
//! `{"id":<fresh UUID>,"type":"notification.unread-count","occurredAt":<now, UTC>,"userId":<owner>,"data":{"unread":N}}`.
//! It connects before its first call and again after a call that failed; a call waits for the
//! acknowledgement of the broker, within the request time-out.

use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use history_domain::{HistoryError, OccurredAt, OwnerId, UnreadCount, UnreadPublisher};
use krafka::Record;
use krafka::producer::{Acks, Producer};
use shared_domain::{Clock, UuidGenerator};

use super::{Connector, Failure, KafkaSettings, bounded};

/// The type of the record: the one type the service writes.
pub const UNREAD_COUNT_TYPE: &str = "notification.unread-count";

/// The writer of the unread count of an owner to the event topic.
pub struct UnreadProducer {
    connector: Connector,
    clock: Arc<dyn Clock>,
    ids: Arc<dyn UuidGenerator>,
    producer: Mutex<Option<Arc<Producer>>>,
}

impl fmt::Debug for UnreadProducer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("UnreadProducer")
            .finish_non_exhaustive()
    }
}

impl UnreadProducer {
    /// The writer of the topic of `settings`. It builds no connection: the first call connects.
    #[must_use]
    pub fn new(
        settings: KafkaSettings,
        clock: Arc<dyn Clock>,
        ids: Arc<dyn UuidGenerator>,
    ) -> Self {
        Self::on(Connector::new(settings), clock, ids)
    }

    /// The writer on the handles of `connector`.
    pub(crate) fn on(
        connector: Connector,
        clock: Arc<dyn Clock>,
        ids: Arc<dyn UuidGenerator>,
    ) -> Self {
        Self {
            connector,
            clock,
            ids,
            producer: Mutex::new(None),
        }
    }

    fn kept(&self) -> MutexGuard<'_, Option<Arc<Producer>>> {
        self.producer.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The producer, connected when there is none.
    async fn producer(&self) -> Result<Arc<Producer>, Failure> {
        let kept = self.kept().clone();
        if let Some(producer) = kept {
            return Ok(producer);
        }
        let settings = &self.connector.settings;
        let kafka = self.connector.connect().await?;
        let build = kafka
            .producer()
            .acks(Acks::All)
            .linger(Duration::ZERO)
            .delivery_timeout(settings.request_timeout)
            .max_block(settings.request_timeout)
            .metrics_push(false)
            .build();
        let producer = Arc::new(bounded(settings.request_timeout, build).await?);
        *self.kept() = Some(Arc::clone(&producer));
        Ok(producer)
    }

    /// Writes the record and waits for the acknowledgement.
    async fn write(&self, owner: &OwnerId, unread: UnreadCount) -> Result<(), Failure> {
        let settings = &self.connector.settings;
        let id = self.ids.generate();
        let occurred_at = OccurredAt::from_instant(self.clock.now());
        let value = record_value(&id.to_string(), occurred_at.as_str(), owner, unread);
        let record = Record::new(settings.topic.as_str(), value.into_bytes())
            .key(owner.as_str().as_bytes().to_vec());
        let producer = self.producer().await?;
        deliver(&producer, record, settings.request_timeout).await
    }
}

/// Queues the record and waits for its acknowledgement, the whole within `limit`. The record is
/// queued first and only its acknowledgement is awaited under the limit: a write that is
/// cancelled after it was queued would be written once more by a retry.
async fn deliver(producer: &Producer, record: Record, limit: Duration) -> Result<(), Failure> {
    let delivery = bounded(limit, producer.enqueue(record)).await?;
    bounded(limit, delivery).await.map(drop)
}

/// The value of the record. The owner id and the time have grammars that need no escaping.
fn record_value(id: &str, occurred_at: &str, owner: &OwnerId, unread: UnreadCount) -> String {
    format!(
        r#"{{"id":"{id}","type":"{UNREAD_COUNT_TYPE}","occurredAt":"{occurred_at}","userId":"{}","data":{{"unread":{}}}}}"#,
        owner.as_str(),
        unread.value()
    )
}

#[async_trait]
impl UnreadPublisher for UnreadProducer {
    async fn publish(&self, owner: &OwnerId, unread: UnreadCount) -> Result<(), HistoryError> {
        self.write(owner, unread).await.map_err(|failure| {
            *self.kept() = None;
            failure.log("publish")
        })
    }
}

#[cfg(test)]
mod tests;
