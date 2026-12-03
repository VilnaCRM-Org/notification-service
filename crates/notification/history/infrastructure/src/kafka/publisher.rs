//! The writer of the unread count.
//!
//! [`UnreadProducer`] writes one `notification.unread-count` record per call to the topic, scoped
//! by the owner (`userId`), so that the existing tail of every node delivers it to the streams of
//! that owner. The record is
//! `{"id":<fresh UUID>,"type":"notification.unread-count","occurredAt":<now, UTC>,"userId":<owner>,"data":{"unread":N}}`.
//! It connects before its first call and again after a call that failed; a call waits for the
//! acknowledgement of the broker. The whole call, the connect included, shares one deadline of the
//! request time-out. Concurrent calls with no producer build exactly one, and a failed call drops
//! the producer it used only when no other call has replaced it since.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use history_domain::{HistoryError, OccurredAt, OwnerId, UnreadCount, UnreadPublisher};
use krafka::Record;
use krafka::producer::{Acks, Producer};
use shared_domain::{Clock, UuidGenerator};
use tokio::sync::Mutex;

use super::{Connector, Failure, KafkaSettings, timed_out};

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

    /// The producer, connected when there is none. The slot is held while it connects, so that
    /// concurrent callers wait for one connection instead of making one each.
    async fn producer(&self) -> Result<Arc<Producer>, Failure> {
        let mut slot = self.producer.lock().await;
        if let Some(producer) = slot.as_ref() {
            return Ok(Arc::clone(producer));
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
        let producer = Arc::new(build.await?);
        *slot = Some(Arc::clone(&producer));
        drop(slot);
        Ok(producer)
    }

    /// Drops the kept producer when it is `used`: a call that failed with a producer that another
    /// call has replaced since must not drop the new one.
    async fn forget(&self, used: Option<Arc<Producer>>) {
        let Some(used) = used else {
            return;
        };
        let mut slot = self.producer.lock().await;
        if slot.as_ref().is_some_and(|kept| Arc::ptr_eq(kept, &used)) {
            *slot = None;
        }
    }

    /// Writes the record and waits for the acknowledgement, the whole within the request
    /// time-out. A failure forgets the producer that the call used, if it got that far.
    async fn write(&self, owner: &OwnerId, unread: UnreadCount) -> Result<(), Failure> {
        let id = self.ids.generate();
        let occurred_at = OccurredAt::from_instant(self.clock.now());
        let value = record_value(&id.to_string(), occurred_at.as_str(), owner, unread);
        let settings = &self.connector.settings;
        let record = Record::new(settings.topic.as_str(), value.into_bytes())
            .key(owner.as_str().as_bytes().to_vec());
        let mut used = None;
        let outcome =
            tokio::time::timeout(settings.request_timeout, self.send(record, &mut used)).await;
        let written = match outcome {
            Ok(sent) => sent,
            Err(elapsed) => Err(timed_out(elapsed)),
        };
        if written.is_err() {
            self.forget(used.take()).await;
        }
        drop(used);
        written
    }

    /// Connects when needed, queues the record and waits for its acknowledgement.
    async fn send(&self, record: Record, used: &mut Option<Arc<Producer>>) -> Result<(), Failure> {
        let delivery = used.insert(self.producer().await?).enqueue(record).await?;
        drop(delivery.await?);
        Ok(())
    }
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
        let written = self.write(owner, unread).await;
        written.map_err(|failure| self.connector.failed(failure, "publish"))
    }
}

#[cfg(test)]
mod tests;
