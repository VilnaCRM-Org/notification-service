//! Storing the records of a batch as notifications.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use history_domain::{
    HistoryCursor, HistoryError, HistoryMetrics, InvalidValue, MAX_SYNC_KEY, Notification,
    NotificationRepository, OccurredAt, OwnerId, ParameterValue, Parameters, SkipReason,
    SourceRecord, StoreOutcome,
};
use serde_json::Value;
use shared_domain::Clock;

use crate::envelope::{Envelope, read_envelope};
use crate::settings::HistoryTtl;
use crate::types::HistoryTypes;
use crate::unread::UnreadNotifier;

/// The type of the record that the service writes to tell the streams the unread count. The
/// history never stores it, even when a deployment lists it: storing it would make every change
/// of the store write a record that changes the store (the loop guard of decision D5).
const UNREAD_COUNT_TYPE: &str = "notification.unread-count";

/// How far ahead of the clock an event may be dated (decision D24).
///
/// A later event is invalid: its score would rank it above every real notification and, as a
/// tombstone, keep it alive longer than the time to live.
pub const MAX_FUTURE_SKEW: Duration = Duration::from_mins(5);

/// The settings of [`StoreNotifications`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoreSettings {
    /// The largest record value, in bytes (`EVENT_MAX_DATA_BYTES`).
    pub max_record_bytes: usize,
    /// How long a notification lives; an older event is not stored.
    pub ttl: HistoryTtl,
    /// The longest the store step of a batch may take: the command timeout of Valkey times the
    /// largest batch (`HISTORY_BATCH_MAX_RECORDS`), an upper bound, since a batch runs one script
    /// per owner and at most 64 owners at the same time. A store that takes longer fails the batch
    /// like an unreachable one.
    pub store_timeout: Duration,
}

/// What a batch came to.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StoreReport {
    /// The notifications that were made.
    pub stored: usize,
    /// The records that were not stored, for any reason.
    pub skipped: usize,
}

/// The ports of [`StoreNotifications`].
#[derive(Debug, Clone)]
pub struct StorePorts {
    /// The store.
    pub repository: Arc<dyn NotificationRepository>,
    /// Tells the owners the new unread count.
    pub notifier: UnreadNotifier,
    /// The metrics.
    pub metrics: Arc<dyn HistoryMetrics>,
    /// The time.
    pub clock: Arc<dyn Clock>,
}

/// The use case of the consumer: turns the records of a batch into notifications, stores them in
/// one batch and tells every affected owner the new unread count.
#[derive(Debug, Clone)]
pub struct StoreNotifications {
    ports: StorePorts,
    types: HistoryTypes,
    settings: StoreSettings,
}

impl StoreNotifications {
    /// The use case over its ports.
    #[must_use]
    pub const fn new(ports: StorePorts, types: HistoryTypes, settings: StoreSettings) -> Self {
        Self {
            ports,
            types,
            settings,
        }
    }

    /// Stores the batch. A record that is not a valid scoped envelope of a stored type, or whose
    /// parameters are too large, is skipped and counted with its reason; the rest is stored in one
    /// batch, and a duplicate, expired or over-cap one is skipped and counted. After the store has
    /// succeeded, each owner of a new notification gets one unread-count publication, in the order
    /// of the first new notification; the caller commits the offsets after this returns.
    ///
    /// # Errors
    ///
    /// Returns [`HistoryError::Unavailable`] when the store fails; nothing is published then and
    /// the caller must not commit the offsets.
    pub async fn handle(&self, records: &[SourceRecord]) -> Result<StoreReport, HistoryError> {
        let mut skipped = 0_usize;
        let mut batch = Vec::new();
        for record in records {
            match self.notification_of(record) {
                Ok(notification) => batch.push(notification),
                Err(reason) => {
                    self.ports.metrics.skipped(reason);
                    skipped = skipped.saturating_add(1);
                }
            }
        }
        if batch.is_empty() {
            return Ok(StoreReport { stored: 0, skipped });
        }
        let outcomes = self.store(&batch).await?;
        let (owners, not_new) = self.account(&batch, &outcomes);
        let stored = count_new(&outcomes);
        if stored > 0 {
            self.ports.metrics.stored(stored);
        }
        for owner in &owners {
            self.ports.notifier.notify(owner).await;
        }
        Ok(StoreReport {
            stored,
            skipped: skipped.saturating_add(not_new),
        })
    }

    /// The store call, which tells the metrics whether the database answered.
    async fn store(&self, batch: &[Notification]) -> Result<Vec<StoreOutcome>, HistoryError> {
        let call = self.ports.repository.store(batch, self.not_before());
        let result = match tokio::time::timeout(self.settings.store_timeout, call).await {
            Ok(answer) => answer,
            Err(_elapsed) => Err(HistoryError::Unavailable),
        };
        self.ports.metrics.database_up(result.is_ok());
        result
    }

    /// The oldest time that is stored: now minus the time to live.
    fn not_before(&self) -> SystemTime {
        self.settings.ttl.cutoff(self.ports.clock.now())
    }

    /// Counts the outcomes that are no new notification and lists, once each and in order, the
    /// owners of the new ones; the second value is the number of those skipped.
    fn account(&self, batch: &[Notification], outcomes: &[StoreOutcome]) -> (Vec<OwnerId>, usize) {
        let mut owners: Vec<OwnerId> = Vec::new();
        let mut not_new = 0_usize;
        for (notification, outcome) in batch.iter().zip(outcomes) {
            match outcome {
                StoreOutcome::Stored => {
                    if !owners.contains(&notification.owner) {
                        owners.push(notification.owner.clone());
                    }
                }
                StoreOutcome::Duplicate => {
                    self.ports.metrics.skipped(SkipReason::Duplicate);
                    not_new = not_new.saturating_add(1);
                }
                StoreOutcome::Expired => {
                    self.ports.metrics.skipped(SkipReason::Expired);
                    not_new = not_new.saturating_add(1);
                }
                StoreOutcome::OverCap => {
                    self.ports.metrics.skipped(SkipReason::OverCap);
                    not_new = not_new.saturating_add(1);
                }
            }
        }
        (owners, not_new)
    }

    /// The notification a record makes, or the reason it makes none.
    fn notification_of(&self, record: &SourceRecord) -> Result<Notification, SkipReason> {
        let envelope = read_envelope(record.value.as_deref(), self.settings.max_record_bytes)?;
        let members = self
            .types
            .members_of(&envelope.type_code)
            .filter(|_members| envelope.type_code.as_str() != UNREAD_COUNT_TYPE)
            .ok_or(SkipReason::TypeNotStored)?;
        let parameters = parameters_of(members.iter().map(String::as_str), &envelope.data)?;
        if is_future(&envelope.occurred_at, self.ports.clock.now()) {
            return Err(SkipReason::Invalid);
        }
        // An event from 2109 on has no score (decision D9), so it is no valid record.
        HistoryCursor::from_score(envelope.occurred_at.unix_millis(), 0)
            .map_err(|_unscorable| SkipReason::Invalid)?;
        Ok(notification(envelope, parameters, record.offset))
    }
}

/// Whether `occurred_at` is later than `now` plus [`MAX_FUTURE_SKEW`]. A clock before the epoch
/// counts as the epoch.
fn is_future(occurred_at: &OccurredAt, now: SystemTime) -> bool {
    let since_epoch = now.duration_since(UNIX_EPOCH).unwrap_or_default();
    let occurred = Duration::new(occurred_at.unix_seconds(), occurred_at.nanos());
    occurred > since_epoch.saturating_add(MAX_FUTURE_SKEW)
}

fn count_new(outcomes: &[StoreOutcome]) -> usize {
    outcomes
        .iter()
        .filter(|outcome| **outcome == StoreOutcome::Stored)
        .count()
}

fn notification(envelope: Envelope, parameters: Parameters, offset: u64) -> Notification {
    Notification {
        id: envelope.id,
        owner: envelope.owner,
        type_code: envelope.type_code,
        occurred_at: envelope.occurred_at,
        parameters,
        read: false,
        // The Kafka id is the offset plus one (decision D2); one that no cursor can carry gives no
        // key, and the notification is then stored without a key like any older one.
        event_id: offset.checked_add(1).filter(|id| *id <= MAX_SYNC_KEY),
        project_id: envelope.project,
    }
}

/// The parameters: of the allow-listed members, those of `data` (a JSON object) whose value is a
/// text of at most 256 characters, a number or a boolean. Any other member and any other value is
/// dropped.
///
/// # Errors
///
/// A text with a control character makes the record invalid, and
/// parameters over the size limit make it too large.
fn parameters_of<'a>(
    allowed: impl Iterator<Item = &'a str>,
    data: &Value,
) -> Result<Parameters, SkipReason> {
    let mut members = BTreeMap::new();
    for name in allowed {
        let Some(value) = data.get(name) else {
            continue;
        };
        if let Some(parameter) = scalar(value)? {
            members.insert(name.to_owned(), parameter);
        }
    }
    // The names were checked when the types were read, so only the size can be wrong.
    Parameters::new(members).map_err(|_error| SkipReason::TooLarge)
}

/// A scalar of the data as a parameter value; `None` for anything else, a text of more than 256
/// characters included.
fn scalar(value: &Value) -> Result<Option<ParameterValue>, SkipReason> {
    match value {
        Value::String(text) => match ParameterValue::text(text.clone()) {
            Ok(parameter) => Ok(Some(parameter)),
            Err(InvalidValue::ParameterChars) => Err(SkipReason::Invalid),
            Err(_too_long) => Ok(None),
        },
        Value::Number(number) => Ok(ParameterValue::number(number.to_string()).ok()),
        Value::Bool(flag) => Ok(Some(ParameterValue::flag(*flag))),
        Value::Null | Value::Array(_) | Value::Object(_) => Ok(None),
    }
}

#[cfg(test)]
mod tests;
