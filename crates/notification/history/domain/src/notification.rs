//! A notification of the history.

use std::fmt;

use crate::value_object::history_cursor::HistoryCursor;
use crate::value_object::notification_id::NotificationId;
use crate::value_object::occurred_at::OccurredAt;
use crate::value_object::owner_id::OwnerId;
use crate::value_object::parameters::Parameters;
use crate::value_object::type_code::TypeCode;

/// What the owner is told.
///
/// A stable type code and the few parameters the client needs to write the sentence; the service
/// renders no text. `Debug` shows the id, the type code, the time and the
/// read flag, and never the owner, the project or a parameter value.
#[derive(Clone, PartialEq, Eq)]
pub struct Notification {
    /// The id of the envelope that made the notification.
    pub id: NotificationId,
    /// The one user the notification is for.
    pub owner: OwnerId,
    /// The type of the event.
    pub type_code: TypeCode,
    /// When the event occurred.
    pub occurred_at: OccurredAt,
    /// The allow-listed scalars of the event data.
    pub parameters: Parameters,
    /// Whether the owner marked the notification read.
    pub read: bool,
    /// The Kafka id of the record that made the notification, `offset + 1`: the arrival key of
    /// the catch-up (decision D2). `None` for a notification built without a record.
    pub event_id: Option<u64>,
    /// The `projectId` of the envelope, when it has one (decision D9). It is kept next to the
    /// body in the store, never in it.
    pub project_id: Option<OwnerId>,
}

impl fmt::Debug for Notification {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Notification")
            .field("id", &self.id)
            .field("type_code", &self.type_code)
            .field("occurred_at", &self.occurred_at)
            .field("read", &self.read)
            .finish_non_exhaustive()
    }
}

/// A notification with the position it holds in the history of its owner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredNotification {
    /// The insertion sequence: a page ends at the cursor of its last item.
    pub cursor: HistoryCursor,
    /// The notification.
    pub notification: Notification,
}

#[cfg(test)]
mod tests;
