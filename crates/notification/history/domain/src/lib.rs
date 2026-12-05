//! Bounded context `history`, domain layer: the notification and its value objects, the domain
//! errors and the ports (the store, the event source, the publisher of the unread count, the
//! metrics and the status) that the infrastructure layer implements.
//!
//! This crate is framework-free. It depends on domain crates only: its own context and the shared
//! kernel, never another bounded context.

pub mod error;
pub mod notification;
pub mod port;
pub mod value_object;

pub use error::{CatchUpParameter, HistoryError, InvalidValue, ViewParameter};
pub use notification::{Notification, StoredNotification};
pub use port::event_source::{EventSource, SourceRecord};
pub use port::history_progress::HistoryProgress;
pub use port::metrics::{
    CatchUpFrameKind, CatchUpMode, CatchUpResult, CatchUpStreamOutcome, HistoryMetrics, NoMetrics,
    PublishOutcome, SkipReason,
};
pub use port::notification_repository::{
    CatchUpItem, CatchUpOutcome, CatchUpPage, CatchUpQuery, Digest, Listing,
    NotificationRepository, StoreOutcome,
};
pub use port::status::{HistoryState, HistoryStatus, HistoryStatusSource};
pub use port::unread_publisher::UnreadPublisher;
pub use port::warning_bound::WarningBound;
pub use value_object::catch_up_start::CatchUpStart;
pub use value_object::epoch::Epoch;
pub use value_object::history_cursor::HistoryCursor;
pub use value_object::notification_id::NotificationId;
pub use value_object::occurred_at::OccurredAt;
pub use value_object::owner_id::OwnerId;
pub use value_object::page_size::PageSize;
pub use value_object::parameters::{ParameterKind, ParameterValue, Parameters};
pub use value_object::sync_cursor::{MAX_SYNC_KEY, SyncCursor};
pub use value_object::type_code::TypeCode;
pub use value_object::unread_count::UnreadCount;
