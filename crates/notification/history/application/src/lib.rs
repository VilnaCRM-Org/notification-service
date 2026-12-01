//! Bounded context `history`, application layer: commands, queries and their handlers, event
//! subscribers, application errors and the API-facing adapters (`http` and `graphql`).
//!
//! This crate depends on the domain layer of its own context and of the shared kernel, never on the
//! infrastructure layer. The use-case modules (`envelope`, `error`, `owner`, `settings`, `types`, `unread`, `store`, `sweep`)
//! do not import `axum`, `utoipa` or `async_graphql`; only `http` and `graphql` may.

pub mod consume;
pub mod envelope;
pub mod error;
pub mod graphql;
pub mod http;
pub mod owner;
pub mod settings;
pub mod store;
pub mod sweep;
pub mod types;
pub mod unread;

pub use consume::ConsumeHistory;
pub use envelope::{Envelope, read_envelope};
pub use error::HistoryFailure;
pub use graphql::{NotificationsMutation, NotificationsQuery};
pub use http::{HistoryApi, HistoryOperations};
pub use owner::{
    DeleteNotification, ListNotifications, MarkAllRead, MarkRead, NotificationPage,
    UnreadCountQuery,
};
pub use settings::{InvalidSetting, RetentionDays, SweepBatch, SweepInterval};
pub use store::{StoreNotifications, StorePorts, StoreReport, StoreSettings};
pub use sweep::{SweepExpired, SweepSettings};
pub use types::{HistoryTypes, InvalidHistoryTypes};
pub use unread::UnreadNotifier;
