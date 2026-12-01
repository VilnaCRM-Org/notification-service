//! Bounded context `history`, application layer: commands, queries and their handlers, event
//! subscribers, application errors and the API-facing adapters (`http` and `graphql`).
//!
//! This crate depends on the domain layer of its own context and of the shared kernel, never on the
//! infrastructure layer. The use-case modules (`envelope`, `error`, `owner`, `settings`, `types`, `unread`, `store`)
//! do not import `axum`, `utoipa` or `async_graphql`; only `http` and `graphql` may.

pub mod envelope;
pub mod error;
pub mod owner;
pub mod settings;
pub mod store;
pub mod types;
pub mod unread;

pub use envelope::{Envelope, read_envelope};
pub use error::HistoryFailure;
pub use owner::{
    DeleteNotification, ListNotifications, MarkAllRead, MarkRead, NotificationPage,
    UnreadCountQuery,
};
pub use settings::{InvalidSetting, RetentionDays};
pub use store::{StoreNotifications, StorePorts, StoreReport, StoreSettings};
pub use types::{HistoryTypes, InvalidHistoryTypes};
pub use unread::UnreadNotifier;
