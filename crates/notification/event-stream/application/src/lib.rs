//! Bounded context `event-stream`, application layer: the catalog of subscribable event types, its
//! query and handler, the envelope parser that turns a record value into an event, the memory
//! window of recent events, the types of the tail, the node status, the application errors and the
//! API-facing adapters (`http`, with the frames of the streaming transports and the hub of this
//! node, and `graphql`, with the catalog and status queries).
//!
//! This crate depends on the domain layer of its own context and of the shared kernel, never on the
//! infrastructure layer. Module rule: the use-case modules (`catalog`, `query`, `envelope`, `iam`,
//! `window`, `tail`, `unread`, `status`, `error`) do not import `axum`, `utoipa` or `async_graphql`; only
//! `http` and `graphql` may.

pub mod catalog;
pub mod envelope;
pub mod error;
pub mod graphql;
pub mod http;
pub mod iam;
pub mod iam_tail;
pub mod query;
pub mod settings;
pub mod status;
pub mod tail;
pub mod trace;
pub mod unread;
pub mod window;

pub use catalog::EventCatalog;
pub use envelope::{RejectReason, parse_event};
pub use error::EventStreamError;
pub use http::StreamSettings;
pub use http::frame::Frame;
pub use http::hub::{Delivery, Hub, HubError, HubSettings, StreamCloser, Subscriber};
pub use http::subscription::{NoReplayPermit, ReplaySettings, Subscriptions};
pub use iam::{IamRecord, IamRejectReason, MAX_IAM_RECORD_BYTES, parse_iam_record};
pub use iam_tail::{
    IamPorts, IamReason, IamSettings, IamShared, IamState, IamTailState, MakeTail, TailIamEvents,
    supervise_iam,
};
pub use query::EventTypeView;
pub use query::list_event_types::{ListEventTypes, ListEventTypesHandler};
pub use settings::{InvalidSetting, StoreWait};
pub use status::{IamStatus, NodeState, NodeStatus, StartReason, StatusSource, SubscriberCount};
pub use tail::{EventPublisher, RoundFailed, TailPorts, TailSettings, TailState, TopicFault};
pub use trace::{NoTraceLink, TraceLink};
pub use unread::{UNREAD_COUNT, UnreadCounts};
pub use window::{Interest, Window, WindowRead};
