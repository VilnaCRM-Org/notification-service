//! Bounded context `event-stream`, domain layer: aggregates, value objects, domain events, domain
//! errors and the ports (such as repository traits) that the infrastructure layer implements.
//!
//! This crate is framework-free. It depends on domain crates only: its own context and the shared
//! kernel, never another bounded context.

pub mod error;
pub mod event;
pub mod port;
pub mod value_object;

pub use error::{
    InvalidCatchUpCursor, InvalidCursor, InvalidEvent, InvalidPolicyVersion, InvalidPrincipalText,
};
pub use event::StoredEvent;
pub use port::catch_up_metrics::{CatchUpFrame, CatchUpMetrics, CatchUpOutcome, NoCatchUpMetrics};
pub use port::metrics::{
    IamClosureReason, IamHeader, IamMetrics, IamOutcome, NoIamMetrics, NoMetrics, ReadOperation,
    StreamMetrics, Transport,
};
pub use port::owner_notifications::{
    NotificationsError, OwnerNotifications, Replay, ReplayPage, ReplayRequest, ReplayedEvent,
};
pub use port::topic::{
    Batch, Refusal, Refused, TopicError, TopicProbe, TopicRecord, TopicReplay, TopicTail,
};
pub use value_object::catch_up_cursor::{CatchUpCursor, CatchUpEpoch, MAX_CATCH_UP_KEY};
pub use value_object::close_window::CloseWindow;
pub use value_object::closure::{Closure, ClosureTarget};
pub use value_object::cursor::Cursor;
pub use value_object::event_type::EventType;
pub use value_object::offset::Offset;
pub use value_object::page_limit::PageLimit;
pub use value_object::policy_version::PolicyVersion;
pub use value_object::principal_text::PrincipalText;
pub use value_object::scope::Scope;
pub use value_object::scope_id::ScopeId;
pub use value_object::sequence::Sequence;
pub use value_object::stream_identity::StreamIdentity;
pub use value_object::trace_parent::TraceParent;
pub use value_object::watermarks::Watermarks;
