//! The Valkey Cluster adapter of the store of notifications (ADR 0030).
//!
//! - [`codec`]: the body of a notification.
//! - [`fanout`]: the bounded fan-out of the ingests of a batch.
//! - [`key`]: the four keys of an owner, hash-tagged to one slot.
//! - [`link`]: the cluster client, its connection and the time limits.
//! - [`script`]: the Lua scripts and the requests that run them.
//! - [`warning`]: the rate bound of the warning of a failed call.
//! - [`reply`]: the answers of the scripts.
//! - [`repository`]: [`ValkeyNotificationRepository`], the port.

pub mod codec;
pub mod fanout;
pub mod key;
pub mod link;
pub mod reply;
pub mod repository;
pub mod script;
pub mod warning;

pub use link::{LinkError, ValkeyLink};
pub use repository::ValkeyNotificationRepository;
