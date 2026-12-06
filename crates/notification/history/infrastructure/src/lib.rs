//! Bounded context `history`, infrastructure layer: the adapters that implement the ports of the
//! domain layer, such as persistence, cache and messaging.
//!
//! This crate depends on the domain layer of its own context and of the shared kernel, never on the
//! application layer. Clients of external systems live here and nowhere else.
//!
//! - [`kafka`]: [`GroupSource`], the consumer group that feeds the store, and [`UnreadProducer`],
//!   the writer of the unread count.
//! - [`metrics`]: [`PrometheusHistoryMetrics`], the registry that the metrics route renders.
//! - [`warning`]: the rate bound of the warnings of a failed call, shared by the adapters.
//! - [`valkey`]: [`ValkeyNotificationRepository`], the store of the notifications.

pub mod kafka;
pub mod metrics;
pub mod valkey;
pub mod warning;

pub use kafka::{GroupSource, UnreadProducer};
pub use metrics::PrometheusHistoryMetrics;
pub use valkey::{LinkError, ValkeyLink, ValkeyNotificationRepository, ValkeyProgress};
