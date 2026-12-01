//! Bounded context `history`, infrastructure layer: the adapters that implement the ports of the
//! domain layer, such as persistence, cache and messaging.
//!
//! This crate depends on the domain layer of its own context and of the shared kernel, never on the
//! application layer. Clients of external systems live here and nowhere else.
//!
//! - [`postgres`]: [`PgNotificationRepository`], the store of the notifications.

pub mod postgres;

pub use postgres::PgNotificationRepository;
