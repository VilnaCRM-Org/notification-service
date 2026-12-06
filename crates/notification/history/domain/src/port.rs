//! The ports of the history: what the use cases need from the world, declared here and
//! implemented by the infrastructure layer and by the doubles of `test-support`.

pub mod event_source;
pub mod history_progress;
pub mod metrics;
pub mod notification_repository;
pub mod status;
pub mod unread_publisher;
pub mod warning_bound;
