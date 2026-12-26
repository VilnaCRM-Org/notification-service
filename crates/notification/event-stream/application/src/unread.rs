//! The unread counts that this service writes to a topic of its own (ADR 0035).
//!
//! A second [`TailEvents`](crate::tail::TailEvents) reads that topic; [`UnreadCounts`] is the
//! publisher it hands the events to. They reach the streams of their owner like any other event,
//! but they move no position: the ids of a stream stay those of the event topic.

use std::sync::Arc;

use event_stream_domain::{Cursor, StoredEvent};

use crate::http::hub::Hub;
use crate::tail::EventPublisher;
use crate::window::Window;

/// The one type that the topic of the unread counts carries.
pub const UNREAD_COUNT: &str = "notification.unread-count";

/// Hands the unread counts to the hub of the node and drops every other event of their topic.
#[derive(Debug)]
pub struct UnreadCounts {
    hub: Arc<Hub>,
    window: Arc<Window>,
}

impl UnreadCounts {
    /// The publisher in front of `hub` for the tail that fills `window`.
    #[must_use]
    pub const fn new(hub: Arc<Hub>, window: Arc<Window>) -> Self {
        Self { hub, window }
    }
}

impl EventPublisher for UnreadCounts {
    /// Publishes the latest count of every user in the window: a stream that resumed while the tail
    /// loaded has seen an older one at most. The position moves nothing, because only the event topic
    /// decides when the node accepts subscribers.
    fn started(&self, _position: Cursor) {
        for event in self.window.latest_of_each_user(UNREAD_COUNT) {
            self.publish(&event);
        }
    }

    /// Another type, or a count without a user, is dropped: the first belongs to the event topic
    /// and the second would reach every stream.
    fn publish(&self, event: &StoredEvent) -> usize {
        if event.event_type.as_str() != UNREAD_COUNT || event.scope.user.is_none() {
            return 0;
        }
        self.hub
            .deliver_beside(event)
            .map_or(0, |delivery| delivery.behind)
    }

    /// Nothing: the position of the hub is that of the event topic.
    fn advance(&self, _position: Cursor) {}
}

#[cfg(test)]
mod tests;
