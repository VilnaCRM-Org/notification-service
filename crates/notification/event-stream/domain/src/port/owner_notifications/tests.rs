use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use async_trait::async_trait;
use uuid::Uuid;

use super::{
    NotificationsError, OwnerNotifications, Replay, ReplayPage, ReplayRequest, ReplayedEvent,
};
use crate::value_object::catch_up_cursor::{CatchUpCursor, CatchUpEpoch};
use crate::value_object::cursor::Cursor;
use crate::value_object::event_type::EventType;
use crate::value_object::scope_id::ScopeId;
use crate::value_object::sequence::Sequence;

fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let mut context = Context::from_waker(Waker::noop());
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return output;
        }
    }
}

fn epoch() -> CatchUpEpoch {
    CatchUpEpoch::new("0123456789abcdef".to_owned()).unwrap()
}

fn event_type(name: &str) -> EventType {
    EventType::new(name.to_owned()).unwrap()
}

fn request() -> ReplayRequest {
    ReplayRequest {
        owner: ScopeId::new("u1".to_owned()).unwrap(),
        types: vec![event_type("order.created")],
        project: None,
        cursor: CatchUpCursor::origin(),
        limit: ReplayRequest::MAX_LIMIT,
    }
}

/// A store with one notification and a mark, enough to prove that the trait is object safe.
#[derive(Debug)]
struct OneNotification {
    fail: bool,
}

#[async_trait]
impl OwnerNotifications for OneNotification {
    fn keeps(&self, event_type: &EventType) -> bool {
        event_type.as_str() == "order.created"
    }

    async fn processed_up_to(&self) -> Result<Option<Cursor>, NotificationsError> {
        if self.fail {
            return Err(NotificationsError::Unavailable);
        }
        Ok(Some(Cursor::new(5)))
    }

    async fn replay(&self, request: ReplayRequest) -> Result<Replay, NotificationsError> {
        if self.fail {
            return Err(NotificationsError::Unavailable);
        }
        if !request.cursor.is_origin() {
            return Ok(Replay::Unknown);
        }
        Ok(Replay::Page(ReplayPage {
            events: vec![ReplayedEvent {
                wire_id: Sequence::new(3).unwrap(),
                id: Uuid::from_u128(1),
                event_type: event_type("order.created"),
                occurred_at: "2026-12-05T10:00:00.000Z".to_owned(),
                parameters: "{}".to_owned(),
                project: None,
                cursor: CatchUpCursor::at(&epoch(), 3).unwrap(),
            }],
            more: false,
            retention_gap: false,
            epoch: epoch(),
        }))
    }
}

#[test]
fn the_port_is_used_as_a_trait_object() {
    let store: Arc<dyn OwnerNotifications> = Arc::new(OneNotification { fail: false });

    assert!(store.keeps(&event_type("order.created")));
    assert!(!store.keeps(&event_type("order.shipped")));
    assert_eq!(block_on(store.processed_up_to()), Ok(Some(Cursor::new(5))));
    let Ok(Replay::Page(page)) = block_on(store.replay(request())) else {
        panic!("the origin has a page");
    };
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].wire_id.value(), 3);
    assert_eq!(page.events[0].cursor.as_str(), "n1.0123456789abcdef.3");
    assert!(!page.more && !page.retention_gap);
    assert_eq!(page.epoch, epoch());
}

#[test]
fn an_unknown_cursor_is_a_replay_of_its_own() {
    let store = OneNotification { fail: false };
    let mut asked = request();
    asked.cursor = CatchUpCursor::at(&epoch(), 3).unwrap();

    assert_eq!(block_on(store.replay(asked)), Ok(Replay::Unknown));
}

#[test]
fn a_store_that_cannot_be_read_fails_with_a_fixed_text() {
    let store = OneNotification { fail: true };

    assert_eq!(
        block_on(store.processed_up_to()),
        Err(NotificationsError::Unavailable)
    );
    assert_eq!(
        block_on(store.replay(request())),
        Err(NotificationsError::Unavailable)
    );
    assert_eq!(
        NotificationsError::Unavailable.to_string(),
        "The notification catch-up store is unavailable."
    );
}

#[test]
fn a_replay_page_holds_at_most_one_hundred_events() {
    assert_eq!(ReplayRequest::MAX_LIMIT, 100);
}
