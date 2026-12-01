use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use async_trait::async_trait;

use super::UnreadPublisher;
use crate::error::HistoryError;
use crate::value_object::owner_id::OwnerId;
use crate::value_object::unread_count::UnreadCount;

fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let mut context = Context::from_waker(Waker::noop());
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return output;
        }
    }
}

#[derive(Debug)]
struct OnlyZero;

#[async_trait]
impl UnreadPublisher for OnlyZero {
    async fn publish(&self, _owner: &OwnerId, unread: UnreadCount) -> Result<(), HistoryError> {
        if unread == UnreadCount::ZERO {
            Ok(())
        } else {
            Err(HistoryError::Unavailable)
        }
    }
}

#[test]
fn the_publisher_is_used_as_a_shared_trait_object() {
    let publisher: Arc<dyn UnreadPublisher> = Arc::new(OnlyZero);
    let owner = OwnerId::new("u1".to_owned()).unwrap();

    assert_eq!(
        block_on(publisher.publish(&owner, UnreadCount::ZERO)),
        Ok(())
    );
    assert_eq!(
        block_on(publisher.publish(&owner, UnreadCount::new(1))),
        Err(HistoryError::Unavailable)
    );
}
