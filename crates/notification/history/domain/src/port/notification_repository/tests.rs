use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;

use super::{NotificationRepository, StoreOutcome};
use crate::error::HistoryError;
use crate::notification::{Notification, StoredNotification};
use crate::value_object::history_cursor::HistoryCursor;
use crate::value_object::notification_id::NotificationId;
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

/// A repository that answers a fixed value to each call, enough to prove that the trait is used as
/// a trait object.
#[derive(Debug)]
struct Fixed;

#[async_trait]
impl NotificationRepository for Fixed {
    async fn store(
        &self,
        batch: &[Notification],
        _not_before: SystemTime,
    ) -> Result<Vec<StoreOutcome>, HistoryError> {
        Ok(vec![StoreOutcome::Stored; batch.len()])
    }

    async fn list(
        &self,
        _owner: &OwnerId,
        _before: Option<HistoryCursor>,
        _limit: u32,
    ) -> Result<Vec<StoredNotification>, HistoryError> {
        Ok(Vec::new())
    }

    async fn unread_count(&self, _owner: &OwnerId) -> Result<UnreadCount, HistoryError> {
        Ok(UnreadCount::new(3))
    }

    async fn mark_read(&self, _owner: &OwnerId, _id: NotificationId) -> Result<u64, HistoryError> {
        Ok(1)
    }

    async fn mark_all_read(&self, _owner: &OwnerId) -> Result<(), HistoryError> {
        Ok(())
    }

    async fn delete(&self, _owner: &OwnerId, _id: NotificationId) -> Result<u64, HistoryError> {
        Err(HistoryError::Unavailable)
    }

    async fn delete_expired(&self, _before: SystemTime, limit: u32) -> Result<u64, HistoryError> {
        Ok(u64::from(limit))
    }
}

#[test]
fn the_repository_is_used_as_a_shared_trait_object() {
    let repository: Arc<dyn NotificationRepository> = Arc::new(Fixed);
    let owner = OwnerId::new("u1".to_owned()).unwrap();
    let id = NotificationId::new(uuid::Uuid::from_u128(1));

    assert_eq!(block_on(repository.store(&[], UNIX_EPOCH)), Ok(Vec::new()));
    assert_eq!(block_on(repository.list(&owner, None, 5)), Ok(Vec::new()));
    assert_eq!(
        block_on(repository.unread_count(&owner)),
        Ok(UnreadCount::new(3))
    );
    assert_eq!(block_on(repository.mark_read(&owner, id)), Ok(1));
    assert_eq!(block_on(repository.mark_all_read(&owner)), Ok(()));
    assert_eq!(
        block_on(repository.delete(&owner, id)),
        Err(HistoryError::Unavailable)
    );
    assert_eq!(block_on(repository.delete_expired(UNIX_EPOCH, 9)), Ok(9));
}

#[test]
fn the_three_outcomes_differ() {
    assert_ne!(StoreOutcome::Stored, StoreOutcome::Duplicate);
    assert_ne!(StoreOutcome::Duplicate, StoreOutcome::Expired);
    assert_ne!(StoreOutcome::Stored, StoreOutcome::Expired);
}
