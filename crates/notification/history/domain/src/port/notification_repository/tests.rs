use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;

use super::{
    CatchUpOutcome, CatchUpPage, CatchUpQuery, Digest, Listing, NotificationRepository,
    StoreOutcome,
};
use crate::error::HistoryError;
use crate::notification::Notification;
use crate::value_object::catch_up_start::CatchUpStart;
use crate::value_object::epoch::Epoch;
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
    ) -> Result<Listing, HistoryError> {
        Ok(Listing {
            items: Vec::new(),
            newest: None,
        })
    }

    async fn digest(&self, _owner: &OwnerId) -> Result<Digest, HistoryError> {
        Ok(Digest {
            epoch: Some(Epoch::new(3)),
            high: 4,
            floor: 1,
            revision: 9,
            unread: UnreadCount::new(2),
        })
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

    async fn catch_up(
        &self,
        _owner: &OwnerId,
        query: CatchUpQuery,
    ) -> Result<CatchUpOutcome, HistoryError> {
        Ok(match query.start {
            Some(CatchUpStart::After(_)) => CatchUpOutcome::CursorUnknown,
            _ => CatchUpOutcome::Page(CatchUpPage {
                items: Vec::new(),
                more: false,
                last_key: None,
                retention_gap: false,
                epoch: query.ensure_epoch.then(|| Epoch::new(7)),
            }),
        })
    }
}

fn query(start: Option<CatchUpStart>, ensure_epoch: bool) -> CatchUpQuery {
    CatchUpQuery {
        start,
        since: None,
        limit: 5,
        ensure_epoch,
    }
}

#[test]
fn the_repository_is_used_as_a_shared_trait_object() {
    let repository: Arc<dyn NotificationRepository> = Arc::new(Fixed);
    let owner = OwnerId::new("u1".to_owned()).unwrap();
    let id = NotificationId::new(uuid::Uuid::from_u128(1));

    assert_eq!(block_on(repository.store(&[], UNIX_EPOCH)), Ok(Vec::new()));
    assert_eq!(
        block_on(repository.list(&owner, None, 5)),
        Ok(Listing {
            items: Vec::new(),
            newest: None,
        })
    );
    assert_eq!(
        block_on(repository.digest(&owner)),
        Ok(Digest {
            epoch: Some(Epoch::new(3)),
            high: 4,
            floor: 1,
            revision: 9,
            unread: UnreadCount::new(2),
        })
    );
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
    assert_eq!(
        block_on(repository.catch_up(&owner, query(Some(CatchUpStart::Origin), true))),
        Ok(CatchUpOutcome::Page(CatchUpPage {
            items: Vec::new(),
            more: false,
            last_key: None,
            retention_gap: false,
            epoch: Some(Epoch::new(7)),
        }))
    );
    let cursor = CatchUpStart::parse("n1.0000000000000001.5").unwrap();
    assert_eq!(
        block_on(repository.catch_up(&owner, query(Some(cursor), false))),
        Ok(CatchUpOutcome::CursorUnknown)
    );
    assert_eq!(
        block_on(repository.catch_up(&owner, query(None, false))),
        Ok(CatchUpOutcome::Page(CatchUpPage {
            items: Vec::new(),
            more: false,
            last_key: None,
            retention_gap: false,
            epoch: None,
        }))
    );
}

#[test]
fn the_four_outcomes_differ() {
    let outcomes = [
        StoreOutcome::Stored,
        StoreOutcome::Duplicate,
        StoreOutcome::Expired,
        StoreOutcome::OverCap,
    ];
    for (index, outcome) in outcomes.iter().enumerate() {
        for other in &outcomes[index + 1..] {
            assert_ne!(outcome, other);
        }
    }
}
