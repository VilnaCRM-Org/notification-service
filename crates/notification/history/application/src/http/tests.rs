use std::sync::Arc;

use axum::Router;
use history_domain::{
    HistoryError, HistoryMetrics, HistoryState, HistoryStatus, NotificationRepository, OwnerId,
};
use test_support::history::{
    FakeNotificationRepository, RecordingHistoryMetrics, RecordingUnreadPublisher,
    ScriptedWarningBound, StaticHistoryStatus,
};

use super::{HistoryApi, HistoryOperations, router};
use crate::error::HistoryFailure;
use crate::unread::UnreadNotifier;

/// The status of a history that is ready.
pub(crate) const READY: HistoryStatus = HistoryStatus {
    state: HistoryState::Ready,
    database_reachable: true,
    consumer_running: true,
};

/// What a test of the routes keeps after it hands the state to the router.
pub(crate) struct Fixture {
    pub(crate) repository: FakeNotificationRepository,
    pub(crate) publisher: RecordingUnreadPublisher,
    pub(crate) metrics: RecordingHistoryMetrics,
    pub(crate) api: HistoryApi,
}

/// A history over the in-memory store, with the status `status`.
pub(crate) fn fixture(status: HistoryStatus) -> Fixture {
    let repository = FakeNotificationRepository::new();
    let publisher = RecordingUnreadPublisher::new();
    let shared: Arc<dyn NotificationRepository> = Arc::new(repository.clone());
    let metrics = RecordingHistoryMetrics::new();
    let shared_metrics: Arc<dyn HistoryMetrics> = Arc::new(metrics.clone());
    let notifier = UnreadNotifier::new(
        Arc::clone(&shared),
        Arc::new(publisher.clone()),
        Arc::clone(&shared_metrics),
        Arc::new(ScriptedWarningBound::admitting()),
    );
    let api = HistoryApi {
        operations: Some(HistoryOperations::new(&shared, &notifier, &shared_metrics)),
        status: Arc::new(StaticHistoryStatus(status)),
    };
    Fixture {
        repository,
        publisher,
        metrics,
        api,
    }
}

/// A history that is disabled: no operations, the status `degraded`.
pub(crate) fn disabled() -> HistoryApi {
    HistoryApi {
        operations: None,
        status: Arc::new(StaticHistoryStatus(HistoryStatus {
            state: HistoryState::Degraded,
            database_reachable: false,
            consumer_running: false,
        })),
    }
}

/// The routes of the history over `api`.
pub(crate) fn app(api: HistoryApi) -> Router {
    let (routes, _document) = router::<HistoryApi>().split_for_parts();
    routes.with_state(api)
}

#[test]
fn a_disabled_history_has_no_operations_and_answers_unavailable() {
    let api = disabled();

    let failure = api.operations().unwrap_err();

    assert_eq!(failure, HistoryFailure(HistoryError::Unavailable));
}

#[test]
fn an_enabled_history_hands_out_its_operations() {
    let fixture = fixture(READY);

    assert!(fixture.api.operations().is_ok());
}

#[tokio::test]
async fn the_operations_share_one_store_and_one_notifier() {
    let fixture = fixture(READY);
    let operations = fixture.api.operations().unwrap();
    let owner = OwnerId::new("u1".to_owned()).unwrap();

    operations.mark_all_read.run(&owner).await.unwrap();

    assert_eq!(fixture.publisher.published(), vec![("u1".to_owned(), 0)]);
    assert_eq!(operations.unread.run(&owner).await.unwrap().value(), 0);
}
