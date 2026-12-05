use std::sync::Arc;
use std::time::Duration;

use history_domain::{
    HistoryCursor, HistoryError, Notification, NotificationId, NotificationRepository, OccurredAt,
    OwnerId, PageSize, Parameters, PublishOutcome, TypeCode, UnreadCount,
};
use test_support::history::{
    CallLog, FakeNotificationRepository, HistoryMetricCall, RecordingHistoryMetrics,
    RecordingUnreadPublisher, ScriptedWarningBound,
};
use test_support::log::LogRecorder;

use super::{
    DeleteNotification, ListNotifications, MarkAllRead, MarkRead, NextCursor, NotificationPage,
    UnreadCountQuery,
};
use crate::unread::UnreadNotifier;

struct Fixture {
    repository: FakeNotificationRepository,
    publisher: RecordingUnreadPublisher,
    metrics: RecordingHistoryMetrics,
    log: CallLog,
    notifier: UnreadNotifier,
}

fn fixture() -> Fixture {
    let log = CallLog::new();
    let repository = FakeNotificationRepository::new().with_log(log.clone());
    let publisher = RecordingUnreadPublisher::new().with_log(log.clone());
    let metrics = RecordingHistoryMetrics::new();
    let notifier = UnreadNotifier::new(
        Arc::new(repository.clone()),
        Arc::new(publisher.clone()),
        Arc::new(metrics.clone()),
        Arc::new(ScriptedWarningBound::admitting()),
    );
    Fixture {
        repository,
        publisher,
        metrics,
        log,
        notifier,
    }
}

fn list_of(fixture: &Fixture) -> ListNotifications {
    ListNotifications::new(
        Arc::new(fixture.repository.clone()),
        Arc::new(fixture.metrics.clone()),
    )
}

fn owner(name: &str) -> OwnerId {
    OwnerId::new(name.to_owned()).unwrap()
}

fn id(number: u32) -> NotificationId {
    NotificationId::parse(&format!("00000000-0000-0000-0000-{number:012}")).unwrap()
}

fn notification(owner_name: &str, number: u32) -> Notification {
    Notification {
        id: id(number),
        owner: owner(owner_name),
        type_code: TypeCode::new("order.paid".to_owned()).unwrap(),
        occurred_at: OccurredAt::parse("2026-11-14T10:00:00Z".to_owned()).unwrap(),
        parameters: Parameters::default(),
        read: false,
        event_id: None,
        project_id: None,
    }
}

fn seed(fixture: &Fixture, owner_name: &str, numbers: impl IntoIterator<Item = u32>) {
    for number in numbers {
        fixture.repository.seed(notification(owner_name, number));
    }
}

fn size(value: u32) -> PageSize {
    PageSize::new(value).unwrap()
}

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), future)
        .await
        .unwrap()
}

fn ids(page: &NotificationPage) -> Vec<NotificationId> {
    page.items.iter().map(|item| item.notification.id).collect()
}

#[tokio::test]
async fn an_empty_history_is_an_empty_page_without_a_next_cursor() {
    let fixture = fixture();
    let list = list_of(&fixture);

    let page = within(list.run(&owner("u1"), None, size(30)))
        .await
        .unwrap();

    assert_eq!(
        page,
        NotificationPage {
            items: Vec::new(),
            next_cursor: None,
            resume_cursor: None,
            retention_gap: false,
        }
    );
}

#[tokio::test]
async fn a_page_is_newest_first_and_the_next_cursor_is_the_score_of_its_last_item() {
    let fixture = fixture();
    seed(&fixture, "u1", 1..=5);
    seed(&fixture, "u2", 6..=7);
    let list = list_of(&fixture);

    let page = within(list.run(&owner("u1"), None, size(2))).await.unwrap();

    assert_eq!(ids(&page), [id(5), id(4)]);
    // 2026-11-14T10:00:00Z in milliseconds times 2048, plus the tie-break of the fourth seed.
    assert_eq!(
        page.next_cursor,
        HistoryCursor::new(3_675_444_019_200_003)
            .ok()
            .map(NextCursor::Score)
    );
}

#[tokio::test]
async fn the_pages_together_hold_every_notification_exactly_once() {
    let fixture = fixture();
    seed(&fixture, "u1", 1..=5);
    let list = list_of(&fixture);
    let mut seen = Vec::new();
    let mut cursor = None;

    loop {
        let page = within(list.run(&owner("u1"), cursor, size(2)))
            .await
            .unwrap();
        seen.extend(ids(&page));
        cursor = match page.next_cursor {
            Some(NextCursor::Score(next)) => Some(next),
            Some(NextCursor::Arrival(_)) | None => break,
        };
    }

    assert_eq!(seen, [id(5), id(4), id(3), id(2), id(1)]);
}

#[tokio::test]
async fn a_page_that_holds_exactly_the_limit_is_the_last_page() {
    let fixture = fixture();
    seed(&fixture, "u1", 1..=2);
    let list = list_of(&fixture);

    let page = within(list.run(&owner("u1"), None, size(2))).await.unwrap();

    assert_eq!(page.items.len(), 2);
    assert_eq!(page.next_cursor, None);
}

#[tokio::test]
async fn one_more_than_the_limit_opens_a_next_page() {
    let fixture = fixture();
    seed(&fixture, "u1", 1..=3);
    let list = list_of(&fixture);

    let page = within(list.run(&owner("u1"), None, size(2))).await.unwrap();

    assert_eq!(page.items.len(), 2);
    assert!(page.next_cursor.is_some());
}

#[tokio::test]
async fn a_page_asks_the_store_for_one_more_than_the_limit() {
    // 101 rows, a limit of 100: the surplus row is the sign of a next page.
    let fixture = fixture();
    seed(&fixture, "u1", 1..=101);
    let list = list_of(&fixture);

    let page = within(list.run(&owner("u1"), None, size(100)))
        .await
        .unwrap();

    assert_eq!(page.items.len(), 100);
    assert_eq!(
        page.next_cursor,
        HistoryCursor::new(3_675_444_019_200_001)
            .ok()
            .map(NextCursor::Score)
    );
}

#[tokio::test]
async fn deleted_notifications_are_not_listed() {
    let fixture = fixture();
    seed(&fixture, "u1", 1..=2);
    let delete = DeleteNotification::new(
        Arc::new(fixture.repository.clone()),
        fixture.notifier.clone(),
    );
    within(delete.run(&owner("u1"), id(2))).await.unwrap();
    let list = list_of(&fixture);

    let page = within(list.run(&owner("u1"), None, size(30)))
        .await
        .unwrap();

    assert_eq!(ids(&page), [id(1)]);
}

#[tokio::test]
async fn an_unavailable_store_fails_every_operation() {
    let fixture = fixture();
    seed(&fixture, "u1", 1..=1);
    fixture.repository.set_unavailable(true);
    let repository: Arc<dyn NotificationRepository> = Arc::new(fixture.repository.clone());
    let u1 = owner("u1");

    assert_eq!(
        within(
            ListNotifications::new(
                Arc::clone(&repository),
                Arc::new(RecordingHistoryMetrics::new())
            )
            .run(&u1, None, size(5))
        )
        .await,
        Err(HistoryError::Unavailable)
    );
    assert_eq!(
        within(UnreadCountQuery::new(Arc::clone(&repository)).run(&u1)).await,
        Err(HistoryError::Unavailable)
    );
    assert_eq!(
        within(MarkRead::new(Arc::clone(&repository), fixture.notifier.clone()).run(&u1, id(1)))
            .await,
        Err(HistoryError::Unavailable)
    );
    assert_eq!(
        within(MarkAllRead::new(Arc::clone(&repository), fixture.notifier.clone()).run(&u1)).await,
        Err(HistoryError::Unavailable)
    );
    assert_eq!(
        within(DeleteNotification::new(repository, fixture.notifier.clone()).run(&u1, id(1))).await,
        Err(HistoryError::Unavailable)
    );
    assert_eq!(fixture.publisher.published(), []);
    assert_eq!(fixture.metrics.calls(), []);
}

#[tokio::test]
async fn the_unread_count_is_the_exact_count_of_the_owner() {
    let fixture = fixture();
    seed(&fixture, "u1", 1..=3);
    seed(&fixture, "u2", 4..=4);
    let query = UnreadCountQuery::new(Arc::new(fixture.repository.clone()));

    assert_eq!(
        within(query.run(&owner("u1"))).await,
        Ok(UnreadCount::new(3))
    );
    assert_eq!(
        within(query.run(&owner("u2"))).await,
        Ok(UnreadCount::new(1))
    );
    assert_eq!(within(query.run(&owner("u3"))).await, Ok(UnreadCount::ZERO));
}

#[tokio::test]
async fn marking_one_read_changes_only_it_and_tells_the_owner_the_new_count() {
    let fixture = fixture();
    seed(&fixture, "u1", 1..=3);
    seed(&fixture, "u2", 4..=4);
    let mark = MarkRead::new(
        Arc::new(fixture.repository.clone()),
        fixture.notifier.clone(),
    );

    within(mark.run(&owner("u1"), id(2))).await.unwrap();

    let read: Vec<bool> = fixture
        .repository
        .notifications()
        .iter()
        .map(|item| item.read)
        .collect();
    assert_eq!(read, [false, true, false, false]);
    assert_eq!(fixture.publisher.published(), [("u1".to_owned(), 2)]);
    assert_eq!(
        fixture.log.entries(),
        ["mark_read", "unread_count", "publish"]
    );
}

#[tokio::test]
async fn marking_a_read_notification_read_again_succeeds() {
    let fixture = fixture();
    seed(&fixture, "u1", 1..=1);
    let mark = MarkRead::new(
        Arc::new(fixture.repository.clone()),
        fixture.notifier.clone(),
    );

    within(mark.run(&owner("u1"), id(1))).await.unwrap();
    let again = within(mark.run(&owner("u1"), id(1))).await;

    assert_eq!(again, Ok(()));
    assert_eq!(
        fixture.publisher.published(),
        [("u1".to_owned(), 0), ("u1".to_owned(), 0)]
    );
}

#[tokio::test]
async fn an_unknown_a_foreign_and_a_deleted_id_are_the_same_not_found_and_publish_nothing() {
    let fixture = fixture();
    seed(&fixture, "u1", 1..=2);
    let repository: Arc<dyn NotificationRepository> = Arc::new(fixture.repository.clone());
    let delete = DeleteNotification::new(Arc::clone(&repository), fixture.notifier.clone());
    within(delete.run(&owner("u1"), id(2))).await.unwrap();
    let before = fixture.publisher.published();
    let mark = MarkRead::new(repository, fixture.notifier.clone());

    for (who, number) in [("u1", 99), ("u2", 1), ("u1", 2)] {
        assert_eq!(
            within(mark.run(&owner(who), id(number))).await,
            Err(HistoryError::NotFound)
        );
        assert_eq!(
            within(delete.run(&owner(who), id(number))).await,
            Err(HistoryError::NotFound)
        );
    }

    assert_eq!(fixture.publisher.published(), before);
    assert_eq!(fixture.repository.notifications().len(), 1);
}

#[tokio::test]
async fn marking_all_read_changes_only_the_owners_rows_and_tells_them_zero() {
    let fixture = fixture();
    seed(&fixture, "u1", 1..=3);
    seed(&fixture, "u2", 4..=4);
    let mark_all = MarkAllRead::new(
        Arc::new(fixture.repository.clone()),
        fixture.notifier.clone(),
    );

    within(mark_all.run(&owner("u1"))).await.unwrap();

    let read: Vec<bool> = fixture
        .repository
        .notifications()
        .iter()
        .map(|item| item.read)
        .collect();
    assert_eq!(read, [true, true, true, false]);
    assert_eq!(fixture.publisher.published(), [("u1".to_owned(), 0)]);
    assert_eq!(
        fixture.log.entries(),
        ["mark_all_read", "unread_count", "publish"]
    );
}

#[tokio::test]
async fn deleting_one_removes_only_it_and_tells_the_owner_the_new_count() {
    let fixture = fixture();
    seed(&fixture, "u1", 1..=3);
    let delete = DeleteNotification::new(
        Arc::new(fixture.repository.clone()),
        fixture.notifier.clone(),
    );

    within(delete.run(&owner("u1"), id(1))).await.unwrap();

    assert_eq!(fixture.repository.notifications().len(), 2);
    assert_eq!(fixture.publisher.published(), [("u1".to_owned(), 2)]);
    assert_eq!(fixture.log.entries(), ["delete", "unread_count", "publish"]);
}

#[tokio::test]
async fn a_failed_publication_is_logged_counted_and_never_changes_the_result() {
    let fixture = fixture();
    seed(&fixture, "u1", 1..=2);
    fixture.publisher.set_failing(true);
    let repository: Arc<dyn NotificationRepository> = Arc::new(fixture.repository.clone());
    let (logs, _guard) = LogRecorder::install();

    let marked = within(
        MarkRead::new(Arc::clone(&repository), fixture.notifier.clone()).run(&owner("u1"), id(1)),
    )
    .await;
    let all = within(
        MarkAllRead::new(Arc::clone(&repository), fixture.notifier.clone()).run(&owner("u1")),
    )
    .await;
    let deleted = within(
        DeleteNotification::new(repository, fixture.notifier.clone()).run(&owner("u1"), id(2)),
    )
    .await;

    assert_eq!((marked, all, deleted), (Ok(()), Ok(()), Ok(())));
    assert_eq!(
        fixture
            .metrics
            .count(HistoryMetricCall::UnreadPublished(PublishOutcome::Failed)),
        3
    );
    let lines = logs.lines();
    assert_eq!(lines.len(), 3);
    assert!(
        lines
            .iter()
            .all(|line| line.message == "unread count not published")
    );
    assert!(!format!("{lines:?}").contains("u1"));
}

#[tokio::test]
async fn a_walk_of_100_notifications_with_a_limit_of_30_lists_each_once_newest_first() {
    let fixture = fixture();
    seed(&fixture, "u1", 1..=100);
    let list = list_of(&fixture);
    let mut seen = Vec::new();
    let mut sizes = Vec::new();
    let mut cursor = None;

    loop {
        let page = within(list.run(&owner("u1"), cursor, size(30)))
            .await
            .unwrap();
        sizes.push(page.items.len());
        seen.extend(ids(&page));
        cursor = match page.next_cursor {
            Some(NextCursor::Score(next)) => Some(next),
            Some(NextCursor::Arrival(_)) | None => break,
        };
    }

    assert_eq!(sizes, [30, 30, 30, 10]);
    assert_eq!(seen, (1..=100).rev().map(id).collect::<Vec<_>>());
}
