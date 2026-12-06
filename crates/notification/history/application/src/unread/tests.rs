use std::sync::Arc;
use std::time::Duration;

use history_domain::{
    Notification, NotificationId, OccurredAt, OwnerId, Parameters, PublishOutcome, TypeCode,
};
use test_support::history::{
    CallLog, FakeNotificationRepository, HistoryMetricCall, RecordingHistoryMetrics,
    RecordingUnreadPublisher, ScriptedWarningBound,
};
use test_support::log::LogRecorder;

use super::UnreadNotifier;

struct Fixture {
    repository: FakeNotificationRepository,
    publisher: RecordingUnreadPublisher,
    metrics: RecordingHistoryMetrics,
    warnings: ScriptedWarningBound,
    notifier: UnreadNotifier,
}

fn fixture() -> Fixture {
    fixture_with(ScriptedWarningBound::admitting())
}

fn fixture_with(warnings: ScriptedWarningBound) -> Fixture {
    let repository = FakeNotificationRepository::new();
    let publisher = RecordingUnreadPublisher::new();
    let metrics = RecordingHistoryMetrics::new();
    let notifier = UnreadNotifier::new(
        Arc::new(repository.clone()),
        Arc::new(publisher.clone()),
        Arc::new(metrics.clone()),
        Arc::new(warnings.clone()),
    );
    Fixture {
        repository,
        publisher,
        metrics,
        warnings,
        notifier,
    }
}

fn owner() -> OwnerId {
    OwnerId::new("secret-owner".to_owned()).unwrap()
}

fn unread(id: u128) -> Notification {
    Notification {
        id: NotificationId::parse(&format!("00000000-0000-0000-0000-{id:012}")).unwrap(),
        owner: owner(),
        type_code: TypeCode::new("order.paid".to_owned()).unwrap(),
        occurred_at: OccurredAt::parse("2026-11-14T10:00:00Z".to_owned()).unwrap(),
        parameters: Parameters::default(),
        read: false,
        event_id: None,
        project_id: None,
    }
}

async fn notify(fixture: &Fixture) {
    tokio::time::timeout(Duration::from_secs(5), fixture.notifier.notify(&owner()))
        .await
        .unwrap();
}

#[tokio::test]
async fn publishes_the_current_count_and_counts_the_publication() {
    let fixture = fixture();
    fixture.repository.seed(unread(1));
    fixture.repository.seed(unread(2));
    let (logs, _guard) = LogRecorder::install();

    notify(&fixture).await;

    assert_eq!(
        fixture.publisher.published(),
        [("secret-owner".to_owned(), 2)]
    );
    assert_eq!(
        fixture.metrics.calls(),
        [HistoryMetricCall::UnreadPublished(
            PublishOutcome::Published
        )]
    );
    assert_eq!(logs.lines(), []);
}

#[tokio::test]
async fn a_failed_publication_is_logged_without_the_owner_and_counted() {
    let fixture = fixture();
    fixture.publisher.set_failing(true);
    let (logs, _guard) = LogRecorder::install();

    notify(&fixture).await;

    assert_eq!(
        fixture.metrics.calls(),
        [HistoryMetricCall::UnreadPublished(PublishOutcome::Failed)]
    );
    let lines = logs.lines();
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].level, tracing::Level::WARN);
    assert_eq!(lines[0].message, "unread count not published");
    assert_eq!(
        lines[0].field("error"),
        Some("The unread count could not be published to Kafka.")
    );
    assert_eq!(lines[0].field("operation"), Some("unread publish"));
    assert_eq!(lines[0].field("reason"), Some("unavailable"));
    assert_eq!(lines[0].field("suppressed"), Some("0"));
    assert_eq!(
        fixture.warnings.asked(),
        [("unread publish".to_owned(), "unavailable".to_owned())]
    );
    assert!(!format!("{lines:?}").contains("secret-owner"));
}

#[tokio::test]
async fn a_publication_failure_that_the_bound_leaves_out_is_counted_but_not_logged() {
    let fixture = fixture_with(ScriptedWarningBound::with_answers([None]));
    fixture.publisher.set_failing(true);
    let (logs, _guard) = LogRecorder::install();

    notify(&fixture).await;

    assert_eq!(logs.lines(), []);
    assert_eq!(
        fixture.metrics.calls(),
        [HistoryMetricCall::UnreadPublished(PublishOutcome::Failed)]
    );
}

#[tokio::test]
async fn the_line_after_the_interval_carries_the_number_of_the_failures_left_out() {
    let fixture = fixture_with(ScriptedWarningBound::with_answers([Some(199)]));
    fixture.publisher.set_failing(true);
    let (logs, _guard) = LogRecorder::install();

    notify(&fixture).await;

    let lines = logs.lines();
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].field("suppressed"), Some("199"));
}

#[tokio::test]
async fn an_unreadable_count_publishes_nothing_is_logged_and_counted() {
    let fixture = fixture();
    fixture.repository.set_unavailable(true);
    let (logs, _guard) = LogRecorder::install();

    notify(&fixture).await;

    assert_eq!(fixture.publisher.published(), []);
    assert_eq!(
        fixture.metrics.calls(),
        [HistoryMetricCall::UnreadPublished(PublishOutcome::Failed)]
    );
    let lines = logs.lines();
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].level, tracing::Level::WARN);
    assert_eq!(lines[0].message, "unread count not read");
    assert_eq!(lines[0].field("operation"), Some("unread read"));
    assert_eq!(lines[0].field("reason"), Some("unavailable"));
    assert_eq!(
        lines[0].field("error"),
        Some("The unread count could not be read from the notification history.")
    );
    assert!(!format!("{lines:?}").contains("secret-owner"));
}

#[tokio::test]
async fn reads_the_count_before_it_publishes() {
    let log = CallLog::new();
    let repository = FakeNotificationRepository::new().with_log(log.clone());
    let publisher = RecordingUnreadPublisher::new().with_log(log.clone());
    let notifier = UnreadNotifier::new(
        Arc::new(repository),
        Arc::new(publisher),
        Arc::new(RecordingHistoryMetrics::new()),
        Arc::new(ScriptedWarningBound::admitting()),
    );

    tokio::time::timeout(Duration::from_secs(5), notifier.notify(&owner()))
        .await
        .unwrap();

    assert_eq!(log.entries(), ["unread_count", "publish"]);
}

#[tokio::test]
async fn a_read_failure_that_the_bound_leaves_out_is_not_logged() {
    let fixture = fixture_with(ScriptedWarningBound::with_answers([None]));
    fixture.repository.set_unavailable(true);
    let (logs, _guard) = LogRecorder::install();

    notify(&fixture).await;

    assert_eq!(logs.lines(), []);
    assert_eq!(
        fixture.warnings.asked(),
        [("unread read".to_owned(), "unavailable".to_owned())]
    );
}

#[test]
fn every_error_of_a_port_has_its_own_reason_word() {
    use history_domain::{HistoryError, InvalidValue};

    assert_eq!(super::reason(HistoryError::Unavailable), "unavailable");
    assert_eq!(super::reason(HistoryError::NotFound), "not found");
    assert_eq!(
        super::reason(HistoryError::InvalidInput(InvalidValue::PageSize)),
        "invalid input"
    );
    assert_eq!(super::reason(HistoryError::CursorUnknown), "cursor unknown");
}
