use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use history_domain::NotificationRepository as _;
use history_domain::{HistoryError, MAX_SYNC_KEY, PublishOutcome, SkipReason, SourceRecord};
use rstest::rstest;
use test_support::clock::FixedClock;
use test_support::history::{
    CallLog, FakeNotificationRepository, HistoryMetricCall, RecordingHistoryMetrics,
    RecordingUnreadPublisher, ScriptedWarningBound,
};

use super::{StoreNotifications, StorePorts, StoreReport, StoreSettings};
use crate::settings::HistoryTtl;
use crate::types::HistoryTypes;
use crate::unread::UnreadNotifier;

fn at(seconds: u64) -> std::time::SystemTime {
    UNIX_EPOCH
        .checked_add(Duration::from_secs(seconds))
        .unwrap()
}

/// 2026-11-14T12:00:00Z.
const NOW_SECONDS: u64 = 1_794_657_600;
const MAX_BYTES: usize = 4096;

struct Fixture {
    repository: FakeNotificationRepository,
    publisher: RecordingUnreadPublisher,
    metrics: RecordingHistoryMetrics,
    log: CallLog,
    use_case: StoreNotifications,
}

fn fixture_with(types: &str, max_record_bytes: usize) -> Fixture {
    fixture_on(FakeNotificationRepository::new(), types, max_record_bytes)
}

fn fixture_on(
    repository: FakeNotificationRepository,
    types: &str,
    max_record_bytes: usize,
) -> Fixture {
    fixture_at(repository, types, max_record_bytes, NOW_SECONDS)
}

fn fixture_at(
    repository: FakeNotificationRepository,
    types: &str,
    max_record_bytes: usize,
    now_seconds: u64,
) -> Fixture {
    let log = CallLog::new();
    let repository = repository.with_log(log.clone());
    let publisher = RecordingUnreadPublisher::new().with_log(log.clone());
    let metrics = RecordingHistoryMetrics::new();
    let notifier = UnreadNotifier::new(
        Arc::new(repository.clone()),
        Arc::new(publisher.clone()),
        Arc::new(metrics.clone()),
        Arc::new(ScriptedWarningBound::admitting()),
    );
    let use_case = StoreNotifications::new(
        StorePorts {
            repository: Arc::new(repository.clone()),
            notifier,
            metrics: Arc::new(metrics.clone()),
            clock: Arc::new(FixedClock::at(at(now_seconds))),
        },
        HistoryTypes::parse(types).unwrap(),
        StoreSettings {
            max_record_bytes,
            ttl: HistoryTtl::new(Duration::from_hours(48)).unwrap(),
            store_timeout: Duration::from_secs(7),
        },
    );
    Fixture {
        repository,
        publisher,
        metrics,
        log,
        use_case,
    }
}

fn fixture() -> Fixture {
    fixture_with(
        "order.paid:amount+orderNumber+paid+note,user.registered",
        MAX_BYTES,
    )
}

fn record(value: &str) -> SourceRecord {
    SourceRecord {
        value: Some(value.as_bytes().to_vec()),
        offset: 0,
    }
}

fn at_offset(mut record: SourceRecord, offset: u64) -> SourceRecord {
    record.offset = offset;
    record
}

fn id(number: u32) -> String {
    format!("00000000-0000-0000-0000-{number:012}")
}

fn event(number: u32, event_type: &str, at: &str, user: Option<&str>, data: &str) -> SourceRecord {
    let user = user.map_or_else(String::new, |user| format!(r#","userId":"{user}""#));
    record(&format!(
        r#"{{"id":"{}","type":"{event_type}","occurredAt":"{at}","data":{data}{user}}}"#,
        id(number)
    ))
}

fn paid(number: u32, user: &str) -> SourceRecord {
    event(
        number,
        "order.paid",
        "2026-11-14T10:00:00Z",
        Some(user),
        r#"{"amount":12.5}"#,
    )
}

async fn handle(fixture: &Fixture, records: &[SourceRecord]) -> Result<StoreReport, HistoryError> {
    tokio::time::timeout(Duration::from_secs(5), fixture.use_case.handle(records))
        .await
        .unwrap()
}

#[tokio::test]
async fn a_valid_scoped_record_of_a_stored_type_becomes_a_notification() {
    let fixture = fixture();

    let report = handle(&fixture, &[paid(1, "u1")]).await.unwrap();

    assert_eq!(
        report,
        StoreReport {
            stored: 1,
            skipped: 0
        }
    );
    let stored = fixture.repository.notifications();
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].id.to_string(), id(1));
    assert_eq!(stored[0].owner.as_str(), "u1");
    assert_eq!(stored[0].type_code.as_str(), "order.paid");
    assert_eq!(stored[0].occurred_at.as_str(), "2026-11-14T10:00:00Z");
    assert_eq!(stored[0].parameters.to_json(), r#"{"amount":12.5}"#);
    assert!(!stored[0].read);
    assert_eq!(fixture.metrics.count(HistoryMetricCall::Stored(1)), 1);
}

fn with_project(number: u32, project: &str) -> SourceRecord {
    record(&format!(
        r#"{{"id":"{}","type":"order.paid","occurredAt":"2026-11-14T10:00:00Z","userId":"u1","projectId":{project},"data":{{}}}}"#,
        id(number)
    ))
}

#[tokio::test]
async fn the_notification_carries_the_kafka_id_of_its_record_and_the_project_of_its_envelope() {
    let fixture = fixture();

    handle(
        &fixture,
        &[
            at_offset(with_project(1, r#""p-1""#), 41),
            at_offset(paid(2, "u1"), 0),
        ],
    )
    .await
    .unwrap();

    let stored = fixture.repository.notifications();
    assert_eq!(stored.len(), 2);
    assert_eq!(stored[0].event_id, Some(42));
    assert_eq!(
        stored[0]
            .project_id
            .as_ref()
            .map(history_domain::OwnerId::as_str),
        Some("p-1")
    );
    assert_eq!(stored[1].event_id, Some(1));
    assert_eq!(stored[1].project_id, None);
}

#[tokio::test]
async fn a_record_with_an_invalid_project_is_skipped_as_invalid() {
    let fixture = fixture();

    let report = handle(
        &fixture,
        &[with_project(1, r#""a b""#), with_project(2, "7")],
    )
    .await
    .unwrap();

    assert_eq!(
        report,
        StoreReport {
            stored: 0,
            skipped: 2
        }
    );
    assert_eq!(fixture.repository.row_count(), 0);
    assert_eq!(
        fixture
            .metrics
            .count(HistoryMetricCall::Skipped(SkipReason::Invalid)),
        2
    );
}

#[tokio::test]
async fn an_offset_that_no_cursor_can_carry_gives_no_kafka_id() {
    let fixture = fixture();
    let last = MAX_SYNC_KEY - 1;

    handle(
        &fixture,
        &[
            at_offset(paid(1, "u1"), last),
            at_offset(paid(2, "u1"), last + 1),
            at_offset(paid(3, "u1"), u64::MAX),
        ],
    )
    .await
    .unwrap();

    let ids: Vec<Option<u64>> = fixture
        .repository
        .notifications()
        .iter()
        .map(|notification| notification.event_id)
        .collect();
    assert_eq!(ids, [Some(MAX_SYNC_KEY), None, None]);
}

#[tokio::test]
async fn a_replayed_record_keeps_the_values_of_the_first_store() {
    let fixture = fixture();
    handle(&fixture, &[at_offset(with_project(1, r#""p-1""#), 10)])
        .await
        .unwrap();

    let report = handle(&fixture, &[at_offset(with_project(1, r#""p-2""#), 99)])
        .await
        .unwrap();

    assert_eq!(report.stored, 0);
    let stored = fixture.repository.notifications();
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].event_id, Some(11));
    assert_eq!(
        stored[0]
            .project_id
            .as_ref()
            .map(history_domain::OwnerId::as_str),
        Some("p-1")
    );
}

#[tokio::test]
async fn only_the_allow_listed_scalar_members_become_parameters() {
    let fixture = fixture();
    let long = "x".repeat(257);
    let data = format!(
        r#"{{"amount":3,"orderNumber":"A-1","paid":true,"note":"{long}","password":"hunter2","email":"a@b.c","other":1}}"#
    );

    handle(
        &fixture,
        &[event(
            1,
            "order.paid",
            "2026-11-14T10:00:00Z",
            Some("u1"),
            &data,
        )],
    )
    .await
    .unwrap();

    let stored = fixture.repository.notifications();
    assert_eq!(
        stored[0].parameters.to_json(),
        r#"{"amount":3,"orderNumber":"A-1","paid":true}"#
    );
}

#[rstest]
#[case::null(r#"{"amount":null}"#)]
#[case::array(r#"{"amount":[1]}"#)]
#[case::object(r#"{"amount":{"a":1}}"#)]
#[case::absent("{}")]
#[case::data_is_a_number("7")]
#[case::data_is_an_array("[1]")]
#[case::data_is_null("null")]
#[tokio::test]
async fn a_member_that_is_no_scalar_and_a_data_that_is_no_object_give_no_parameters(
    #[case] data: &str,
) {
    let fixture = fixture();

    let report = handle(
        &fixture,
        &[event(
            1,
            "order.paid",
            "2026-11-14T10:00:00Z",
            Some("u1"),
            data,
        )],
    )
    .await
    .unwrap();

    assert_eq!(report.stored, 1);
    assert_eq!(
        fixture.repository.notifications()[0].parameters.to_json(),
        "{}"
    );
}

#[tokio::test]
async fn a_type_listed_without_members_stores_no_parameter() {
    let fixture = fixture();

    handle(
        &fixture,
        &[event(
            1,
            "user.registered",
            "2026-11-14T10:00:00Z",
            Some("u1"),
            r#"{"name":"Ada"}"#,
        )],
    )
    .await
    .unwrap();

    assert_eq!(
        fixture.repository.notifications()[0].parameters.to_json(),
        "{}"
    );
}

#[tokio::test]
async fn a_type_that_is_not_listed_is_skipped_as_not_stored() {
    let fixture = fixture();

    let report = handle(
        &fixture,
        &[event(
            1,
            "crm.broadcast",
            "2026-11-14T10:00:00Z",
            Some("u1"),
            "{}",
        )],
    )
    .await
    .unwrap();

    assert_eq!(
        report,
        StoreReport {
            stored: 0,
            skipped: 1
        }
    );
    assert_eq!(fixture.repository.row_count(), 0);
    assert_eq!(
        fixture.metrics.calls(),
        [HistoryMetricCall::Skipped(SkipReason::TypeNotStored)]
    );
    assert_eq!(fixture.repository.calls(), 0);
    assert_eq!(fixture.publisher.published(), []);
}

#[tokio::test]
async fn the_unread_count_type_is_never_stored_even_when_it_is_listed() {
    let fixture = fixture_with("notification.unread-count:unread,order.paid", MAX_BYTES);

    let report = handle(
        &fixture,
        &[event(
            1,
            "notification.unread-count",
            "2026-11-14T10:00:00Z",
            Some("u1"),
            r#"{"unread":3}"#,
        )],
    )
    .await
    .unwrap();

    assert_eq!(
        report,
        StoreReport {
            stored: 0,
            skipped: 1
        }
    );
    assert_eq!(
        fixture.metrics.calls(),
        [HistoryMetricCall::Skipped(SkipReason::TypeNotStored)]
    );
}

#[tokio::test]
async fn a_record_that_is_unscoped_invalid_or_too_large_is_skipped_with_its_reason() {
    let fixture = fixture_with("order.paid:amount", 400);
    let big = event(
        4,
        "order.paid",
        "2026-11-14T10:00:00Z",
        Some("u1"),
        &format!(r#"{{"pad":"{}"}}"#, "x".repeat(400)),
    );
    let records = [
        event(1, "order.paid", "2026-11-14T10:00:00Z", None, "{}"),
        record("not json"),
        SourceRecord {
            value: None,
            offset: 0,
        },
        big,
    ];

    let report = handle(&fixture, &records).await.unwrap();

    assert_eq!(
        report,
        StoreReport {
            stored: 0,
            skipped: 4
        }
    );
    assert_eq!(
        fixture.metrics.calls(),
        [
            HistoryMetricCall::Skipped(SkipReason::NotScoped),
            HistoryMetricCall::Skipped(SkipReason::Invalid),
            HistoryMetricCall::Skipped(SkipReason::Invalid),
            HistoryMetricCall::Skipped(SkipReason::TooLarge),
        ]
    );
    assert_eq!(fixture.repository.calls(), 0);
}

#[tokio::test]
async fn parameters_over_4096_bytes_skip_the_record_as_too_large() {
    let types = "order.paid:a+b+c+d+e+f+g+h+i+j+k+l+m+n+o+p+q";
    let fixture = fixture_with(types, 100_000);
    let members: Vec<String> = ('a'..='q')
        .map(|name| format!(r#""{name}":"{}""#, "x".repeat(256)))
        .collect();
    let data = format!("{{{}}}", members.join(","));

    let report = handle(
        &fixture,
        &[event(
            1,
            "order.paid",
            "2026-11-14T10:00:00Z",
            Some("u1"),
            &data,
        )],
    )
    .await
    .unwrap();

    assert_eq!(
        report,
        StoreReport {
            stored: 0,
            skipped: 1
        }
    );
    assert_eq!(
        fixture.metrics.calls(),
        [HistoryMetricCall::Skipped(SkipReason::TooLarge)]
    );
}

#[tokio::test]
async fn an_empty_batch_touches_nothing() {
    let fixture = fixture();

    let report = handle(&fixture, &[]).await.unwrap();

    assert_eq!(report, StoreReport::default());
    assert_eq!(fixture.metrics.calls(), []);
    assert_eq!(fixture.repository.calls(), 0);
}

#[tokio::test]
async fn the_same_record_twice_is_stored_once_and_the_second_is_a_duplicate() {
    let fixture = fixture();

    let first = handle(&fixture, &[paid(1, "u1")]).await.unwrap();
    let second = handle(&fixture, &[paid(1, "u1"), paid(1, "u1")])
        .await
        .unwrap();

    assert_eq!(
        first,
        StoreReport {
            stored: 1,
            skipped: 0
        }
    );
    assert_eq!(
        second,
        StoreReport {
            stored: 0,
            skipped: 2
        }
    );
    assert_eq!(fixture.repository.row_count(), 1);
    assert_eq!(
        fixture
            .metrics
            .count(HistoryMetricCall::Skipped(SkipReason::Duplicate)),
        2
    );
    assert_eq!(fixture.metrics.count(HistoryMetricCall::Stored(1)), 1);
    assert_eq!(fixture.metrics.count(HistoryMetricCall::Stored(0)), 0);
}

#[tokio::test]
async fn the_same_id_for_two_owners_is_two_notifications() {
    let fixture = fixture();

    let report = handle(&fixture, &[paid(1, "u1"), paid(1, "u2")])
        .await
        .unwrap();

    assert_eq!(report.stored, 2);
}

#[tokio::test]
async fn a_record_older_than_the_ttl_is_skipped_as_expired() {
    let fixture = fixture();
    // The period is 2 days before 2026-11-14T12:00:00Z: 2026-11-12T12:00:00Z.
    let old = event(1, "order.paid", "2026-11-12T11:59:59Z", Some("u1"), "{}");
    let edge = event(2, "order.paid", "2026-11-12T12:00:00Z", Some("u1"), "{}");

    let report = handle(&fixture, &[old, edge]).await.unwrap();

    assert_eq!(
        report,
        StoreReport {
            stored: 1,
            skipped: 1
        }
    );
    assert_eq!(
        fixture.repository.last_not_before(),
        Some(at(NOW_SECONDS - 2 * 86_400))
    );
    assert_eq!(
        fixture
            .metrics
            .count(HistoryMetricCall::Skipped(SkipReason::Expired)),
        1
    );
}

#[tokio::test]
async fn a_clock_at_the_edge_of_time_falls_back_to_the_epoch() {
    let epoch_event = event(1, "order.paid", "1970-01-01T00:00:00Z", Some("u1"), "{}");
    let repository = FakeNotificationRepository::new();
    let notifier = UnreadNotifier::new(
        Arc::new(repository.clone()),
        Arc::new(RecordingUnreadPublisher::new()),
        Arc::new(RecordingHistoryMetrics::new()),
        Arc::new(ScriptedWarningBound::admitting()),
    );
    let use_case = StoreNotifications::new(
        StorePorts {
            repository: Arc::new(repository.clone()),
            notifier,
            metrics: Arc::new(RecordingHistoryMetrics::new()),
            clock: Arc::new(FixedClock::at(
                UNIX_EPOCH
                    .checked_sub(Duration::from_secs(u64::try_from(i64::MAX).unwrap()))
                    .unwrap(),
            )),
        },
        HistoryTypes::parse("order.paid").unwrap(),
        StoreSettings {
            max_record_bytes: MAX_BYTES,
            ttl: HistoryTtl::new(Duration::from_hours(24)).unwrap(),
            store_timeout: Duration::from_secs(7),
        },
    );

    tokio::time::timeout(Duration::from_secs(5), use_case.handle(&[epoch_event]))
        .await
        .unwrap()
        .unwrap();

    assert_eq!(repository.last_not_before(), Some(UNIX_EPOCH));
}

#[tokio::test]
async fn each_owner_is_told_once_after_the_store_and_in_the_order_of_the_batch() {
    let fixture = fixture();

    handle(
        &fixture,
        &[
            paid(1, "u2"),
            paid(2, "u1"),
            paid(3, "u2"),
            paid(4, "u1"),
            paid(5, "u2"),
        ],
    )
    .await
    .unwrap();

    assert_eq!(
        fixture.publisher.published(),
        [("u2".to_owned(), 3), ("u1".to_owned(), 2)]
    );
    assert_eq!(
        fixture.log.entries(),
        [
            "store",
            "unread_count",
            "publish",
            "unread_count",
            "publish"
        ]
    );
    assert_eq!(
        fixture.metrics.count(HistoryMetricCall::UnreadPublished(
            PublishOutcome::Published
        )),
        2
    );
}

#[tokio::test]
async fn an_owner_whose_only_records_were_duplicates_is_not_told() {
    let fixture = fixture();
    handle(&fixture, &[paid(1, "u1")]).await.unwrap();

    handle(&fixture, &[paid(1, "u1"), paid(2, "u2")])
        .await
        .unwrap();

    assert_eq!(
        fixture.publisher.published(),
        [("u1".to_owned(), 1), ("u2".to_owned(), 1)]
    );
}

#[tokio::test]
async fn a_store_failure_is_returned_publishes_nothing_and_tells_the_metrics() {
    let fixture = fixture();
    fixture.repository.set_unavailable(true);

    let result = handle(&fixture, &[paid(1, "u1")]).await;

    assert_eq!(result, Err(HistoryError::Unavailable));
    assert_eq!(fixture.publisher.published(), []);
    assert_eq!(fixture.log.entries(), ["store"]);
    assert_eq!(
        fixture.metrics.calls(),
        [HistoryMetricCall::DatabaseUp(false)]
    );
}

#[tokio::test]
async fn a_successful_store_tells_the_metrics_the_database_is_up() {
    let fixture = fixture();

    handle(&fixture, &[paid(1, "u1")]).await.unwrap();

    assert_eq!(
        fixture.metrics.calls().first(),
        Some(&HistoryMetricCall::DatabaseUp(true))
    );
}

#[tokio::test]
async fn a_failed_publication_never_changes_the_result() {
    let fixture = fixture();
    fixture.publisher.set_failing(true);

    let report = handle(&fixture, &[paid(1, "u1")]).await.unwrap();

    assert_eq!(
        report,
        StoreReport {
            stored: 1,
            skipped: 0
        }
    );
    assert_eq!(fixture.repository.row_count(), 1);
    assert_eq!(
        fixture
            .metrics
            .count(HistoryMetricCall::UnreadPublished(PublishOutcome::Failed)),
        1
    );
}

#[tokio::test]
async fn a_batch_mixes_skips_and_new_notifications() {
    let fixture = fixture();
    let records = [
        paid(1, "u1"),
        record("{"),
        event(3, "crm.broadcast", "2026-11-14T10:00:00Z", Some("u1"), "{}"),
        paid(4, "u1"),
    ];

    let report = handle(&fixture, &records).await.unwrap();

    assert_eq!(
        report,
        StoreReport {
            stored: 2,
            skipped: 2
        }
    );
    assert_eq!(
        fixture
            .repository
            .notifications()
            .iter()
            .map(|n| n.id.to_string())
            .collect::<Vec<_>>(),
        [id(1), id(4)]
    );
}

#[rstest]
#[case::nul(r#"{"amount":1,"note":"a\u0000b"}"#)]
#[case::bell(r#"{"note":"\u0007"}"#)]
#[case::escape(r#"{"note":"\u001b[0m"}"#)]
#[case::delete(r#"{"note":"\u007f"}"#)]
#[case::c1_control(r#"{"note":"\u0085"}"#)]
#[tokio::test]
async fn a_text_member_with_a_control_character_skips_the_record_as_invalid(#[case] data: &str) {
    let fixture = fixture();
    let poison = event(1, "order.paid", "2026-11-14T10:00:00Z", Some("u1"), data);

    let report = handle(&fixture, &[poison, paid(2, "u1")]).await.unwrap();

    assert_eq!(
        report,
        StoreReport {
            stored: 1,
            skipped: 1
        }
    );
    assert_eq!(
        fixture.metrics.calls(),
        [
            HistoryMetricCall::Skipped(SkipReason::Invalid),
            HistoryMetricCall::DatabaseUp(true),
            HistoryMetricCall::Stored(1),
            HistoryMetricCall::UnreadPublished(PublishOutcome::Published),
        ]
    );
    let stored = fixture.repository.notifications();
    assert_eq!(
        stored.iter().map(|n| n.id.to_string()).collect::<Vec<_>>(),
        [id(2)]
    );
}

#[tokio::test]
async fn a_batch_of_poison_records_alone_calls_no_store() {
    let fixture = fixture();
    let poison = |number| {
        event(
            number,
            "order.paid",
            "2026-11-14T10:00:00Z",
            Some("u1"),
            r#"{"note":"a\u0000b"}"#,
        )
    };

    let report = handle(&fixture, &[poison(1), poison(2)]).await.unwrap();

    assert_eq!(
        report,
        StoreReport {
            stored: 0,
            skipped: 2
        }
    );
    assert_eq!(fixture.repository.calls(), 0);
}

#[tokio::test]
async fn a_control_character_in_a_member_that_is_not_allow_listed_is_never_read() {
    let fixture = fixture();
    let data = r#"{"amount":1,"password":"a\u0000b"}"#;

    let report = handle(
        &fixture,
        &[event(
            1,
            "order.paid",
            "2026-11-14T10:00:00Z",
            Some("u1"),
            data,
        )],
    )
    .await
    .unwrap();

    assert_eq!(report.stored, 1);
    assert_eq!(
        fixture.repository.notifications()[0].parameters.to_json(),
        r#"{"amount":1}"#
    );
}

#[tokio::test]
async fn tabs_and_line_breaks_in_a_text_member_are_stored() {
    let fixture = fixture();
    let data = r#"{"note":"a\tb\nc\rd"}"#;

    let report = handle(
        &fixture,
        &[event(
            1,
            "order.paid",
            "2026-11-14T10:00:00Z",
            Some("u1"),
            data,
        )],
    )
    .await
    .unwrap();

    assert_eq!(report.stored, 1);
    assert_eq!(
        fixture.repository.notifications()[0].parameters.to_json(),
        r#"{"note":"a\tb\nc\rd"}"#
    );
}

#[tokio::test]
async fn a_notification_over_the_cap_is_skipped_as_over_cap_and_its_owner_is_not_told() {
    let clock = Arc::new(FixedClock::at(at(NOW_SECONDS)));
    let repository =
        FakeNotificationRepository::new().with_policy(1, Duration::from_hours(48), clock);
    let fixture = fixture_on(repository, "order.paid", MAX_BYTES);
    let newer = event(1, "order.paid", "2026-11-14T10:00:05Z", Some("u1"), "{}");
    let older = event(2, "order.paid", "2026-11-14T10:00:00Z", Some("u2"), "{}");
    let oldest = event(3, "order.paid", "2026-11-14T09:00:00Z", Some("u2"), "{}");
    handle(&fixture, &[newer]).await.unwrap();

    let report = handle(&fixture, &[older, oldest]).await.unwrap();

    assert_eq!(
        report,
        StoreReport {
            stored: 1,
            skipped: 1
        }
    );
    assert_eq!(
        fixture
            .metrics
            .count(HistoryMetricCall::Skipped(SkipReason::OverCap)),
        1
    );
    assert_eq!(fixture.repository.row_count(), 2);
    assert_eq!(
        fixture.publisher.published(),
        [("u1".to_owned(), 1), ("u2".to_owned(), 1)]
    );
}

#[tokio::test]
async fn an_event_without_a_score_from_2109_on_is_skipped_as_invalid() {
    // A clock of 2109-05-16, after the last score of D9 (2109-05-15T07:35:11Z): of the events, only
    // the third is future-dated.
    let after_the_last_score = 4_398_105_600;
    let fixture = fixture_at(
        FakeNotificationRepository::new(),
        "order.paid",
        MAX_BYTES,
        after_the_last_score,
    );
    let last_good = event(1, "order.paid", "2109-05-15T07:00:00Z", Some("u1"), "{}");
    let too_late = event(2, "order.paid", "2109-05-15T08:00:00Z", Some("u1"), "{}");
    let far_future = event(3, "order.paid", "9999-12-31T23:59:59Z", Some("u1"), "{}");

    let report = handle(&fixture, &[last_good, too_late, far_future])
        .await
        .unwrap();

    assert_eq!(
        report,
        StoreReport {
            stored: 1,
            skipped: 2
        }
    );
    assert_eq!(
        fixture
            .metrics
            .count(HistoryMetricCall::Skipped(SkipReason::Invalid)),
        2
    );
}

#[rstest]
#[case::now("2026-11-14T12:00:00Z", 1, 0)]
#[case::at_the_skew("2026-11-14T12:05:00Z", 1, 0)]
#[case::a_millisecond_beyond_the_skew("2026-11-14T12:05:00.001Z", 0, 1)]
#[case::a_year_ahead("2027-11-14T12:00:00Z", 0, 1)]
#[tokio::test]
async fn an_event_dated_beyond_the_skew_of_the_clock_is_skipped_as_invalid(
    #[case] occurred_at: &str,
    #[case] stored: usize,
    #[case] skipped: usize,
) {
    let fixture = fixture();
    let record = event(1, "order.paid", occurred_at, Some("u1"), "{}");

    let report = handle(&fixture, &[record]).await.unwrap();

    assert_eq!(report.stored, stored);
    assert_eq!(report.skipped, skipped);
    assert_eq!(
        fixture
            .metrics
            .count(HistoryMetricCall::Skipped(SkipReason::Invalid)),
        skipped
    );
}

#[tokio::test(start_paused = true)]
async fn a_store_that_never_answers_fails_the_batch_after_the_store_timeout() {
    let fixture = fixture();
    fixture.repository.hang("store");
    let before = tokio::time::Instant::now();

    let result = fixture.use_case.handle(&[paid(1, "u1")]).await;

    assert_eq!(result, Err(HistoryError::Unavailable));
    assert_eq!(before.elapsed(), Duration::from_secs(7));
    assert_eq!(fixture.repository.row_count(), 0);
    assert_eq!(fixture.publisher.published(), []);
    assert_eq!(
        fixture.metrics.calls(),
        [HistoryMetricCall::DatabaseUp(false)]
    );
}

#[tokio::test]
async fn a_replay_after_a_delete_stays_deleted() {
    let fixture = fixture();
    let record = paid(1, "u1");
    handle(&fixture, std::slice::from_ref(&record))
        .await
        .unwrap();
    let owner = history_domain::OwnerId::new("u1".to_owned()).unwrap();
    let deleted = fixture.repository.delete(
        &owner,
        history_domain::NotificationId::parse(&id(1)).unwrap(),
    );
    assert_eq!(deleted.await, Ok(1));

    let report = handle(&fixture, &[record]).await.unwrap();

    assert_eq!(
        report,
        StoreReport {
            stored: 0,
            skipped: 1
        }
    );
    assert_eq!(fixture.repository.notifications(), []);
    assert_eq!(
        fixture
            .metrics
            .count(HistoryMetricCall::Skipped(SkipReason::Duplicate)),
        1
    );
}

#[tokio::test]
async fn a_replay_after_a_cap_trim_ranks_below_the_newest_and_is_trimmed_at_once() {
    let clock = Arc::new(FixedClock::at(at(NOW_SECONDS)));
    let repository =
        FakeNotificationRepository::new().with_policy(2, Duration::from_hours(48), clock);
    let fixture = fixture_on(repository, "order.paid", MAX_BYTES);
    let times = ["10:00:01", "10:00:02", "10:00:03"];
    let records: Vec<SourceRecord> = times
        .iter()
        .zip(1..)
        .map(|(time, number)| {
            event(
                number,
                "order.paid",
                &format!("2026-11-14T{time}Z"),
                Some("u1"),
                "{}",
            )
        })
        .collect();
    handle(&fixture, &records).await.unwrap();

    let report = handle(&fixture, &records[..1]).await.unwrap();

    assert_eq!(
        report,
        StoreReport {
            stored: 0,
            skipped: 1
        }
    );
    assert_eq!(fixture.repository.row_count(), 2);
    assert_eq!(
        fixture
            .metrics
            .count(HistoryMetricCall::Skipped(SkipReason::OverCap)),
        1
    );
}
