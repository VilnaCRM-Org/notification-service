use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use history_domain::{
    Notification, NotificationId, OccurredAt, OwnerId, ParameterKind, Parameters, StoreOutcome,
    TypeCode,
};
use rstest::rstest;
use sqlx::error::{DatabaseError, ErrorKind};
use sqlx::postgres::PgPoolOptions;
use test_support::history::{HistoryMetricCall, RecordingHistoryMetrics};
use test_support::log::LogRecorder;
use uuid::Uuid;

use super::*;

/// An error of the database with a SQLSTATE and a message that holds an owner id.
#[derive(Debug)]
struct Refused(&'static str);

impl fmt::Display for Refused {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Key (owner_id)=(secret-owner-id) is refused")
    }
}

impl std::error::Error for Refused {}

impl DatabaseError for Refused {
    fn message(&self) -> &'static str {
        "Key (owner_id)=(secret-owner-id) is refused"
    }

    fn code(&self) -> Option<Cow<'_, str>> {
        Some(Cow::Borrowed(self.0))
    }

    fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
        self
    }

    fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
        self
    }

    fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
        self
    }

    fn kind(&self) -> ErrorKind {
        ErrorKind::UniqueViolation
    }
}

fn notification(owner: &str, id: u128) -> Notification {
    Notification {
        id: NotificationId::new(Uuid::from_u128(id)),
        owner: OwnerId::new(owner.to_owned()).unwrap(),
        type_code: TypeCode::new("order.paid".to_owned()).unwrap(),
        occurred_at: OccurredAt::parse("2026-11-14T10:00:00.250Z".to_owned()).unwrap(),
        parameters: Parameters::new(BTreeMap::from([(
            "orderNumber".to_owned(),
            ParameterValue::number("42".to_owned()).unwrap(),
        )]))
        .unwrap(),
        read: true,
    }
}

fn repository(metrics: &RecordingHistoryMetrics) -> PgNotificationRepository {
    let pool = PgPoolOptions::new().connect_lazy("postgres://app:unused@127.0.0.1:1/app");
    PgNotificationRepository::new(pool.unwrap(), Arc::new(metrics.clone()))
}

#[rstest]
#[case::epoch(Duration::ZERO, 0)]
#[case::microsecond(Duration::from_micros(1), 1)]
#[case::sub_microsecond_is_dropped(Duration::from_nanos(1999), 1)]
#[case::seconds_and_fraction(Duration::new(1_795_000_000, 250_000_000), 1_795_000_000_250_000)]
fn a_time_is_written_as_microseconds_since_the_epoch(
    #[case] since: Duration,
    #[case] expected: i64,
) {
    assert_eq!(micros(UNIX_EPOCH.checked_add(since).unwrap()), expected);
}

#[test]
fn a_time_before_the_epoch_is_zero_and_one_beyond_the_range_is_the_largest_value() {
    let before = UNIX_EPOCH.checked_sub(Duration::from_secs(1)).unwrap();
    let beyond = UNIX_EPOCH
        .checked_add(Duration::from_secs(10_000_000_000_000))
        .unwrap();

    assert_eq!(micros(before), 0);
    assert_eq!(micros(beyond), i64::MAX);
}

#[test]
fn the_columns_of_a_batch_hold_one_entry_per_notification_in_order() {
    let mut columns = Columns::default();
    columns.push(&notification("owner-a", 1));
    let mut second = notification("owner-b", 2);
    second.read = false;
    columns.push(&second);

    assert_eq!(columns.owners, ["owner-a", "owner-b"]);
    assert_eq!(columns.ids, [Uuid::from_u128(1), Uuid::from_u128(2)]);
    assert_eq!(columns.types, ["order.paid", "order.paid"]);
    assert_eq!(
        columns.micros,
        [1_794_650_400_250_000, 1_794_650_400_250_000]
    );
    assert_eq!(
        columns.parameters,
        [r#"{"orderNumber":42}"#, r#"{"orderNumber":42}"#]
    );
    assert_eq!(columns.read, [true, false]);
}

#[test]
fn outcomes_tell_expired_stored_and_duplicate_in_the_order_of_the_batch() {
    let batch = [
        notification("owner-a", 1),
        notification("owner-a", 2),
        notification("owner-b", 1),
        notification("owner-a", 1),
    ];
    let live = [true, false, true, true];
    let inserted = Inserted {
        pairs: vec![
            ("owner-b".to_owned(), Uuid::from_u128(1)),
            ("owner-a".to_owned(), Uuid::from_u128(1)),
        ],
        rejected: Vec::new(),
    };

    assert_eq!(
        outcomes(&batch, &live, &inserted),
        [
            StoreOutcome::Stored,
            StoreOutcome::Expired,
            StoreOutcome::Stored,
            StoreOutcome::Duplicate,
        ]
    );
}

#[test]
fn an_expired_notification_is_expired_even_when_its_pair_was_inserted() {
    let batch = [notification("owner-a", 1)];
    let inserted = Inserted {
        pairs: vec![("owner-a".to_owned(), Uuid::from_u128(1))],
        rejected: Vec::new(),
    };

    assert_eq!(
        outcomes(&batch, &[false], &inserted),
        [StoreOutcome::Expired]
    );
}

#[test]
fn a_pair_is_matched_by_owner_and_by_id() {
    let batch = [notification("owner-a", 1), notification("owner-b", 2)];
    let inserted = Inserted {
        pairs: vec![("owner-a".to_owned(), Uuid::from_u128(2))],
        rejected: Vec::new(),
    };

    assert_eq!(
        outcomes(&batch, &[true, true], &inserted),
        [StoreOutcome::Duplicate, StoreOutcome::Duplicate]
    );
}

#[test]
fn a_row_the_database_refused_is_rejected_by_its_position_among_the_live_rows() {
    let batch = [
        notification("owner-a", 1),
        notification("owner-a", 2),
        notification("owner-a", 3),
        notification("owner-a", 4),
    ];
    let inserted = Inserted {
        pairs: vec![
            ("owner-a".to_owned(), Uuid::from_u128(1)),
            ("owner-a".to_owned(), Uuid::from_u128(4)),
        ],
        rejected: vec![1],
    };

    assert_eq!(
        outcomes(&batch, &[true, false, true, true], &inserted),
        [
            StoreOutcome::Stored,
            StoreOutcome::Expired,
            StoreOutcome::Rejected,
            StoreOutcome::Stored,
        ]
    );
}

#[test]
fn a_single_row_of_the_columns_holds_that_row_only() {
    let mut columns = Columns::default();
    columns.push(&notification("owner-a", 1));
    columns.push(&notification("owner-b", 2));
    columns.push(&notification("owner-c", 3));

    let row = columns.row(1);

    assert_eq!(row.owners, ["owner-b"]);
    assert_eq!(row.ids, [Uuid::from_u128(2)]);
    assert_eq!(row.types, ["order.paid"]);
    assert_eq!(row.micros, [1_794_650_400_250_000]);
    assert_eq!(row.parameters, [r#"{"orderNumber":42}"#]);
    assert_eq!(row.read, [true]);
}

#[rstest]
#[case::invalid_text_representation("22P05", true)]
#[case::data_exception("22001", true)]
#[case::first_of_class_22("22000", true)]
#[case::check_violation("23514", true)]
#[case::unique_violation("23505", true)]
#[case::before_class_22("21000", false)]
#[case::after_class_23("24000", false)]
#[case::raise_exception("P0001", false)]
#[case::serialization_failure("40001", false)]
#[case::connection_exception("08006", false)]
#[case::undefined_table("42P01", false)]
fn only_the_sqlstate_classes_22_and_23_are_data_errors(
    #[case] code: &'static str,
    #[case] expected: bool,
) {
    let error = Error::Database(Box::new(Refused(code)));

    assert_eq!(is_data_error(&error), expected);
}

#[test]
fn an_error_that_is_not_the_databases_is_no_data_error() {
    assert!(!is_data_error(&Error::PoolTimedOut));
    assert!(!is_data_error(&Error::Io(std::io::Error::other("lost"))));
}

#[tokio::test]
async fn a_row_refused_as_data_keeps_the_gauge_up_and_logs_the_sqlstate_only() {
    let (recorder, _guard) = LogRecorder::install();
    let metrics = RecordingHistoryMetrics::new();

    repository(&metrics).refused(&Error::Database(Box::new(Refused("22P05"))));

    assert_eq!(metrics.calls(), [HistoryMetricCall::DatabaseUp(true)]);
    let lines = recorder.lines();
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].level, tracing::Level::WARN);
    assert_eq!(lines[0].message, "history database refused a row as data");
    assert_eq!(lines[0].field("sqlstate"), Some("22P05"));
    assert!(!format!("{lines:?}").contains("secret-owner-id"));
}

#[rstest]
#[case::text("string", "hello", Some(ParameterKind::Text("hello")))]
#[case::number("number", "1.50", Some(ParameterKind::Number("1.50")))]
#[case::true_flag("boolean", "true", Some(ParameterKind::Flag(true)))]
#[case::false_flag("boolean", "false", Some(ParameterKind::Flag(false)))]
#[case::null("null", "null", None)]
#[case::array("array", "[]", None)]
#[case::object("object", "{}", None)]
fn a_parameter_is_built_from_the_kind_that_postgres_names(
    #[case] kind: &str,
    #[case] text: &str,
    #[case] expected: Option<ParameterKind<'_>>,
) {
    let value = parameter(kind, text.to_owned());

    assert_eq!(value.as_ref().map(ParameterValue::kind), expected);
}

#[test]
fn a_text_that_is_too_long_and_a_number_that_is_not_one_are_refused() {
    assert!(parameter("string", "x".repeat(257)).is_none());
    assert!(parameter("number", "NaN".to_owned()).is_none());
}

#[test]
fn a_failed_call_is_named_by_a_fixed_reason() {
    let io = Error::Io(std::io::Error::other("secret-owner-id"));

    assert_eq!(reason(&Error::PoolTimedOut), "pool_timeout");
    assert_eq!(reason(&Error::PoolClosed), "connection");
    assert_eq!(reason(&io), "connection");
    assert_eq!(reason(&Error::RowNotFound), "other");
    assert_eq!(sqlstate(&io), "none");
}

#[test]
fn a_database_error_is_named_by_its_sqlstate_and_never_by_its_message() {
    let error = Error::Database(Box::new(Refused("23505")));

    assert_eq!(reason(&error), "database");
    assert_eq!(sqlstate(&error), "23505");
}

#[tokio::test]
async fn a_failed_call_sets_the_gauge_down_and_logs_the_reason_without_the_driver_message() {
    let (recorder, _guard) = LogRecorder::install();
    let metrics = RecordingHistoryMetrics::new();

    let result: Result<(), HistoryError> = repository(&metrics).settle(
        "list",
        Err(Error::Io(std::io::Error::other("secret-owner-id"))),
    );

    assert_eq!(result, Err(HistoryError::Unavailable));
    assert_eq!(metrics.calls(), [HistoryMetricCall::DatabaseUp(false)]);
    let lines = recorder.lines();
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].level, tracing::Level::WARN);
    assert_eq!(lines[0].message, "history database call failed");
    assert_eq!(lines[0].field("operation"), Some("list"));
    assert_eq!(lines[0].field("reason"), Some("connection"));
    assert_eq!(lines[0].field("sqlstate"), Some("none"));
    assert!(!format!("{lines:?}").contains("secret-owner-id"));
}

#[tokio::test]
async fn a_successful_call_sets_the_gauge_up_and_logs_nothing() {
    let (recorder, _guard) = LogRecorder::install();
    let metrics = RecordingHistoryMetrics::new();

    let result = repository(&metrics).settle("list", Ok(7));

    assert_eq!(result, Ok(7));
    assert_eq!(metrics.calls(), [HistoryMetricCall::DatabaseUp(true)]);
    assert_eq!(recorder.lines().len(), 0);
}

#[tokio::test]
async fn a_row_that_the_domain_refuses_sets_the_gauge_down_and_logs_the_reason() {
    let (recorder, _guard) = LogRecorder::install();
    let metrics = RecordingHistoryMetrics::new();

    let error = repository(&metrics).corrupt("list");

    assert_eq!(error, HistoryError::Unavailable);
    assert_eq!(metrics.calls(), [HistoryMetricCall::DatabaseUp(false)]);
    let lines = recorder.lines();
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].field("reason"), Some("invalid_row"));
    assert_eq!(lines[0].field("operation"), Some("list"));
}

#[tokio::test]
async fn an_empty_or_fully_expired_batch_makes_no_database_call() {
    let metrics = RecordingHistoryMetrics::new();
    let repository = repository(&metrics);
    let late = UNIX_EPOCH
        .checked_add(Duration::from_hours(1_000_000))
        .unwrap();

    let empty = repository.store(&[], UNIX_EPOCH).await;
    let expired = repository.store(&[notification("owner-a", 1)], late).await;

    assert_eq!(empty, Ok(Vec::new()));
    assert_eq!(expired, Ok(vec![StoreOutcome::Expired]));
    assert_eq!(metrics.calls().len(), 0);
}

#[tokio::test]
async fn debug_output_names_the_type_only() {
    let metrics = RecordingHistoryMetrics::new();

    assert_eq!(
        format!("{:?}", repository(&metrics)),
        "PgNotificationRepository { .. }"
    );
}
