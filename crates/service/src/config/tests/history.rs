//! The settings of the notification history: each at both sides of its range, with the defaults,
//! and never an echoed value.

use std::time::Duration;

use rstest::rstest;

use super::*;
use crate::cli::HistoryArgs;

type Field = fn(&mut HistoryArgs, &str);

const GROUP: Field = |a, v| a.consumer_group = some(v);
const BATCH: Field = |a, v| a.batch_max_records = some(v);
const TYPES: Field = |a, v| a.types = some(v);
const RETENTION: Field = |a, v| a.retention_days = some(v);
const INTERVAL: Field = |a, v| a.sweep_interval = some(v);
const SWEEP_BATCH: Field = |a, v| a.sweep_batch = some(v);

fn with_history(field: Field, raw: &str) -> ServeArgs {
    let mut args = valid();
    field(&mut args.history, raw);
    args
}

#[test]
fn the_defaults_are_the_documented_ones() {
    let history = Config::from_args(valid()).unwrap().history;

    assert_eq!(history.consumer_group.as_str(), "notification-history");
    assert_eq!(history.batch_max.get(), 500);
    assert!(history.types.is_empty());
    assert_eq!(history.retention.days(), 90);
    assert_eq!(history.sweep_interval.get(), Duration::from_hours(1));
    assert_eq!(history.sweep_batch.get(), 1000);
}

#[test]
fn the_history_is_validated_while_it_is_disabled() {
    let mut args = with_history(RETENTION, "0");
    args.database.url = None;

    assert_eq!(variables(args), ["HISTORY_RETENTION_DAYS"]);
}

#[rstest]
#[case::low("1", 1)]
#[case::high("10000", 10_000)]
fn the_batch_accepts_its_bounds(#[case] raw: &str, #[case] expected: u32) {
    let config = Config::from_args(with_history(BATCH, raw)).unwrap();

    assert_eq!(config.history.batch_max.get(), expected);
}

#[rstest]
#[case::low("1", 1)]
#[case::high("3650", 3650)]
fn the_retention_accepts_its_bounds(#[case] raw: &str, #[case] expected: u32) {
    let config = Config::from_args(with_history(RETENTION, raw)).unwrap();

    assert_eq!(config.history.retention.days(), expected);
}

#[rstest]
#[case::low("1m", Duration::from_mins(1))]
#[case::high("24h", Duration::from_hours(24))]
fn the_sweep_interval_accepts_its_bounds(#[case] raw: &str, #[case] expected: Duration) {
    let config = Config::from_args(with_history(INTERVAL, raw)).unwrap();

    assert_eq!(config.history.sweep_interval.get(), expected);
}

#[rstest]
#[case::low("1", 1)]
#[case::high("100000", 100_000)]
fn the_sweep_batch_accepts_its_bounds(#[case] raw: &str, #[case] expected: u32) {
    let config = Config::from_args(with_history(SWEEP_BATCH, raw)).unwrap();

    assert_eq!(config.history.sweep_batch.get(), expected);
}

#[rstest]
#[case::batch_zero(
    BATCH,
    "0",
    "HISTORY_BATCH_MAX_RECORDS",
    "must be an integer from 1 to 10000"
)]
#[case::batch_above(
    BATCH,
    "10001",
    "HISTORY_BATCH_MAX_RECORDS",
    "must be an integer from 1 to 10000"
)]
#[case::batch_text(
    BATCH,
    "many",
    "HISTORY_BATCH_MAX_RECORDS",
    "must be an integer from 1 to 10000"
)]
#[case::retention_zero(
    RETENTION,
    "0",
    "HISTORY_RETENTION_DAYS",
    "must be an integer from 1 to 3650"
)]
#[case::retention_above(
    RETENTION,
    "3651",
    "HISTORY_RETENTION_DAYS",
    "must be an integer from 1 to 3650"
)]
#[case::retention_text(
    RETENTION,
    "-1",
    "HISTORY_RETENTION_DAYS",
    "must be an integer from 1 to 3650"
)]
#[case::interval_below(
    INTERVAL,
    "59s",
    "HISTORY_SWEEP_INTERVAL",
    "must be a duration from 1m to 24h"
)]
#[case::interval_above(
    INTERVAL,
    "24h1s",
    "HISTORY_SWEEP_INTERVAL",
    "must be a duration from 1m to 24h"
)]
#[case::interval_text(
    INTERVAL,
    "soon",
    "HISTORY_SWEEP_INTERVAL",
    "must be a duration from 1m to 24h"
)]
#[case::sweep_zero(
    SWEEP_BATCH,
    "0",
    "HISTORY_SWEEP_BATCH",
    "must be an integer from 1 to 100000"
)]
#[case::sweep_above(
    SWEEP_BATCH,
    "100001",
    "HISTORY_SWEEP_BATCH",
    "must be an integer from 1 to 100000"
)]
#[case::sweep_text(
    SWEEP_BATCH,
    "all",
    "HISTORY_SWEEP_BATCH",
    "must be an integer from 1 to 100000"
)]
#[case::group_empty(
    GROUP,
    "",
    "HISTORY_CONSUMER_GROUP",
    "must be 1 to 255 characters of A-Z a-z 0-9 . _ -"
)]
#[case::group_space(
    GROUP,
    "my group",
    "HISTORY_CONSUMER_GROUP",
    "must be 1 to 255 characters of A-Z a-z 0-9 . _ -"
)]
fn a_value_outside_its_range_names_its_variable_and_never_echoes_it(
    #[case] field: Field,
    #[case] raw: &str,
    #[case] variable: &str,
    #[case] reason: &str,
) {
    let found: Vec<(String, String)> = problems(with_history(field, raw))
        .into_iter()
        .map(|(name, text)| (name.to_owned(), text))
        .collect();

    assert_eq!(found, [(variable.to_owned(), reason.to_owned())]);
    assert!(
        raw.chars().all(|c| c.is_ascii_digit())
            || !found.iter().any(|(_name, text)| text.contains(raw)),
        "{found:?}"
    );
}

#[test]
fn the_group_accepts_255_characters_and_refuses_256() {
    let longest = "g".repeat(255);
    let config = Config::from_args(with_history(GROUP, &longest)).unwrap();

    assert_eq!(config.history.consumer_group.as_str(), longest);
    assert_eq!(
        variables(with_history(GROUP, &"g".repeat(256))),
        ["HISTORY_CONSUMER_GROUP"]
    );
}

#[test]
fn the_event_types_list_the_members_of_each_type() {
    let config = Config::from_args(with_history(
        TYPES,
        "order.paid:amount+orderNumber, user.registered",
    ))
    .unwrap();
    let paid = history_domain::TypeCode::new("order.paid".to_owned()).unwrap();
    let registered = history_domain::TypeCode::new("user.registered".to_owned()).unwrap();

    assert_eq!(config.history.types.len(), 2);
    assert_eq!(config.history.types.members_of(&paid).unwrap().len(), 2);
    assert!(
        config
            .history
            .types
            .members_of(&registered)
            .unwrap()
            .is_empty()
    );
}

#[rstest]
#[case("Order.Paid")]
#[case("order.paid:")]
#[case("order.paid:Bad-Member")]
#[case("order.paid,order.paid")]
fn an_invalid_event_type_entry_names_the_variable_and_not_the_entry(#[case] raw: &str) {
    let found = problems(with_history(TYPES, raw));

    assert_eq!(found.len(), 1);
    assert_eq!(found[0].0, "HISTORY_EVENT_TYPES");
    assert!(!found[0].1.contains(raw), "{found:?}");
}

#[test]
fn every_problem_of_the_history_is_reported_in_one_run_in_the_order_of_the_table() {
    let mut args = valid();
    args.history = HistoryArgs {
        consumer_group: some(""),
        batch_max_records: some("0"),
        types: some("Bad"),
        retention_days: some("0"),
        sweep_interval: some("0"),
        sweep_batch: some("0"),
    };

    assert_eq!(
        variables(args),
        [
            "HISTORY_CONSUMER_GROUP",
            "HISTORY_BATCH_MAX_RECORDS",
            "HISTORY_EVENT_TYPES",
            "HISTORY_RETENTION_DAYS",
            "HISTORY_SWEEP_INTERVAL",
            "HISTORY_SWEEP_BATCH",
        ]
    );
}
