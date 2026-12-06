//! The settings of the notification history: each at both sides of its range, with the defaults,
//! and never an echoed value.

use std::time::Duration;

use rstest::rstest;

use super::*;
use crate::cli::HistoryArgs;

type Field = fn(&mut HistoryArgs, &str);

const GROUP: Field = |a, v| a.consumer_group = some(v);
const BATCH: Field = |a, v| a.batch_max_records = some(v);
const SESSION: Field = |a, v| a.session_timeout = some(v);
const TYPES: Field = |a, v| a.types = some(v);
const TTL: Field = |a, v| a.ttl = some(v);
const CAP: Field = |a, v| a.cap = some(v);
const REFRESH: Field = |a, v| a.progress_refresh = some(v);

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
    assert_eq!(history.session_timeout.get(), Duration::from_secs(10));
    assert!(history.types.is_empty());
    assert_eq!(history.ttl.get(), Duration::from_hours(24));
    assert_eq!(history.cap.get(), 100);
    assert_eq!(history.progress_refresh.get(), Duration::from_secs(1));
}

#[test]
fn the_history_is_validated_while_it_is_disabled() {
    let mut args = with_history(TTL, "0");
    args.valkey.urls = None;

    assert_eq!(variables(args), ["HISTORY_TTL"]);
}

#[rstest]
#[case::low("1", 1)]
#[case::high("10000", 10_000)]
fn the_batch_accepts_its_bounds(#[case] raw: &str, #[case] expected: u32) {
    let config = Config::from_args(with_history(BATCH, raw)).unwrap();

    assert_eq!(config.history.batch_max.get(), expected);
}

#[rstest]
#[case::low("1m", Duration::from_mins(1))]
#[case::default("24h", Duration::from_hours(24))]
#[case::high("168h", Duration::from_hours(168))]
fn the_ttl_accepts_its_bounds(#[case] raw: &str, #[case] expected: Duration) {
    let config = Config::from_args(with_history(TTL, raw)).unwrap();

    assert_eq!(config.history.ttl.get(), expected);
}

#[rstest]
#[case::low("6s", Duration::from_secs(6))]
#[case::default("10s", Duration::from_secs(10))]
#[case::high("5m", Duration::from_mins(5))]
fn the_session_timeout_accepts_its_bounds(#[case] raw: &str, #[case] expected: Duration) {
    let config = Config::from_args(with_history(SESSION, raw)).unwrap();

    assert_eq!(config.history.session_timeout.get(), expected);
}

#[rstest]
#[case::low("10", 10)]
#[case::high("100", 100)]
fn the_cap_accepts_its_bounds(#[case] raw: &str, #[case] expected: u32) {
    let config = Config::from_args(with_history(CAP, raw)).unwrap();

    assert_eq!(config.history.cap.get(), expected);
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
#[case::session_below(
    SESSION,
    "5s",
    "HISTORY_SESSION_TIMEOUT",
    "must be a duration from 6s to 5m"
)]
#[case::session_above(
    SESSION,
    "301s",
    "HISTORY_SESSION_TIMEOUT",
    "must be a duration from 6s to 5m"
)]
#[case::session_text(
    SESSION,
    "soon",
    "HISTORY_SESSION_TIMEOUT",
    "must be a duration from 6s to 5m"
)]
#[case::ttl_below(TTL, "59s", "HISTORY_TTL", "must be a duration from 1m to 168h")]
#[case::ttl_above(TTL, "168h1s", "HISTORY_TTL", "must be a duration from 1m to 168h")]
#[case::ttl_text(TTL, "soon", "HISTORY_TTL", "must be a duration from 1m to 168h")]
#[case::refresh_below(
    REFRESH,
    "99ms",
    "HISTORY_PROGRESS_REFRESH",
    "must be a duration from 100ms to 10s"
)]
#[case::refresh_above(
    REFRESH,
    "10001ms",
    "HISTORY_PROGRESS_REFRESH",
    "must be a duration from 100ms to 10s"
)]
#[case::refresh_text(
    REFRESH,
    "soon",
    "HISTORY_PROGRESS_REFRESH",
    "must be a duration from 100ms to 10s"
)]
#[case::cap_below(CAP, "9", "HISTORY_CAP", "must be an integer from 10 to 100")]
#[case::cap_above(CAP, "101", "HISTORY_CAP", "must be an integer from 10 to 100")]
#[case::cap_text(CAP, "all", "HISTORY_CAP", "must be an integer from 10 to 100")]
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
        session_timeout: some("1s"),
        types: some("Bad"),
        ttl: some("0"),
        cap: some("0"),
        progress_refresh: some("0"),
    };

    assert_eq!(
        variables(args),
        [
            "HISTORY_CONSUMER_GROUP",
            "HISTORY_BATCH_MAX_RECORDS",
            "HISTORY_SESSION_TIMEOUT",
            "HISTORY_EVENT_TYPES",
            "HISTORY_TTL",
            "HISTORY_CAP",
            "HISTORY_PROGRESS_REFRESH",
        ]
    );
}

#[rstest]
#[case::low("100ms", Duration::from_millis(100))]
#[case::default("1s", Duration::from_secs(1))]
#[case::high("10s", Duration::from_secs(10))]
fn the_progress_refresh_accepts_its_bounds(#[case] raw: &str, #[case] expected: Duration) {
    let mut args = with_history(REFRESH, raw);
    // The store wait must stay above the refresh, so the longest refresh needs the longest wait.
    args.streams.catch_up_store_wait = some("30s");
    let config = Config::from_args(args).unwrap();

    assert_eq!(config.history.progress_refresh.get(), expected);
}
