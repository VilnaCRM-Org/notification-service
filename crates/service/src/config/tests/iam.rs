//! The settings of the IAM tail: each at both sides of its bound, the rules between them and the
//! settings the configuration builds for the tail (FR-13, D12).

use std::time::Duration;

use rstest::rstest;

use super::*;
use crate::cli::IamArgs;

type Field = fn(&mut IamArgs, &str);

const ENABLED: Field = |a, v| a.enabled = some(v);
const TOPIC: Field = |a, v| a.events_topic = some(v);
const LOOKBACK: Field = |a, v| a.lookback = some(v);
const GRACE: Field = |a, v| a.close_grace = some(v);
const REQUIRED: Field = |a, v| a.required = some(v);

fn with_iam(field: Field, raw: &str) -> ServeArgs {
    let mut args = valid();
    field(&mut args.iam, raw);
    args
}

fn lookback_and_grace(lookback: &str, grace: &str) -> ServeArgs {
    let mut args = with_iam(LOOKBACK, lookback);
    args.iam.close_grace = some(grace);
    args
}

#[test]
fn the_defaults_are_the_documented_ones_and_build_the_settings_of_the_tail() {
    let iam = Config::from_args(valid()).unwrap().iam;

    assert!(iam.enabled);
    assert_eq!(iam.topic, "iam.events.v1");
    assert!(!iam.required);
    assert_eq!(
        iam.settings,
        IamSettings {
            lookback: Duration::from_mins(15),
            grace: Duration::from_secs(30),
        }
    );
    assert_eq!(
        iam.settings.window(),
        event_stream_domain::CloseWindow::new(Duration::from_secs(30), Duration::from_mins(15))
    );
}

#[test]
fn the_iam_settings_are_validated_while_the_tail_is_disabled() {
    let mut args = with_iam(ENABLED, "false");
    args.iam.close_grace = some("11m");

    assert_eq!(variables(args), ["IAM_CLOSE_GRACE"]);
}

#[rstest]
#[case::true_("true", true)]
#[case::false_("false", false)]
fn the_flags_accept_true_and_false(#[case] raw: &str, #[case] expected: bool) {
    let enabled = Config::from_args(with_iam(ENABLED, raw)).unwrap().iam;
    let required = Config::from_args(with_iam(REQUIRED, raw)).unwrap().iam;

    assert_eq!(enabled.enabled, expected);
    assert_eq!(required.required, expected);
}

#[rstest]
#[case::enabled(ENABLED, "IAM_EVENTS_ENABLED")]
#[case::required(REQUIRED, "IAM_EVENTS_REQUIRED")]
fn a_flag_refuses_everything_else_without_echoing_it(
    #[case] field: Field,
    #[case] variable: &'static str,
) {
    for raw in ["", "TRUE", "True", "1", "0", "yes", "secret-value"] {
        let found = problems(with_iam(field, raw));

        assert_eq!(
            found,
            [(variable, "must be true or false".to_owned())],
            "{raw:?}"
        );
    }
}

#[rstest]
#[case::low("0s", Duration::ZERO, "0s")]
#[case::high("168h", Duration::from_hours(168), "10m")]
#[case::above_the_default_grace("31s", Duration::from_secs(31), "30s")]
fn the_lookback_accepts_its_bounds(
    #[case] raw: &str,
    #[case] expected: Duration,
    #[case] grace: &str,
) {
    let config = Config::from_args(lookback_and_grace(raw, grace)).unwrap();

    assert_eq!(config.iam.settings.lookback, expected);
}

#[rstest]
#[case::above("169h")]
#[case::days("7d")]
#[case::negative("-1s")]
#[case::text("soon")]
#[case::empty("")]
fn the_lookback_refuses_what_is_outside_its_range(#[case] raw: &str) {
    assert_eq!(
        problems(lookback_and_grace(raw, "0s")),
        [(
            "IAM_EVENTS_LOOKBACK",
            "must be a duration from 0s to 168h".to_owned()
        )]
    );
}

#[rstest]
#[case::low("0s", Duration::ZERO)]
#[case::default("30s", Duration::from_secs(30))]
#[case::high("10m", Duration::from_mins(10))]
fn the_grace_accepts_its_bounds(#[case] raw: &str, #[case] expected: Duration) {
    let mut args = with_iam(GRACE, raw);
    args.iam.lookback = some("10m");

    let config = Config::from_args(args).unwrap();

    assert_eq!(config.iam.settings.grace, expected);
}

#[rstest]
#[case::above("601s")]
#[case::hours("1h")]
#[case::text("soon")]
fn the_grace_refuses_what_is_outside_its_range(#[case] raw: &str) {
    assert_eq!(
        problems(with_iam(GRACE, raw)),
        [(
            "IAM_CLOSE_GRACE",
            "must be a duration from 0s to 10m".to_owned()
        )]
    );
}

#[test]
fn a_lookback_below_the_grace_is_refused_and_one_equal_to_it_is_accepted() {
    assert_eq!(
        problems(lookback_and_grace("29s", "30s")),
        [(
            "IAM_EVENTS_LOOKBACK",
            "must not be shorter than IAM_CLOSE_GRACE".to_owned()
        )]
    );
    assert!(Config::from_args(lookback_and_grace("30s", "30s")).is_ok());
    assert!(Config::from_args(lookback_and_grace("31s", "30s")).is_ok());
}

#[test]
fn the_lookback_rule_is_skipped_when_either_variable_is_invalid() {
    assert_eq!(
        variables(lookback_and_grace("1s", "11m")),
        ["IAM_CLOSE_GRACE"]
    );
    assert_eq!(
        variables(lookback_and_grace("200h", "30s")),
        ["IAM_EVENTS_LOOKBACK"]
    );
}

#[rstest]
#[case::dotted("iam.events.v1")]
#[case::plain("iam-events")]
#[case::longest(&"a".repeat(249))]
fn the_topic_accepts_a_kafka_topic_name(#[case] raw: &str) {
    let config = Config::from_args(with_iam(TOPIC, raw)).unwrap();

    assert_eq!(config.iam.topic, raw);
}

#[rstest]
#[case::empty("")]
#[case::dot(".")]
#[case::dots("..")]
#[case::space("iam events")]
#[case::too_long(&"a".repeat(250))]
fn the_topic_refuses_what_is_not_a_kafka_topic_name(#[case] raw: &str) {
    assert_eq!(
        problems(with_iam(TOPIC, raw)),
        [("IAM_EVENTS_TOPIC", "must be a Kafka topic name".to_owned())]
    );
}

#[test]
fn the_topic_must_differ_from_the_notification_topic() {
    let mut args = with_iam(TOPIC, "notifications");
    assert_eq!(
        problems(args.clone()),
        [(
            "IAM_EVENTS_TOPIC",
            "must differ from KAFKA_TOPIC, so that a notification record is never read as an IAM record"
                .to_owned()
        )]
    );

    args.kafka.topic = some("iam.events.v1");
    args.iam.events_topic = None;
    assert_eq!(variables(args.clone()), ["IAM_EVENTS_TOPIC"]);

    args.kafka.topic = some("events.v1");
    assert!(Config::from_args(args).is_ok());
}

#[test]
fn the_topic_rule_is_skipped_when_either_topic_is_invalid() {
    let mut args = with_iam(TOPIC, "..");
    args.kafka.topic = some("..");

    assert_eq!(variables(args), ["KAFKA_TOPIC", "IAM_EVENTS_TOPIC"]);
}

#[test]
fn the_rules_between_variables_come_last() {
    let mut args = lookback_and_grace("1s", "30s");
    args.iam.events_topic = some("notifications");
    args.event_types = some("");

    assert_eq!(
        variables(args),
        ["EVENT_TYPES", "IAM_EVENTS_TOPIC", "IAM_EVENTS_LOOKBACK"]
    );
}

#[test]
fn a_rule_is_skipped_only_when_one_of_its_own_variables_is_invalid() {
    let mut topic = with_iam(TOPIC, "notifications");
    topic.iam.enabled = some("yes");
    assert_eq!(variables(topic), ["IAM_EVENTS_ENABLED", "IAM_EVENTS_TOPIC"]);

    let mut window = lookback_and_grace("1s", "30s");
    window.iam.required = some("yes");
    assert_eq!(
        variables(window),
        ["IAM_EVENTS_REQUIRED", "IAM_EVENTS_LOOKBACK"]
    );
}

#[test]
fn the_variables_are_reported_in_the_order_of_the_configuration_table() {
    let mut args = with_iam(GRACE, "11m");
    args.history.ttl = some("59s");

    assert_eq!(variables(args), ["HISTORY_TTL", "IAM_CLOSE_GRACE"]);
}

#[test]
fn the_requirement_is_refused_while_the_tail_is_disabled() {
    let mut args = with_iam(ENABLED, "false");
    args.iam.required = some("true");

    assert_eq!(
        problems(args),
        [(
            "IAM_EVENTS_REQUIRED",
            "must be false while IAM_EVENTS_ENABLED is false".to_owned()
        )]
    );
}

#[rstest]
#[case::enabled_and_required("true", "true")]
#[case::enabled_and_optional("true", "false")]
#[case::disabled_and_optional("false", "false")]
fn the_other_combinations_of_the_two_flags_are_accepted(
    #[case] enabled: &str,
    #[case] required: &str,
) {
    let mut args = with_iam(ENABLED, enabled);
    args.iam.required = some(required);

    assert!(Config::from_args(args).is_ok());
}

#[test]
fn the_flag_rule_is_skipped_when_either_flag_is_invalid() {
    let mut required_invalid = with_iam(ENABLED, "false");
    required_invalid.iam.required = some("yes");
    assert_eq!(variables(required_invalid), ["IAM_EVENTS_REQUIRED"]);

    let mut enabled_invalid = with_iam(ENABLED, "yes");
    enabled_invalid.iam.required = some("true");
    assert_eq!(variables(enabled_invalid), ["IAM_EVENTS_ENABLED"]);
}
