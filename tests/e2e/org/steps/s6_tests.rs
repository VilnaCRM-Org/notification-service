//! Unit tests of the steps of scenario 6; only the target `org_harness` includes this file.

use std::time::Duration;

use serde_json::Value;

use crate::recorder::{Kind, Record};
use crate::steps::s6::*;
use crate::steps::support::Ending;
use tokio::time::Instant;

const METRICS: &str = "# HELP notification_iam_streams_closed_total closures\n\
# TYPE notification_iam_streams_closed_total counter\n\
notification_iam_streams_closed_total{reason=\"session\"} 3\n\
notification_iam_streams_closed_total{reason=\"user\"} 1\n\
notification_iam_events_tail_up 1\n\
notification_iam_streams_closed_total_created 5\n";

fn ending(millis: u64) -> Ending {
    Ending {
        after: Duration::from_millis(millis),
        close_code: Some(1008),
        clean: true,
    }
}

#[test]
fn a_family_is_the_sum_of_its_samples_and_nothing_else() {
    assert_eq!(family_total(METRICS, CLOSED), Some(4));
    assert_eq!(family_total(METRICS, TAIL_UP), Some(1));
    assert_eq!(family_total(METRICS, "notification_missing"), None);
    assert_eq!(family_total("", CLOSED), None);
}

/// An ending that came `millis` after the answer of IAM, as a verdict reads it.
fn ended(millis: u64) -> Watch {
    let watch: Watch = Ok(ending(millis));
    watch
}

fn open_at(text: &str) -> Watch {
    Err(text.to_owned())
}

#[test]
fn the_service_line_passes_when_its_stream_ended_in_time_and_the_counter_rose() {
    assert_eq!(check_service(&ended(0), Some(1)), Ok(()));
    assert_eq!(check_service(&ended(2000), Some(4)), Ok(()));
}

#[test]
fn a_stream_of_the_service_that_did_not_end_fails_the_service_line_whatever_the_gateway_did() {
    let text = check_service(
        &open_at("the stream was still open 2000 ms after IAM answered"),
        Some(3),
    )
    .expect_err("open");
    assert!(text.starts_with("notification-service: "), "{text}");
    assert!(text.contains("still open 2000 ms"), "{text}");
}

#[test]
fn a_stream_of_the_service_that_ended_late_names_its_time_and_the_budget() {
    let text = check_service(&ended(2001), Some(1)).expect_err("late");
    assert!(text.starts_with("notification-service: "), "{text}");
    assert!(
        text.contains("2001 ms") && text.contains("2000 ms"),
        "{text}"
    );
}

#[test]
fn a_counter_that_did_not_rise_or_is_not_exported_fails_the_service_line() {
    let text = check_service(&ended(10), Some(0)).expect_err("no rise");
    assert!(
        text.contains(CLOSED) && text.contains("did not rise"),
        "{text}"
    );
    let text = check_service(&ended(10), None).expect_err("not exported");
    assert!(
        text.contains(CLOSED) && text.contains("not exported"),
        "{text}"
    );
}

#[test]
fn the_gateway_line_has_ten_seconds_and_names_the_stream_that_missed_them() {
    assert_eq!(
        check_gateway(&[ended(0), ended(9_999), ended(10_000)]),
        Ok(())
    );
    let text = check_gateway(&[ended(5), ended(10_001), open_at("still open")]).expect_err("late");
    assert!(text.starts_with("gateway: "), "{text}");
    assert!(
        text.contains("stream 1 ended after 10001 ms") && text.contains("stream 2: still open"),
        "{text}"
    );
}

#[test]
fn the_budgets_are_two_seconds_for_the_service_and_ten_for_the_gateway() {
    assert_eq!(SERVICE_BUDGET, Duration::from_secs(2));
    assert_eq!(GATEWAY_BUDGET, Duration::from_secs(10));
}

fn record(headers: &[(&str, &str)]) -> Record {
    Record {
        id: 0,
        kind: Kind::Relayed,
        at: Instant::now(),
        peer: std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        method: "GET".to_owned(),
        path: "/api/events/stream".to_owned(),
        headers: headers
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect(),
    }
}

#[test]
fn the_identity_of_the_gateway_is_taken_from_the_record_by_any_spelling_of_the_names() {
    let sent = record(&[
        ("host", "x"),
        ("x-iam-subject", "u-c"),
        ("x-iam-subject-kind", "user"),
        ("x-iam-session", "u-c-session"),
        ("x-iam-policy-version", "7"),
    ]);
    assert_eq!(
        identity_of(&sent).expect("all four"),
        [
            ("X-IAM-Subject".to_owned(), "u-c".to_owned()),
            ("X-IAM-Subject-Kind".to_owned(), "user".to_owned()),
            ("X-IAM-Session".to_owned(), "u-c-session".to_owned()),
            ("X-IAM-Policy-Version".to_owned(), "7".to_owned()),
        ]
    );
    let without = record(&[("x-iam-subject", "u-c")]);
    let error = identity_of(&without).expect_err("three are missing");
    assert!(
        error.starts_with("recorder: ") && error.contains("X-IAM-Subject-Kind"),
        "{error}"
    );
}

#[test]
fn the_record_of_the_revoked_user_is_found_by_its_subject() {
    let records = [
        record(&[("x-iam-subject", "u-a")]),
        record(&[("X-IAM-Subject", "u-c"), ("x-iam-session", "s")]),
    ];
    let found = record_of(&records, "u-c").expect("the second");
    assert_eq!(found.header_ignoring_case("x-iam-session"), Some("s"));
    assert!(record_of(&records, "u-b").is_none());
}

#[tokio::test(start_paused = true)]
async fn the_rise_is_read_once_the_counter_is_up_and_has_stopped_moving() {
    let mut reads = std::collections::VecDeque::from([Some(5), Some(5), Some(6), Some(7), Some(7)]);
    let rise = settled_rise(
        Some(5),
        COUNTER_SETTLE,
        Duration::from_millis(250),
        async || Ok(reads.pop_front().unwrap_or(Some(7))),
    )
    .await;
    assert_eq!(rise, Ok(Some(2)));
}

#[tokio::test(start_paused = true)]
async fn a_counter_that_never_rises_or_is_missing_is_reported_as_it_is_after_the_deadline() {
    let flat = settled_rise(
        Some(5),
        COUNTER_SETTLE,
        Duration::from_millis(250),
        async || Ok(Some(5)),
    )
    .await;
    assert_eq!(flat, Ok(Some(0)));
    let missing = settled_rise(
        Some(5),
        COUNTER_SETTLE,
        Duration::from_millis(250),
        async || Ok(None),
    )
    .await;
    assert_eq!(missing, Ok(None));
    let unknown_before = settled_rise(
        None,
        COUNTER_SETTLE,
        Duration::from_millis(250),
        async || Ok(Some(5)),
    )
    .await;
    assert_eq!(unknown_before, Ok(None));
    let failed = settled_rise(
        Some(5),
        COUNTER_SETTLE,
        Duration::from_millis(250),
        async || Err("GET /metrics answered 500".to_owned()),
    )
    .await;
    assert_eq!(failed, Err("GET /metrics answered 500".to_owned()));
}

#[test]
fn the_body_names_the_user_and_the_session() {
    let body: Value = serde_json::from_str(&revocation_body("u1", "u1-session")).expect("JSON");
    assert_eq!(body["userId"], "u1");
    assert_eq!(body["sessionIds"], serde_json::json!(["u1-session"]));
}

const WITH_FLAG: &str =
    "services:\n  notification-service:\n    environment:\n      IAM_EVENTS_ENABLED: 'false'\n";
const COMMENTED: &str = "      # IAM_EVENTS_ENABLED: 'false'\n";

#[test]
fn the_configuration_and_the_tag_must_agree_in_both_directions() {
    assert!(check_configuration(WITH_FLAG, true).is_ok());
    assert!(check_configuration(COMMENTED, false).is_ok());
    assert!(
        check_configuration(WITH_FLAG, false)
            .expect_err("runs")
            .contains("still holds")
    );
    assert!(
        check_configuration(COMMENTED, true)
            .expect_err("pending")
            .contains("no longer holds")
    );
}

#[test]
fn the_real_compose_file_leaves_the_tail_on_and_the_feature_is_not_pending() {
    let compose = include_str!("../compose/compose.service.yml");
    assert_eq!(check_configuration(compose, false), Ok(()));
    let found = crate::pending::scan_text(
        "06_s6_revocation.feature",
        include_str!("../features/06_s6_revocation.feature"),
    )
    .expect("a feature");
    assert_ne!(found.len(), 0);
    for scenario in found {
        assert!(scenario.tags.contains(&"S6".to_owned()), "{scenario:?}");
        assert!(
            !scenario
                .tags
                .iter()
                .any(|tag| tag == "pending" || tag.starts_with("dep_")),
            "{scenario:?}"
        );
    }
}

#[test]
fn the_broker_creates_the_iam_topic_before_the_service_starts() {
    let kafka = include_str!("../compose/compose.kafka.yml");
    assert!(
        kafka.contains("for topic in notifications iam.events.v1"),
        "the health of the broker lists the topic"
    );
    let service = include_str!("../compose/compose.service.yml");
    assert!(
        service.contains("kafka-tls"),
        "the service depends on the broker"
    );
    assert!(service.contains("service_healthy"));
}

#[test]
fn no_other_scenario_uses_the_user_whose_session_is_revoked() {
    // IAM keeps the revocation for the rest of the run: a later scenario that used user C would fail at the gateway.
    let features = [
        ("01", include_str!("../features/01_s1_broadcast.feature")),
        ("02", include_str!("../features/02_s2_owner_only.feature")),
        (
            "03",
            include_str!("../features/03_s3_forged_identity.feature"),
        ),
        ("04", include_str!("../features/04_s4_core_service.feature")),
        ("05", include_str!("../features/05_s5_resume.feature")),
        ("08", include_str!("../features/08_s8_cors_csp.feature")),
        ("99", include_str!("../features/99_s7_kafka_outage.feature")),
    ];
    for (name, text) in features {
        assert!(!text.contains("user C"), "feature {name} names user C");
    }
    let steps = [
        ("s1", include_str!("s1.rs")),
        ("s2", include_str!("s2.rs")),
        ("s3", include_str!("s3.rs")),
        ("s4", include_str!("s4.rs")),
        ("s5", include_str!("s5.rs")),
        ("s7", include_str!("s7.rs")),
        ("s8", include_str!("s8.rs")),
    ];
    for (name, text) in steps {
        assert!(
            !text.contains("UserC"),
            "{name} uses the principal of scenario 6"
        );
    }
}
