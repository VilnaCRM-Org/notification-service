//! Unit tests of the steps of scenario 6; only the target `org_harness` includes this file.

use std::time::Duration;

use serde_json::Value;

use crate::steps::s6::*;
use crate::steps::support::Ending;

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

#[test]
fn the_line_follows_the_rise_of_the_counter() {
    assert_eq!(Line::of(Some(4), Some(7), 3), Line::Service);
    assert_eq!(Line::of(Some(4), Some(4), 3), Line::Gateway);
    assert_eq!(Line::of(Some(4), Some(5), 3), Line::Both(1));
    assert_eq!(Line::of(None, Some(5), 3), Line::Unknown);
    assert_eq!(Line::of(Some(5), None, 3), Line::Unknown);
    assert_eq!(Line::of(Some(5), Some(4), 3), Line::Unknown);
}

#[test]
fn the_budget_is_two_seconds_for_the_service_and_ten_for_the_gateway() {
    assert_eq!(Line::Service.budget(), Duration::from_secs(2));
    for line in [Line::Gateway, Line::Both(1), Line::Unknown] {
        assert_eq!(line.budget(), Duration::from_secs(10));
    }
}

#[test]
fn every_line_describes_itself_with_the_counter() {
    for line in [Line::Service, Line::Gateway, Line::Both(1), Line::Unknown] {
        assert!(line.describe(3).contains(CLOSED), "{line:?}");
    }
    assert!(Line::Service.describe(3).contains("all 3"));
}

#[test]
fn streams_that_end_inside_the_budget_pass() {
    let endings = [ending(100), ending(1900), ending(2000)];
    assert_eq!(check_budget(&endings, Line::Service, 3), Ok(()));
    assert_eq!(check_budget(&[ending(9_999)], Line::Gateway, 3), Ok(()));
}

#[test]
fn a_late_stream_is_named_with_its_time_and_the_budget() {
    let text = check_budget(&[ending(100), ending(2001)], Line::Service, 3).expect_err("late");
    assert!(text.starts_with("notification-service: "), "{text}");
    assert!(
        text.contains("stream 1 after 2001 ms") && text.contains("2000 ms"),
        "{text}"
    );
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
