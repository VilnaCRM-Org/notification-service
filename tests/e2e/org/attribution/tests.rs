//! The tests of `attribution`: which component a runtime fault belongs to.

use crate::attribution::{
    RECORDER_HINT, lines_within, of_probe, of_producer, of_refusal, of_service_log, problem_type,
    service_refused, status_of,
};

const STALE: &str = r#"GET /api/events/stream answered 503: {"type":"/problems/iam_stale","title":"Service Unavailable","status":503}"#;
const BARE: &str = "GET /api/events/stream?types=x answered 502: ";

#[test]
fn the_status_and_the_problem_type_are_read_from_the_text_of_an_error() {
    assert_eq!(status_of(STALE), Some(503));
    assert_eq!(status_of(BARE), Some(502));
    assert_eq!(status_of("GET /x: the connection failed"), None);
    assert_eq!(problem_type(STALE), Some("/problems/iam_stale"));
    assert_eq!(problem_type(BARE), None);
}

#[test]
fn an_answer_with_no_body_has_no_trailing_colon_and_is_read_the_same() {
    assert_eq!(status_of("GET /x answered 502"), Some(502));
    assert_eq!(
        of_refusal("GET /x answered 502", true),
        Some("notification-service")
    );
}

#[test]
fn a_stale_proof_of_the_gateway_is_the_broker_and_a_propagating_policy_is_iam() {
    assert_eq!(of_refusal(STALE, false), Some("kafka"));
    assert_eq!(
        of_refusal(
            r#"answered 503: {"type":"/problems/iam_propagating"}"#,
            false
        ),
        Some("iam")
    );
}

#[test]
fn a_bad_gateway_is_the_service_only_when_the_recorder_could_not_reach_it() {
    assert_eq!(of_refusal(BARE, true), Some("notification-service"));
    assert_eq!(of_refusal(BARE, false), None);
    assert_eq!(
        of_refusal("GET /x answered 504: ", true),
        Some("notification-service")
    );
    assert_eq!(of_refusal("GET /x answered 401: ", true), None);
}

#[test]
fn the_503_of_a_node_that_is_starting_is_the_service_and_not_the_gateway() {
    let starting = r#"GET /api/events/stream answered 503: {"type":"about:blank","title":"Service Unavailable","status":503,"detail":"the node is starting"}"#;
    assert_eq!(of_refusal(starting, false), Some("notification-service"));
    assert_eq!(of_probe(starting, false), "notification-service");
    // The same words with another status, or inside a problem document of the gateway, are not the service's.
    assert_eq!(of_refusal(&starting.replace("503", "502"), false), None);
    assert_eq!(
        of_refusal(
            r#"answered 503: {"type":"/problems/iam_propagating","detail":"the node is starting"}"#,
            false
        ),
        Some("iam")
    );
}

#[test]
fn another_problem_document_of_the_gateway_stays_the_gateway() {
    let text = r#"answered 502: {"type":"/problems/upstream_overloaded"}"#;
    assert_eq!(of_refusal(text, true), None);
}

#[test]
fn a_readiness_failure_of_the_event_stream_is_the_broker() {
    let text = r#"answered 500: {"type":"/problems/dependency-unavailable","detail":"Event stream is not ready"}"#;
    assert_eq!(of_refusal(text, false), Some("kafka"));
    let other = r#"answered 500: {"type":"/problems/dependency-unavailable","detail":"Cache is not working"}"#;
    assert_eq!(of_refusal(other, false), None);
}

#[test]
fn a_probe_that_nobody_answered_is_the_recorder_and_a_problem_document_is_the_gateway() {
    assert_eq!(of_probe("answered 502: body", false), "recorder");
    assert_eq!(of_probe("answered 503: ", false), "recorder");
    assert_eq!(of_probe(STALE, false), "kafka");
    assert_eq!(
        of_probe(r#"answered 503: {"type":"/problems/route_missing"}"#, false),
        "gateway"
    );
    assert_eq!(of_probe("answered 502: ", true), "notification-service");
    assert!(RECORDER_HINT.contains("ORG_E2E_RECORDER_BIND"));
}

#[test]
fn a_failed_history_store_is_valkey_even_when_the_broker_timed_out_beside_it() {
    let log = "\"message\":\"history database call failed\",\"reason\":\"timeout\"\n\"message\":\"history kafka call failed\",\"reason\":\"timeout\"";
    assert_eq!(of_service_log(log), Some("valkey"));
}

#[test]
fn a_failed_broker_call_without_a_failed_store_is_kafka_and_a_quiet_log_is_nobody() {
    assert_eq!(
        of_service_log("\"message\":\"history kafka call failed\",\"reason\":\"broker\""),
        Some("kafka")
    );
    assert_eq!(
        of_service_log("\"message\":\"event tail failed\""),
        Some("kafka")
    );
    assert_eq!(of_service_log("\"message\":\"request completed\""), None);
    assert_eq!(of_service_log(""), None);
}

#[test]
fn a_record_that_the_broker_did_not_answer_in_time_is_the_broker() {
    assert_eq!(of_producer("no acknowledgement in time"), "kafka");
    assert_eq!(
        of_producer("the record could not be queued in time"),
        "kafka"
    );
    assert_eq!(
        of_producer("no answer from the connection in time"),
        "kafka"
    );
    assert_eq!(of_producer("not enough replicas"), "producer");
}

#[test]
fn only_the_lines_written_during_the_scenario_count() {
    let at = |second: u32| {
        format!("{{\"timestamp\":\"2026-12-08T13:48:{second:02}Z\",\"message\":\"m{second}\"}}")
    };
    let log = format!(
        "{}\nno timestamp here\n{}\n{}\n{}",
        at(1),
        at(5),
        at(11),
        at(30)
    );
    let from = "2026-12-08T13:48:04Z".parse().expect("a time");
    let to = "2026-12-08T13:48:09Z".parse().expect("a time");
    let within = lines_within(&log, from, to);
    assert!(within.contains("m5") && within.contains("m11"), "{within}");
    assert!(
        !within.contains("m1\"") && !within.contains("m30"),
        "{within}"
    );
    assert!(!within.contains("no timestamp"), "{within}");
}

#[test]
fn a_connection_that_the_service_refused_or_reset_is_recognised() {
    assert!(service_refused(
        "GET /x: the connection failed: Connection reset by peer (os error 104)"
    ));
    assert!(service_refused(
        "tcp connect error: Connection refused (os error 111)"
    ));
    assert!(!service_refused("GET /x answered 502: "));
}

#[test]
fn a_line_with_a_suppressed_count_covers_the_time_back_to_the_previous_line_of_its_message() {
    let line = |second: u32, message: &str, suppressed: &str| {
        format!(
            "{{\"timestamp\":\"2026-12-08T13:48:{second:02}Z\",\"fields\":{{\"message\":\"{message}\"{suppressed}}}}}"
        )
    };
    let counted = ",\"suppressed\":7";
    let from = "2026-12-08T13:48:20Z".parse().expect("a time");
    let to = "2026-12-08T13:48:21Z".parse().expect("a time");
    // The previous line of the message is at 14, the counted one at 30: the stretch 14-30 covers the window 20-21.
    let log = format!("{}\n{}", line(14, "m", ""), line(30, "m", counted));
    assert!(lines_within(&log, from, to).contains(":30Z"));
    // With no count it does not.
    let log = format!("{}\n{}", line(14, "m", ""), line(30, "m", ""));
    assert_eq!(lines_within(&log, from, to), "");
    // The look back is bounded: a previous line 30 s earlier reaches only 10 s back (from 40, not before 30).
    let log = format!("{}\n{}", line(1, "m", ""), line(40, "m", counted));
    assert_eq!(lines_within(&log, from, to), "");
    // A previous line of another message does not count: the stretch is 10 s at most, 30-10=20 reaches the window.
    let log = format!("{}\n{}", line(29, "other", ""), line(30, "m", counted));
    assert!(lines_within(&log, from, to).contains(":30Z"));
    // A counted line whose stretch begins after the window is out (a later scenario).
    let log = format!("{}\n{}", line(25, "m", ""), line(30, "m", counted));
    assert!(!lines_within(&log, from, to).contains(":30Z"));
}

#[test]
fn the_failures_a_counted_line_dropped_lie_after_the_previous_line_not_before_the_counted_one() {
    let line = |second: u32, suppressed: &str| {
        format!(
            "{{\"timestamp\":\"2026-12-08T13:48:{second:02}Z\",\"fields\":{{\"message\":\"m\"{suppressed}}}}}"
        )
    };
    // An intermittent fault: a line at 5 s, the next failure only at 40 s, with its count.
    let log = format!("{}\n{}", line(5, ""), line(40, ",\"suppressed\":3"));
    let window = |from: &str, to: &str| {
        lines_within(
            &log,
            from.parse().expect("a time"),
            to.parse().expect("a time"),
        )
    };
    // The drops lie in 5-15 s: a window at 8-9 s keeps the counted line.
    assert!(window("2026-12-08T13:48:08Z", "2026-12-08T13:48:09Z").contains(":40Z"));
    // The ten seconds before the counted line (30-40 s) hold none of them: a window at 32-33 s does not.
    assert_eq!(window("2026-12-08T13:48:32Z", "2026-12-08T13:48:33Z"), "");
}

#[test]
fn a_lost_stream_is_recognised_in_the_texts_of_the_clients() {
    for text in [
        "the stream ended (close code none, clean false) where nothing was due",
        "the connection failed: reset",
        "the connection ended with no close frame",
        "the peer closed the socket with code 1013",
        "Connection reset by peer",
    ] {
        assert!(crate::attribution::is_stream_loss(text), "{text}");
    }
    assert!(!crate::attribution::is_stream_loss(
        "event e1 did not arrive"
    ));
}
