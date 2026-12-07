use std::time::Duration;

use event_stream_domain::{
    IamClosureReason, IamHeader, IamMetrics as _, IamOutcome, StreamMetrics as _,
};

use super::super::{Exposition, PrometheusMetrics};

fn registry() -> PrometheusMetrics {
    PrometheusMetrics::new(&[], &[])
}

fn exposition(metrics: &PrometheusMetrics) -> String {
    let mut out = Exposition::new();
    metrics.write(&mut out);
    out.finish()
}

fn sample<'a>(text: &'a str, series: &str) -> &'a str {
    text.lines()
        .find_map(|line| {
            line.strip_prefix(series)
                .and_then(|rest| rest.strip_prefix(' '))
        })
        .unwrap_or_else(|| panic!("no sample {series} in\n{text}"))
}

fn iam_lines(text: &str) -> Vec<&str> {
    text.lines()
        .filter(|line| line.contains("notification_iam_"))
        .collect()
}

#[test]
fn a_new_registry_declares_the_seven_families_at_their_initial_value() {
    let text = exposition(&registry());

    for outcome in IamOutcome::ALL {
        let label = outcome.label();
        assert_eq!(
            sample(
                &text,
                &format!("notification_iam_events_in_total{{outcome=\"{label}\"}}")
            ),
            "0"
        );
    }
    for reason in IamClosureReason::ALL {
        let label = reason.label();
        assert_eq!(
            sample(
                &text,
                &format!("notification_iam_streams_closed_total{{reason=\"{label}\"}}")
            ),
            "0"
        );
    }
    for header in IamHeader::ALL {
        let label = header.label();
        assert_eq!(
            sample(
                &text,
                &format!("notification_iam_identity_headers_invalid_total{{header=\"{label}\"}}")
            ),
            "0"
        );
    }
    assert_eq!(sample(&text, "notification_iam_events_tail_up"), "0");
    assert_eq!(sample(&text, "notification_iam_events_lag"), "0");
    assert_eq!(sample(&text, "notification_iam_events_restarts_total"), "0");
    assert_eq!(
        sample(&text, "notification_iam_close_duration_seconds_count"),
        "0"
    );
    assert_eq!(
        sample(&text, "notification_iam_close_duration_seconds_sum"),
        "0.000000000"
    );
}

#[test]
fn each_family_has_its_type_line() {
    let text = exposition(&registry());
    for (name, kind) in [
        ("notification_iam_events_in_total", "counter"),
        ("notification_iam_streams_closed_total", "counter"),
        ("notification_iam_events_tail_up", "gauge"),
        ("notification_iam_events_lag", "gauge"),
        ("notification_iam_close_duration_seconds", "histogram"),
        ("notification_iam_events_restarts_total", "counter"),
        ("notification_iam_identity_headers_invalid_total", "counter"),
    ] {
        assert!(
            text.lines()
                .any(|line| line == format!("# TYPE {name} {kind}")),
            "{name} {kind}"
        );
    }
}

#[test]
fn an_event_is_counted_under_its_outcome() {
    let metrics = registry();
    metrics.iam_event(IamOutcome::Applied);
    metrics.iam_event(IamOutcome::Applied);
    metrics.iam_event(IamOutcome::Rejected);

    let text = exposition(&metrics);

    assert_eq!(
        sample(
            &text,
            "notification_iam_events_in_total{outcome=\"applied\"}"
        ),
        "2"
    );
    assert_eq!(
        sample(
            &text,
            "notification_iam_events_in_total{outcome=\"ignored\"}"
        ),
        "0"
    );
    assert_eq!(
        sample(
            &text,
            "notification_iam_events_in_total{outcome=\"rejected\"}"
        ),
        "1"
    );
}

#[test]
fn closed_streams_are_added_under_their_reason() {
    let metrics = registry();
    metrics.iam_streams_closed(IamClosureReason::Session, 3);
    metrics.iam_streams_closed(IamClosureReason::Session, 2);
    metrics.iam_streams_closed(IamClosureReason::Gap, 7);

    let text = exposition(&metrics);

    assert_eq!(
        sample(
            &text,
            "notification_iam_streams_closed_total{reason=\"session\"}"
        ),
        "5"
    );
    assert_eq!(
        sample(
            &text,
            "notification_iam_streams_closed_total{reason=\"gap\"}"
        ),
        "7"
    );
    assert_eq!(
        sample(
            &text,
            "notification_iam_streams_closed_total{reason=\"user\"}"
        ),
        "0"
    );
    assert_eq!(
        sample(
            &text,
            "notification_iam_streams_closed_total{reason=\"global\"}"
        ),
        "0"
    );
}

#[test]
fn the_tail_up_gauge_follows_the_last_state() {
    let metrics = registry();
    metrics.iam_tail_up(true);
    assert_eq!(
        sample(&exposition(&metrics), "notification_iam_events_tail_up"),
        "1"
    );
    metrics.iam_tail_up(false);
    assert_eq!(
        sample(&exposition(&metrics), "notification_iam_events_tail_up"),
        "0"
    );
}

#[test]
fn the_lag_gauge_follows_the_last_value() {
    let metrics = registry();
    metrics.iam_lag(42);
    assert_eq!(
        sample(&exposition(&metrics), "notification_iam_events_lag"),
        "42"
    );
    metrics.iam_lag(3);
    assert_eq!(
        sample(&exposition(&metrics), "notification_iam_events_lag"),
        "3"
    );
}

#[test]
fn a_restart_is_counted() {
    let metrics = registry();
    metrics.iam_restarted();
    metrics.iam_restarted();
    assert_eq!(
        sample(
            &exposition(&metrics),
            "notification_iam_events_restarts_total"
        ),
        "2"
    );
}

#[test]
fn an_invalid_header_is_counted_under_its_name() {
    let metrics = registry();
    metrics.iam_header_invalid(IamHeader::PolicyVersion);
    metrics.iam_header_invalid(IamHeader::PolicyVersion);
    metrics.iam_header_invalid(IamHeader::SubjectKind);

    let text = exposition(&metrics);

    let series = |name: &str| {
        format!("notification_iam_identity_headers_invalid_total{{header=\"{name}\"}}")
    };
    assert_eq!(sample(&text, &series("policy_version")), "2");
    assert_eq!(sample(&text, &series("subject_kind")), "1");
    assert_eq!(sample(&text, &series("subject")), "0");
    assert_eq!(sample(&text, &series("session")), "0");
}

#[test]
fn the_close_duration_is_a_histogram_with_the_buckets_of_the_fan_out() {
    let metrics = registry();
    metrics.iam_close_duration(Duration::from_micros(80));
    metrics.iam_close_duration(Duration::from_secs(2));
    metrics.fan_out(Duration::from_micros(80));

    let text = exposition(&metrics);

    let bounds = |family: &str| -> Vec<String> {
        text.lines()
            .filter_map(|line| line.strip_prefix(&format!("{family}_bucket{{le=\"")))
            .filter_map(|rest| rest.split('"').next())
            .map(str::to_owned)
            .collect()
    };
    let iam = bounds("notification_iam_close_duration_seconds");
    assert_eq!(iam.len(), 15);
    assert_eq!(iam, bounds("notification_fan_out_duration_seconds"));
    assert_eq!(
        sample(
            &text,
            "notification_iam_close_duration_seconds_bucket{le=\"0.00005\"}"
        ),
        "0"
    );
    assert_eq!(
        sample(
            &text,
            "notification_iam_close_duration_seconds_bucket{le=\"0.0001\"}"
        ),
        "1"
    );
    assert_eq!(
        sample(
            &text,
            "notification_iam_close_duration_seconds_bucket{le=\"1\"}"
        ),
        "1"
    );
    assert_eq!(
        sample(
            &text,
            "notification_iam_close_duration_seconds_bucket{le=\"+Inf\"}"
        ),
        "2"
    );
    assert_eq!(
        sample(&text, "notification_iam_close_duration_seconds_count"),
        "2"
    );
    assert_eq!(
        sample(&text, "notification_iam_close_duration_seconds_sum"),
        "2.000080000"
    );
}

#[test]
fn no_label_value_comes_from_a_record() {
    let fresh = iam_lines(&exposition(&registry())).len();
    let metrics = registry();
    for outcome in IamOutcome::ALL {
        metrics.iam_event(outcome);
    }
    for reason in IamClosureReason::ALL {
        metrics.iam_streams_closed(reason, 1);
    }
    for header in IamHeader::ALL {
        metrics.iam_header_invalid(header);
    }
    metrics.iam_close_duration(Duration::from_millis(1));
    let text = exposition(&metrics);
    let lines = iam_lines(&text);

    // Recording never adds a series: the set is the one declared at construction.
    assert_eq!(lines.len(), fresh);
    let labels: Vec<&str> = lines
        .iter()
        .filter(|line| !line.starts_with('#'))
        .filter_map(|line| line.split_once('{'))
        .filter_map(|(_name, rest)| rest.split_once('}'))
        .map(|(labels, _value)| labels)
        .collect();
    let allowed = [
        "outcome=\"applied\"",
        "outcome=\"ignored\"",
        "outcome=\"rejected\"",
        "reason=\"session\"",
        "reason=\"user\"",
        "reason=\"global\"",
        "reason=\"gap\"",
        "header=\"subject\"",
        "header=\"subject_kind\"",
        "header=\"session\"",
        "header=\"policy_version\"",
    ];
    for label in labels {
        assert!(
            allowed.contains(&label) || label.starts_with("le=\""),
            "{label}"
        );
    }
}
