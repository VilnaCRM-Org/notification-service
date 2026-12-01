use std::sync::atomic::Ordering;
use std::time::Duration;

use event_stream_domain::{EventType, ReadOperation, StreamMetrics as _, Transport};
use rstest::rstest;

use super::{Counters, Exposition, OTHER_TYPE, PrometheusMetrics, seconds};

fn event_type(name: &str) -> EventType {
    EventType::new(name.to_owned()).unwrap()
}

fn registry() -> PrometheusMetrics {
    let catalog = [event_type("user.created"), event_type("user.deleted")];
    PrometheusMetrics::new(&catalog, &["invalid id", "missing value"])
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

#[rstest]
#[case::zero(0, "0.000000000")]
#[case::one(1, "0.000000001")]
#[case::micros(1_500, "0.000001500")]
#[case::second(1_000_000_000, "1.000000000")]
#[case::more(12_345_678_901, "12.345678901")]
fn nanoseconds_are_written_as_seconds(#[case] nanos: u64, #[case] text: &str) {
    assert_eq!(seconds(nanos), text);
}

#[test]
fn a_new_registry_declares_every_series_at_zero() {
    let text = exposition(&registry());

    assert_eq!(
        sample(
            &text,
            "notification_events_in_total{event_type=\"user.created\"}"
        ),
        "0"
    );
    assert_eq!(
        sample(
            &text,
            "notification_events_in_total{event_type=\"user.deleted\"}"
        ),
        "0"
    );
    assert_eq!(
        sample(
            &text,
            &format!("notification_events_in_total{{event_type=\"{OTHER_TYPE}\"}}")
        ),
        "0"
    );
    assert_eq!(
        sample(
            &text,
            "notification_records_rejected_total{reason=\"invalid id\"}"
        ),
        "0"
    );
    assert_eq!(sample(&text, "notification_retention_losses_total"), "0");
    assert_eq!(
        sample(&text, "notification_subscribers_fell_behind_total"),
        "0"
    );
    assert_eq!(sample(&text, "notification_replay_queue_depth"), "0");
    assert_eq!(
        sample(&text, "notification_fan_out_duration_seconds_count"),
        "0"
    );
    for transport in Transport::ALL {
        let label = transport.label();
        assert_eq!(
            sample(
                &text,
                &format!("notification_subscribers{{transport=\"{label}\"}}")
            ),
            "0"
        );
        assert_eq!(
            sample(
                &text,
                &format!("notification_slow_client_disconnects_total{{transport=\"{label}\"}}")
            ),
            "0"
        );
    }
    for operation in ReadOperation::ALL {
        let label = operation.label();
        assert_eq!(
            sample(
                &text,
                &format!("notification_kafka_read_errors_total{{operation=\"{label}\"}}")
            ),
            "0"
        );
    }
}

#[test]
fn an_event_is_counted_under_its_type_of_the_catalog() {
    let metrics = registry();
    metrics.event_in(&event_type("user.created"));
    metrics.event_in(&event_type("user.created"));
    metrics.event_in(&event_type("user.deleted"));
    metrics.event_delivered(&event_type("user.created"), 5);
    metrics.event_delivered(&event_type("user.deleted"), 1);

    let text = exposition(&metrics);

    assert_eq!(
        sample(
            &text,
            "notification_events_in_total{event_type=\"user.created\"}"
        ),
        "2"
    );
    assert_eq!(
        sample(
            &text,
            "notification_events_in_total{event_type=\"user.deleted\"}"
        ),
        "1"
    );
    assert_eq!(
        sample(
            &text,
            "notification_events_delivered_total{event_type=\"user.created\"}"
        ),
        "5"
    );
    assert_eq!(
        sample(
            &text,
            "notification_events_delivered_total{event_type=\"user.deleted\"}"
        ),
        "1"
    );
}

#[test]
fn a_type_outside_the_catalog_is_counted_as_other_and_never_gets_its_own_series() {
    let metrics = registry();
    metrics.event_in(&event_type("a.type.nobody.configured"));
    metrics.event_delivered(&event_type("another.one"), 2);

    let text = exposition(&metrics);

    assert_eq!(
        sample(
            &text,
            &format!("notification_events_in_total{{event_type=\"{OTHER_TYPE}\"}}")
        ),
        "1"
    );
    assert_eq!(
        sample(
            &text,
            &format!("notification_events_delivered_total{{event_type=\"{OTHER_TYPE}\"}}")
        ),
        "2"
    );
    assert!(!text.contains("nobody"));
    assert!(!text.contains("another.one"));
}

#[test]
fn a_delivery_to_more_subscribers_than_a_u64_saturates() {
    let metrics = registry();
    metrics.event_delivered(&event_type("user.created"), usize::MAX);
    let text = exposition(&metrics);
    assert_eq!(
        sample(
            &text,
            "notification_events_delivered_total{event_type=\"user.created\"}"
        ),
        u64::try_from(usize::MAX).unwrap().to_string()
    );
}

#[test]
fn fan_out_times_fall_into_cumulative_buckets_with_a_sum_and_a_count() {
    let metrics = registry();
    metrics.fan_out(Duration::from_micros(40));
    metrics.fan_out(Duration::from_micros(50));
    metrics.fan_out(Duration::from_micros(300));
    metrics.fan_out(Duration::from_secs(1));
    metrics.fan_out(Duration::from_secs(2));

    let text = exposition(&metrics);
    let bucket = |le: &str| {
        sample(
            &text,
            &format!("notification_fan_out_duration_seconds_bucket{{le=\"{le}\"}}"),
        )
    };

    assert_eq!(bucket("0.00005"), "2");
    assert_eq!(bucket("0.0001"), "2");
    assert_eq!(bucket("0.00025"), "2");
    assert_eq!(bucket("0.0005"), "3");
    assert_eq!(bucket("0.5"), "3");
    assert_eq!(bucket("1"), "4");
    assert_eq!(bucket("+Inf"), "5");
    assert_eq!(
        sample(&text, "notification_fan_out_duration_seconds_count"),
        "5"
    );
    assert_eq!(
        sample(&text, "notification_fan_out_duration_seconds_sum"),
        "3.000390000"
    );
}

#[test]
fn a_fan_out_beyond_u64_nanoseconds_lands_in_the_last_bucket() {
    let metrics = registry();
    metrics.fan_out(Duration::MAX);
    let text = exposition(&metrics);
    assert_eq!(
        sample(
            &text,
            "notification_fan_out_duration_seconds_bucket{le=\"1\"}"
        ),
        "0"
    );
    assert_eq!(
        sample(
            &text,
            "notification_fan_out_duration_seconds_bucket{le=\"+Inf\"}"
        ),
        "1"
    );
}

#[test]
fn every_bucket_label_is_the_bound_in_seconds() {
    for (bound, label) in super::BUCKETS {
        let written = seconds(bound);
        let trimmed = written.trim_end_matches('0').trim_end_matches('.');
        assert_eq!(trimmed, label);
    }
}

#[test]
fn rejected_records_are_counted_per_reason_including_a_reason_not_declared_up_front() {
    let metrics = registry();
    metrics.record_rejected("invalid id");
    metrics.record_rejected("invalid id");
    metrics.record_rejected("a later reason");

    let text = exposition(&metrics);

    assert_eq!(
        sample(
            &text,
            "notification_records_rejected_total{reason=\"invalid id\"}"
        ),
        "2"
    );
    assert_eq!(
        sample(
            &text,
            "notification_records_rejected_total{reason=\"missing value\"}"
        ),
        "0"
    );
    assert_eq!(
        sample(
            &text,
            "notification_records_rejected_total{reason=\"a later reason\"}"
        ),
        "1"
    );
}

#[test]
fn losses_behinds_disconnects_and_read_errors_are_counted() {
    let metrics = registry();
    metrics.retention_loss();
    metrics.retention_loss();
    metrics.subscribers_behind(3);
    metrics.subscribers_behind(4);
    metrics.slow_client_disconnected(Transport::Ws);
    metrics.kafka_read_failed(ReadOperation::Fetch);
    metrics.kafka_read_failed(ReadOperation::Fetch);
    metrics.kafka_read_failed(ReadOperation::Replay);

    let text = exposition(&metrics);

    assert_eq!(sample(&text, "notification_retention_losses_total"), "2");
    assert_eq!(
        sample(&text, "notification_subscribers_fell_behind_total"),
        "7"
    );
    assert_eq!(
        sample(
            &text,
            "notification_slow_client_disconnects_total{transport=\"ws\"}"
        ),
        "1"
    );
    assert_eq!(
        sample(
            &text,
            "notification_slow_client_disconnects_total{transport=\"sse\"}"
        ),
        "0"
    );
    assert_eq!(
        sample(
            &text,
            "notification_kafka_read_errors_total{operation=\"fetch\"}"
        ),
        "2"
    );
    assert_eq!(
        sample(
            &text,
            "notification_kafka_read_errors_total{operation=\"replay\"}"
        ),
        "1"
    );
    assert_eq!(
        sample(
            &text,
            "notification_kafka_read_errors_total{operation=\"seek\"}"
        ),
        "0"
    );
}

#[test]
fn connections_and_waiting_replays_go_up_and_down() {
    let metrics = registry();
    metrics.connection_opened(Transport::Sse);
    metrics.connection_opened(Transport::Sse);
    metrics.connection_opened(Transport::GraphqlSse);
    metrics.connection_closed(Transport::Sse);
    metrics.replay_queued();
    metrics.replay_queued();
    metrics.replay_dequeued();

    let text = exposition(&metrics);

    assert_eq!(
        sample(&text, "notification_subscribers{transport=\"sse\"}"),
        "1"
    );
    assert_eq!(
        sample(&text, "notification_subscribers{transport=\"graphql-sse\"}"),
        "1"
    );
    assert_eq!(
        sample(&text, "notification_subscribers{transport=\"ws\"}"),
        "0"
    );
    assert_eq!(sample(&text, "notification_replay_queue_depth"), "1");
}

#[test]
fn a_gauge_never_reads_below_zero() {
    let metrics = registry();
    metrics.connection_closed(Transport::Ws);
    metrics.replay_dequeued();
    let text = exposition(&metrics);
    assert_eq!(
        sample(&text, "notification_subscribers{transport=\"ws\"}"),
        "0"
    );
    assert_eq!(sample(&text, "notification_replay_queue_depth"), "0");
}

#[test]
fn every_family_has_one_help_and_one_type_line_before_its_samples() {
    let text = exposition(&registry());
    let families = [
        ("notification_events_in_total", "counter"),
        ("notification_events_delivered_total", "counter"),
        ("notification_fan_out_duration_seconds", "histogram"),
        ("notification_subscribers_fell_behind_total", "counter"),
        ("notification_records_rejected_total", "counter"),
        ("notification_retention_losses_total", "counter"),
        ("notification_slow_client_disconnects_total", "counter"),
        ("notification_kafka_read_errors_total", "counter"),
        ("notification_subscribers", "gauge"),
        ("notification_replay_queue_depth", "gauge"),
    ];
    for (name, kind) in families {
        assert_eq!(
            text.matches(&format!("# TYPE {name} {kind}\n")).count(),
            1,
            "{name}"
        );
        assert_eq!(
            text.matches(&format!("# HELP {name} ")).count(),
            1,
            "{name}"
        );
    }
    assert!(text.ends_with('\n'));
}

#[test]
fn the_registry_is_shared_between_threads() {
    let metrics = std::sync::Arc::new(registry());
    let handles: Vec<_> = (0..4)
        .map(|_index| {
            let metrics = std::sync::Arc::clone(&metrics);
            std::thread::spawn(move || {
                for _ in 0..250 {
                    metrics.event_in(&event_type("user.created"));
                    metrics.record_rejected("invalid id");
                }
            })
        })
        .collect();
    for handle in handles {
        handle.join().unwrap();
    }
    let text = exposition(&metrics);
    assert_eq!(
        sample(
            &text,
            "notification_events_in_total{event_type=\"user.created\"}"
        ),
        "1000"
    );
    assert_eq!(
        sample(
            &text,
            "notification_records_rejected_total{reason=\"invalid id\"}"
        ),
        "1000"
    );
}

#[test]
fn a_key_outside_the_fixed_set_of_a_counter_group_is_ignored() {
    let counters = Counters::new([1_u8]);

    counters.add(2, 5);
    counters.add(1, 3);

    assert_eq!(counters.0.len(), 1);
    assert_eq!(counters.0[&1].load(Ordering::Relaxed), 3);
}

#[test]
fn a_connection_of_a_transport_that_is_not_registered_changes_nothing() {
    let mut metrics = registry();
    metrics.connections.remove(&Transport::Ws);

    metrics.connection_opened(Transport::Ws);
    metrics.connection_opened(Transport::Sse);
    metrics.connection_closed(Transport::Ws);

    let text = exposition(&metrics);
    assert_eq!(
        sample(&text, "notification_subscribers{transport=\"sse\"}"),
        "1"
    );
    assert!(!text.contains("notification_subscribers{transport=\"ws\"}"));
}
