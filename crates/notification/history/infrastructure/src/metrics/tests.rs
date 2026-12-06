use history_domain::{
    CatchUpFrameKind, CatchUpMode, CatchUpResult, CatchUpStreamOutcome, HistoryMetrics as _,
    PublishOutcome, SkipReason,
};

use super::PrometheusHistoryMetrics;

fn sample<'a>(text: &'a str, series: &str) -> &'a str {
    text.lines()
        .find_map(|line| {
            line.strip_prefix(series)
                .and_then(|rest| rest.strip_prefix(' '))
        })
        .unwrap_or_else(|| panic!("no sample {series} in\n{text}"))
}

#[test]
fn a_new_registry_exports_every_series_at_zero_with_the_database_down() {
    let text = PrometheusHistoryMetrics::default().render();

    assert_eq!(sample(&text, "notification_history_stored_total"), "0");
    assert_eq!(sample(&text, "notification_history_database_up"), "0");
    assert_eq!(sample(&text, "notification_history_consumer_lag"), "0");
    for reason in SkipReason::ALL {
        let series = format!(
            "notification_history_skipped_total{{reason=\"{}\"}}",
            reason.label()
        );
        assert_eq!(sample(&text, &series), "0");
    }
    for outcome in PublishOutcome::ALL {
        let series = format!(
            "notification_history_unread_published_total{{outcome=\"{}\"}}",
            outcome.label()
        );
        assert_eq!(sample(&text, &series), "0");
    }
    for mode in CatchUpMode::ALL {
        for result in CatchUpResult::ALL {
            let series = format!(
                "notification_catch_up_requests_total{{mode=\"{}\",outcome=\"{}\"}}",
                mode.label(),
                result.label()
            );
            assert_eq!(sample(&text, &series), "0");
        }
    }
    for outcome in CatchUpStreamOutcome::ALL {
        let series = format!(
            "notification_catch_up_streams_total{{outcome=\"{}\"}}",
            outcome.label()
        );
        assert_eq!(sample(&text, &series), "0");
    }
    for kind in CatchUpFrameKind::ALL {
        let series = format!(
            "notification_catch_up_frames_total{{kind=\"{}\"}}",
            kind.label()
        );
        assert_eq!(sample(&text, &series), "0");
    }
}

#[test]
fn every_call_of_the_port_moves_its_own_series() {
    let metrics = PrometheusHistoryMetrics::new();

    metrics.stored(3);
    metrics.stored(2);
    metrics.skipped(SkipReason::Invalid);
    metrics.skipped(SkipReason::Invalid);
    metrics.skipped(SkipReason::Expired);
    metrics.unread_published(PublishOutcome::Published);
    metrics.unread_published(PublishOutcome::Failed);
    metrics.unread_published(PublishOutcome::Failed);
    metrics.database_up(true);
    metrics.consumer_lag(11);
    metrics.catch_up_request(CatchUpMode::After, CatchUpResult::RetentionGap);
    metrics.catch_up_request(CatchUpMode::After, CatchUpResult::RetentionGap);
    metrics.catch_up_request(CatchUpMode::Since, CatchUpResult::CursorUnknown);
    metrics.catch_up_stream(CatchUpStreamOutcome::Reset);
    metrics.catch_up_stream(CatchUpStreamOutcome::Live);
    metrics.catch_up_stream(CatchUpStreamOutcome::Live);
    metrics.catch_up_frames(CatchUpFrameKind::Replayed, 3);
    metrics.catch_up_frames(CatchUpFrameKind::Replayed, 4);
    metrics.catch_up_frames(CatchUpFrameKind::FloorDropped, 1);
    let text = metrics.render();

    assert_eq!(sample(&text, "notification_history_stored_total"), "5");
    assert_eq!(
        sample(
            &text,
            "notification_history_skipped_total{reason=\"invalid\"}"
        ),
        "2"
    );
    assert_eq!(
        sample(
            &text,
            "notification_history_skipped_total{reason=\"expired\"}"
        ),
        "1"
    );
    assert_eq!(
        sample(
            &text,
            "notification_history_skipped_total{reason=\"duplicate\"}"
        ),
        "0"
    );
    assert_eq!(
        sample(
            &text,
            "notification_history_unread_published_total{outcome=\"published\"}"
        ),
        "1"
    );
    assert_eq!(
        sample(
            &text,
            "notification_history_unread_published_total{outcome=\"failed\"}"
        ),
        "2"
    );
    assert_eq!(sample(&text, "notification_history_database_up"), "1");
    assert_eq!(sample(&text, "notification_history_consumer_lag"), "11");
    let requests = "notification_catch_up_requests_total";
    assert_eq!(
        sample(
            &text,
            &format!("{requests}{{mode=\"after\",outcome=\"retention_gap\"}}")
        ),
        "2"
    );
    assert_eq!(
        sample(
            &text,
            &format!("{requests}{{mode=\"since\",outcome=\"cursor_unknown\"}}")
        ),
        "1"
    );
    assert_eq!(
        sample(
            &text,
            &format!("{requests}{{mode=\"list\",outcome=\"ok\"}}")
        ),
        "0"
    );
    let streams = "notification_catch_up_streams_total";
    assert_eq!(
        sample(&text, &format!("{streams}{{outcome=\"live\"}}")),
        "2"
    );
    assert_eq!(
        sample(&text, &format!("{streams}{{outcome=\"reset\"}}")),
        "1"
    );
    assert_eq!(
        sample(&text, &format!("{streams}{{outcome=\"behind\"}}")),
        "0"
    );
    let frames = "notification_catch_up_frames_total";
    assert_eq!(
        sample(&text, &format!("{frames}{{kind=\"replayed\"}}")),
        "7"
    );
    assert_eq!(
        sample(&text, &format!("{frames}{{kind=\"floor_dropped\"}}")),
        "1"
    );

    metrics.database_up(false);
    metrics.consumer_lag(0);
    let text = metrics.render();
    assert_eq!(sample(&text, "notification_history_database_up"), "0");
    assert_eq!(sample(&text, "notification_history_consumer_lag"), "0");
}

#[test]
fn the_exposition_declares_each_family_once_and_labels_only_by_fixed_values() {
    let metrics = PrometheusHistoryMetrics::new();
    metrics.stored(1);
    let text = metrics.render();

    let types = text
        .lines()
        .filter(|line| line.starts_with("# TYPE "))
        .count();
    let helps = text
        .lines()
        .filter(|line| line.starts_with("# HELP "))
        .count();
    assert_eq!((types, helps), (8, 8));

    let labelled: Vec<_> = text
        .lines()
        .filter(|line| !line.starts_with('#') && line.contains('{'))
        .collect();
    assert_eq!(
        labelled.len(),
        SkipReason::ALL.len()
            + PublishOutcome::ALL.len()
            + CatchUpMode::ALL.len() * CatchUpResult::ALL.len()
            + CatchUpStreamOutcome::ALL.len()
            + CatchUpFrameKind::ALL.len()
    );
    for line in labelled {
        let labels = line.split_once('{').unwrap().1.split_once('}').unwrap().0;
        assert!(
            ["reason=\"", "outcome=\"", "mode=\"", "kind=\""]
                .iter()
                .any(|name| labels.starts_with(name)),
            "{line}"
        );
    }
    assert!(text.lines().all(|line| !line.contains("owner")
        && !line.contains("userId")
        && !line.contains("cursor=")
        && !line.contains("param")));
}
