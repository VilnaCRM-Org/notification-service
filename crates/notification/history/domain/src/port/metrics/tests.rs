use std::sync::Arc;

use rstest::rstest;

use super::{HistoryMetrics, NoMetrics, PublishOutcome, SkipReason};

#[rstest]
#[case::not_scoped(SkipReason::NotScoped, "not_scoped")]
#[case::type_not_stored(SkipReason::TypeNotStored, "type_not_stored")]
#[case::invalid(SkipReason::Invalid, "invalid")]
#[case::too_large(SkipReason::TooLarge, "too_large")]
#[case::expired(SkipReason::Expired, "expired")]
#[case::duplicate(SkipReason::Duplicate, "duplicate")]
#[case::over_cap(SkipReason::OverCap, "over_cap")]
fn a_skip_reason_has_its_label(#[case] reason: SkipReason, #[case] label: &str) {
    assert_eq!(reason.label(), label);
}

#[test]
fn every_skip_reason_is_listed_once_in_label_order() {
    let labels: Vec<_> = SkipReason::ALL
        .iter()
        .map(|reason| reason.label())
        .collect();
    let mut sorted = labels.clone();
    sorted.sort_unstable();
    sorted.dedup();

    assert_eq!(labels, sorted);
    assert_eq!(labels.len(), 7);
}

#[rstest]
#[case::published(PublishOutcome::Published, "published")]
#[case::failed(PublishOutcome::Failed, "failed")]
fn an_outcome_has_its_label(#[case] outcome: PublishOutcome, #[case] label: &str) {
    assert_eq!(outcome.label(), label);
}

#[test]
fn every_outcome_is_listed_once_in_label_order() {
    let labels: Vec<_> = PublishOutcome::ALL
        .iter()
        .map(|outcome| outcome.label())
        .collect();

    assert_eq!(labels, ["failed", "published"]);
}

#[test]
fn the_metrics_that_record_nothing_accept_every_call() {
    let metrics: Arc<dyn HistoryMetrics> = Arc::new(NoMetrics);

    metrics.stored(3);
    metrics.skipped(SkipReason::Invalid);
    metrics.unread_published(PublishOutcome::Published);
    metrics.database_up(true);
    metrics.consumer_lag(4);

    assert_eq!(NoMetrics, NoMetrics);
}
