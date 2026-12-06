use std::sync::Arc;

use rstest::rstest;

use super::{
    CatchUpFrameKind, CatchUpMode, CatchUpResult, CatchUpStreamOutcome, HistoryMetrics, NoMetrics,
    PublishOutcome, SkipReason,
};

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
    metrics.catch_up_request(CatchUpMode::After, CatchUpResult::Ok);
    metrics.catch_up_stream(CatchUpStreamOutcome::Live);
    metrics.catch_up_frames(CatchUpFrameKind::Replayed, 2);

    assert_eq!(NoMetrics, NoMetrics);
}

#[rstest]
#[case::list(CatchUpMode::List, "list")]
#[case::after(CatchUpMode::After, "after")]
#[case::since(CatchUpMode::Since, "since")]
fn a_catch_up_mode_has_its_label(#[case] mode: CatchUpMode, #[case] label: &str) {
    assert_eq!(mode.label(), label);
}

#[test]
fn every_catch_up_mode_is_listed_once_in_label_order() {
    let labels: Vec<_> = CatchUpMode::ALL.iter().map(|mode| mode.label()).collect();

    assert_eq!(labels, ["after", "list", "since"]);
}

#[rstest]
#[case::ok(CatchUpResult::Ok, "ok")]
#[case::gap(CatchUpResult::RetentionGap, "retention_gap")]
#[case::unknown(CatchUpResult::CursorUnknown, "cursor_unknown")]
fn a_catch_up_result_has_its_label(#[case] result: CatchUpResult, #[case] label: &str) {
    assert_eq!(result.label(), label);
}

#[test]
fn every_catch_up_result_is_listed_once_in_label_order() {
    let labels: Vec<_> = CatchUpResult::ALL
        .iter()
        .map(|result| result.label())
        .collect();

    assert_eq!(labels, ["cursor_unknown", "ok", "retention_gap"]);
}

#[rstest]
#[case::live(CatchUpStreamOutcome::Live, "live")]
#[case::behind(CatchUpStreamOutcome::Behind, "behind")]
#[case::reset(CatchUpStreamOutcome::Reset, "reset")]
#[case::unavailable(CatchUpStreamOutcome::Unavailable, "unavailable")]
fn a_catch_up_stream_outcome_has_its_label(
    #[case] outcome: CatchUpStreamOutcome,
    #[case] label: &str,
) {
    assert_eq!(outcome.label(), label);
}

#[test]
fn every_catch_up_stream_outcome_is_listed_once_in_label_order() {
    let labels: Vec<_> = CatchUpStreamOutcome::ALL
        .iter()
        .map(|outcome| outcome.label())
        .collect();

    assert_eq!(labels, ["behind", "live", "reset", "unavailable"]);
}

#[rstest]
#[case::replayed(CatchUpFrameKind::Replayed, "replayed")]
#[case::dropped(CatchUpFrameKind::FloorDropped, "floor_dropped")]
fn a_catch_up_frame_kind_has_its_label(#[case] kind: CatchUpFrameKind, #[case] label: &str) {
    assert_eq!(kind.label(), label);
}

#[test]
fn every_catch_up_frame_kind_is_listed_once_in_label_order() {
    let labels: Vec<_> = CatchUpFrameKind::ALL
        .iter()
        .map(|kind| kind.label())
        .collect();

    assert_eq!(labels, ["floor_dropped", "replayed"]);
}
