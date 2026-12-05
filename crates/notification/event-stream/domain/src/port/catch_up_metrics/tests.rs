use std::sync::Arc;

use super::{CatchUpFrame, CatchUpMetrics, CatchUpOutcome, NoCatchUpMetrics};

#[test]
fn an_outcome_has_its_label_and_the_list_is_in_label_order() {
    let labels: Vec<_> = CatchUpOutcome::ALL.iter().map(|o| o.label()).collect();

    assert_eq!(labels, ["behind", "live", "reset", "unavailable"]);
}

#[test]
fn a_frame_kind_has_its_label_and_the_list_is_in_label_order() {
    let labels: Vec<_> = CatchUpFrame::ALL.iter().map(|kind| kind.label()).collect();

    assert_eq!(labels, ["floor_dropped", "replayed"]);
}

#[test]
fn the_metrics_that_record_nothing_accept_every_call() {
    let metrics: Arc<dyn CatchUpMetrics> = Arc::new(NoCatchUpMetrics);

    for outcome in CatchUpOutcome::ALL {
        metrics.stream(outcome);
    }
    for kind in CatchUpFrame::ALL {
        metrics.frames(kind, 3);
    }

    assert_eq!(format!("{metrics:?}"), "NoCatchUpMetrics");
}
