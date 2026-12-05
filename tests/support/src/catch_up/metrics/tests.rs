use event_stream_domain::{CatchUpFrame, CatchUpMetrics as _, CatchUpOutcome};

use super::RecordingCatchUpMetrics;

#[test]
fn the_recorder_counts_streams_and_frames_by_their_label() {
    let metrics = RecordingCatchUpMetrics::new();
    let shared = metrics.clone();

    shared.stream(CatchUpOutcome::Live);
    shared.stream(CatchUpOutcome::Live);
    shared.stream(CatchUpOutcome::Reset);
    shared.frames(CatchUpFrame::Replayed, 3);
    shared.frames(CatchUpFrame::Replayed, 2);

    assert_eq!(metrics.stream_count(CatchUpOutcome::Live), 2);
    assert_eq!(metrics.stream_count(CatchUpOutcome::Reset), 1);
    assert_eq!(metrics.stream_count(CatchUpOutcome::Behind), 0);
    assert_eq!(metrics.frame_count(CatchUpFrame::Replayed), 5);
    assert_eq!(metrics.frame_count(CatchUpFrame::FloorDropped), 0);
}
