use std::sync::Arc;
use std::time::Duration;

use rstest::rstest;

use super::{
    IamClosureReason, IamHeader, IamMetrics, IamOutcome, NoIamMetrics, NoMetrics, ReadOperation,
    StreamMetrics, Transport,
};
use crate::value_object::event_type::EventType;

#[rstest]
#[case::sse(Transport::Sse, "sse")]
#[case::ws(Transport::Ws, "ws")]
#[case::graphql(Transport::GraphqlSse, "graphql-sse")]
fn a_transport_has_its_label(#[case] transport: Transport, #[case] label: &str) {
    assert_eq!(transport.label(), label);
}

#[test]
fn every_transport_is_listed_once_in_label_order() {
    let labels: Vec<_> = Transport::ALL
        .iter()
        .map(|transport| transport.label())
        .collect();
    let mut sorted = labels.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(labels, sorted);
    assert_eq!(labels.len(), 3);
}

#[rstest]
#[case::metadata(ReadOperation::Metadata, "metadata")]
#[case::watermarks(ReadOperation::Watermarks, "watermarks")]
#[case::fetch(ReadOperation::Fetch, "fetch")]
#[case::seek(ReadOperation::Seek, "seek")]
#[case::replay(ReadOperation::Replay, "replay")]
fn an_operation_has_its_label(#[case] operation: ReadOperation, #[case] label: &str) {
    assert_eq!(operation.label(), label);
}

#[test]
fn every_operation_is_listed_once_in_label_order() {
    let labels: Vec<_> = ReadOperation::ALL
        .iter()
        .map(|operation| operation.label())
        .collect();
    let mut sorted = labels.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(labels, sorted);
    assert_eq!(labels.len(), 5);
}

#[test]
fn no_metrics_accepts_every_call_as_a_trait_object() {
    let metrics: Arc<dyn StreamMetrics> = Arc::new(NoMetrics);
    let event_type = EventType::new("user.created".to_owned()).unwrap();
    metrics.event_in(&event_type);
    metrics.event_delivered(&event_type, 3);
    metrics.fan_out(Duration::from_millis(1));
    metrics.subscribers_behind(1);
    metrics.record_rejected("invalid id");
    metrics.retention_loss();
    metrics.slow_client_disconnected(Transport::Ws);
    metrics.kafka_read_failed(ReadOperation::Fetch);
    metrics.connection_opened(Transport::Sse);
    metrics.connection_closed(Transport::Sse);
    metrics.replay_queued();
    metrics.replay_dequeued();
    assert_eq!(format!("{NoMetrics:?}"), "NoMetrics");
}

#[rstest]
#[case::applied(IamOutcome::Applied, "applied")]
#[case::ignored(IamOutcome::Ignored, "ignored")]
#[case::rejected(IamOutcome::Rejected, "rejected")]
fn an_outcome_has_its_label(#[case] outcome: IamOutcome, #[case] label: &str) {
    assert_eq!(outcome.label(), label);
}

#[rstest]
#[case::session(IamClosureReason::Session, "session")]
#[case::user(IamClosureReason::User, "user")]
#[case::global(IamClosureReason::Global, "global")]
#[case::gap(IamClosureReason::Gap, "gap")]
fn a_reason_has_its_label(#[case] reason: IamClosureReason, #[case] label: &str) {
    assert_eq!(reason.label(), label);
}

#[rstest]
#[case::subject(IamHeader::Subject, "subject")]
#[case::kind(IamHeader::SubjectKind, "subject_kind")]
#[case::session(IamHeader::Session, "session")]
#[case::version(IamHeader::PolicyVersion, "policy_version")]
fn a_header_has_its_label(#[case] header: IamHeader, #[case] label: &str) {
    assert_eq!(header.label(), label);
}

#[test]
fn every_iam_label_set_is_listed_once_in_label_order() {
    fn ordered(labels: &[&'static str], len: usize) {
        let mut sorted = labels.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(labels, sorted.as_slice());
        assert_eq!(labels.len(), len);
    }
    ordered(&IamOutcome::ALL.map(IamOutcome::label), 3);
    ordered(&IamClosureReason::ALL.map(IamClosureReason::label), 4);
    ordered(&IamHeader::ALL.map(IamHeader::label), 4);
}

#[test]
fn no_iam_metrics_accepts_every_call_as_a_trait_object() {
    let metrics: Arc<dyn IamMetrics> = Arc::new(NoIamMetrics);
    metrics.iam_event(IamOutcome::Applied);
    metrics.iam_streams_closed(IamClosureReason::Gap, 2);
    metrics.iam_tail_up(true);
    metrics.iam_lag(4);
    metrics.iam_close_duration(Duration::from_millis(1));
    metrics.iam_restarted();
    metrics.iam_header_invalid(IamHeader::Session);
    assert_eq!(format!("{NoIamMetrics:?}"), "NoIamMetrics");
}
