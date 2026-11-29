use std::sync::Arc;
use std::time::Duration;

use rstest::rstest;

use super::{NoMetrics, ReadOperation, StreamMetrics, Transport};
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
