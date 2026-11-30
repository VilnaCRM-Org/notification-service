use std::time::Duration;

use event_stream_domain::{EventType, ReadOperation, StreamMetrics as _, Transport};

use super::{MetricCall, RecordingMetrics};

#[test]
fn every_call_is_recorded_in_order_and_a_clone_sees_it() {
    let metrics = RecordingMetrics::new();
    let clone = metrics.clone();
    let kind = EventType::new("a.b".to_owned()).unwrap();

    clone.event_in(&kind);
    clone.event_delivered(&kind, 2);
    clone.fan_out(Duration::ZERO);
    clone.subscribers_behind(1);
    clone.record_rejected("shape");
    clone.retention_loss();
    clone.slow_client_disconnected(Transport::Ws);
    clone.kafka_read_failed(ReadOperation::Seek);
    clone.connection_opened(Transport::Sse);
    clone.connection_closed(Transport::Sse);
    clone.replay_queued();
    clone.replay_dequeued();

    assert_eq!(
        metrics.calls(),
        vec![
            MetricCall::EventIn("a.b".to_owned()),
            MetricCall::EventDelivered("a.b".to_owned(), 2),
            MetricCall::FanOut,
            MetricCall::SubscribersBehind(1),
            MetricCall::RecordRejected("shape"),
            MetricCall::RetentionLoss,
            MetricCall::SlowClientDisconnected(Transport::Ws),
            MetricCall::KafkaReadFailed(ReadOperation::Seek),
            MetricCall::ConnectionOpened(Transport::Sse),
            MetricCall::ConnectionClosed(Transport::Sse),
            MetricCall::ReplayQueued,
            MetricCall::ReplayDequeued,
        ]
    );
    assert_eq!(metrics.count(&MetricCall::RetentionLoss), 1);
    assert_eq!(metrics.count(&MetricCall::ReplayQueued), 1);
}
