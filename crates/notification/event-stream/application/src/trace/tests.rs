use std::sync::{Arc, Mutex};

use event_stream_domain::TraceParent;
use test_support::fixture::stored_event;
use test_support::span::SpanRecorder;
use tracing::Span;

use super::{DELIVERY_SPAN, NoTraceLink, TraceLink, delivery_span};

const PARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

fn parent() -> TraceParent {
    TraceParent::parse(PARENT.as_bytes()).unwrap()
}

/// Remembers every parent it was asked to adopt.
#[derive(Debug, Default)]
struct Adopted(Mutex<Vec<String>>);

impl TraceLink for Adopted {
    fn adopt(&self, _span: &Span, parent: &TraceParent) {
        self.0.lock().unwrap().push(parent.to_string());
    }
}

#[test]
fn a_record_with_a_trace_opens_the_span_of_its_delivery_and_links_it_to_the_producer() {
    let (recorder, _guard) = SpanRecorder::install();
    let event = stored_event(7, "user.created", r#"{"secret":"value"}"#);
    let link = Adopted::default();

    let span = delivery_span(&event, Some(&parent()), &link);

    assert!(!span.is_none());
    assert_eq!(*link.0.lock().unwrap(), vec![PARENT.to_owned()]);
    let spans = recorder.spans();
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].name, DELIVERY_SPAN);
    assert_eq!(spans[0].field("event.type"), Some("user.created"));
    assert_eq!(
        spans[0].field("event.id"),
        Some(event.id.to_string().as_str())
    );
    assert_eq!(spans[0].field("event.sequence"), Some("7"));
    assert!(
        spans[0]
            .fields
            .iter()
            .all(|(_name, value)| !value.contains("secret")),
        "the value of an event is never a field"
    );
}

#[test]
fn a_record_without_a_trace_opens_no_span_and_links_nothing() {
    let (recorder, _guard) = SpanRecorder::install();
    let event = stored_event(7, "user.created", "{}");
    let link = Adopted::default();

    let span = delivery_span(&event, None, &link);

    assert!(span.is_none());
    assert!(link.0.lock().unwrap().is_empty());
    assert_eq!(recorder.spans().len(), 0);
}

#[test]
fn the_default_link_adopts_nothing_and_is_a_shared_trait_object() {
    let (recorder, _guard) = SpanRecorder::install();
    let event = stored_event(1, "a", "{}");
    let link: Arc<dyn TraceLink> = Arc::new(NoTraceLink);

    let span = delivery_span(&event, Some(&parent()), link.as_ref());
    span.record("subscribers.behind", 2_usize);

    assert_eq!(recorder.spans()[0].field("subscribers.behind"), Some("2"));
    assert_eq!(format!("{NoTraceLink:?}"), "NoTraceLink");
}
