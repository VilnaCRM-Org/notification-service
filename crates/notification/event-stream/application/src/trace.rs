//! The span of the delivery of an event, parented by the producer's trace.
//!
//! A record that carries a valid `traceparent` header opens the span `event.deliver` while the tail
//! holds the event and hands it to the subscribers, so one trace spans producer, Kafka and
//! delivery. A [`TraceLink`] makes the producer's span the parent of that span; the composition
//! root supplies the one that speaks OpenTelemetry. A record without a trace opens no span: the
//! node starts no trace of its own for it.

use std::fmt::Debug;

use event_stream_domain::{StoredEvent, TraceParent};
use tracing::Span;

/// Makes the span of a delivery a child of the span a `traceparent` names.
pub trait TraceLink: Debug + Send + Sync {
    /// Sets `parent` as the remote parent of `span`.
    fn adopt(&self, span: &Span, parent: &TraceParent);
}

/// The link that adopts nothing: the default of a node without a trace exporter.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NoTraceLink;

impl TraceLink for NoTraceLink {
    fn adopt(&self, _span: &Span, _parent: &TraceParent) {}
}

/// The name of the span of a delivery.
pub const DELIVERY_SPAN: &str = "event.deliver";

/// The span of the delivery of `event`, a child of `parent` through `link`; a disabled span when
/// the record carried no trace.
///
/// Its fields are the event type, the event id and the id on the wire, and `subscribers.behind`,
/// which the delivery records once the hub has queued the event. The value of the event never
/// becomes a field.
#[must_use]
pub fn delivery_span(
    event: &StoredEvent,
    parent: Option<&TraceParent>,
    link: &dyn TraceLink,
) -> Span {
    let Some(parent) = parent else {
        return Span::none();
    };
    let sequence = event.sequence.value();
    let (kind, id) = (&event.event_type, event.id);
    let behind = tracing::field::Empty;
    let span = tracing::info_span!("event.deliver", event.r#type = %kind, event.id = %id, event.sequence = sequence, subscribers.behind = behind);
    link.adopt(&span, parent);
    span
}

#[cfg(test)]
mod tests;
