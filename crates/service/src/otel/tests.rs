//! The export of the spans and the trace context in and out of headers, against an in-memory
//! exporter. The tests install a subscriber for their own thread only; the propagator they set
//! is the one the node sets too.

use axum::http::{HeaderMap, HeaderValue};
use event_stream_application::TraceLink as _;
use event_stream_domain::TraceParent;
use opentelemetry::trace::{SpanId, TraceId};
use opentelemetry::{Key, Value};
use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SpanData, SpanExporter};
use tracing::subscriber::DefaultGuard;
use tracing_subscriber::Layer as _;
use tracing_subscriber::filter::filter_fn;
use tracing_subscriber::layer::SubscriberExt as _;

use super::{
    OtelTraceLink, SERVICE_NAME, Tracing, adopt_request_context, is_exported, otlp_exporter,
    provider,
};
use crate::config::TracingConfig;

const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const PARENT: &str = "00f067aa0c4902b7";

fn sampled() -> String {
    format!("00-{TRACE}-{PARENT}-01")
}

fn unsampled() -> String {
    format!("00-{TRACE}-{PARENT}-00")
}

/// A node that exports to memory, with the subscriber of the service installed for this thread.
struct Node {
    exporter: InMemorySpanExporter,
    tracing: Tracing,
    _guard: DefaultGuard,
}

impl Node {
    fn new(ratio: f64) -> Self {
        let exporter = InMemorySpanExporter::default();
        let (tracing, tracer) = Tracing::start(provider(exporter.clone(), ratio));
        let layer = tracing_opentelemetry::layer()
            .with_tracer(tracer)
            .with_filter(filter_fn(is_exported));
        let guard =
            test_support::log::install_subscriber(tracing_subscriber::registry().with(layer));
        Self {
            exporter,
            tracing,
            _guard: guard,
        }
    }

    /// The spans exported so far, after a flush.
    fn exported(&self) -> Vec<SpanData> {
        self.tracing.flush().unwrap();
        self.exporter.get_finished_spans().unwrap()
    }
}

fn headers(traceparent: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert("traceparent", HeaderValue::from_str(traceparent).unwrap());
    headers
}

fn trace_id(hex: &str) -> TraceId {
    TraceId::from_hex(hex).unwrap()
}

fn span_id(hex: &str) -> SpanId {
    SpanId::from_hex(hex).unwrap()
}

#[test]
fn a_request_with_the_traceparent_of_the_gateway_continues_its_trace() {
    let node = Node::new(1.0);
    let span = tracing::info_span!(target: "service::http::trace", "http.request");

    adopt_request_context(&span, &headers(&sampled()));
    drop(span);

    let exported = node.exported();
    assert_eq!(exported.len(), 1);
    assert_eq!(exported[0].name, "http.request");
    assert_eq!(exported[0].span_context.trace_id(), trace_id(TRACE));
    assert_eq!(exported[0].parent_span_id, span_id(PARENT));
    assert!(exported[0].parent_span_is_remote);
    assert!(exported[0].span_context.is_sampled());
}

#[test]
fn a_request_without_the_header_starts_a_trace_of_its_own() {
    let node = Node::new(1.0);
    let span = tracing::info_span!(target: "service::http::trace", "http.request");

    adopt_request_context(&span, &HeaderMap::new());
    drop(span);

    let exported = node.exported();
    assert_eq!(exported.len(), 1);
    assert_eq!(exported[0].parent_span_id, SpanId::INVALID);
    assert_ne!(exported[0].span_context.trace_id(), trace_id(TRACE));
}

#[test]
fn a_header_that_is_not_a_traceparent_starts_a_trace_of_its_own() {
    let node = Node::new(1.0);
    let span = tracing::info_span!(target: "service::http::trace", "http.request");

    adopt_request_context(&span, &headers("not a traceparent"));
    drop(span);

    let exported = node.exported();
    assert_eq!(exported[0].parent_span_id, SpanId::INVALID);
}

#[test]
fn the_decision_of_the_caller_wins_over_the_ratio() {
    let node = Node::new(0.0);
    let kept = tracing::info_span!(target: "service::http::trace", "kept");
    adopt_request_context(&kept, &headers(&sampled()));
    drop(kept);
    let own = tracing::info_span!(target: "service::http::trace", "own");
    adopt_request_context(&own, &HeaderMap::new());
    drop(own);

    let exported = node.exported();

    assert_eq!(
        exported
            .iter()
            .map(|span| span.name.as_ref())
            .collect::<Vec<_>>(),
        ["kept"],
        "a ratio of 0 exports the traces the node starts and none other"
    );
}

#[test]
fn a_trace_the_caller_did_not_sample_is_not_exported_whatever_the_ratio() {
    let node = Node::new(1.0);
    let span = tracing::info_span!(target: "service::http::trace", "http.request");

    adopt_request_context(&span, &headers(&unsampled()));
    drop(span);

    assert_eq!(node.exported(), Vec::new());
}

#[test]
fn a_ratio_of_1_exports_every_trace_the_node_starts() {
    let node = Node::new(1.0);
    for _ in 0..5 {
        drop(tracing::info_span!(target: "service::http::trace", "own"));
    }

    assert_eq!(node.exported().len(), 5);
}

#[test]
fn the_delivery_of_a_record_continues_the_trace_of_the_producer() {
    let node = Node::new(1.0);
    let span = tracing::info_span!(target: "event_stream_application::tail", "event.deliver");
    let parent = TraceParent::parse(sampled().as_bytes()).unwrap();

    OtelTraceLink.adopt(&span, &parent);
    drop(span);

    let exported = node.exported();
    assert_eq!(exported.len(), 1);
    assert_eq!(exported[0].name, "event.deliver");
    assert_eq!(exported[0].span_context.trace_id(), trace_id(TRACE));
    assert_eq!(exported[0].parent_span_id, span_id(PARENT));
    assert!(exported[0].parent_span_is_remote);
}

#[test]
fn a_delivery_of_an_unsampled_producer_trace_is_not_exported() {
    let node = Node::new(1.0);
    let span = tracing::info_span!(target: "event_stream_application::tail", "event.deliver");
    let parent = TraceParent::parse(unsampled().as_bytes()).unwrap();

    OtelTraceLink.adopt(&span, &parent);
    drop(span);

    assert_eq!(node.exported(), Vec::new());
}

#[test]
fn a_span_nested_in_a_request_belongs_to_its_trace() {
    let node = Node::new(1.0);
    let request = tracing::info_span!(target: "service::http::trace", "http.request");
    adopt_request_context(&request, &headers(&sampled()));
    {
        let _entered = request.enter();
        drop(tracing::info_span!(target: "service::graphql", "child"));
    }
    drop(request);

    let exported = node.exported();

    assert_eq!(exported.len(), 2);
    assert!(
        exported
            .iter()
            .all(|span| span.span_context.trace_id() == trace_id(TRACE))
    );
}

#[test]
fn only_spans_of_this_workspace_are_exported_and_never_an_event() {
    let node = Node::new(1.0);

    drop(tracing::info_span!(target: "hyper_util::client", "connect"));
    drop(tracing::info_span!(target: "reqwest::blocking", "request"));
    drop(tracing::info_span!(target: "krafka::consumer", "poll"));
    drop(tracing::info_span!(target: "service::http::trace", "service"));
    drop(tracing::info_span!(target: "event_stream_application::tail", "event"));
    drop(tracing::info_span!(target: "health_check_application::service", "health"));
    drop(tracing::info_span!(target: "shared_application::http", "shared"));
    tracing::error!(target: "service::http::trace", "an event is not a span");

    let mut names: Vec<String> = node
        .exported()
        .iter()
        .map(|span| span.name.to_string())
        .collect();
    names.sort();

    assert_eq!(names, ["event", "health", "service", "shared"]);
}

#[test]
fn an_exported_span_carries_the_identity_of_the_service_and_no_event() {
    let node = Node::new(1.0);
    let span =
        tracing::info_span!(target: "service::http::trace", "http.request", request_id = "abc");
    span.in_scope(|| tracing::error!(target: "service::http::trace", "an event in a span"));
    drop(span);

    let exported = node.exported();

    assert_eq!(exported.len(), 1);
    assert!(
        exported[0].events.is_empty(),
        "the events of the log are not span events"
    );
    assert!(
        exported[0]
            .attributes
            .iter()
            .any(|attribute| attribute.key == Key::new("request_id")
                && attribute.value == Value::from("abc"))
    );
    assert_eq!(SERVICE_NAME, "notification-service");
}

#[test]
fn the_exporter_of_a_collector_url_builds_without_a_connection() {
    let config = TracingConfig {
        endpoint: "http://127.0.0.1:1".to_owned(),
        sample_ratio: 1.0,
    };

    assert!(otlp_exporter(&config).is_ok());
}

#[test]
fn the_exporter_of_an_https_url_builds_over_rustls() {
    let config = TracingConfig {
        endpoint: "https://collector.example.com".to_owned(),
        sample_ratio: 1.0,
    };

    assert!(otlp_exporter(&config).is_ok());
}

#[test]
fn the_carrier_of_headers_reads_text_values_and_lists_the_names() {
    use opentelemetry::propagation::Extractor as _;

    let mut map = headers(&sampled());
    map.insert("x-binary", HeaderValue::from_bytes(&[0xff, 0xfe]).unwrap());
    let carrier = super::HeaderCarrier(&map);

    assert_eq!(carrier.get("traceparent"), Some(sampled().as_str()));
    assert_eq!(carrier.get("x-binary"), None, "a value that is not text");
    assert_eq!(carrier.get("missing"), None);
    let mut keys = carrier.keys();
    keys.sort_unstable();
    assert_eq!(keys, ["traceparent", "x-binary"]);
}

#[test]
fn the_carrier_of_a_traceparent_answers_for_that_one_name() {
    use opentelemetry::propagation::Extractor as _;

    let carrier = super::ParentCarrier("value");

    assert_eq!(carrier.get("traceparent"), Some("value"));
    assert_eq!(carrier.get("tracestate"), None);
    assert_eq!(carrier.keys(), ["traceparent"]);
}

#[test]
fn a_flush_and_a_shutdown_succeed_on_a_running_exporter() {
    let node = Node::new(1.0);
    drop(tracing::info_span!(target: "service::http::trace", "http.request"));

    assert!(node.tracing.flush().is_ok());
    let Node { tracing, .. } = node;
    assert!(tracing.shutdown().is_ok());
}

/// An exporter whose every export fails, like a collector that does not answer in time.
#[derive(Debug)]
struct FailingExporter;

impl SpanExporter for FailingExporter {
    fn export(&self, _batch: Vec<SpanData>) -> impl Future<Output = OTelSdkResult> + Send {
        std::future::ready(Err(OTelSdkError::InternalFailure(
            "collector down".to_owned(),
        )))
    }
}

#[test]
fn a_shutdown_reports_the_export_that_failed() {
    let (tracing, tracer) = Tracing::start(provider(FailingExporter, 1.0));
    let layer = tracing_opentelemetry::layer()
        .with_tracer(tracer)
        .with_filter(filter_fn(is_exported));
    let _guard = test_support::log::install_subscriber(tracing_subscriber::registry().with(layer));
    drop(tracing::info_span!(target: "service::http::trace", "http.request"));

    assert!(tracing.shutdown().is_err());
}
