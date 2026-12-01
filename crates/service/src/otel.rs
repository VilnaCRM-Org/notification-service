//! The trace export of the node: the OTLP/HTTP exporter, the sampler, the bridge from `tracing`
//! spans and the W3C trace context in and out of headers (ADR 0027).
//!
//! Only spans are exported, and only those the service itself opens; no event, no request or
//! response body and no header other than the request id and the trace context reach a span. The
//! exporter speaks HTTP over rustls and never writes to standard output or standard error.

use std::time::Duration;

use axum::http::HeaderMap;
use event_stream_application::TraceLink;
use event_stream_domain::TraceParent;
use opentelemetry::KeyValue;
use opentelemetry::global;
use opentelemetry::propagation::{Extractor, TextMapPropagator as _};
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::{Protocol, SpanExporter as OtlpExporter, WithExportConfig as _};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::{Sampler, SdkTracer, SdkTracerProvider, SpanExporter};
use shared_domain::BoxError;
use tracing::Span;
use tracing_opentelemetry::OpenTelemetrySpanExt as _;

use crate::config::TracingConfig;

/// The `service.name` of every exported span.
pub const SERVICE_NAME: &str = "notification-service";

/// The time one export, and the stop of the exporter at shutdown, may take; the SDK waits up to
/// 5 seconds of its own for a flush.
const EXPORT_TIMEOUT: Duration = Duration::from_secs(3);

/// The path the OTLP/HTTP protocol appends to the base URL of the collector.
const TRACES_PATH: &str = "/v1/traces";

/// The name of the header that carries the trace context.
const TRACEPARENT: &str = "traceparent";

/// The prefixes of the targets whose spans are exported: the crates of this workspace. A span of a
/// library, such as the HTTP client of the exporter itself, is never exported.
const EXPORTED_TARGETS: [&str; 5] = [
    "service",
    "event_stream_",
    "health_check_",
    "shared_",
    "notification_",
];

/// Whether the span described by `metadata` is exported: a span, never an event, of this workspace.
#[must_use]
pub fn is_exported(metadata: &tracing::Metadata<'_>) -> bool {
    metadata.is_span()
        && EXPORTED_TARGETS
            .iter()
            .any(|prefix| metadata.target().starts_with(prefix))
}

/// The OTLP/HTTP exporter of the collector at `config.endpoint`, over protobuf.
///
/// It builds a blocking HTTP client, so it must be called outside an asynchronous runtime.
///
/// # Errors
///
/// Returns an error when the exporter cannot be built.
pub fn otlp_exporter(config: &TracingConfig) -> Result<OtlpExporter, BoxError> {
    Ok(OtlpExporter::builder()
        .with_http()
        .with_protocol(Protocol::HttpBinary)
        .with_endpoint(format!("{}{TRACES_PATH}", config.endpoint))
        .with_timeout(EXPORT_TIMEOUT)
        .build()?)
}

/// The tracer provider that hands finished spans to `exporter` in batches. A trace that a caller
/// started keeps the decision of the caller; of the traces this node starts, `ratio` is exported.
#[must_use]
pub fn provider<E: SpanExporter + 'static>(exporter: E, ratio: f64) -> SdkTracerProvider {
    let resource = Resource::builder()
        .with_service_name(SERVICE_NAME)
        .with_attribute(KeyValue::new("service.version", env!("CARGO_PKG_VERSION")))
        .build();
    SdkTracerProvider::builder()
        .with_sampler(Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
            ratio,
        ))))
        .with_resource(resource)
        .with_batch_exporter(exporter)
        .build()
}

/// The running export: flushes what is buffered and stops the exporter at shutdown.
#[derive(Debug)]
pub struct Tracing {
    provider: SdkTracerProvider,
}

impl Tracing {
    /// The export of `provider`, and the W3C trace context as the global propagator, so that the
    /// request spans read the `traceparent` header of the gateway.
    #[must_use]
    pub fn start(provider: SdkTracerProvider) -> (Self, SdkTracer) {
        global::set_text_map_propagator(TraceContextPropagator::new());
        let tracer = provider.tracer(SERVICE_NAME);
        (Self { provider }, tracer)
    }

    /// Exports every finished span still in the buffer and keeps the exporter running. The SDK
    /// waits at most 5 seconds for the flush, each export having its own 3-second timeout.
    ///
    /// # Errors
    ///
    /// Returns the error of the exporter when the spans could not be sent in time.
    pub fn flush(&self) -> Result<(), BoxError> {
        Ok(self.provider.force_flush()?)
    }

    /// Exports every finished span still in the buffer and stops the exporter; the result says
    /// whether the spans were sent. Call it outside an asynchronous runtime.
    ///
    /// The shutdown of the SDK does not report a failed export, only its own timeout, so the
    /// buffer is flushed first, which does report it. The exporter is stopped whatever the flush
    /// returned. It lasts at most the 5 seconds the SDK waits for the flush, plus the 3 seconds of
    /// the stop.
    ///
    /// # Errors
    ///
    /// Returns the error of the exporter when the spans could not be sent in time, else the one
    /// of the stop.
    pub fn shutdown(self) -> Result<(), BoxError> {
        let flushed = self.provider.force_flush();
        let stopped = self.provider.shutdown_with_timeout(EXPORT_TIMEOUT);
        flushed.and(stopped)?;
        Ok(())
    }
}

/// The headers of an HTTP request as a carrier of the trace context.
struct HeaderCarrier<'headers>(&'headers HeaderMap);

impl Extractor for HeaderCarrier<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key)?.to_str().ok()
    }

    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(axum::http::HeaderName::as_str).collect()
    }
}

/// A `traceparent` value as a carrier of the trace context.
struct ParentCarrier<'parent>(&'parent str);

impl Extractor for ParentCarrier<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        (key == TRACEPARENT).then_some(self.0)
    }

    fn keys(&self) -> Vec<&str> {
        vec![TRACEPARENT]
    }
}

/// Makes the trace a request brings the parent of `span`: the `traceparent` header of the gateway.
/// A request without the header, or a node without a trace export, changes nothing.
pub fn adopt_request_context(span: &Span, headers: &HeaderMap) {
    if headers.contains_key(TRACEPARENT) {
        let context = global::get_text_map_propagator(|propagator| {
            propagator.extract(&HeaderCarrier(headers))
        });
        drop(span.set_parent(context));
    }
}

/// Makes the producer's span the parent of the span of a delivery.
#[derive(Debug, Clone, Copy, Default)]
pub struct OtelTraceLink;

impl TraceLink for OtelTraceLink {
    fn adopt(&self, span: &Span, parent: &TraceParent) {
        let context = TraceContextPropagator::new().extract(&ParentCarrier(parent.as_str()));
        drop(span.set_parent(context));
    }
}

#[cfg(test)]
mod tests;
