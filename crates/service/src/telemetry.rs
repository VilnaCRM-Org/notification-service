//! Logging and trace export: the JSON subscriber, the layer that exports spans and the panic hook
//! (AD-13, ADR 0027).

use opentelemetry_sdk::trace::SdkTracer;
use shared_domain::BoxError;
use tracing_subscriber::filter::filter_fn;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;
use tracing_subscriber::{EnvFilter, Layer as _};

use crate::config::TracingConfig;
use crate::otel::{self, Tracing};

/// The directive added to every level filter: the Kafka client writes errors only, the service's
/// own entries report every state of the event tail (NFR-15).
const KAFKA_CLIENT_DIRECTIVE: &str = "krafka=error";

/// The directive added to every level filter: the Valkey client writes nothing. Its warnings name the
/// host and port of a node that is down, and its errors repeat about 280 times a second while the
/// whole cluster is down; the history logs a fixed reason word, rate bounded.
const REDIS_CLIENT_DIRECTIVE: &str = "redis=off";

/// The level filter of `directives` with the directives of the two clients added.
fn level_filter(directives: &str) -> Result<EnvFilter, BoxError> {
    Ok(EnvFilter::try_new(directives)?
        .add_directive(KAFKA_CLIENT_DIRECTIVE.parse()?)
        .add_directive(REDIS_CLIENT_DIRECTIVE.parse()?))
}

/// Writes the `panic` entry. The hook runs on the panicking thread, so the entry is written
/// inside the request span and carries the request id.
fn log_panic(info: &std::panic::PanicHookInfo<'_>) {
    tracing::error!(panic = %info, "panic");
}

/// Installs the JSON subscriber on `writer` and the panic hook that writes the `panic` entry, and,
/// with a `tracer`, the layer that exports the spans of the service through it.
///
/// An entry written inside a span carries the innermost span as `span` and every open span,
/// outermost first, as `spans`: an entry of a nested span inside a request still carries the
/// request span and its request id. The level filter takes `tracing_subscriber::EnvFilter`
/// directives; it applies to the log only, because a trace is exported whatever `LOG_LEVEL` is.
fn install<W>(directives: &str, writer: W, tracer: Option<SdkTracer>) -> Result<(), BoxError>
where
    W: for<'writer> MakeWriter<'writer> + Send + Sync + 'static,
{
    let filter = level_filter(directives)?;
    let log = tracing_subscriber::fmt::layer()
        .json()
        .flatten_event(true)
        .with_current_span(true)
        .with_span_list(true)
        .with_writer(writer)
        .with_filter(filter);
    let export = tracer.map(|tracer| {
        tracing_opentelemetry::layer()
            .with_tracer(tracer)
            .with_filter(filter_fn(otel::is_exported))
    });
    tracing_subscriber::registry()
        .with(export)
        .with(log)
        .try_init()?;
    std::panic::set_hook(Box::new(log_panic));
    Ok(())
}

/// Installs the JSON subscriber on `writer` and the panic hook that writes the `panic` entry.
///
/// An entry written inside a span carries the innermost span as `span` and every open span,
/// outermost first, as `spans`: an entry of a nested span inside a request still carries the
/// request span and its request id.
///
/// The level filter takes `tracing_subscriber::EnvFilter` directives; the directives
/// `krafka=error` and `redis=off` are added to them.
///
/// # Errors
///
/// Returns an error when the directives are invalid or a subscriber is already installed.
pub fn init<W>(directives: &str, writer: W) -> Result<(), BoxError>
where
    W: for<'writer> MakeWriter<'writer> + Send + Sync + 'static,
{
    install(directives, writer, None)
}

/// [`init`], and the export of the spans of the service to the collector of `tracing`. The
/// returned [`Tracing`] flushes the buffered spans at shutdown.
///
/// It builds a blocking HTTP client, so it must be called outside an asynchronous runtime.
///
/// # Errors
///
/// Returns an error when the directives are invalid, a subscriber is already installed or the
/// exporter cannot be built.
pub fn init_traced<W>(
    directives: &str,
    writer: W,
    tracing: &TracingConfig,
) -> Result<Tracing, BoxError>
where
    W: for<'writer> MakeWriter<'writer> + Send + Sync + 'static,
{
    let provider = otel::provider(otel::otlp_exporter(tracing)?, tracing.sample_ratio);
    let (running, tracer) = Tracing::start(provider);
    install(directives, writer, Some(tracer))?;
    Ok(running)
}

#[cfg(test)]
mod tests;
