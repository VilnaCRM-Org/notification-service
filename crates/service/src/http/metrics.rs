//! `GET /metrics`: the Prometheus exposition of this node (ADR 0027).
//!
//! The counters and the histogram come from the registry that the tail, the hub and the
//! subscriptions record in. The gauges are read when the route is scraped, from the state the node
//! already holds, so a scrape never reads the broker and a stuck tail shows as a growing age
//! instead of a stale number.

use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::http::StatusCode;
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE};
use axum::response::{IntoResponse as _, Response};
use event_stream_application::{NodeState, NodeStatus, StatusSource, TailState};
use event_stream_infrastructure::{
    CONTENT_TYPE as EXPOSITION_TYPE, Exposition, Kind, PrometheusMetrics,
};
use shared_application::http::Problem;
use shared_domain::Clock;
use tokio::sync::watch;

use crate::event_stream_probe::EventStreamProbe;
use crate::history::HistoryExposition;
use crate::unread::UnreadHealth;

/// What a scrape reads: the registry, the status of the node, the tail state and the readiness
/// rule.
#[derive(Debug)]
pub struct MetricsSource {
    registry: Arc<PrometheusMetrics>,
    history: Option<Arc<HistoryExposition>>,
    unread: Option<Arc<UnreadHealth>>,
    status: Arc<StatusSource>,
    tail: watch::Receiver<TailState>,
    clock: Arc<dyn Clock>,
    readiness: EventStreamProbe,
    max_subscribers: usize,
}

/// The ports of a [`MetricsSource`]; one struct so that its constructor stays under five
/// arguments.
#[derive(Debug)]
pub struct MetricsPorts {
    /// The registry the node records in.
    pub registry: Arc<PrometheusMetrics>,
    /// The series of the notification history; `None` while the history is disabled.
    pub history: Option<Arc<HistoryExposition>>,
    /// The tail of the unread counts; `None` while `UNREAD_COUNT_TOPIC` is unset.
    pub unread: Option<Arc<UnreadHealth>>,
    /// The status of the node.
    pub status: Arc<StatusSource>,
    /// The state the tail publishes.
    pub tail: watch::Receiver<TailState>,
    /// The source of the time the lag is measured by.
    pub clock: Arc<dyn Clock>,
    /// The readiness rule of the event stream, the one `/api/health` applies.
    pub readiness: EventStreamProbe,
}

impl MetricsSource {
    /// A source over `ports` for a node that serves at most `max_subscribers` connections.
    #[must_use]
    pub fn new(ports: MetricsPorts, max_subscribers: usize) -> Self {
        Self {
            registry: ports.registry,
            history: ports.history,
            unread: ports.unread,
            status: ports.status,
            tail: ports.tail,
            clock: ports.clock,
            readiness: ports.readiness,
            max_subscribers,
        }
    }

    /// The exposition of this node now: the registry first, then the gauges.
    #[must_use]
    pub fn render(&self) -> String {
        let mut out = Exposition::new();
        self.registry.write(&mut out);
        self.write_gauges(&mut out);
        let mut text = out.finish();
        if let Some(history) = &self.history {
            text.push_str(&history.render());
        }
        text
    }

    fn write_gauges(&self, out: &mut Exposition) {
        let status = self.status.snapshot();
        out.single(
            "notification_event_stream_ready",
            "1 while the node is started and its tail is fresh, the rule of the readiness probe.",
            Kind::Gauge,
            &flag(self.readiness.is_ready() && status.state == NodeState::Ready),
        );
        out.single(
            "notification_broker_reachable",
            "1 while the last watermark read of the topic succeeded.",
            Kind::Gauge,
            &flag(status.broker_reachable),
        );
        out.single(
            "notification_subscribers_limit",
            "The most connections the node accepts (MAX_SUBSCRIBERS).",
            Kind::Gauge,
            &self.max_subscribers,
        );
        self.write_unread(out);
        if let Some(lag) = status.lag {
            out.single(
                "notification_tail_lag_offsets",
                "Offsets between the position of the tail and the end of the topic.",
                Kind::Gauge,
                &lag,
            );
        }
        if let Some(age) = self.since_caught_up() {
            out.single(
                "notification_tail_lag_seconds",
                "Seconds since the tail was last at the end of the topic.",
                Kind::Gauge,
                &age.as_secs(),
            );
        }
        out.single(
            "notification_replays_capped_total",
            "Replays that started at the replay floor because their cursor was too far back.",
            Kind::Counter,
            &status.replay_capped,
        );
        write_iam_counters(out, &status);
        write_build_info(out);
    }

    /// The gauge of the tail of the unread counts, on a node that has one.
    fn write_unread(&self, out: &mut Exposition) {
        if let Some(unread) = &self.unread {
            out.single(
                "notification_unread_counts_ready",
                "1 while the node reads the topic of the unread counts (UNREAD_COUNT_TOPIC).",
                Kind::Gauge,
                &flag(unread.is_ready()),
            );
        }
    }

    /// How long ago the tail was last at the end of the topic; `None` before it ever was. An
    /// instant later than now (a wall clock stepped back) counts as 0.
    fn since_caught_up(&self) -> Option<Duration> {
        let caught_up_at = self.tail.borrow().caught_up_at?;
        Some(
            self.clock
                .now()
                .duration_since(caught_up_at)
                .unwrap_or(Duration::ZERO),
        )
    }
}

/// The two counters of the hub that belong to the IAM closures (D11).
fn write_iam_counters(out: &mut Exposition, status: &NodeStatus) {
    out.single(
        "notification_iam_recent_closures_evicted_total",
        "Marks of recent IAM closures that were evicted into the floor of the hub.",
        Kind::Counter,
        &status.recent_closures_evicted,
    );
    out.single(
        "notification_iam_registrations_revoked_total",
        "Registrations that a remembered IAM closure ended at once; the closures of a node are \
         these and notification_iam_streams_closed_total.",
        Kind::Counter,
        &status.registrations_revoked,
    );
}

/// The family `notification_build_info`: one series with the version as its label.
fn write_build_info(out: &mut Exposition) {
    out.family(
        "notification_build_info",
        "The version of the running service.",
        Kind::Gauge,
    );
    out.sample(
        "notification_build_info",
        &[("version", env!("CARGO_PKG_VERSION"))],
        &1_u8,
    );
}

const fn flag(value: bool) -> u8 {
    if value { 1 } else { 0 }
}

/// The state of the route: the source of a scrape.
#[derive(Debug, Clone)]
pub struct MetricsState {
    /// What a scrape reads.
    pub source: Arc<MetricsSource>,
}

/// Serves the Prometheus text exposition of this node.
///
/// The route sits outside `/api`, like `/ping`, so that the gateway can leave the whole of `/api`
/// to clients and keep this route to the monitoring system.
#[utoipa::path(
    get,
    path = "/metrics",
    operation_id = "metrics_get",
    tag = "Metrics",
    summary = "Serves the Prometheus metrics of this node.",
    description = "Serves the metrics of this node in the Prometheus text exposition format: subscribers by transport, events in and delivered by type, the fan-out latency histogram, the lag of the tail, rejected records by reason, retention losses, slow-client disconnects, the replay queue depth and failed Kafka reads. The gauges are read from the state of the node when the route is scraped; a scrape never reads the broker. No label holds a value that a client chose. The route is for the monitoring system: the gateway must not route it to clients (docs/operations.md, section \"Metrics\").",
    responses(
        (status = 200, description = "The metrics in the Prometheus text exposition format, version 0.0.4.", body = String, content_type = "text/plain",
            headers(("cache-control" = String, description = "Always `no-store`.")),
            example = json!("# HELP notification_subscribers_limit The most connections the node accepts (MAX_SUBSCRIBERS).\n# TYPE notification_subscribers_limit gauge\nnotification_subscribers_limit 100000\n")),
        (status = "default", description = "Problem response.", body = Problem, content_type = "application/problem+json",
            example = json!(Problem::new(StatusCode::INTERNAL_SERVER_ERROR))),
    )
)]
pub async fn scrape(State(state): State<MetricsState>) -> Response {
    (
        [(CONTENT_TYPE, EXPOSITION_TYPE), (CACHE_CONTROL, "no-store")],
        state.source.render(),
    )
        .into_response()
}

#[cfg(test)]
mod tests;
