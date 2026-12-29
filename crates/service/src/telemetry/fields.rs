//! The names of the fields that a log line may have.
//!
//! [`JsonLines`](crate::telemetry::format::JsonLines) writes the value of a listed field only. Before
//! a name is added, ask what a client can put there: a field never holds an address, a name, a phone
//! number, a header, a query string, a session id, a credential or a hash of one of them.

/// The fields that every service may write.
///
/// `timestamp`, `level`, `service`, `release`, `environment` and `target` are not among them: the
/// format writes them itself, and a statement that used such a name would lose its value.
pub const COMMON: &[&str] = &[
    "message",
    // The request.
    "request_id",
    "trace_id",
    "span_id",
    "http.request.method",
    "http.route",
    "http.response.status_code",
    // A failure.
    "operation",
    "dependency",
    "error",
    "error.kind",
    "error.code",
    "duration_ms",
    "attempt",
    "panic",
    "panic.location",
    // The process.
    "addr",
    "management_addr",
    "env",
    "version",
    "signal",
    "grace_period_ms",
    "variable",
    "reason",
    "command",
    "argument",
    "task",
    // Messages and events.
    "event_name",
    "event_id",
    "event_type",
    "topic",
    "source",
    "partition",
    "offset",
    "class",
    "attempts",
    "count",
    // Metrics written as events.
    "metric",
    "value",
    "outcome",
    "seconds",
];

/// The fields that only this service has.
pub const SERVICE: &[&str] = &[
    // The events: their registered type, their id and their place in the topic.
    "event.type",
    "event.id",
    "event.sequence",
    "type",
    "position",
    "from",
    "to",
    "distance",
    "partitions",
    "last_id",
    // The connections and the bounded warnings.
    "transport",
    "types",
    "closed",
    "evicted",
    "tracked",
    "subscribers.behind",
    "suppressed",
    // The answer of a refused subscription and the cause of a failed probe, both texts of the code
    // or the scrubbed chain of a client library.
    "detail",
    "cause",
    // The process.
    "before",
    "after",
    "grace_period",
];
