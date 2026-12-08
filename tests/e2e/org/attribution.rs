//! Which component a runtime fault belongs to (D15), from the evidence that the fault left.
//!
//! A refusal through the gateway names the gateway only when nothing says otherwise. The gateway answers 502, 503 or
//! 504 with no problem document when its upstream, the recorder, did not answer; the recorder then tells whether it
//! failed to reach the service (`notification-service`) or never saw the request (`gateway`). A problem document of
//! the gateway names what it waits on (`iam_stale`: the proof of freshness that its Kafka reader keeps). A fault of
//! the service is read from its own log: a failed call to the history store is `valkey`, a failed call to the broker
//! is `kafka`. Nothing here guesses: with no evidence the caller keeps the component it had.

/// The component of a refusal of the gateway, or `None` when the gateway itself is the right name.
///
/// `what` is the text of the client error (`GET /api/... answered 503: {"type":"/problems/..."}`); `forward_failed`
/// says that the recorder could not reach the service while the request ran.
pub(crate) fn of_refusal(what: &str, forward_failed: bool) -> Option<&'static str> {
    if let Some(problem) = problem_type(what) {
        return match problem {
            "/problems/iam_stale" => Some("kafka"),
            "/problems/iam_propagating" => Some("iam"),
            "/problems/dependency-unavailable" if what.contains("Event stream is not ready") => {
                Some("kafka")
            }
            _ => None,
        };
    }
    // The service's own answer while it starts (`HubError::NotReady`), passed on by the gateway: not a refusal of the
    // gateway, which names a `/problems/` type.
    if status_of(what) == Some(503) && what.contains(SERVICE_STARTING) {
        return Some("notification-service");
    }
    (matches!(status_of(what), Some(502..=504)) && forward_failed).then_some("notification-service")
}

/// The detail of the 503 that the service answers until its node has started.
const SERVICE_STARTING: &str = "the node is starting";

/// The component of a probe that the gateway or the recorder did not answer, for the seed (`gateway_seed::probe`).
///
/// A problem document names its own component; a bare 502 or 503 is the recorder when the recorder never saw the
/// request, and the service when the recorder could not reach it.
pub(crate) fn of_probe(what: &str, forward_failed: bool) -> &'static str {
    of_refusal(what, forward_failed).unwrap_or_else(|| {
        if problem_type(what).is_some() {
            "gateway"
        } else {
            "recorder"
        }
    })
}

/// What an operator checks when the recorder is the component of a refused probe.
pub(crate) const RECORDER_HINT: &str = "check ORG_E2E_RECORDER_BIND (the address the recorder listens on) and ORG_E2E_RECORDER_ALLOW (the networks it lets in)";

/// The status after `answered ` in `what`.
pub(crate) fn status_of(what: &str) -> Option<u16> {
    let (_, after) = what.split_once("answered ")?;
    let digits: String = after.chars().take_while(char::is_ascii_digit).collect();
    digits.parse().ok()
}

/// The first `/problems/<name>` in `what`.
pub(crate) fn problem_type(what: &str) -> Option<&str> {
    let start = what.find("/problems/")?;
    let tail = what.get(start..)?;
    let end = tail
        .find(|character: char| !(character.is_ascii_alphanumeric() || "/_-".contains(character)))
        .unwrap_or(tail.len());
    tail.get(..end)
}

/// The component that the log of the service points at: a failed call to the history store is `valkey` (the history
/// round then waits on it, so broker timeouts beside it are its consequence); otherwise a failed call to the broker
/// or an event tail that is not ready is `kafka`. `None` when the log holds neither.
pub(crate) fn of_service_log(log: &str) -> Option<&'static str> {
    const STORE: [&str; 1] = ["history database call failed"];
    const BROKER: [&str; 4] = [
        "history kafka call failed",
        "event tail failed",
        "event topic unreachable",
        "Event stream is not ready",
    ];
    if STORE.iter().any(|marker| log.contains(marker)) {
        Some("valkey")
    } else if BROKER.iter().any(|marker| log.contains(marker)) {
        Some("kafka")
    } else {
        None
    }
}

/// Whether a failure text says that the service itself refused or reset the connection (it was down or restarting).
/// Its own log cannot explain that, so no broker or store warning renames it.
pub(crate) fn service_refused(actual: &str) -> bool {
    [
        "the connection failed",
        "Connection refused",
        "Connection reset",
        "os error 104",
        "os error 111",
    ]
    .iter()
    .any(|text| actual.contains(text))
}

/// Whether a failure text says that a stream or a connection that was open was lost (an end with no close, a reset, a
/// close by the peer): a loss that the gateway in front of the service causes as well as the service itself.
pub(crate) fn is_stream_loss(what: &str) -> bool {
    [
        "the stream ended",
        "the connection failed",
        "the connection ended with no close frame",
        "the peer closed the socket",
        "Connection reset",
    ]
    .iter()
    .any(|text| what.contains(text))
}

/// How far back a warning that the service rate-limited reaches when the log holds no earlier line of its message.
const SUPPRESSED_LOOK_BACK_SECONDS: i64 = 10;

/// The lines of `log` whose JSON `timestamp` lies in the window of a scenario (and a short moment after it, as a
/// fault is logged when it is noticed). A line with no readable timestamp is left out.
///
/// The service rate-limits a repeated warning and says how many it dropped (`"suppressed":N`). Such a line stands
/// for the fault since the previous line of its message (at most [`SUPPRESSED_LOOK_BACK_SECONDS`] back), so it is
/// kept when that stretch overlaps the window, though its own time lies after it (B26). A line whose stretch begins
/// after the window is left out: a later scenario's warnings never reach an earlier one.
pub(crate) fn lines_within(log: &str, from: jiff::Timestamp, to: jiff::Timestamp) -> String {
    const SLACK_SECONDS: i64 = 2;
    let to = to
        .checked_add(jiff::SignedDuration::from_secs(SLACK_SECONDS))
        .unwrap_or(to);
    let look_back = jiff::SignedDuration::from_secs(SUPPRESSED_LOOK_BACK_SECONDS);
    let mut last_of_message: std::collections::BTreeMap<&str, jiff::Timestamp> =
        std::collections::BTreeMap::new();
    let mut kept = Vec::new();
    for line in log.lines() {
        let Some(at) = timestamp_of(line) else {
            continue;
        };
        let previous = last_of_message.insert(message_of(line), at);
        let in_window = at >= from && at <= to;
        let covers_window = suppressed_of(line) > 0 && at >= from && {
            let earliest = at.checked_sub(look_back).unwrap_or(at);
            previous.map_or(earliest, |previous| previous.max(earliest)) <= to
        };
        if in_window || covers_window {
            kept.push(line);
        }
    }
    kept.join("\n")
}

/// The `"message":"..."` of a JSON log line, or empty.
fn message_of(line: &str) -> &str {
    line.split_once("\"message\":\"")
        .and_then(|(_, after)| after.split('"').next())
        .unwrap_or_default()
}

/// The `"suppressed":N` of a JSON log line, 0 when it has none.
fn suppressed_of(line: &str) -> u64 {
    line.split_once("\"suppressed\":")
        .map(|(_, after)| {
            after
                .chars()
                .take_while(char::is_ascii_digit)
                .collect::<String>()
        })
        .and_then(|digits| digits.parse().ok())
        .unwrap_or(0)
}

/// The `"timestamp":"..."` of a JSON log line.
fn timestamp_of(line: &str) -> Option<jiff::Timestamp> {
    let (_, after) = line.split_once("\"timestamp\":\"")?;
    after.split('"').next()?.parse().ok()
}

/// The component of a record that the stand-in producer could not write: a record that the broker did not answer in
/// time is the broker's (`kafka`); a refusal of the broker or of the envelope stays the producer's.
pub(crate) fn of_producer(what: &str) -> &'static str {
    if [
        "no acknowledgement in time",
        "could not be queued in time",
        "no answer from the connection in time",
    ]
    .iter()
    .any(|timeout| what.contains(timeout))
    {
        "kafka"
    } else {
        "producer"
    }
}
