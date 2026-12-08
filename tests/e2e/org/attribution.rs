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

/// How long after its start the gateway still answers `iam_stale`: its Kafka reader has not yet proved a fresh policy.
const GATEWAY_WARM_UP_SECONDS: i64 = 30;
/// How far a scenario window may lie from an interval and still overlap it (the clocks of the host and of Docker).
const OVERLAP_SLACK_SECONDS: i64 = 2;

/// One stretch in which the gateway was away: from its stop to its restart (open while it is still gone).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Interval {
    gone_from: jiff::Timestamp,
    /// The restart, or `None` while the container is still gone.
    restarted_at: Option<jiff::Timestamp>,
}

/// When the gateway was away during the run: every stretch in which its container was gone (exited, dead,
/// restarting, or between a stop and the next start) and, after each restart, the warm-up in which it answers
/// `iam_stale` (B27r). A gateway restarted twice has two stretches (B27r2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct GatewayOutage {
    intervals: Vec<Interval>,
}

impl GatewayOutage {
    /// The outage that `state` shows (its last stop and last start only), or `None` for a gateway that kept running
    /// since before `run_start`. The fallback when the events of the container cannot be read.
    pub(crate) fn of(
        state: &crate::stack::GatewayState,
        run_start: jiff::Timestamp,
    ) -> Option<Self> {
        let finished = state.finished_at.filter(|finished| *finished >= run_start);
        let interval = match state.status.as_str() {
            "exited" | "dead" | "restarting" => Interval {
                gone_from: finished.unwrap_or(run_start),
                restarted_at: None,
            },
            _ => {
                let started = state.started_at.filter(|started| *started > run_start)?;
                Interval {
                    gone_from: finished
                        .filter(|finished| *finished <= started)
                        .unwrap_or(started),
                    restarted_at: Some(started),
                }
            }
        };
        Some(Self {
            intervals: vec![interval],
        })
    }

    /// The outage that every stop and start of the container since the run began show (`events`, in time order),
    /// with `state` for a container that is gone now though no stop was seen. `None` when the gateway never left.
    pub(crate) fn from_events(
        events: &[crate::stack::GatewayEvent],
        state: &crate::stack::GatewayState,
        run_start: jiff::Timestamp,
    ) -> Option<Self> {
        let mut intervals = Vec::new();
        let mut open: Option<jiff::Timestamp> = None;
        for event in events.iter().filter(|event| event.at >= run_start) {
            if event.started {
                intervals.push(Interval {
                    gone_from: open.take().unwrap_or(event.at),
                    restarted_at: Some(event.at),
                });
            } else if open.is_none() {
                open = Some(event.at);
            }
        }
        let gone_now = matches!(state.status.as_str(), "exited" | "dead" | "restarting");
        // The container's own last start is a safety net for a start that no event shows (the tail of the stream
        // that ended before the daemon delivered it): an outage still shows.
        let slack = jiff::SignedDuration::from_secs(OVERLAP_SLACK_SECONDS);
        if !gone_now
            && let Some(started) = state.started_at.filter(|started| *started > run_start)
            && !intervals.iter().any(|interval: &Interval| {
                interval
                    .restarted_at
                    .is_some_and(|seen| seen.duration_since(started).abs() <= slack)
            })
        {
            intervals.push(Interval {
                gone_from: open
                    .take()
                    .or_else(|| {
                        state
                            .finished_at
                            .filter(|finished| *finished >= run_start && *finished <= started)
                    })
                    .unwrap_or(started),
                restarted_at: Some(started),
            });
        }
        if let Some(gone_from) = open {
            intervals.push(Interval {
                gone_from,
                restarted_at: None,
            });
        } else if gone_now {
            intervals.push(Interval {
                gone_from: state
                    .finished_at
                    .filter(|finished| *finished >= run_start)
                    .unwrap_or(run_start),
                restarted_at: None,
            });
        }
        (!intervals.is_empty()).then_some(Self { intervals })
    }

    /// Whether a stream that was open in the window ended because the gateway was gone: the window overlaps the
    /// interval from a stop to the restart's warm-up (open-ended while the container is gone), for any outage.
    pub(crate) fn ends_streams_of(&self, window: (jiff::Timestamp, jiff::Timestamp)) -> bool {
        self.intervals.iter().any(|interval| {
            let until = interval.restarted_at.map(warm_end);
            overlaps(window, interval.gone_from, until)
        })
    }

    /// Whether an `iam_stale` answer in the window came from the warm-up of a restarted gateway, after any restart.
    pub(crate) fn warms_up_in(&self, window: (jiff::Timestamp, jiff::Timestamp)) -> bool {
        self.intervals.iter().any(|interval| {
            interval
                .restarted_at
                .is_some_and(|started| overlaps(window, started, Some(warm_end(started))))
        })
    }
}

fn warm_end(started: jiff::Timestamp) -> jiff::Timestamp {
    started
        .checked_add(jiff::SignedDuration::from_secs(GATEWAY_WARM_UP_SECONDS))
        .unwrap_or(started)
}

/// Whether `window` overlaps `[from, until]` (`until` open-ended when `None`), give or take the slack.
fn overlaps(
    (window_from, window_to): (jiff::Timestamp, jiff::Timestamp),
    from: jiff::Timestamp,
    until: Option<jiff::Timestamp>,
) -> bool {
    let slack = jiff::SignedDuration::from_secs(OVERLAP_SLACK_SECONDS);
    let window_to = window_to.checked_add(slack).unwrap_or(window_to);
    let window_from = window_from.checked_sub(slack).unwrap_or(window_from);
    window_to >= from && until.is_none_or(|until| window_from <= until)
}

/// How far back a warning that the service rate-limited reaches when the log holds no earlier line of its message.
const SUPPRESSED_LOOK_BACK_SECONDS: i64 = 10;

/// The lines of `log` whose JSON `timestamp` lies in the window of a scenario (and a short moment after it, as a
/// fault is logged when it is noticed). A line with no readable timestamp is left out.
///
/// The service rate-limits a repeated warning and says how many it dropped (`"suppressed":N`). Such a line stands
/// for the failures dropped after the previous line of its message: they lie in the [`SUPPRESSED_LOOK_BACK_SECONDS`]
/// that follow it (or in the ones before it when there is no previous line), so it is kept when that stretch
/// overlaps the window, though its own time lies after it (B26). A line whose stretch lies outside the window is
/// left out: a later scenario's warnings never reach an earlier one, nor an earlier scenario's a later one.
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
        let covers_window = suppressed_of(line) > 0 && {
            // The dropped warnings lie in [previous, previous + 10 s): the limiter logs the first failure at once and
            // the next one after the interval, with the count of those it dropped in between.
            let start = previous.unwrap_or_else(|| at.checked_sub(look_back).unwrap_or(at));
            let end = previous
                .and_then(|previous| previous.checked_add(look_back).ok())
                .map_or(at, |end| end.min(at));
            start <= to && end >= from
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
