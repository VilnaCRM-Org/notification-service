//! The timeline of the outage of scenario 7 (D12), on a rig and a set of streams that a test can fake.
//!
//! One timeline, on `t0` (the moment the broker's pause took effect) and `W` only: the broker is paused at `t0` and
//! unpaused at exactly `t0 + W`; from `t0` to `t0 + W` the service's health, a request through the gateway and the
//! gateway's proof age are polled every 500 ms; from the unpause the proof age is polled every 100 ms until it is
//! below 1.5 s (R, deadline 20 s); and every stream is watched until the unpause plus 6 s, a fenced stream reaching
//! its end about 5 s after the unpause (the spike). A drop guard unpauses the broker and waits for its health on every
//! way out of the timeline that did not end with the unpause, a panic included.

use std::sync::LazyLock;
use std::time::Duration;

use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio::time::Instant;
use tokio::try_join;

use crate::clients::{ClientError, Item};
use crate::steps::support::Watched;

/// The pause between two polls of the window (the service's health, a request, the proof age).
pub(crate) const WINDOW_POLL: Duration = Duration::from_millis(500);
/// The pause between two polls of the proof age once the broker is back.
pub(crate) const RECOVERY_POLL: Duration = Duration::from_millis(100);
/// The proof age below which the gateway is current again (the threshold of the spike).
pub(crate) const RECOVERED_BELOW: Duration = Duration::from_millis(1500);
/// How long the proof age has to fall below [`RECOVERED_BELOW`] after the unpause.
pub(crate) const RECOVERY_DEADLINE: Duration = Duration::from_secs(20);
/// How long the streams are watched after the unpause: a fenced stream ends about 5 s after it.
pub(crate) const WATCH_AFTER: Duration = Duration::from_secs(6);
/// The compose file of IAM: the source of the bound at which the gateway fences itself.
const IAM_COMPOSE: &str = include_str!("../../compose/compose.iam.yml");

/// The bound at which the gateway fences itself: `FRESHNESS_HARD_BOUND` of `iam-gateway` in `compose.iam.yml`, read
/// from the file so that a change of the setting cannot leave the check stale.
pub(crate) static HARD_BOUND: LazyLock<Duration> =
    LazyLock::new(|| hard_bound_of(IAM_COMPOSE).unwrap_or_else(|error| panic!("harness: {error}")));

/// `FRESHNESS_HARD_BOUND` of the service `iam-gateway` in the text of a compose file of IAM.
pub(crate) fn hard_bound_of(compose: &str) -> Result<Duration, String> {
    let document: serde_json::Value = yaml_serde::from_str(compose)
        .map_err(|error| format!("compose.iam.yml is not YAML: {error}"))?;
    document["services"]["iam-gateway"]["environment"]["FRESHNESS_HARD_BOUND"]
        .as_str()
        .ok_or_else(|| "compose.iam.yml sets no FRESHNESS_HARD_BOUND for iam-gateway".to_owned())
        .and_then(|text| {
            super::parse_duration(text).map_err(|error| format!("FRESHNESS_HARD_BOUND: {error}"))
        })
}
/// The length of one read of a watched stream.
const TICK: Duration = WINDOW_POLL;
/// The part of the text of a stream read that ran out of time, which is no fault.
const NO_FRAME: &str = "no frame within";
/// The text that the service's health answer carries while its event stream is not ready.
pub(crate) const NOT_READY: &str = "Event stream is not ready";

/// What the timeline needs of the stack: a rig of the real stack, or a fake of the unit tests.
pub(crate) trait Rig: Sync {
    /// Pauses the broker; the pause has taken effect when it returns.
    fn pause(&self) -> impl Future<Output = Result<(), ClientError>> + Send;
    /// Unpauses the broker.
    fn unpause(&self) -> impl Future<Output = Result<(), ClientError>> + Send;
    /// Unpauses the broker and waits for its health, without a runtime: the drop guard calls it.
    fn recover_now(&self);
    /// `GET /api/health` of the service: the status and the body.
    fn health(&self) -> impl Future<Output = Result<(u16, String), ClientError>> + Send;
    /// The proof age of the gateway, `None` while it holds no proof.
    fn proof_age(&self) -> impl Future<Output = Result<Option<Duration>, ClientError>> + Send;
    /// One request with a valid token through the gateway: the status.
    fn gateway_status(&self) -> impl Future<Output = Result<u16, ClientError>> + Send;
}

/// How a stream ended during the watch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct End {
    /// The time from the unpause (negative values do not exist: an end inside the window is `before_unpause`).
    pub(crate) after_unpause: Duration,
    /// True when the stream ended before the broker was unpaused.
    pub(crate) before_unpause: bool,
    /// The close code of a WebSocket.
    pub(crate) close_code: Option<u16>,
}

/// What the watch of one stream saw.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StreamLog {
    /// The keep-alives that arrived inside the window `[t0, t0 + W]`.
    pub(crate) keep_alives: u32,
    /// The events that arrived during the watch (none were written).
    pub(crate) frames: u32,
    /// The end of the stream, when it ended.
    pub(crate) end: Option<End>,
    /// The fault of the stream, when a read failed.
    pub(crate) fault: Option<String>,
}

/// What the timeline observed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Observation {
    /// W as it was planned.
    pub(crate) window: Duration,
    /// W as it was measured: from the pause to the return of the unpause.
    pub(crate) measured: Duration,
    /// When the service's health first answered 500 with the event stream cause, from `t0`.
    pub(crate) health_failed_at: Option<Duration>,
    /// The answers of the gateway that were not 503, inside the window.
    pub(crate) served: u32,
    /// The answers of the gateway that were 503, inside the window.
    pub(crate) fenced_answers: u32,
    /// The peak age of the gateway's proof from `t0` to the recovery.
    pub(crate) peak: Duration,
    /// R: from the unpause until the proof age was below 1.5 s, `None` at the deadline.
    pub(crate) recovery: Option<Duration>,
    /// One log for each stream, in the order that they were given.
    pub(crate) streams: Vec<StreamLog>,
}

/// Unpauses the broker when it is dropped armed.
struct Guard<'a, R: Rig> {
    rig: &'a R,
    armed: bool,
}

impl<R: Rig> Drop for Guard<'_, R> {
    fn drop(&mut self) {
        if self.armed {
            self.rig.recover_now();
        }
    }
}

type Resumed = watch::Receiver<Option<Instant>>;

/// `at` plus `by`; an instant that is out of range is `at`.
fn after(at: Instant, by: Duration) -> Instant {
    at.checked_add(by).unwrap_or(at)
}

/// Sleeps until `at`, or returns at once when it has passed.
async fn sleep_until(at: Instant) {
    tokio::time::sleep_until(at).await;
}

/// The unpause at exactly `t0 + window`; the instant it returned is sent to the pollers and the watches.
async fn unpause_at<R: Rig>(
    rig: &R,
    t0: Instant,
    window: Duration,
    resumed: &watch::Sender<Option<Instant>>,
) -> Result<Duration, ClientError> {
    sleep_until(after(t0, window)).await;
    rig.unpause().await?;
    let done = Instant::now();
    // The receivers are held by the pollers of the same timeline, so a send cannot fail while it runs.
    let _unheard = resumed.send(Some(done));
    Ok(done.saturating_duration_since(t0))
}

/// The first answer of the service's health that is a 500 with the event stream cause, inside the window.
async fn poll_health<R: Rig>(
    rig: &R,
    t0: Instant,
    window: Duration,
) -> Result<Option<Duration>, ClientError> {
    let end = after(t0, window);
    let mut failed = None;
    while Instant::now() < end {
        let sent = Instant::now();
        let (status, body) = rig.health().await?;
        let now = Instant::now();
        if failed.is_none() && now <= end && status == 500 && body.contains(NOT_READY) {
            failed = Some(now.saturating_duration_since(t0));
        }
        sleep_until(after(sent, WINDOW_POLL)).await;
    }
    Ok(failed)
}

/// The answers of the gateway to a request with a valid token, inside the window: served and 503.
async fn poll_gateway<R: Rig>(
    rig: &R,
    t0: Instant,
    window: Duration,
) -> Result<(u32, u32), ClientError> {
    let end = after(t0, window);
    let (mut served, mut fenced) = (0_u32, 0_u32);
    while Instant::now() < end {
        let sent = Instant::now();
        let status = rig.gateway_status().await?;
        if status == 503 {
            fenced = fenced.saturating_add(1);
        } else {
            served = served.saturating_add(1);
        }
        sleep_until(after(sent, WINDOW_POLL)).await;
    }
    Ok((served, fenced))
}

/// The peak of the proof age and R, polled from `t0` to the recovery or its deadline.
async fn poll_proof<R: Rig>(
    rig: &R,
    resumed: Resumed,
) -> Result<(Duration, Option<Duration>), ClientError> {
    let mut peak = Duration::ZERO;
    loop {
        let unpaused = *resumed.borrow();
        let reading = rig.proof_age().await?;
        let now = Instant::now();
        if let Some(age) = reading {
            peak = peak.max(age);
        }
        if let Some(at) = unpaused {
            let since = now.saturating_duration_since(at);
            if reading.is_some_and(|age| age < RECOVERED_BELOW) {
                return Ok((peak, Some(since)));
            }
            if since >= RECOVERY_DEADLINE {
                return Ok((peak, None));
            }
        }
        let pause = if unpaused.is_some() {
            RECOVERY_POLL
        } else {
            WINDOW_POLL
        };
        tokio::time::sleep(pause).await;
    }
}

fn is_quiet(error: &ClientError) -> bool {
    error.what.starts_with(NO_FRAME)
}

/// Watches one stream from `t0` until the unpause plus [`WATCH_AFTER`], or until it ends.
async fn watch_one<S: Watched + Send>(
    stream: &mut S,
    t0: Instant,
    window: Duration,
    resumed: Resumed,
) -> StreamLog {
    let mut log = StreamLog::default();
    loop {
        let now = Instant::now();
        let stop = (*resumed.borrow()).map(|at| after(at, WATCH_AFTER));
        let left = match stop {
            Some(stop) if now >= stop => return log,
            Some(stop) => stop.saturating_duration_since(now).min(TICK),
            None => TICK,
        };
        match stream.watch(left).await {
            Ok(Item::KeepAlive) => {
                if Instant::now() <= after(t0, window) {
                    log.keep_alives = log.keep_alives.saturating_add(1);
                }
            }
            Ok(Item::Frame(_)) => log.frames = log.frames.saturating_add(1),
            Ok(Item::Ended { close_code, .. }) => {
                log.end = Some(end_of(close_code, *resumed.borrow()));
                return log;
            }
            Err(error) if is_quiet(&error) => {}
            Err(error) => {
                log.fault = Some(error.to_string());
                return log;
            }
        }
    }
}

fn end_of(close_code: Option<u16>, unpaused: Option<Instant>) -> End {
    let after = unpaused.map(|at| Instant::now().saturating_duration_since(at));
    End {
        after_unpause: after.unwrap_or_default(),
        before_unpause: unpaused.is_none(),
        close_code,
    }
}

/// Runs the timeline of the outage with a window of `window` over `streams` and returns what it observed. A failure of
/// the rig, or a panic of a poll, leaves through the guard, which unpauses the broker and waits for its health.
pub(crate) async fn run<R: Rig, S: Watched + Send>(
    rig: &R,
    streams: &mut [S],
    window: Duration,
) -> Result<Observation, ClientError> {
    let mut guard = Guard { rig, armed: true };
    rig.pause().await?;
    let t0 = Instant::now();
    let (resumed, receiver) = watch::channel(None);
    let watches = async {
        let logs = join_all(
            streams
                .iter_mut()
                .map(|stream| watch_one(stream, t0, window, receiver.clone())),
        )
        .await;
        Ok::<_, ClientError>(logs)
    };
    let (measured, health, (served, fenced), (peak, recovery), logs) = try_join!(
        unpause_at(rig, t0, window, &resumed),
        poll_health(rig, t0, window),
        poll_gateway(rig, t0, window),
        poll_proof(rig, receiver.clone()),
        watches,
    )?;
    guard.armed = false;
    Ok(Observation {
        window,
        measured,
        health_failed_at: health,
        served,
        fenced_answers: fenced,
        peak,
        recovery,
        streams: logs,
    })
}
