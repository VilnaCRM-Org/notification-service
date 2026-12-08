//! What the steps of several scenarios share: reads that stop at one deadline, the check that a stream stays silent,
//! and JSON answers through the gateway.
//!
//! Every wait here is bounded by one deadline (D14): keep-alives are passed over and never extend it.

use std::time::Duration;

use serde_json::Value;
use tokio::time::Instant;

use crate::clients::{ClientError, EventClient, Extras, Frame, Item};
use crate::gateway_seed::http::{Client, Request};
use crate::steps::s7::{Bounds, SERVICE_COMPOSE};
use crate::tokens::Principal;
use crate::world::OrgWorld;

/// How long an event may take from the broker to a stream (D14).
pub(crate) const DELIVERY: Duration = Duration::from_secs(15);
/// How long a stream is watched to show that nothing else arrives (after a delivery that fences the absence).
pub(crate) const QUIET: Duration = Duration::from_millis(1500);
/// The pause between two polls of a condition.
pub(crate) const POLL: Duration = Duration::from_millis(250);
/// How many buffered items a wait that is out of time reads before it gives up.
const MAX_BUFFERED_READS: u32 = 1024;
/// The component that a missing frame is blamed on.
const SERVICE: &str = "notification-service";

/// The frames of `client` up to and including the first one for which `done` is true, all within `deadline`.
pub(crate) async fn read_until(
    client: &mut EventClient,
    deadline: Duration,
    mut done: impl FnMut(&Frame) -> bool,
) -> Result<Vec<Frame>, ClientError> {
    let read = async {
        let mut frames = Vec::new();
        loop {
            let frame = client.next_frame(deadline).await?;
            let last = done(&frame);
            frames.push(frame);
            if last {
                return Ok(frames);
            }
        }
    };
    tokio::time::timeout(deadline, read)
        .await
        .unwrap_or_else(|_elapsed| {
            Err(ClientError {
                component: SERVICE,
                what: format!(
                    "the awaited frame did not come within {} ms",
                    deadline.as_millis()
                ),
            })
        })
}

/// The replay of a catch-up connection: the frames up to the `CatchUp` signal, which is the last of them.
pub(crate) async fn read_replay(
    client: &mut EventClient,
    deadline: Duration,
) -> Result<Vec<Frame>, ClientError> {
    read_until(client, deadline, Frame::is_catch_up).await
}

/// Succeeds when nothing arrives on `client` within `window`: keep-alives pass, an event or the end of the stream is
/// the error text. A step calls it only after a delivery that fences the absence.
pub(crate) async fn expect_silence(
    client: &mut EventClient,
    window: Duration,
) -> Result<(), String> {
    let started = Instant::now();
    loop {
        let left = window.saturating_sub(started.elapsed());
        if left.is_zero() {
            return Ok(());
        }
        match client.next_item(left).await {
            Ok(Item::KeepAlive) => {}
            Ok(Item::Frame(frame)) => {
                return Err(format!(
                    "the stream delivered {:?} of the event {:?} where nothing was due",
                    frame.event_type,
                    frame.envelope_id()
                ));
            }
            Ok(Item::Ended { close_code, clean }) => {
                return Err(format!(
                    "the stream ended (close code {}, clean {clean}) where nothing was due",
                    crate::clients::close_code_text(close_code)
                ));
            }
            // The wait itself ran out: that is the silence that was asked for.
            Err(error)
                if error.component == SERVICE && error.what.starts_with("no frame within") =>
            {
                return Ok(());
            }
            Err(error) => return Err(error.to_string()),
        }
    }
}

/// Polls `probe` every [`POLL`] until it gives a value, within `deadline` (one deadline for the whole wait).
pub(crate) async fn poll_until<T>(
    deadline: Duration,
    what: &str,
    mut probe: impl AsyncFnMut() -> Option<T>,
) -> Result<T, String> {
    let started = Instant::now();
    loop {
        if let Some(value) = probe().await {
            return Ok(value);
        }
        if started.elapsed().saturating_add(POLL) >= deadline {
            return Err(format!(
                "{what} did not hold within {} ms",
                deadline.as_millis()
            ));
        }
        tokio::time::sleep(POLL).await;
    }
}

/// A `GET` of `target` through the gateway with the token of `principal`: the status, the body as JSON (`Null` when it
/// is none) and the text of the body.
pub(crate) async fn get_json(
    world: &OrgWorld,
    principal: Principal,
    target: &str,
) -> Result<(u16, Value, String), ClientError> {
    let token = world.tokens().get(principal).clone();
    let reply = world
        .gateway()
        .get(
            target,
            Extras {
                token: Some(&token),
                ..Extras::default()
            },
        )
        .await?;
    let json = serde_json::from_str(&reply.body).unwrap_or(Value::Null);
    Ok((reply.status, json, reply.body))
}

/// How long a request to the service itself may take.
const SERVICE_LIMIT: Duration = Duration::from_secs(5);

/// A `GET` of `target` on the service itself (`127.0.0.1:18081`, not through the gateway): the status and the body.
pub(crate) async fn service_get(world: &OrgWorld, target: &str) -> Result<(u16, String), String> {
    let client = Client::new(world.endpoints().service, "127.0.0.1", SERVICE_LIMIT);
    let request = Request {
        method: "GET",
        target,
        ..Request::default()
    };
    client
        .send(&request)
        .await
        .map(|reply| (reply.status, reply.body))
        .map_err(|error| format!("notification-service: GET {target}: {error}"))
}

/// The number of open streams that the service reports (`subscribers` of `GET /api/events/status`).
pub(crate) async fn subscribers(world: &OrgWorld) -> Result<u64, String> {
    let (status, body) = service_get(world, "/api/events/status").await?;
    if status != 200 {
        return Err(format!(
            "notification-service: GET /api/events/status answered {status}"
        ));
    }
    serde_json::from_str::<Value>(&body)
        .ok()
        .and_then(|json| json["subscribers"].as_u64())
        .ok_or_else(|| "notification-service: the status has no `subscribers` number".to_owned())
}

/// The value that `read` gives twice in a row, `interval` apart: the reads go on until two of them are equal, within
/// `deadline`. A count that is still falling (streams of an earlier scenario that the service has not noticed leaving
/// yet) is not settled, and one that is still rising is not either.
pub(crate) async fn settle_count(
    deadline: Duration,
    interval: Duration,
    mut read: impl AsyncFnMut() -> Result<u64, String>,
) -> Result<u64, String> {
    let started = Instant::now();
    let mut previous = read().await?;
    loop {
        if started.elapsed().saturating_add(interval) > deadline {
            return Err(format!(
                "the number of streams did not settle within {} ms (last read {previous})",
                deadline.as_millis()
            ));
        }
        tokio::time::sleep(interval).await;
        let current = read().await?;
        if current == previous {
            return Ok(current);
        }
        previous = current;
    }
}

/// The number of streams that the service holds, once it has settled: two reads of `subscribers` that are two
/// keep-alives apart (`STREAM_KEEP_ALIVE` of the compose file of the service) are equal, so that no stream of the
/// scenario before is still being noticed as gone.
pub(crate) async fn settled_subscribers(world: &OrgWorld) -> Result<u64, String> {
    let bounds = Bounds::of(SERVICE_COMPOSE)?;
    let interval = bounds.keep_alive.saturating_mul(2);
    settle_count(DELIVERY, interval, async || subscribers(world).await).await
}

/// What a step needs of an open stream: the next thing on it. A real client implements it, and the unit tests give
/// scripted streams in its place.
pub(crate) trait Watched {
    /// The next item within `deadline`, as [`EventClient::next_item`].
    fn watch(
        &mut self,
        deadline: Duration,
    ) -> impl Future<Output = Result<Item, ClientError>> + Send;
}

impl Watched for EventClient {
    async fn watch(&mut self, deadline: Duration) -> Result<Item, ClientError> {
        self.next_item(deadline).await
    }
}

impl<T: Watched + Send + ?Sized> Watched for &mut T {
    async fn watch(&mut self, deadline: Duration) -> Result<Item, ClientError> {
        (**self).watch(deadline).await
    }
}

/// How a stream ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Ending {
    /// The time from the start of the wait to the end.
    pub(crate) after: Duration,
    /// The close code of a WebSocket, when the peer named one.
    pub(crate) close_code: Option<u16>,
    /// False when the stream was cut and not closed.
    pub(crate) clean: bool,
}

/// Waits for the end of `stream`, to one deadline: events and keep-alives are passed over and extend nothing. A
/// stream that is still open at the deadline is the component `notification-service`, the one that holds it.
pub(crate) async fn await_end(
    stream: &mut impl Watched,
    deadline: Duration,
) -> Result<Ending, ClientError> {
    let started = Instant::now();
    let mut reads_at_deadline = 0_u32;
    loop {
        let left = deadline.saturating_sub(started.elapsed());
        if left.is_zero() {
            // What is buffered already is read, with no time to wait: an end that came before the deadline is an
            // end, even when the caller's budget ran out before the wait began. The reads are bounded.
            if reads_at_deadline >= MAX_BUFFERED_READS {
                return Err(still_open(deadline));
            }
            reads_at_deadline = reads_at_deadline.saturating_add(1);
        }
        match stream.watch(left).await {
            Ok(Item::Ended { close_code, clean }) => {
                return Ok(Ending {
                    after: started.elapsed(),
                    close_code,
                    clean,
                });
            }
            Ok(Item::KeepAlive | Item::Frame(_)) => {}
            Err(error)
                if error.component == SERVICE && error.what.starts_with("no frame within") =>
            {
                return Err(still_open(deadline));
            }
            Err(error) => return Err(error),
        }
    }
}

fn still_open(deadline: Duration) -> ClientError {
    ClientError {
        component: SERVICE,
        what: format!(
            "the stream was still open {} ms after it was due to end",
            deadline.as_millis()
        ),
    }
}

/// Checks that `stream` has not ended: what is buffered is read (events and keep-alives are passed over, with no time
/// to wait), and an end among it is the error text. A step calls it before the action that is meant to end the stream,
/// so that an end that has another cause is not taken for the effect.
pub(crate) async fn still_open_now(stream: &mut impl Watched) -> Result<(), String> {
    loop {
        match stream.watch(Duration::ZERO).await {
            Ok(Item::KeepAlive | Item::Frame(_)) => {}
            Ok(Item::Ended { close_code, clean }) => {
                return Err(format!(
                    "the stream ended (close code {}, clean {clean}) before anything was done to end it",
                    crate::clients::close_code_text(close_code)
                ));
            }
            Err(error)
                if error.component == SERVICE && error.what.starts_with("no frame within") =>
            {
                return Ok(());
            }
            Err(error) => return Err(error.to_string()),
        }
    }
}
