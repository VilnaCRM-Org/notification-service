//! What the steps of several scenarios share: reads that stop at one deadline, the check that a stream stays silent,
//! and JSON answers through the gateway.
//!
//! Every wait here is bounded by one deadline (D14): keep-alives are passed over and never extend it.

use std::time::Duration;

use serde_json::Value;
use tokio::time::Instant;

use crate::clients::{ClientError, EventClient, Extras, Frame, Item};
use crate::tokens::Principal;
use crate::world::OrgWorld;

/// How long an event may take from the broker to a stream (D14).
pub(super) const DELIVERY: Duration = Duration::from_secs(15);
/// How long a stream is watched to show that nothing else arrives (after a delivery that fences the absence).
pub(super) const QUIET: Duration = Duration::from_millis(1500);
/// The pause between two polls of a condition.
pub(super) const POLL: Duration = Duration::from_millis(250);
/// The component that a missing frame is blamed on.
const SERVICE: &str = "notification-service";

/// The frames of `client` up to and including the first one for which `done` is true, all within `deadline`.
pub(super) async fn read_until(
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
pub(super) async fn read_replay(
    client: &mut EventClient,
    deadline: Duration,
) -> Result<Vec<Frame>, ClientError> {
    read_until(client, deadline, Frame::is_catch_up).await
}

/// Succeeds when nothing arrives on `client` within `window`: keep-alives pass, an event or the end of the stream is
/// the error text. A step calls it only after a delivery that fences the absence.
pub(super) async fn expect_silence(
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
                    "the stream ended (close code {close_code:?}, clean {clean}) where nothing was due"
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
pub(super) async fn poll_until<T>(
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
pub(super) async fn get_json(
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
