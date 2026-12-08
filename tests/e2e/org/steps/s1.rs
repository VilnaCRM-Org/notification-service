//! The steps of scenario 1, broadcast on three transports (story 4.1).
//!
//! User A and user B each open an SSE stream, a WebSocket and a GraphQL subscription through the gateway for
//! `crm.broadcast`; the stand-in writes one broadcast, and every one of the six clients must receive it once with the
//! written id, type and data. A client that did not receive it is blamed on `notification-service` when the others
//! did, and a refused open on `gateway` (the text of the client error starts with its component).

use cucumber::{given, then, when};
use futures_util::future::join_all;
use serde_json::{Value, json};

use super::support::{
    DELIVERY, QUIET, expect_silence, poll_until, settled_subscribers, subscribers,
};
use crate::clients::{ClientError, Frame, Subscription, Transport};
use crate::producer::Draft;
use crate::tokens::Principal;
use crate::world::{Opening, OrgWorld};

/// The type of the scenario.
const TYPE: &str = "crm.broadcast";
/// The two users and the three transports, in the order that the clients are opened; a client is named
/// `<user>/<transport>`.
const USERS: [(Principal, &str); 2] = [(Principal::UserA, "A"), (Principal::UserB, "B")];
/// The transports and the names that the steps and the report call them.
pub(crate) const TRANSPORTS: [(Transport, &str); 3] = [
    (Transport::Sse, "SSE"),
    (Transport::WebSocket, "WebSocket"),
    (Transport::GraphQl, "GraphQL"),
];

/// The name of the client of `user` on `transport`.
pub(crate) fn client_label(user: &str, transport: &str) -> String {
    format!("{user}/{transport}")
}

/// The names of the six clients, in the order that they are opened.
pub(crate) fn labels() -> Vec<String> {
    USERS
        .iter()
        .flat_map(|(_principal, user)| {
            TRANSPORTS
                .iter()
                .map(move |(_transport, name)| client_label(user, name))
        })
        .collect()
}

/// The `data` of the broadcast that the scenario writes.
pub(crate) fn broadcast_data(message: &str, title: &str, level: &str) -> Value {
    json!({ "message": message, "title": title, "level": level })
}

/// Checks that `frame` is the event that was written: its envelope id, its type and its `data`.
pub(crate) fn verify(frame: &Frame, id: &str, data: &Value) -> Result<(), String> {
    if frame.envelope_id() != Some(id) {
        return Err(format!(
            "a frame of the event {:?} arrived where the event {id} was due",
            frame.envelope_id()
        ));
    }
    if frame.event_type != TYPE {
        return Err(format!(
            "the event {id} arrived with the type {:?}, not {TYPE}",
            frame.event_type
        ));
    }
    if &frame.data["data"] != data {
        return Err(format!(
            "the data of the event {id} is {}, not {data}",
            frame.data["data"]
        ));
    }
    Ok(())
}

/// What a client of the six answered: its name, and the error when it did not get the event.
pub(crate) type Outcome = (String, Result<(), ClientError>);

/// The verdict on the six clients. Clean when all got the event. A refusal of the gateway or a fault of the
/// harness is blamed as it is; otherwise the component is `notification-service` and the text says which clients got
/// the event and which did not, so that a reader sees whether the other transports delivered.
pub(crate) fn attribute(outcomes: &[Outcome]) -> Result<(), String> {
    let failed: Vec<&Outcome> = outcomes
        .iter()
        .filter(|(_label, result)| result.is_err())
        .collect();
    if let Some((label, Err(error))) = failed.iter().find(|(_label, result)| {
        result
            .as_ref()
            .err()
            .is_some_and(|e| e.component != "notification-service")
    }) {
        return Err(format!("{}: {label}: {}", error.component, error.what));
    }
    if failed.is_empty() {
        return Ok(());
    }
    let names = |wanted: bool| -> String {
        outcomes
            .iter()
            .filter(|(_label, result)| result.is_ok() == wanted)
            .map(|(label, _result)| label.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    };
    let reasons: Vec<String> = failed
        .iter()
        .filter_map(|(label, result)| {
            result
                .as_ref()
                .err()
                .map(|error| format!("{label}: {}", error.what))
        })
        .collect();
    Err(format!(
        "notification-service: the event did not reach {} while {} got it; {}",
        names(false),
        if names(true).is_empty() {
            "no other client".to_owned()
        } else {
            names(true)
        },
        reasons.join("; ")
    ))
}

#[given(
    expr = "user A and user B each have an SSE, a WebSocket and a GraphQL stream through the gateway for {string}"
)]
async fn six_clients_are_open(world: &mut OrgWorld, event_type: String) {
    open_six(world, USERS, &event_type).await;
}

/// Opens an SSE, a WebSocket and a GraphQL stream of each of the two `users`, named `<user>/<transport>`, and keeps
/// the number of streams that the service held before, once that number has settled: the streams of the scenario
/// before this one may still be closing (the service learns that a client left at its next keep-alive write).
pub(crate) async fn open_six(
    world: &mut OrgWorld,
    users: [(Principal, &str); 2],
    event_type: &str,
) {
    let baseline = settled_subscribers(world)
        .await
        .unwrap_or_else(|error| panic!("notification-service: {error}"));
    world.note("baseline", baseline.to_string());
    for (principal, user) in users {
        for (transport, name) in TRANSPORTS {
            let subscription = Subscription {
                types: vec![event_type.to_owned()],
                user_id: Some(world.subject(principal)),
                project_id: None,
            };
            let label = client_label(user, name);
            world
                .open_client_with(
                    transport,
                    principal,
                    &subscription,
                    Opening {
                        name: Some(&label),
                        ..Opening::default()
                    },
                )
                .await
                .unwrap_or_else(|error| panic!("{error}"));
        }
    }
}

#[then("all six clients are connected")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
async fn all_six_are_connected(world: &mut OrgWorld) {
    await_six_connected(world).await;
}

/// Waits until the service holds the six streams that [`open_six`] opened.
pub(crate) async fn await_six_connected(world: &OrgWorld) {
    assert_eq!(
        world.open_clients(),
        labels().len(),
        "client: the step layer opened six clients"
    );
    // The service counts the streams it holds: six more than before the scenario.
    let baseline: u64 = world
        .noted("baseline")
        .and_then(|text| text.parse().ok())
        .unwrap_or(0);
    poll_until(DELIVERY, "the streams that the service holds", async || {
        let held = subscribers(world).await.ok()?;
        (held >= baseline.saturating_add(6)).then_some(held)
    })
    .await
    .unwrap_or_else(|error| panic!("notification-service: {error} (six more than {baseline})"));
}

async fn write_broadcast(world: &mut OrgWorld, data: Value, note: &str) {
    let draft = Draft {
        event_type: TYPE.to_owned(),
        user_id: None,
        project_id: None,
        data: data.clone(),
    };
    let written = world
        .produce(&draft)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    world.note(note, written.id);
    world.note(&format!("{note}-data"), data.to_string());
}

#[when(
    expr = "the stand-in producer writes a broadcast with the message {string}, the title {string} and the level {string}"
)]
async fn the_stand_in_writes_a_broadcast(
    world: &mut OrgWorld,
    message: String,
    title: String,
    level: String,
) {
    write_broadcast(world, broadcast_data(&message, &title, &level), "broadcast").await;
}

fn noted(world: &OrgWorld, key: &str) -> String {
    world
        .noted(key)
        .unwrap_or_else(|| panic!("harness: no step kept {key:?}"))
        .to_owned()
}

#[then("each of the six clients receives that broadcast once with the written id, type and data")]
async fn each_receives_it_once(world: &mut OrgWorld) {
    let id = noted(world, "broadcast");
    let data: Value = serde_json::from_str(&noted(world, "broadcast-data"))
        .expect("harness: the data that a step kept is JSON");
    let received = join_all(
        world
            .clients_mut()
            .map(|client| client.next_frame(DELIVERY)),
    )
    .await;
    let outcomes: Vec<Outcome> = labels()
        .into_iter()
        .zip(received)
        .map(|(label, frame)| {
            let verdict = frame.and_then(|frame| {
                verify(&frame, &id, &data).map_err(|what| ClientError {
                    component: "notification-service",
                    what,
                })
            });
            (label, verdict)
        })
        .collect();
    attribute(&outcomes).unwrap_or_else(|error| panic!("{error}"));
    // Once: nothing else arrives on any of the six while the window runs (the scenario writes no other event).
    let quiet = join_all(
        world
            .clients_mut()
            .map(|client| expect_silence(client, QUIET)),
    )
    .await;
    for (label, result) in labels().iter().zip(quiet) {
        result.unwrap_or_else(|error| {
            panic!("notification-service: {label} received more than the one broadcast: {error}")
        });
    }
}

#[when("the six clients are closed and the stand-in producer writes a second broadcast")]
async fn closed_then_a_second_broadcast(world: &mut OrgWorld) {
    world.close_clients().await;
    write_broadcast(
        world,
        broadcast_data("A second announcement", "second", "info"),
        "second",
    )
    .await;
}

#[then("no client of the scenario is open and the service holds no stream of it")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
async fn nothing_is_left_open(world: &mut OrgWorld) {
    assert_eq!(
        world.open_clients(),
        0,
        "client: a client of the scenario is still open"
    );
    let baseline: u64 = world
        .noted("baseline")
        .and_then(|text| text.parse().ok())
        .unwrap_or(0);
    let world_ref = &*world;
    poll_until(
        DELIVERY,
        "the service closing the streams of the scenario",
        async || {
            let held = subscribers(world_ref).await.ok()?;
            (held <= baseline).then_some(held)
        },
    )
    .await
    .unwrap_or_else(|error| {
        panic!("notification-service: {error} (it held more than the {baseline} streams of before)")
    });
}
