//! The steps of the smoke feature (story 3.2b): one event written by the stand-in reaches a stream through the
//! gateway. Story 4.1 deletes the feature and these steps, which scenario 1 supersedes.

use std::time::Duration;

use cucumber::{given, then, when};
use serde_json::json;

use crate::clients::{Item, Subscription, Transport};
use crate::producer::Draft;
use crate::tokens::Principal;
use crate::world::OrgWorld;

/// How long the event may take from the broker to the stream.
const DELIVERY: Duration = Duration::from_secs(15);

#[given(expr = "user A has an SSE stream through the gateway for {string}")]
async fn user_a_has_a_stream(world: &mut OrgWorld, event_type: String) {
    let subscription = Subscription {
        types: vec![event_type],
        user_id: Some(world.subject(Principal::UserA)),
        project_id: None,
    };
    let index = world
        .open_client(Transport::Sse, Principal::UserA, &subscription)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(index, 0, "the stream is the first client of the scenario");
}

#[when(expr = "the stand-in producer writes a {string} event")]
async fn the_stand_in_writes(world: &mut OrgWorld, event_type: String) {
    let message = world.new_id("smoke");
    let draft = Draft {
        event_type,
        user_id: None,
        project_id: None,
        data: json!({ "message": message }),
    };
    world
        .produce(&draft)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
}

#[then("user A's stream shows the written event")]
async fn the_stream_shows_the_event(world: &mut OrgWorld) {
    let written = world
        .written_ids()
        .last()
        .cloned()
        .expect("the stand-in wrote an event");
    loop {
        let item = world
            .client(0)
            .next_item(DELIVERY)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        match item {
            Item::KeepAlive => {}
            Item::Frame(frame) => {
                assert_eq!(
                    frame.data["id"].as_str(),
                    Some(written.as_str()),
                    "notification-service: a frame of another event arrived"
                );
                return;
            }
            Item::Ended { .. } => panic!("notification-service: the stream ended before the event"),
        }
    }
}
