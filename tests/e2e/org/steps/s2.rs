//! The steps of scenario 2, owner-only delivery through the gateway (story 4.4).
//!
//! The stand-in writes `user.account.password_changed` for user A and then a marker for user B. User A's stream gets
//! the first event once, user B's stream gets only the marker, and the absence on A's stream is proved against the
//! delivery of the marker to B (D14). The stand-in's ids are UUID v7, user-service's are v5 (XR-8); the report labels
//! the scenario `producer=stand-in`.

use cucumber::{given, then, when};
use serde_json::json;

use super::s3::{check_identity, identity_of};
use super::s4::{NotAvailable, RealProducer as _};
use super::support::{DELIVERY, QUIET, expect_silence, read_replay};
use crate::clients::{Resume, Subscription, Transport};
use crate::producer::Draft;
use crate::tokens::Principal;
use crate::world::{Opening, OrgWorld};

/// The event of the scenario: the password of an account was changed.
const TYPE: &str = "user.account.password_changed";
/// The name of the stream of user A.
const STREAM_A: &str = "stream of user A";
/// The name of the stream of user B.
const STREAM_B: &str = "stream of user B";
/// The path that the recorder logs for a stream.
const STREAM_PATH: &str = "/api/events/stream";

fn subscription_of(world: &OrgWorld, principal: Principal) -> Subscription {
    Subscription {
        types: vec![TYPE.to_owned()],
        user_id: Some(world.subject(principal)),
        project_id: None,
    }
}

pub(crate) fn principal_named(name: &str) -> Principal {
    match name {
        "A" => Principal::UserA,
        "B" => Principal::UserB,
        other => panic!("harness: user {other:?} is not A or B"),
    }
}

async fn open_stream_of(world: &mut OrgWorld, principal: Principal, name: &str) {
    let subscription = subscription_of(world, principal);
    world
        .open_client_with(
            Transport::Sse,
            principal,
            &subscription,
            Opening {
                name: Some(name),
                ..Opening::default()
            },
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
}

#[given("user A and user B each have an SSE stream through the gateway for the password change")]
async fn both_have_a_stream(world: &mut OrgWorld) {
    open_stream_of(world, Principal::UserA, STREAM_A).await;
    open_stream_of(world, Principal::UserB, STREAM_B).await;
}

#[then("the recorder shows the subject of each user on the request of that user")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
fn the_recorder_shows_the_subjects(world: &mut OrgWorld) {
    let records = world
        .recorder()
        .query(STREAM_PATH, world.started(), tokio::time::Instant::now());
    // The same check as scenario 3: the subject, its kind, the session and the policy version are the gateway's, one
    // of each, for the request of each user (FR-8), in the order that the streams were opened.
    assert_eq!(
        records.len(),
        2,
        "recorder: the two stream requests that the scenario opened"
    );
    for (record, principal) in records.iter().zip([Principal::UserA, Principal::UserB]) {
        check_identity(record, &identity_of(world, principal))
            .unwrap_or_else(|error| panic!("{error}"));
    }
}

async fn write_for(world: &mut OrgWorld, principal: Principal, code: &str, note: &str) {
    let draft = Draft {
        event_type: TYPE.to_owned(),
        user_id: Some(world.subject(principal)),
        project_id: None,
        data: json!({ "code": code }),
    };
    let written = world
        .produce(&draft)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    world.note(note, written.id);
}

#[when(expr = "the stand-in producer writes the password change of user {word}")]
async fn writes_the_password_change(world: &mut OrgWorld, user: String) {
    write_for(world, principal_named(&user), "password_changed", "first").await;
}

#[when(expr = "the stand-in producer then writes a marker password change of user {word}")]
async fn writes_the_marker(world: &mut OrgWorld, user: String) {
    write_for(world, principal_named(&user), "marker", "marker").await;
}

fn noted(world: &OrgWorld, key: &str) -> String {
    world
        .noted(key)
        .unwrap_or_else(|| panic!("harness: no step kept {key:?}"))
        .to_owned()
}

#[then("user A's stream receives the password change once with the code \"password_changed\"")]
async fn a_receives_the_event(world: &mut OrgWorld) {
    let first = noted(world, "first");
    let frame = world
        .client_named(STREAM_A)
        .next_frame(DELIVERY)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        (frame.event_type.as_str(), frame.envelope_id()),
        (TYPE, Some(first.as_str())),
        "notification-service: the first frame of user A is not the event that was written for A"
    );
    assert_eq!(
        frame.data["data"],
        json!({ "code": "password_changed" }),
        "notification-service: the data of the event that user A received"
    );
}

#[then("user B's stream receives only the marker")]
async fn b_receives_only_the_marker(world: &mut OrgWorld) {
    let marker = noted(world, "marker");
    let frame = world
        .client_named(STREAM_B)
        .next_frame(DELIVERY)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        frame.envelope_id(),
        Some(marker.as_str()),
        "notification-service: the first frame of user B is not the marker"
    );
}

#[then("user A's stream never receives the marker")]
async fn a_never_receives_the_marker(world: &mut OrgWorld) {
    // The marker was delivered to B (the step before): the absence on A's stream is proved against that delivery.
    expect_silence(world.client_named(STREAM_A), QUIET)
        .await
        .unwrap_or_else(|error| panic!("notification-service: {error}"));
}

#[when("user A opens a stream with the notification cursor 0")]
async fn a_opens_a_catch_up_stream(world: &mut OrgWorld) {
    let subscription = subscription_of(world, Principal::UserA);
    let resume = Resume::Cursor("0".to_owned());
    world
        .open_client_with(
            Transport::Sse,
            Principal::UserA,
            &subscription,
            Opening {
                resume: Some(&resume),
                name: Some("replay of user A"),
                ..Opening::default()
            },
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
}

#[then("the stored notification of the first event is replayed once with a cursor")]
async fn the_notification_is_replayed(world: &mut OrgWorld) {
    let first = noted(world, "first");
    let frames = read_replay(world.client_named("replay of user A"), DELIVERY)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let replayed: Vec<_> = frames
        .iter()
        .filter(|frame| frame.envelope_id() == Some(first.as_str()))
        .collect();
    assert_eq!(
        replayed.len(),
        1,
        "notification-service: the stored notification of {first} is replayed once; frames: {:?}",
        frames
            .iter()
            .map(|frame| frame.envelope_id().unwrap_or(frame.event_type.as_str()))
            .collect::<Vec<_>>()
    );
    let cursor = replayed[0].cursor();
    assert!(
        cursor.is_some_and(|cursor| cursor.starts_with("n1.")),
        "notification-service: the replayed notification has a cursor `n1.<epoch>.<key>`, not {cursor:?}"
    );
    let signal = frames.last().expect("the replay ends with the signal");
    assert_eq!(
        signal.status(),
        Some("live"),
        "notification-service: the signal after the replay"
    );
}

// ---- the legs that wait on other repositories (never started: `@pending`) ---------------------------------------

#[when("user B opens an SSE stream through the gateway with the userId of user A")]
async fn b_opens_a_stream_for_a(world: &mut OrgWorld) {
    let subscription = subscription_of(world, Principal::UserA);
    let error = world
        .open_client(Transport::Sse, Principal::UserB, &subscription)
        .await
        .expect_err("the gateway refuses the stream of another owner");
    world.note("refusal", error.to_string());
}

#[then("the gateway answers 403")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
fn the_gateway_answers_403(world: &mut OrgWorld) {
    let refusal = noted(world, "refusal");
    assert!(
        refusal.starts_with("gateway:") && refusal.contains("answered 403"),
        "gateway: expected a 403 for the stream of another owner, got {refusal}"
    );
}

#[given("user-service is the producer of the scenario")]
fn user_service_is_the_producer(_world: &mut OrgWorld) {
    // The real producer is not available yet (XR-1, XR-3): the scenario never starts while `@pending` stays.
    let available = NotAvailable::AVAILABLE;
    assert!(
        available,
        "producer: user-service is not available as a producer (XR-1)"
    );
}

#[when("user-service changes the password of user A through its API")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
async fn user_service_changes_the_password(world: &mut OrgWorld) {
    let user = world.subject(Principal::UserA);
    NotAvailable
        .change_password(&user)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
}

#[then("user A's stream receives the same events as with the stand-in")]
async fn a_receives_the_same_events(world: &mut OrgWorld) {
    let frame = world
        .client_named(STREAM_A)
        .next_frame(DELIVERY)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(frame.event_type, TYPE, "notification-service: the type");
}
