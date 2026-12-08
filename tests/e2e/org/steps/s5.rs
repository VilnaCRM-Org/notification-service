//! The steps of scenario 5, resume without loss or repeat (story 4.5).
//!
//! User A reads one notification on a catch-up stream and stores its stream id and its cursor, disconnects, and the
//! stand-in writes three events for A. The reconnects then show that exactly those three come back, once each and in
//! order, on `Last-Event-ID`, on `notificationCursor` over the three transports, and on REST `after`; and that the
//! cursor of another owner and a forged cursor are answered alike (ADR 0031 D4).
//!
//! The types are registered with `history: parameters: []` (they keep the type code only), so a replayed frame has an
//! empty `data` and the checks go by the envelope id, which the stand-in made.

use cucumber::{given, then, when};
use serde_json::{Value, json};

use super::support::{
    DELIVERY, QUIET, expect_silence, get_json, poll_until, read_replay, read_until,
};
use crate::clients::{Frame, Item, Resume, Subscription, Transport, percent_encode};
use crate::producer::Draft;
use crate::tokens::Principal;
use crate::world::{Opening, OrgWorld};

/// The type of the scenario: a kept notification type with one string member, written for a user.
pub(crate) const TYPE: &str = "user.account.email_changed";
/// The name of the first stream of user A.
const FIRST: &str = "first stream of user A";
/// The cursor of an owner that does not exist: the right shape, an epoch that nobody has.
pub(crate) const FORGED: &str = "n1.00000000000000ff.1043";

fn subscription_of(world: &OrgWorld, principal: Principal) -> Subscription {
    Subscription {
        types: vec![TYPE.to_owned()],
        user_id: Some(world.subject(principal)),
        project_id: None,
    }
}

fn noted(world: &OrgWorld, key: &str) -> String {
    world
        .noted(key)
        .unwrap_or_else(|| panic!("harness: no step kept {key:?}"))
        .to_owned()
}

async fn write_for(world: &mut OrgWorld, principal: Principal, note: &str) {
    let draft = Draft {
        event_type: TYPE.to_owned(),
        user_id: Some(world.subject(principal)),
        project_id: None,
        data: json!({ "code": "email_changed" }),
    };
    let written = world
        .produce(&draft)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    world.note(note, written.id);
}

/// The envelope ids of the three events, in the order they were written.
fn three(world: &OrgWorld) -> [String; 3] {
    ["e1", "e2", "e3"].map(|key| noted(world, key))
}

/// Checks that the frames before the `live` signal of `transport` are exactly the `wanted` notifications, in order: a
/// replay that is empty, short or in another order, with the rest arriving as live frames, is a fault of the store.
pub(crate) fn check_replay(
    transport: &str,
    replayed: &[String],
    wanted: &[String],
) -> Result<(), String> {
    if replayed == wanted {
        Ok(())
    } else {
        Err(format!(
            "notification-service: {transport} replayed {} of the {} stored notifications before the live signal ({replayed:?}, not {wanted:?})",
            replayed.iter().filter(|id| wanted.contains(id)).count(),
            wanted.len()
        ))
    }
}

pub(crate) fn ids_of(frames: &[Frame]) -> Vec<String> {
    frames
        .iter()
        .filter(|frame| !frame.is_catch_up())
        .map(|frame| frame.envelope_id().unwrap_or_default().to_owned())
        .collect()
}

// ---- the background: the stored position and the three events written while the client is away -----------------

#[given("user A has a catch-up stream through the gateway from the cursor 0")]
async fn a_has_a_catch_up_stream(world: &mut OrgWorld) {
    let subscription = subscription_of(world, Principal::UserA);
    let resume = Resume::Cursor("0".to_owned());
    world
        .open_client_with(
            Transport::Sse,
            Principal::UserA,
            &subscription,
            Opening {
                resume: Some(&resume),
                name: Some(FIRST),
                ..Opening::default()
            },
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
}

#[when("the stand-in producer writes one notification event for user A")]
async fn writes_one_event(world: &mut OrgWorld) {
    write_for(world, Principal::UserA, "e0").await;
}

#[when("user A reads that event on the stream and stores its stream id and its cursor")]
async fn a_reads_and_stores(world: &mut OrgWorld) {
    let e0 = noted(world, "e0");
    // The replay of the earlier runs of the stack and the signal come first; one deadline bounds the whole wait.
    let frames = read_until(world.client_named(FIRST), DELIVERY, |frame| {
        frame.envelope_id() == Some(e0.as_str())
    })
    .await
    .unwrap_or_else(|error| panic!("{error}"));
    let frame = frames.last().expect("the awaited frame is the last one");
    let cursor = frame
        .cursor()
        .unwrap_or_else(|| {
            panic!(
                "notification-service: the frame of {e0} has no cursor: {:?}",
                frame.data
            )
        })
        .to_owned();
    let stream_id = world
        .client_named(FIRST)
        .last_id()
        .unwrap_or_else(|| panic!("notification-service: the frame of {e0} has no stream id"))
        .to_owned();
    world.note("cursor", cursor);
    world.note("stream_id", stream_id);
}

#[when("user A disconnects")]
async fn a_disconnects(world: &mut OrgWorld) {
    world.close_client_named(FIRST).await;
}

#[when("the stand-in producer writes three notification events for user A")]
async fn writes_three_events(world: &mut OrgWorld) {
    for key in ["e1", "e2", "e3"] {
        write_for(world, Principal::UserA, key).await;
    }
}

#[then("the harness knows the three ids")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
fn the_harness_knows_the_ids(world: &mut OrgWorld) {
    let mut ids = three(world).to_vec();
    ids.push(noted(world, "e0"));
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(
        ids.len(),
        4,
        "harness: the four events have four different ids"
    );
}

// ---- Last-Event-ID ------------------------------------------------------------------------------------------------

#[when("user A reconnects on SSE with the stored stream id as Last-Event-ID")]
async fn a_reconnects_with_the_id(world: &mut OrgWorld) {
    let subscription = subscription_of(world, Principal::UserA);
    let resume = Resume::LastEventId(noted(world, "stream_id"));
    world
        .open_client_with(
            Transport::Sse,
            Principal::UserA,
            &subscription,
            Opening {
                resume: Some(&resume),
                name: Some("resumed stream of user A"),
                ..Opening::default()
            },
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
}

#[then(
    "user A receives exactly the three events once each, in order, and none that she had before"
)]
async fn a_receives_exactly_three(world: &mut OrgWorld) {
    let wanted = three(world);
    let client = world.client_named("resumed stream of user A");
    let mut got = Vec::new();
    for _ in 0..wanted.len() {
        let frame = client
            .next_frame(DELIVERY)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        got.push(frame.envelope_id().unwrap_or_default().to_owned());
    }
    assert_eq!(
        got,
        wanted.to_vec(),
        "notification-service: the events after Last-Event-ID, in order"
    );
    expect_silence(client, QUIET)
        .await
        .unwrap_or_else(|error| panic!("notification-service: {error}"));
}

// ---- notificationCursor on three transports -------------------------------------------------------------------

const TRANSPORTS: [(&str, Transport); 3] = [
    ("SSE", Transport::Sse),
    ("WebSocket", Transport::WebSocket),
    ("GraphQL", Transport::GraphQl),
];

#[when("user A reconnects on SSE, WebSocket and GraphQL with the stored cursor")]
async fn a_reconnects_with_the_cursor(world: &mut OrgWorld) {
    let subscription = subscription_of(world, Principal::UserA);
    let resume = Resume::Cursor(noted(world, "cursor"));
    for (name, transport) in TRANSPORTS {
        world
            .open_client_with(
                transport,
                Principal::UserA,
                &subscription,
                Opening {
                    resume: Some(&resume),
                    name: Some(name),
                    ..Opening::default()
                },
            )
            .await
            .unwrap_or_else(|error| panic!("{error}"));
    }
}

#[then(
    "each transport replays exactly the three notifications once with their cursors and then signals live"
)]
async fn each_transport_replays_the_three(world: &mut OrgWorld) {
    let wanted = three(world).to_vec();
    for (name, _transport) in TRANSPORTS {
        let client = world.client_named(name);
        let mut frames = read_replay(client, DELIVERY)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        let signal = frames.pop().expect("the replay ends with the signal");
        assert_eq!(
            (signal.status(), signal.data["retentionGap"].as_bool()),
            (Some("live"), Some(false)),
            "notification-service: the signal after the replay on {name}"
        );
        // The Background waited until the store lists the three, and the stream waits for the progress mark of the
        // history consumer before it replays, so the replay holds all three before the signal (story 4.5).
        check_replay(name, &ids_of(&frames), &wanted).unwrap_or_else(|error| panic!("{error}"));
        assert!(
            frames.iter().all(|frame| frame
                .cursor()
                .is_some_and(|cursor| cursor.starts_with("n1."))),
            "notification-service: every notification on {name} carries its cursor"
        );
    }
}

#[when("the stand-in producer writes a fourth notification event for user A")]
async fn writes_a_fourth(world: &mut OrgWorld) {
    write_for(world, Principal::UserA, "e4").await;
}

#[then("each of the three streams receives the fourth event once")]
async fn each_receives_the_fourth(world: &mut OrgWorld) {
    let fourth = noted(world, "e4");
    for (name, _transport) in TRANSPORTS {
        let client = world.client_named(name);
        let frame = client
            .next_frame(DELIVERY)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(
            frame.envelope_id(),
            Some(fourth.as_str()),
            "notification-service: the first live frame on {name}"
        );
        expect_silence(client, QUIET)
            .await
            .unwrap_or_else(|error| panic!("notification-service: {name}: {error}"));
    }
}

// ---- REST -----------------------------------------------------------------------------------------------------------

/// The query of a REST read in the view of the streams: the type, and every project (the stream had no `projectId`).
fn view(world: &OrgWorld, principal: Principal) -> String {
    format!(
        "userId={}&types={}&withoutProject=true",
        percent_encode(&world.subject(principal)),
        percent_encode(TYPE)
    )
}

/// The REST page of the notifications of user A after the stored cursor, once it lists the three events.
async fn page_with_the_three(world: &OrgWorld) -> Result<Value, String> {
    let target = format!(
        "/api/notifications?{}&after={}&limit=100",
        view(world, Principal::UserA),
        percent_encode(&noted(world, "cursor"))
    );
    let wanted = three(world).len();
    // The history consumer stores the three events a moment after the broker acknowledged them: poll to one deadline.
    let target_ref = &target;
    poll_until(
        DELIVERY,
        "the three notifications on the REST page",
        async || {
            let (status, json, _text) = get_json(world, Principal::UserA, target_ref).await.ok()?;
            (status == 200
                && json["items"]
                    .as_array()
                    .is_some_and(|items| items.len() >= wanted))
            .then_some(json)
        },
    )
    .await
}

#[then("the history store lists the three events after the stored cursor")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
async fn the_store_lists_the_three(world: &mut OrgWorld) {
    // A reconnect replays what the store holds: it is read first, so that a replay that is empty can only be a fault.
    page_with_the_three(world)
        .await
        .unwrap_or_else(|error| panic!("notification-service: {error}"));
}

#[when("user A reads the notifications after the stored cursor through the gateway")]
async fn a_reads_after_the_cursor(world: &mut OrgWorld) {
    let page = page_with_the_three(world)
        .await
        .unwrap_or_else(|error| panic!("notification-service: {error}"));
    world.note("page", page.to_string());
}

#[then(
    "the page lists the same three notifications and its resume cursor is the cursor of the last one"
)]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
fn the_page_lists_the_three(world: &mut OrgWorld) {
    let page: Value = serde_json::from_str(&noted(world, "page")).expect("a kept page");
    let items = page["items"].as_array().expect("a list of items");
    let ids: Vec<&str> = items
        .iter()
        .filter_map(|item| item["id"].as_str())
        .collect();
    let wanted = three(world);
    assert_eq!(
        ids,
        wanted.iter().map(String::as_str).collect::<Vec<_>>(),
        "notification-service: the notifications after the cursor, oldest first"
    );
    let last = items.last().expect("three items");
    assert!(
        last["syncCursor"].is_string() && page["resumeCursor"] == last["syncCursor"],
        "notification-service: the resumeCursor of the page is the cursor of the last notification: {page}"
    );
    assert!(
        page["nextCursor"].is_null(),
        "notification-service: one page: {page}"
    );
}

// ---- a cursor of another owner and a forged cursor ------------------------------------------------------------

#[given("user B has a stored notification and a cursor of that owner")]
async fn b_has_a_cursor(world: &mut OrgWorld) {
    write_for(world, Principal::UserB, "b1").await;
    let b1 = noted(world, "b1");
    let target = format!(
        "/api/notifications?{}&after=0&limit=100",
        view(world, Principal::UserB)
    );
    let (world_ref, target_ref, b1_ref) = (&*world, &target, &b1);
    let mut last = String::new();
    let last_ref = &mut last;
    let cursor = poll_until(
        DELIVERY,
        "the notification of user B in its history",
        async || {
            let (status, json, text) = match get_json(world_ref, Principal::UserB, target_ref).await
            {
                Ok(answer) => answer,
                Err(error) => {
                    *last_ref = error.to_string();
                    return None;
                }
            };
            *last_ref = format!("{status} {text}");
            let listed = json["items"]
                .as_array()
                .is_some_and(|items| items.iter().any(|item| item["id"] == b1_ref.as_str()));
            (status == 200 && listed)
                .then(|| json["resumeCursor"].as_str().map(str::to_owned))
                .flatten()
        },
    )
    .await
    .unwrap_or_else(|error| panic!("notification-service: {error}; the last answer: {last}"));
    world.note("b_cursor", cursor);
}

#[then(
    "the REST answers for the cursor of user B and for a forged cursor are the same 409 problem"
)]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
async fn the_rest_answers_are_equal(world: &mut OrgWorld) {
    let mut answers = Vec::new();
    for cursor in [noted(world, "b_cursor"), FORGED.to_owned()] {
        let target = format!(
            "/api/notifications?{}&after={}",
            view(world, Principal::UserA),
            percent_encode(&cursor)
        );
        let (status, _json, text) = get_json(world, Principal::UserA, &target)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(
            status, 409,
            "notification-service: the answer for an unknown cursor: {text}"
        );
        answers.push(text);
    }
    assert_eq!(
        answers[0], answers[1],
        "notification-service: the two refusals differ, so one of them tells something about the other owner"
    );
    let (b_cursor, b_subject) = (noted(world, "b_cursor"), world.subject(Principal::UserB));
    assert!(
        !answers[0].contains(&b_cursor) && !answers[0].contains(&b_subject),
        "notification-service: the refusal names the other owner: {}",
        answers[0]
    );
    assert!(
        answers[0].contains("cursor-unknown"),
        "notification-service: the documented problem: {}",
        answers[0]
    );
}

/// What a stream does with a cursor that it does not know, as text: the signal and the end, or the error result.
async fn shape_of_refusal(world: &mut OrgWorld, transport: Transport, cursor: &str) -> String {
    let subscription = subscription_of(world, Principal::UserA);
    let resume = Resume::Cursor(cursor.to_owned());
    let opened = world
        .open_client_with(
            transport,
            Principal::UserA,
            &subscription,
            Opening {
                resume: Some(&resume),
                ..Opening::default()
            },
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let client = world.client(opened);
    let mut seen = Vec::new();
    // A signal, the end of the stream (or the error result of GraphQL) and nothing else: one deadline for it all.
    let read = async {
        loop {
            match client.next_item(DELIVERY).await {
                Ok(Item::KeepAlive) => {}
                Ok(Item::Frame(frame)) => seen.push(format!(
                    "frame {} {}",
                    frame.event_type,
                    frame.data.to_string().replace(cursor, "<cursor>")
                )),
                Ok(Item::Ended { close_code, clean }) => {
                    seen.push(format!("ended close={close_code:?} clean={clean}"));
                    return;
                }
                Err(error) => {
                    seen.push(format!("error {}", error.what.replace(cursor, "<cursor>")));
                    return;
                }
            }
        }
    };
    tokio::time::timeout(DELIVERY, read)
        .await
        .unwrap_or_else(|_elapsed| panic!("notification-service: the refusal of an unknown cursor on {transport:?} did not end"));
    seen.join(" | ")
}

#[then(
    "each stream transport answers the cursor of user B and a forged cursor alike and reveals nothing of the other owner"
)]
async fn each_stream_answers_alike(world: &mut OrgWorld) {
    let b_cursor = noted(world, "b_cursor");
    let b_subject = world.subject(Principal::UserB);
    for (name, transport) in TRANSPORTS {
        let other = shape_of_refusal(world, transport, &b_cursor).await;
        let forged = shape_of_refusal(world, transport, FORGED).await;
        assert_eq!(
            other, forged,
            "notification-service: {name} answers the cursor of another owner and a forged cursor differently"
        );
        assert!(
            other.contains("reset") || other.contains("CURSOR_UNKNOWN"),
            "notification-service: {name} signals an unknown cursor: {other}"
        );
        assert!(
            !other.contains(&b_subject) && !other.contains(&b_cursor),
            "notification-service: {name} reveals the other owner: {other}"
        );
    }
}
