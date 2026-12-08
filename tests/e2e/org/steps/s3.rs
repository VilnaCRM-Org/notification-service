//! The steps of scenario 3, a forged identity is stripped (story 4.2).
//!
//! A client cannot choose its identity at the service: the gateway removes the `X-IAM-*` headers (in any spelling,
//! `X_IAM_Subject` included) and `X-Forwarded-For` that a client sends and writes its own. The recorder holds the head
//! of the request as it reached the service, so the scenario reads the proof there, and the stand-in's events show
//! that delivery follows the identity of the token, not the forged header.

use cucumber::{given, then, when};
use serde_json::{Value, json};
use tokio::time::Instant;

use super::support::{DELIVERY, QUIET, expect_silence};
use crate::clients::{Extras, Subscription, Transport};
use crate::producer::Draft;
use crate::recorder::Record;
use crate::tokens::{Principal, base64url_decode};
use crate::world::{Opening, OrgWorld};

/// The type of the scenario: scoped to a user.
const TYPE: &str = "user.account.name_changed";
/// The path that the recorder logs for a stream.
const STREAM_PATH: &str = "/api/events/stream";
/// A route of the fixture that the scenario calls without a token, and that nothing else of the scenario calls.
const PROTECTED: &str = "/api/notifications";
/// The address that the client claims in `X-Forwarded-For`.
pub(crate) const FORGED_ADDRESS: &str = "203.0.113.9";
/// The session that the client claims.
pub(crate) const FORGED_SESSION: &str = "forged";

/// What the gateway must have written for the request of a principal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Identity {
    /// The user id of the token (`sub`).
    pub(crate) subject: String,
    /// The session of the token (`sid`).
    pub(crate) session: String,
}

/// A header name as the gateway would fold it: lower case, with `_` read as `-`.
fn fold(name: &str) -> String {
    name.to_ascii_lowercase().replace('_', "-")
}

/// The values of the headers of `record` whose name folds to `wanted`, each with the name as it was sent.
fn folding<'a>(record: &'a Record, wanted: &str) -> Vec<(&'a str, &'a str)> {
    record
        .headers
        .iter()
        .filter(|(name, _value)| fold(name) == wanted)
        .map(|(name, value)| (name.as_str(), value.as_str()))
        .collect()
}

/// The one value of the header `wanted` (folded), or the fault that it is absent or that more than one reached the
/// service: a client's forged copy next to the gateway's own.
fn single<'a>(record: &'a Record, wanted: &str) -> Result<&'a str, String> {
    match folding(record, wanted).as_slice() {
        [(_name, value)] => Ok(value),
        [] => Err(format!(
            "gateway: the request reached the service without {wanted}"
        )),
        several => Err(format!(
            "gateway: {} headers named {wanted} reached the service ({}): a forged header survived",
            several.len(),
            several
                .iter()
                .map(|(name, _value)| *name)
                .collect::<Vec<_>>()
                .join(", ")
        )),
    }
}

/// Checks the head of the request that reached the service: the identity is the gateway's, no forged copy survived
/// and the forwarded address is not the client's claim. Every fault is the component `gateway` and names the header.
pub(crate) fn check_identity(record: &Record, expected: &Identity) -> Result<(), String> {
    let subject = single(record, "x-iam-subject")?;
    if subject != expected.subject {
        return Err(format!(
            "gateway: X-IAM-Subject is {subject:?}, not the subject of the token {:?}",
            expected.subject
        ));
    }
    let kind = single(record, "x-iam-subject-kind")?;
    if kind != "user" {
        return Err(format!(
            "gateway: X-IAM-Subject-Kind is {kind:?}, not \"user\""
        ));
    }
    let session = single(record, "x-iam-session")?;
    if session != expected.session {
        return Err(format!(
            "gateway: X-IAM-Session is {session:?}, not the session of the token {:?}",
            expected.session
        ));
    }
    single(record, "x-iam-policy-version")?;
    if let Some((name, value)) = folding(record, "x-forwarded-for")
        .into_iter()
        .find(|(_name, value)| value.contains(FORGED_ADDRESS))
    {
        return Err(format!(
            "gateway: {name} still holds the forged address {FORGED_ADDRESS}: {value}"
        ));
    }
    Ok(())
}

/// The claim `name` of the payload of a token.
pub(crate) fn claim(token: &str, name: &str) -> Result<String, String> {
    let payload = token
        .split('.')
        .nth(1)
        .ok_or("harness: a token has no payload")?;
    let bytes = base64url_decode(payload)?;
    let json: Value = serde_json::from_slice(&bytes)
        .map_err(|error| format!("harness: the payload is not JSON: {error}"))?;
    json[name]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| format!("harness: the token has no claim {name:?}"))
}

fn subscription_of(world: &OrgWorld, principal: Principal) -> Subscription {
    Subscription {
        types: vec![TYPE.to_owned()],
        user_id: Some(world.subject(principal)),
        project_id: None,
    }
}

/// The identity that the token of `principal` stands for.
pub(crate) fn identity_of(world: &OrgWorld, principal: Principal) -> Identity {
    let token = world.tokens().get(principal).as_str().to_owned();
    Identity {
        subject: world.subject(principal),
        session: claim(&token, "sid").unwrap_or_else(|error| panic!("{error}")),
    }
}

#[given(
    "user A opens the event stream with forged identity headers and user B opens the event stream"
)]
async fn the_streams_are_open(world: &mut OrgWorld) {
    let user_b = world.subject(Principal::UserB);
    let forged_subject = ("X-IAM-Subject", user_b.as_str());
    let forged_underscore = ("X_IAM_Subject", user_b.as_str());
    let forged_session = ("X-IAM-Session", FORGED_SESSION);
    let forged_address = ("X-Forwarded-For", FORGED_ADDRESS);
    let headers = [
        forged_subject,
        forged_underscore,
        forged_session,
        forged_address,
    ];
    for (principal, name, forged) in [
        (Principal::UserA, "stream of user A", &headers[..]),
        (Principal::UserB, "stream of user B", &[][..]),
    ] {
        let subscription = subscription_of(world, principal);
        world
            .open_client_with(
                Transport::Sse,
                principal,
                &subscription,
                Opening {
                    name: Some(name),
                    headers: forged,
                    ..Opening::default()
                },
            )
            .await
            .unwrap_or_else(|error| panic!("{error}"));
    }
}

#[then(
    "the recorder holds the identity of the gateway for the request of user A and no forged header"
)]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
fn the_gateway_wrote_the_identity(world: &mut OrgWorld) {
    let records = world
        .recorder()
        .query(STREAM_PATH, world.started(), Instant::now());
    let first = records
        .first()
        .unwrap_or_else(|| panic!("recorder: no request reached the service on {STREAM_PATH}"));
    let expected = identity_of(world, Principal::UserA);
    check_identity(first, &expected).unwrap_or_else(|error| panic!("{error}"));
}

async fn write_name_change(world: &mut OrgWorld, principal: Principal, note: &str) {
    let draft = Draft {
        event_type: TYPE.to_owned(),
        user_id: Some(world.subject(principal)),
        project_id: None,
        data: json!({ "code": note }),
    };
    let written = world
        .produce(&draft)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    world.note(note, written.id);
}

#[when("the stand-in producer writes a name change for user B and then for user A")]
async fn writes_both_name_changes(world: &mut OrgWorld) {
    write_name_change(world, Principal::UserB, "for-b").await;
    write_name_change(world, Principal::UserA, "for-a").await;
}

async fn receives_only(world: &mut OrgWorld, stream: &str, note: &str) {
    let id = world
        .noted(note)
        .unwrap_or_else(|| panic!("harness: no step kept {note:?}"))
        .to_owned();
    let frame = world
        .client_named(stream)
        .next_frame(DELIVERY)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        frame.envelope_id(),
        Some(id.as_str()),
        "notification-service: the first frame of the {stream} is not the event written for its user"
    );
    // The event for A was written after the one for B and A has it: nothing else is on its way to either stream.
    expect_silence(world.client_named(stream), QUIET)
        .await
        .unwrap_or_else(|error| panic!("notification-service: the {stream}: {error}"));
}

#[then(
    "user A's stream receives only the name change of user A and user B's stream only that of user B"
)]
async fn each_stream_gets_its_own(world: &mut OrgWorld) {
    receives_only(world, "stream of user A", "for-a").await;
    receives_only(world, "stream of user B", "for-b").await;
}

#[when("a request without a token asks for the notifications of user A")]
async fn a_request_without_a_token(world: &mut OrgWorld) {
    let target = format!("{PROTECTED}?userId={}", world.subject(Principal::UserA));
    let reply = world
        .gateway()
        .get(&target, Extras::default())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    world.keep_reply(reply);
}

/// The paths of the records that the recorder holds from `since` on, whatever they are: a request that the gateway
/// forwarded under another path (a prefix, a trailing slash) would be among them.
pub(crate) fn paths_since(records: &[Record], since: Instant) -> Vec<String> {
    records
        .iter()
        .filter(|record| record.at >= since)
        .map(|record| format!("{} {}", record.method, record.path))
        .collect()
}

#[then("the gateway answers 401 and the recorder holds no record of it")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
fn the_gateway_refuses_before_the_upstream(world: &mut OrgWorld) {
    assert_eq!(
        world.reply().status,
        401,
        "gateway: a request without a token to a protected route: {}",
        world.reply().body
    );
    // Every record since the scenario began, not only those of the exact path: a forwarded request under another
    // path would otherwise pass this check without a trace.
    let reached = paths_since(&world.recorder().all(), world.started());
    assert!(
        reached.is_empty(),
        "gateway: the refused request reached the service ({reached:?}): the refusal must happen before the upstream"
    );
}

#[then(
    "a request with the token of user A to the same route reaches the service on the path that was watched"
)]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
async fn the_same_request_with_a_token_is_recorded(world: &mut OrgWorld) {
    // The positive control: the watch of the step before sees what it is meant to see.
    let target = format!("{PROTECTED}?userId={}", world.subject(Principal::UserA));
    let token = world.tokens().get(Principal::UserA).clone();
    let reply = world
        .gateway()
        .get(
            &target,
            Extras {
                token: Some(&token),
                ..Extras::default()
            },
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        reply.status, 200,
        "notification-service: the notifications of user A with her token: {}",
        reply.body
    );
    let seen = paths_since(&world.recorder().all(), world.started());
    assert_eq!(
        seen,
        [format!("GET {PROTECTED}")],
        "recorder: the request with a token is recorded on the path that the refused one would have taken"
    );
}
