//! The steps of scenario 6, revocation (story 4.8).
//!
//! The administrator revokes the session of one user through the control plane of IAM (`POST /api/session-revocations`,
//! the contract of the gateway repository). IAM writes `iam.session.revoked` to `iam.events.v1`, which the service tails
//! since issue 24 (ADR 0032), and the gateway re-authorizes the open streams of the session on its own. The streams of
//! the revoked user must end, the streams of the other user must stay open and deliver a marker, and the report says
//! which line closed them, read from the closure counter of the service before and after.
//!
//! The revoked user is user B and the user that stays is user A (the story's text names them the other way round):
//! IAM keeps a session revocation for the rest of the run and the tokens of a principal have a fixed session, so the
//! user that every later scenario uses (user A) must not be the one that is revoked.

use std::time::Duration;

use cucumber::{given, then, when};
use futures_util::future::join_all;
use serde_json::json;

use super::s1::{TRANSPORTS, broadcast_data, client_label};
use super::s3::claim;
use super::support::{DELIVERY, Ending, await_end, poll_until, service_get};
use crate::clients::ClientError;
use crate::gateway_seed::IAM_HOST;
use crate::gateway_seed::http::{Client, Request};
use crate::producer::Draft;
use crate::tokens::Principal;
use crate::world::OrgWorld;

/// How long the service itself has to end a stream after the event of IAM (ADR 0032, D6: about two seconds).
pub(crate) const SERVICE_BUDGET: Duration = Duration::from_secs(2);
/// How long the gateway's own re-authorization has to end a stream when the service did not close it first.
pub(crate) const GATEWAY_BUDGET: Duration = Duration::from_secs(10);
/// The limit of the call to IAM.
const CALL_LIMIT: Duration = Duration::from_secs(30);
/// The family of the closures of the service.
pub(crate) const CLOSED: &str = "notification_iam_streams_closed_total";
/// The gauge that is 1 while the IAM tail reads its topic.
pub(crate) const TAIL_UP: &str = "notification_iam_events_tail_up";
/// The user whose session is revoked, and the user whose streams stay open.
const REVOKED: (Principal, &str) = (Principal::UserB, "B");
const KEPT: (Principal, &str) = (Principal::UserA, "A");
/// The number of streams of a user.
const STREAMS: usize = TRANSPORTS.len();

/// The sum of the samples of the family `name` in the text of `/metrics`, or `None` when the family has no sample
/// (a service that does not export it).
pub(crate) fn family_total(text: &str, name: &str) -> Option<u64> {
    let mut found = false;
    let mut total: u64 = 0;
    for line in text.lines().filter(|line| !line.starts_with('#')) {
        let Some(rest) = line.strip_prefix(name) else {
            continue;
        };
        if !(rest.starts_with('{') || rest.starts_with(' ')) {
            continue;
        }
        // The counters are whole numbers, written as `3` or `3.0`.
        let count = rest
            .rsplit(' ')
            .next()
            .and_then(|text| text.split('.').next())
            .and_then(|text| text.parse::<u64>().ok());
        if let Some(value) = count {
            found = true;
            total = total.saturating_add(value);
        }
    }
    found.then_some(total)
}

/// Which line closed the streams, from the closure counter before and after and the number of streams that ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Line {
    /// The service closed every stream itself (the second line of ADR 0032).
    Service,
    /// The service closed none: the gateway's re-authorization ended them (the first line).
    Gateway,
    /// The service closed some, the gateway the rest.
    Both(u64),
    /// The counter is not exported, or went down.
    Unknown,
}

impl Line {
    /// The line of `streams` ended streams, from the counter `before` and `after` (`None` when it does not exist).
    pub(crate) fn of(before: Option<u64>, after: Option<u64>, streams: u64) -> Self {
        let (Some(before), Some(after)) = (before, after) else {
            return Self::Unknown;
        };
        match after.checked_sub(before) {
            None => Self::Unknown,
            Some(0) => Self::Gateway,
            Some(closed) if closed >= streams => Self::Service,
            Some(closed) => Self::Both(closed),
        }
    }

    /// The sentence of the report.
    pub(crate) fn describe(self, streams: u64) -> String {
        match self {
            Self::Service => format!(
                "the service closed all {streams} streams of the revoked user from the IAM event ({CLOSED} rose by {streams})"
            ),
            Self::Gateway => format!(
                "the gateway's re-authorization closed the streams of the revoked user before the service did ({CLOSED} did not rise)"
            ),
            Self::Both(closed) => format!(
                "the service closed {closed} of {streams} streams, the gateway the others ({CLOSED} rose by {closed})"
            ),
            Self::Unknown => {
                format!("unknown: {CLOSED} is not exported by the service or went down")
            }
        }
    }

    /// The time that the streams had to end: the service's own budget when it closed all of them, else the gateway's.
    pub(crate) const fn budget(self) -> Duration {
        match self {
            Self::Service => SERVICE_BUDGET,
            Self::Gateway | Self::Both(_) | Self::Unknown => GATEWAY_BUDGET,
        }
    }
}

/// Checks that every stream of `endings` ended within the budget of `line`. The fault is the component
/// `notification-service` (it is the second line) and names the line and the times.
pub(crate) fn check_budget(endings: &[Ending], line: Line, streams: u64) -> Result<(), String> {
    let budget = line.budget();
    let late: Vec<String> = endings
        .iter()
        .enumerate()
        .filter(|(_index, ending)| ending.after > budget)
        .map(|(index, ending)| format!("stream {index} after {} ms", ending.after.as_millis()))
        .collect();
    if late.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "notification-service: {}; the budget is {} ms; late: {}",
            line.describe(streams),
            budget.as_millis(),
            late.join(", ")
        ))
    }
}

/// The body that revokes `session` of `user`.
pub(crate) fn revocation_body(user: &str, session: &str) -> String {
    json!({ "userId": user, "sessionIds": [session] }).to_string()
}

async fn metrics_total(world: &OrgWorld, name: &str) -> Result<Option<u64>, String> {
    let (status, body) = service_get(world, "/metrics").await?;
    if status != 200 {
        return Err(format!(
            "notification-service: GET /metrics answered {status}"
        ));
    }
    Ok(family_total(&body, name))
}

fn text_of(value: Option<u64>) -> String {
    value.map_or_else(|| "unknown".to_owned(), |count| count.to_string())
}

fn number_of(world: &OrgWorld, key: &str) -> Option<u64> {
    world.noted(key).and_then(|text| text.parse().ok())
}

#[given("the IAM tail of the service is reading its topic")]
async fn the_tail_is_up(world: &mut OrgWorld) {
    check_configuration(include_str!("../compose/compose.service.yml"), false)
        .unwrap_or_else(|error| panic!("harness: {error}"));
    let world_ref = &*world;
    // A service that does not export the gauge has no tail to wait for: the closure is then reported `unknown`.
    poll_until(
        DELIVERY,
        "the IAM tail of the service reading its topic",
        async || {
            let up = metrics_total(world_ref, TAIL_UP).await.ok()?;
            (up.unwrap_or(1) >= 1).then_some(())
        },
    )
    .await
    .unwrap_or_else(|error| panic!("notification-service: {error}"));
    let closed = metrics_total(world, CLOSED)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    world.note("closed-before", text_of(closed));
}

#[when("the administrator revokes the session of user B through IAM")]
async fn the_administrator_revokes(world: &mut OrgWorld) {
    let (principal, _name) = REVOKED;
    let user = world.subject(principal);
    let token = world.tokens().get(Principal::Administrator).clone();
    let session =
        claim(token_of(world, principal).as_str(), "sid").unwrap_or_else(|error| panic!("{error}"));
    let body = revocation_body(&user, &session);
    let client = Client::new(world.endpoints().iam, IAM_HOST, CALL_LIMIT);
    let request = Request {
        method: "POST",
        target: "/api/session-revocations",
        headers: vec![
            ("Authorization", format!("Bearer {}", token.as_str())),
            ("Content-Type", "application/json".to_owned()),
            ("Prefer", "wait=published".to_owned()),
        ],
        body: Some(&body),
    };
    // The budget counts from the request: the wait of `Prefer: wait=published` is part of the time that a stream lives.
    world.mark("revoked");
    let reply = client
        .send(&request)
        .await
        .unwrap_or_else(|error| panic!("iam: POST /api/session-revocations: {error}"));
    assert!(
        matches!(reply.status, 201 | 202),
        "iam: POST /api/session-revocations answered {}: {}",
        reply.status,
        reply.body.replace(token.as_str(), "[redacted]")
    );
}

fn token_of(world: &OrgWorld, principal: Principal) -> String {
    world.tokens().get(principal).as_str().to_owned()
}

#[then("every stream of user B ends within the budget, and the report says which line closed them")]
async fn the_streams_of_the_revoked_user_end(world: &mut OrgWorld) {
    let elapsed = world.since("revoked");
    let left = GATEWAY_BUDGET.saturating_sub(elapsed);
    let results = join_all(
        world
            .clients_mut()
            .skip(STREAMS)
            .map(|client| await_end(client, left)),
    )
    .await;
    // The wait began `elapsed` after the answer of IAM; the times that the budget compares are from that answer.
    let endings: Vec<Ending> = results
        .into_iter()
        .map(|result| result.unwrap_or_else(|error| panic!("{error}")))
        .map(|ending| Ending {
            after: ending.after.saturating_add(elapsed),
            ..ending
        })
        .collect();
    let before = number_of(world, "closed-before");
    let after = metrics_total(world, CLOSED)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let streams = u64::try_from(STREAMS).unwrap_or(3);
    let line = Line::of(before, after, streams);
    world.report_note(format!(
        "{}; ended after {} (close codes {})",
        line.describe(streams),
        endings
            .iter()
            .map(|ending| format!("{} ms", ending.after.as_millis()))
            .collect::<Vec<_>>()
            .join(", "),
        endings
            .iter()
            .map(|ending| format!("{:?}", ending.close_code))
            .collect::<Vec<_>>()
            .join(", ")
    ));
    check_budget(&endings, line, streams).unwrap_or_else(|error| panic!("{error}"));
}

#[then("the three streams of user A stay open and deliver a marker")]
async fn the_other_streams_stay_open(world: &mut OrgWorld) {
    let draft = Draft {
        event_type: "crm.broadcast".to_owned(),
        user_id: None,
        project_id: None,
        data: broadcast_data("marker", "marker", "info"),
    };
    let written = world
        .produce(&draft)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let frames = join_all(
        world
            .clients_mut()
            .take(STREAMS)
            .map(|client| client.next_frame(DELIVERY)),
    )
    .await;
    let names: Vec<String> = TRANSPORTS
        .iter()
        .map(|(_transport, name)| client_label(KEPT.1, name))
        .collect();
    for (name, frame) in names.iter().zip(frames) {
        let frame: Result<_, ClientError> = frame;
        let frame = frame.unwrap_or_else(|error| {
            panic!(
                "notification-service: the stream {name} of the user that was not revoked: {error}"
            )
        });
        assert_eq!(
            frame.envelope_id(),
            Some(written.id.as_str()),
            "notification-service: the first frame of {name} is not the marker"
        );
    }
}

/// The value of `IAM_EVENTS_ENABLED` is set to `false` by a line of this form in the compose file of the service.
fn disables_the_iam_tail(compose: &str) -> bool {
    compose.lines().any(|line| {
        let line = line.trim();
        !line.starts_with('#')
            && line
                .strip_prefix("IAM_EVENTS_ENABLED:")
                .is_some_and(|value| value.trim().trim_matches('\'') == "false")
    })
}

/// The configuration and the tag always agree: while scenario 6 is pending the tail is disabled in the compose file
/// of the service, and once the scenario runs the line is gone.
pub(crate) fn check_configuration(compose: &str, pending: bool) -> Result<(), String> {
    match (pending, disables_the_iam_tail(compose)) {
        (true, false) => Err("scenario 6 is pending but compose.service.yml no longer holds `IAM_EVENTS_ENABLED=false`".to_owned()),
        (false, true) => Err("scenario 6 runs but compose.service.yml still holds `IAM_EVENTS_ENABLED=false`: the service would never close a stream".to_owned()),
        _ => Ok(()),
    }
}
