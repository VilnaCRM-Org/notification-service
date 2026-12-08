//! The steps of scenario 6, revocation (story 4.8).
//!
//! The administrator revokes the session of one user through the control plane of IAM (`POST /api/session-revocations`,
//! the contract of the gateway repository). IAM writes `iam.session.revoked` to `iam.events.v1`, which the service tails
//! since issue 24 (ADR 0032), and the gateway re-authorizes the open streams of the session on its own. Two lines
//! close a stream, and the scenario tests both:
//!
//! - the service, the second line (FR-12: within 2 s of the IAM event): one stream of the revoked user is opened
//!   directly on the service with the identity headers that the recorder captured on that user's request through the
//!   gateway, so that the gateway cannot end it. It must end within [`SERVICE_BUDGET`] of the answer of IAM, and the
//!   closure counter of the service must have risen once the counter has settled;
//! - the gateway, the first line: the three streams of the revoked user through the gateway must end within
//!   [`GATEWAY_BUDGET`] of the request.
//!
//! The streams of the user that stays must keep open and deliver a marker. The revoked user is user C, a principal that
//! only this scenario uses: IAM keeps a session revocation for the rest of the run and the tokens of a principal have
//! a fixed session, so no other scenario may depend on that session.

use std::time::Duration;

use cucumber::{given, then, when};
use futures_util::future::join_all;
use serde_json::json;
use tokio::time::Instant;

use super::s1::{TRANSPORTS, await_six_connected, broadcast_data, client_label, open_six};
use super::s3::claim;
use super::support::{DELIVERY, Ending, POLL, await_end, poll_until, service_get, still_open_now};
use crate::clients::{ClientError, Subscription};
use crate::gateway_seed::IAM_HOST;
use crate::gateway_seed::http::{Client, Request};
use crate::producer::Draft;
use crate::recorder::Record;
use crate::tokens::Principal;
use crate::world::OrgWorld;

/// How long the service itself has to end a stream after the answer of IAM (FR-12, ADR 0032, D6: about two seconds).
pub(crate) const SERVICE_BUDGET: Duration = Duration::from_secs(2);
/// How long the gateway's own re-authorization has to end a stream after the request to IAM.
pub(crate) const GATEWAY_BUDGET: Duration = Duration::from_secs(10);
/// How long the closure counter may take to settle after the stream of the service ended.
pub(crate) const COUNTER_SETTLE: Duration = Duration::from_secs(2);
/// The limit of the call to IAM.
const CALL_LIMIT: Duration = Duration::from_secs(30);
/// The family of the closures of the service.
pub(crate) const CLOSED: &str = "notification_iam_streams_closed_total";
/// The gauge that is 1 while the IAM tail reads its topic.
pub(crate) const TAIL_UP: &str = "notification_iam_events_tail_up";
/// The path of the stream that the recorder logs.
const STREAM_PATH: &str = "/api/events/stream";
/// The user whose session is revoked, and the user whose streams stay open.
const REVOKED: (Principal, &str) = (Principal::UserC, "C");
const KEPT: (Principal, &str) = (Principal::UserA, "A");
/// The name of the stream that the service holds directly.
const DIRECT: &str = "C/direct";
/// The number of streams of a user through the gateway.
const STREAMS: usize = TRANSPORTS.len();
/// The identity headers of the gateway, by the names that it writes.
const IDENTITY: [&str; 4] = [
    "X-IAM-Subject",
    "X-IAM-Subject-Kind",
    "X-IAM-Session",
    "X-IAM-Policy-Version",
];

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

/// How a watched stream ended: its ending, or the reason that it did not end in time.
pub(crate) type Watch = Result<Ending, String>;

/// The verdict on the second line: the stream that the service holds directly ended within [`SERVICE_BUDGET`] of the
/// answer of IAM, and the closure counter rose by `rise` (`None` when the family is not exported). Every fault is
/// the component `notification-service`, which is the only one that holds that stream.
pub(crate) fn check_service(direct: &Watch, rise: Option<u64>) -> Result<(), String> {
    match direct {
        Err(reason) => Err(format!(
            "notification-service: the stream that it holds for the revoked user: {reason}"
        )),
        Ok(ending) if ending.after > SERVICE_BUDGET => Err(format!(
            "notification-service: the stream that it holds for the revoked user ended {} ms after IAM answered; the budget is {} ms",
            ending.after.as_millis(),
            SERVICE_BUDGET.as_millis()
        )),
        Ok(_ending) => match rise {
            None => Err(format!(
                "notification-service: {CLOSED} is not exported, or went down: the service cannot show that it closed the stream"
            )),
            Some(0) => Err(format!(
                "notification-service: {CLOSED} did not rise although the stream that it holds ended"
            )),
            Some(_) => Ok(()),
        },
    }
}

/// The verdict on the first line: every stream through the gateway ended within [`GATEWAY_BUDGET`] of the request.
/// The fault is the component `gateway`, which re-authorizes the streams that pass through it.
pub(crate) fn check_gateway(streams: &[Watch]) -> Result<(), String> {
    let late: Vec<String> = streams
        .iter()
        .enumerate()
        .filter_map(|(index, stream)| match stream {
            Err(reason) => Some(format!("stream {index}: {reason}")),
            Ok(ending) if ending.after > GATEWAY_BUDGET => Some(format!(
                "stream {index} ended after {} ms",
                ending.after.as_millis()
            )),
            Ok(_ending) => None,
        })
        .collect();
    if late.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "gateway: the streams of the revoked user did not end within {} ms of the request: {}",
            GATEWAY_BUDGET.as_millis(),
            late.join("; ")
        ))
    }
}

/// The sentence of the report about the time and the close code of one stream.
fn describe(watch: &Watch) -> String {
    match watch {
        Ok(ending) => format!(
            "ended after {} ms (close code {})",
            ending.after.as_millis(),
            crate::clients::close_code_text(ending.close_code)
        ),
        Err(reason) => reason.clone(),
    }
}

/// The request of `subject` on the stream path among `records`, as the recorder captured it: the first one.
pub(crate) fn record_of<'a>(records: &'a [Record], subject: &str) -> Option<&'a Record> {
    records
        .iter()
        .find(|record| record.header_ignoring_case("x-iam-subject") == Some(subject))
}

/// The four identity headers of `record`, by the names that the gateway writes, with the values that it wrote.
pub(crate) fn identity_of(record: &Record) -> Result<Vec<(String, String)>, String> {
    IDENTITY
        .iter()
        .map(|name| {
            record
                .header_ignoring_case(name)
                .map(|value| ((*name).to_owned(), value.to_owned()))
                .ok_or_else(|| {
                    format!(
                        "recorder: the request of the gateway reached the service without {name}"
                    )
                })
        })
        .collect()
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

/// The rise of the counter from `before`, once two reads `interval` apart agree (or `deadline` is spent): a closure
/// is counted a moment after the stream is flushed, so a read right after the end can be early. `None` when the
/// family is not exported.
pub(crate) async fn settled_rise(
    before: Option<u64>,
    deadline: Duration,
    interval: Duration,
    mut read: impl AsyncFnMut() -> Result<Option<u64>, String>,
) -> Result<Option<u64>, String> {
    let started = Instant::now();
    let mut previous = read().await?;
    loop {
        let rise = before
            .zip(previous)
            .map(|(before, now)| now.saturating_sub(before));
        let stable_and_up = rise.is_some_and(|rise| rise > 0);
        if started.elapsed().saturating_add(interval) > deadline {
            return Ok(rise);
        }
        tokio::time::sleep(interval).await;
        let current = read().await?;
        if current == previous && stable_and_up {
            return Ok(rise);
        }
        previous = current;
    }
}

fn number_of(world: &OrgWorld, key: &str) -> Option<u64> {
    world.noted(key).and_then(|text| text.parse().ok())
}

fn names() -> Vec<String> {
    [KEPT, REVOKED]
        .iter()
        .flat_map(|(_principal, user)| {
            TRANSPORTS
                .iter()
                .map(move |(_transport, name)| client_label(user, name))
        })
        .collect()
}

#[given(
    expr = "user A and user C each have an SSE, a WebSocket and a GraphQL stream through the gateway for {string}"
)]
async fn six_clients_are_open(world: &mut OrgWorld, event_type: String) {
    open_six(world, [KEPT, REVOKED], &event_type).await;
}

#[given("all six clients of the scenario are connected")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
async fn all_six_are_connected(world: &mut OrgWorld) {
    await_six_connected(world).await;
}

#[given(
    "user C also holds a stream directly on the service with the identity that the gateway wrote"
)]
async fn user_c_holds_a_stream_on_the_service(world: &mut OrgWorld) {
    let (principal, _name) = REVOKED;
    let subject = world.subject(principal);
    let records = world
        .recorder()
        .query(STREAM_PATH, world.started(), Instant::now());
    let record = record_of(&records, &subject).unwrap_or_else(|| {
        panic!(
            "recorder: no request of the revoked user reached the service on {STREAM_PATH} ({} records)",
            records.len()
        )
    });
    let identity = identity_of(record).unwrap_or_else(|error| panic!("{error}"));
    let headers: Vec<(&str, &str)> = identity
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_str()))
        .collect();
    let subscription = Subscription {
        types: vec!["crm.broadcast".to_owned()],
        user_id: Some(subject),
        project_id: None,
    };
    world
        .open_client_on_service(principal, &subscription, &headers, DIRECT)
        .await
        .unwrap_or_else(|error| panic!("notification-service: {error}"));
}

#[given("the IAM tail of the service is reading its topic")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
async fn the_tail_is_up(world: &mut OrgWorld) {
    check_configuration(include_str!("../compose/compose.service.yml"), false)
        .unwrap_or_else(|error| panic!("harness: {error}"));
    let world_ref = &*world;
    // A service that does not export the gauge has no tail: that is a failure, not a service without one (issue 24
    // is merged, so the family exists).
    poll_until(
        DELIVERY,
        &format!("the IAM tail of the service reading its topic ({TAIL_UP} is 1)"),
        async || {
            let up = metrics_total(world_ref, TAIL_UP).await.ok()?;
            up.is_some_and(|up| up >= 1).then_some(())
        },
    )
    .await
    .unwrap_or_else(|error| panic!("notification-service: {error}"));
}

#[given("a broadcast marker reaches all seven streams before anything is revoked")]
async fn a_marker_reaches_every_stream(world: &mut OrgWorld) {
    let draft = Draft {
        event_type: "crm.broadcast".to_owned(),
        user_id: None,
        project_id: None,
        data: broadcast_data("alive", "alive", "info"),
    };
    let written = world
        .produce(&draft)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let frames = join_all(
        world
            .clients_mut()
            .map(|client| client.next_frame(DELIVERY)),
    )
    .await;
    let mut labels = names();
    labels.push(DIRECT.to_owned());
    assert_eq!(
        labels.len(),
        frames.len(),
        "client: the scenario holds seven streams"
    );
    for (name, frame) in labels.iter().zip(frames) {
        let frame: Result<_, ClientError> = frame;
        let frame = frame.unwrap_or_else(|error| {
            panic!("notification-service: the stream {name} did not get the marker before the revocation: {error}")
        });
        assert_eq!(
            frame.envelope_id(),
            Some(written.id.as_str()),
            "notification-service: the first frame of {name} is not the marker"
        );
    }
}

#[when("the administrator revokes the session of user C through IAM")]
async fn the_administrator_revokes(world: &mut OrgWorld) {
    let (principal, _name) = REVOKED;
    let user = world.subject(principal);
    let token = world.tokens().get(Principal::Administrator).clone();
    let session = claim(world.tokens().get(principal).as_str(), "sid")
        .unwrap_or_else(|error| panic!("{error}"));
    // Every stream of the revoked user is open now: an end that is buffered has another cause than the revocation.
    for name in names().into_iter().skip(STREAMS).chain([DIRECT.to_owned()]) {
        still_open_now(world.client_named(&name))
            .await
            .unwrap_or_else(|error| {
                panic!("notification-service: the stream {name} of the revoked user: {error}")
            });
    }
    let before = metrics_total(world, CLOSED)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    world.note(
        "closed-before",
        before.map_or_else(|| "unknown".to_owned(), |count| count.to_string()),
    );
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
    // The gateway's budget counts from the request; the service's counts from the answer, after which the event is
    // on the topic (`Prefer: wait=published`).
    world.mark("requested");
    let reply = client
        .send(&request)
        .await
        .unwrap_or_else(|error| panic!("iam: POST /api/session-revocations: {error}"));
    world.mark("answered");
    assert!(
        matches!(reply.status, 201 | 202),
        "iam: POST /api/session-revocations answered {}: {}",
        reply.status,
        reply.body.replace(token.as_str(), "[redacted]")
    );
}

#[then(
    "the stream of user C on the service ends within 2 s of the answer of IAM and the service counts the closure"
)]
async fn the_service_closes_its_stream(world: &mut OrgWorld) {
    let since_answer = world.since("answered");
    let left = SERVICE_BUDGET.saturating_sub(since_answer);
    let direct: Watch = await_end(world.client_named(DIRECT), left)
        .await
        .map(|ending| Ending {
            after: ending.after.saturating_add(since_answer),
            ..ending
        })
        .map_err(|_error| {
            format!(
                "the stream was still open {} ms after IAM answered",
                SERVICE_BUDGET.as_millis()
            )
        });
    let before = number_of(world, "closed-before");
    let world_ref = &*world;
    let rise = settled_rise(before, COUNTER_SETTLE, POLL, async || {
        metrics_total(world_ref, CLOSED).await
    })
    .await
    .unwrap_or_else(|error| panic!("{error}"));
    world.report_note(format!(
        "service line: the stream that the service holds for the revoked user {}; {CLOSED} rose by {}",
        describe(&direct),
        rise.map_or_else(|| "unknown".to_owned(), |rise| rise.to_string())
    ));
    check_service(&direct, rise).unwrap_or_else(|error| panic!("{error}"));
}

#[then("every stream of user C through the gateway ends within the budget of the gateway")]
async fn the_gateway_streams_end(world: &mut OrgWorld) {
    let since_request = world.since("requested");
    let left = GATEWAY_BUDGET.saturating_sub(since_request);
    let results = join_all(
        world
            .clients_mut()
            .skip(STREAMS)
            .take(STREAMS)
            .map(|client| await_end(client, left)),
    )
    .await;
    let streams: Vec<Watch> = results
        .into_iter()
        .map(|result| {
            result
                .map(|ending| Ending {
                    after: ending.after.saturating_add(since_request),
                    ..ending
                })
                .map_err(|_error| {
                    format!(
                        "still open {} ms after the request",
                        GATEWAY_BUDGET.as_millis()
                    )
                })
        })
        .collect();
    world.report_note(format!(
        "gateway line: the streams of the revoked user through the gateway {}",
        streams.iter().map(describe).collect::<Vec<_>>().join(", ")
    ));
    check_gateway(&streams).unwrap_or_else(|error| panic!("{error}"));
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
    let labels: Vec<String> = TRANSPORTS
        .iter()
        .map(|(_transport, name)| client_label(KEPT.1, name))
        .collect();
    for (name, frame) in labels.iter().zip(frames) {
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
