//! The steps of scenario 8, CORS and the security headers (story 4.3).
//!
//! The harness plays a page of the CRM (`https://crm.example.test`) and a page of another origin. The gateway answers
//! the preflight alone; a stream opened from the CRM origin carries exactly one `Access-Control-Allow-Origin` and the
//! four security headers of the service. The service runs with the same allowed origin (D13), so both layers answer,
//! and the recorder's record of the `Origin` that reached the service tells the layers apart. The gateway's default
//! CSP is the string of the service's, so equal values prove that the client sees the policy, not which layer wrote
//! it.

use std::collections::BTreeSet;

use cucumber::{given, then, when};
use serde_json::Value;

use super::support::DELIVERY;
use crate::clients::{Connect, EventClient, Extras, Gateway, Resume, Subscription, Transport};
use crate::tokens::Principal;
use crate::world::{Opening, OrgWorld};

/// The origin of the CRM page.
pub(crate) const CRM: &str = "https://crm.example.test";
/// An origin that no route allows.
pub(crate) const EVIL: &str = "https://evil.example.test";
/// The route of the stream.
pub(crate) const STREAM: &str = "/api/events/stream";
/// The route of the WebSocket.
const SOCKET: &str = "/api/events/ws";
/// The routes of the seed, which the preflight answer is compared with.
pub(crate) const ROUTES: &str = include_str!("../routes/notification-service.json");
/// The four security headers that the service writes on a stream.
const SECURITY_HEADERS: [&str; 4] = [
    "content-security-policy",
    "x-content-type-options",
    "x-frame-options",
    "referrer-policy",
];
/// The value of the policy that the service and the gateway both write.
const CSP: &str = "default-src 'none'; frame-ancestors 'none'";

/// The CORS policy of a route of the seed.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Policy {
    pub(crate) methods: BTreeSet<String>,
    pub(crate) headers: BTreeSet<String>,
    pub(crate) max_age: u64,
}

/// The policy of the route `GET path` in the document `routes`.
pub(crate) fn policy_of(routes: &str, path: &str) -> Result<Policy, String> {
    let document: Value = serde_json::from_str(routes)
        .map_err(|error| format!("the routes are not JSON: {error}"))?;
    let route = document["routes"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|route| {
            route["pathPattern"] == path
                && route["methods"]
                    .as_array()
                    .is_some_and(|methods| methods.iter().any(|method| method == "GET"))
        })
        .ok_or_else(|| format!("no route GET {path}"))?;
    let set = |name: &str| -> Result<BTreeSet<String>, String> {
        route["cors"][name]
            .as_array()
            .ok_or_else(|| format!("the route {path} has no cors.{name}"))
            .map(|values| {
                values
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_ascii_lowercase)
                    .collect()
            })
    };
    Ok(Policy {
        methods: set("methods")?,
        headers: set("headers")?,
        max_age: route["cors"]["maxAgeSeconds"]
            .as_u64()
            .ok_or_else(|| format!("the route {path} has no cors.maxAgeSeconds"))?,
    })
}

/// The members of a comma-separated header value, lower-cased.
pub(crate) fn members(value: &str) -> BTreeSet<String> {
    value
        .split(',')
        .map(|member| member.trim().to_ascii_lowercase())
        .filter(|member| !member.is_empty())
        .collect()
}

fn subscription_of(world: &OrgWorld) -> Subscription {
    Subscription {
        types: vec!["crm.broadcast".to_owned()],
        user_id: Some(world.subject(Principal::UserA)),
        project_id: None,
    }
}

pub(crate) fn origin_named(name: &str) -> &'static str {
    match name {
        "CRM" => CRM,
        "other" => EVIL,
        unknown => panic!("harness: the origin {unknown:?} is not CRM or other"),
    }
}

/// How many requests reached the service through the recorder since the scenario began.
fn reached_the_service(world: &OrgWorld) -> usize {
    world
        .recorder()
        .all()
        .iter()
        .filter(|record| record.at >= world.started())
        .count()
}

#[when(expr = "a page of the {word} origin sends the preflight of the event stream route")]
async fn sends_the_preflight(world: &mut OrgWorld, origin: String) {
    let extras = Extras {
        origin: Some(origin_named(&origin)),
        headers: &[
            ("Access-Control-Request-Method", "GET"),
            ("Access-Control-Request-Headers", "last-event-id"),
        ],
        ..Extras::default()
    };
    let reply = world
        .gateway()
        .options(STREAM, extras)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    world.keep_reply(reply);
}

#[then(
    "the gateway answers 204 with the CRM origin, the methods and the headers of the route policy and a max age"
)]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
fn the_preflight_is_answered(world: &mut OrgWorld) {
    let reply = world.reply();
    assert_eq!(
        reply.status, 204,
        "gateway: the preflight of {STREAM}: {}",
        reply.body
    );
    let policy = policy_of(ROUTES, STREAM).unwrap_or_else(|error| panic!("harness: {error}"));
    let header = |name: &str| reply.header(name).map(str::to_owned);
    assert_eq!(
        header("access-control-allow-origin").as_deref(),
        Some(CRM),
        "gateway: Access-Control-Allow-Origin of the preflight"
    );
    assert_eq!(
        header("access-control-allow-methods").map(|value| members(&value)),
        Some(policy.methods),
        "gateway: Access-Control-Allow-Methods of the preflight"
    );
    assert_eq!(
        header("access-control-allow-headers").map(|value| members(&value)),
        Some(policy.headers),
        "gateway: Access-Control-Allow-Headers of the preflight"
    );
    assert_eq!(
        header("access-control-max-age").and_then(|value| value.trim().parse::<u64>().ok()),
        Some(policy.max_age),
        "gateway: Access-Control-Max-Age of the preflight"
    );
}

#[then("no request reaches the service")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
fn nothing_reached_the_service(world: &mut OrgWorld) {
    assert_eq!(
        reached_the_service(world),
        0,
        "recorder: requests that reached the service through the gateway"
    );
}

#[then("the gateway answers 403 with the problem type cors_rejected")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
fn the_preflight_is_rejected(world: &mut OrgWorld) {
    let reply = world.reply();
    assert_eq!(
        reply.status, 403,
        "gateway: the preflight from another origin: {}",
        reply.body
    );
    assert!(
        reply.body.contains("cors_rejected"),
        "gateway: the problem type of the refusal is cors_rejected: {}",
        reply.body
    );
    assert_eq!(
        reply.header("access-control-allow-origin"),
        None,
        "gateway: a refused preflight allows no origin"
    );
}

#[given("user A opens the event stream through the gateway from the CRM origin")]
async fn a_opens_the_stream_from_the_crm(world: &mut OrgWorld) {
    let subscription = subscription_of(world);
    world
        .open_client_with(
            Transport::Sse,
            Principal::UserA,
            &subscription,
            Opening {
                origin: Some(CRM),
                name: Some("page of the CRM"),
                ..Opening::default()
            },
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
}

#[then(
    "the response carries exactly one Access-Control-Allow-Origin equal to the origin and Vary Origin"
)]
fn one_allow_origin(world: &mut OrgWorld) {
    let client = world.client_named("page of the CRM");
    assert_eq!(
        client.head_values("access-control-allow-origin"),
        vec![CRM],
        "gateway: Access-Control-Allow-Origin of the stream response (exactly one)"
    );
    let vary: BTreeSet<String> = client
        .head_values("vary")
        .iter()
        .flat_map(|value| members(value))
        .collect();
    assert!(
        vary.contains("origin"),
        "gateway: Vary of the stream response names Origin: {vary:?}"
    );
}

/// The four security headers of `client`, each as the list of its values.
fn security_of(client: &EventClient) -> Vec<(&'static str, Vec<String>)> {
    SECURITY_HEADERS
        .iter()
        .map(|name| {
            (
                *name,
                client
                    .head_values(name)
                    .into_iter()
                    .map(str::to_owned)
                    .collect(),
            )
        })
        .collect()
}

#[then(
    "the four security headers of the service reach the client, equal to those of a direct response of the service"
)]
async fn the_security_headers(world: &mut OrgWorld) {
    let through_gateway = security_of(world.client_named("page of the CRM"));
    for (name, values) in &through_gateway {
        assert_eq!(
            values.len(),
            1,
            "gateway: the client sees exactly one {name}: {values:?}"
        );
    }
    let csp = &through_gateway[0].1;
    assert_eq!(
        csp.as_slice(),
        [CSP],
        "gateway: content-security-policy of the stream response"
    );
    // The same four headers, read from the service itself on its published port. Equal values prove that the client
    // sees the policy of the service, and not which layer wrote it: the default CSP of the gateway is this string.
    let direct = Gateway::new(world.endpoints().service);
    let token = world.tokens().get(Principal::UserA).clone();
    let subscription = subscription_of(world);
    let service = tokio::time::timeout(
        DELIVERY,
        EventClient::open_from(
            &direct,
            Transport::Sse,
            &Connect {
                token: &token,
                subscription: &subscription,
                resume: &Resume::None,
                origin: Some(CRM),
                headers: &[],
            },
        ),
    )
    .await
    .unwrap_or_else(|_elapsed| {
        panic!("notification-service: no direct response within the deadline")
    })
    .unwrap_or_else(|error| panic!("notification-service: {error}"));
    assert_eq!(
        through_gateway,
        security_of(&service),
        "gateway: the four security headers through the gateway differ from those of the service"
    );
}

#[then("the recorder shows the CRM origin on the request that reached the service")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
fn the_origin_reached_the_service(world: &mut OrgWorld) {
    let records = world
        .recorder()
        .query(STREAM, world.started(), tokio::time::Instant::now());
    assert_eq!(
        records
            .last()
            .and_then(|record| record.header_ignoring_case("Origin")),
        Some(CRM),
        "gateway: the Origin of the request that reached the service"
    );
}

#[when(expr = "a page of the {word} origin opens the WebSocket of the events through the gateway")]
async fn opens_the_socket(world: &mut OrgWorld, origin: String) {
    let subscription = subscription_of(world);
    let name = format!("socket of the {origin} origin");
    let opened = world
        .open_client_with(
            Transport::WebSocket,
            Principal::UserA,
            &subscription,
            Opening {
                origin: Some(origin_named(&origin)),
                name: Some(&name),
                ..Opening::default()
            },
        )
        .await;
    match opened {
        Ok(_) => world.note(&name, "101"),
        Err(error) => world.note(&name, error.to_string()),
    }
}

#[then("the handshake is answered 101 and the recorder shows the CRM origin on the request")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
fn the_handshake_is_open(world: &mut OrgWorld) {
    // An open that failed noted its error, which starts with the component that it names (`attribution`).
    let opened = world.noted("socket of the CRM origin");
    let component = opened
        .map(|text| crate::report::split_component(text).0)
        .filter(|component| *component != "harness")
        .unwrap_or("gateway");
    assert_eq!(
        opened.unwrap_or("no answer was noted"),
        "101",
        "{component}: the handshake from the CRM origin"
    );
    let records = world
        .recorder()
        .query(SOCKET, world.started(), tokio::time::Instant::now());
    // The other origin's handshake may reach the service too (the service refuses it), so the CRM's is looked for.
    let origins: Vec<Option<&str>> = records
        .iter()
        .map(|record| record.header_ignoring_case("Origin"))
        .collect();
    assert!(
        origins.contains(&Some(CRM)),
        "gateway: the Origin of the handshake that reached the service: {origins:?}"
    );
}

#[then("the handshake of the other origin is refused with 403")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
fn the_other_handshake_is_refused(world: &mut OrgWorld) {
    let outcome = world
        .noted("socket of the other origin")
        .unwrap_or_else(|| panic!("harness: no step opened the socket of the other origin"));
    assert!(
        outcome.contains("answered 403"),
        "gateway: the handshake from another origin must be refused with 403 by the gateway or the service: {outcome}"
    );
}
