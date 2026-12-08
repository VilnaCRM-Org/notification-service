//! Tests of the seed (story 2.4a): the route fixture against the contract, the documents that are posted, the calls in
//! their order on a fake IAM that answers with the recordings of the spike, the failure of a step, the probe on a fake
//! gateway and the HTTP client. Only the target `org_harness` includes this file.
//!
//! Every await sits inside [`within`], on a real clock: the sockets are real.

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};

use crate::gateway_seed::http::{CallError, Client, Request, parse};
use crate::gateway_seed::{
    GATEWAY_HOST, Inputs, Principals, Probe, REDACTED, ROUTES, SeedError, Target, gateway_seed,
    openapi_document, probe, routes_body,
};
use crate::recorder::bind::{Cidr, inspect};
use crate::recorder::{Allow, Recorder, default_bind, gateway_of, subnets_of};

const RECORDINGS: &str = include_str!("../fixtures/iam-recordings.json");
const TOKEN_HEAD: &str = "eyJhbGci";
const LIMIT: Duration = Duration::from_secs(10);
const TOKEN: &str = "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJvcmctYWRtaW4ifQ.c2ln";
const USER_A: &str = "0192e0d0-7a6e-7c4e-9a52-6a1b2c3d4e5f";
const USER_B: &str = "0192e0d0-7a6e-7c4e-9a52-6a1b2c3d4e60";
const USER_C: &str = "0192e0d0-7a6e-7c4e-9a52-6a1b2c3d4e61";

async fn within<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(LIMIT, future)
        .await
        .expect("the call ends within the time limit")
}

#[expect(
    clippy::disallowed_methods,
    reason = "the seed tests serve a fake IAM on a loopback port"
)]
async fn listen() -> (TcpListener, SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
    let bound = listener.local_addr().expect("a bound address");
    (listener, bound)
}

#[expect(
    clippy::disallowed_methods,
    reason = "the seed tests connect to a fake peer on a loopback port"
)]
async fn dial(address: SocketAddr) -> TcpStream {
    TcpStream::connect(address).await.expect("a connection")
}

// ---------------------------------------------------------------------------------------------------------------
// The route fixture and the documents.

fn routes() -> Vec<Value> {
    let value: Value = serde_json::from_str(ROUTES).expect("the fixture is JSON");
    value["routes"].as_array().expect("a routes list").clone()
}

fn route(method: &str, path: &str) -> Value {
    routes()
        .into_iter()
        .find(|route| {
            route["pathPattern"] == path
                && route["methods"]
                    .as_array()
                    .is_some_and(|list| list.iter().any(|m| m == method))
        })
        .unwrap_or_else(|| panic!("no route {method} {path}"))
}

fn contract_operations() -> BTreeSet<(String, String)> {
    let yaml = Inputs::from_checkout().expect("the checkout").openapi_yaml;
    let value: Value = yaml_serde::from_str(&yaml).expect("the snapshot is YAML");
    let mut operations = BTreeSet::new();
    for (path, item) in value["paths"].as_object().expect("paths") {
        for method in item.as_object().expect("a path item").keys() {
            operations.insert((method.to_uppercase(), path.clone()));
        }
    }
    operations
}

/// The operations of the contract that the fixture leaves out, each with its reason.
const OMITTED: [(&str, &str, &str); 6] = [
    (
        "GET",
        "/api/docs",
        "the documentation page is not a client route",
    ),
    (
        "GET",
        "/api/docs/openapi.json",
        "the documentation is not a client route",
    ),
    (
        "GET",
        "/api/docs/{file}",
        "the documentation is not a client route",
    ),
    (
        "GET",
        "/api/health",
        "the health probe is the orchestrator's, not the gateway's",
    ),
    (
        "GET",
        "/metrics",
        "metrics are scraped inside the cluster, never through the edge",
    ),
    (
        "GET",
        "/ping",
        "the liveness probe is the orchestrator's, not the gateway's",
    ),
];

#[test]
fn the_fixture_lists_the_routes_of_the_service() {
    let pairs: BTreeSet<(String, String)> = routes()
        .iter()
        .map(|route| {
            (
                route["methods"][0].as_str().expect("a method").to_owned(),
                route["pathPattern"].as_str().expect("a path").to_owned(),
            )
        })
        .collect();
    for (method, path) in [
        ("GET", "/api/events/stream"),
        ("GET", "/api/events/ws"),
        ("GET", "/api/graphql"),
        ("POST", "/api/graphql"),
        ("GET", "/api/event-types"),
        ("GET", "/api/events/status"),
        ("GET", "/api/notifications/status"),
        ("GET", "/api/notifications"),
        ("GET", "/api/notifications/state"),
        ("GET", "/api/notifications/unread-count"),
        ("PUT", "/api/notifications/{id}/read"),
        ("POST", "/api/notifications/mark-all-read"),
        ("DELETE", "/api/notifications/{id}"),
    ] {
        assert!(
            pairs.contains(&(method.to_owned(), path.to_owned())),
            "{method} {path}"
        );
    }
    assert_eq!(pairs.len(), routes().len(), "no route is listed twice");
}

#[test]
fn the_stream_routes_stream_and_the_graphql_routes_are_graphql() {
    for (method, path) in [("GET", "/api/events/stream"), ("GET", "/api/events/ws")] {
        let route = route(method, path);
        assert_eq!(route["streaming"], true, "{path}");
        assert_eq!(route["idleTimeoutMs"], 60_000, "{path}");
    }
    for method in ["GET", "POST"] {
        let route = route(method, "/api/graphql");
        assert_eq!(route["graphql"], true);
        assert_eq!(route["streaming"], true);
    }
    assert!(route("GET", "/api/event-types").get("streaming").is_none());
}

#[test]
fn every_route_carries_the_cors_policy_of_the_crm_origin() {
    for route in routes() {
        assert_eq!(route["upstreamId"], "UPSTREAM");
        assert_eq!(route["service"], "notification");
        let cors = route["cors"].as_object().expect("a cors object");
        let mut keys: Vec<&str> = cors.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "allowCredentials",
                "headers",
                "maxAgeSeconds",
                "methods",
                "origins"
            ]
        );
        assert_eq!(
            cors["origins"],
            serde_json::json!(["https://crm.example.test"])
        );
        assert_eq!(
            cors["headers"],
            serde_json::json!(["Accept", "Content-Type", "Last-Event-ID", "If-None-Match"])
        );
        assert_eq!(cors["methods"], route["methods"]);
    }
}

#[test]
fn every_route_is_an_operation_of_the_contract_and_every_omission_has_a_reason() {
    let contract = contract_operations();
    let mut listed = BTreeSet::new();
    for route in routes() {
        let key = (
            route["methods"][0].as_str().expect("a method").to_owned(),
            route["pathPattern"].as_str().expect("a path").to_owned(),
        );
        assert!(
            contract.contains(&key),
            "{key:?} is not an operation of the snapshot"
        );
        listed.insert(key);
    }
    let omitted: BTreeSet<(String, String)> = OMITTED
        .iter()
        .map(|(method, path, reason)| {
            assert_ne!(*reason, "");
            ((*method).to_owned(), (*path).to_owned())
        })
        .collect();
    assert!(
        listed.is_disjoint(&omitted),
        "a route is also listed as omitted"
    );
    let covered: BTreeSet<_> = listed.union(&omitted).cloned().collect();
    assert_eq!(
        covered, contract,
        "an operation is neither a route nor omitted with a reason"
    );
}

#[test]
fn the_routes_host_differs_from_the_host_of_iam() {
    assert_eq!(GATEWAY_HOST, "gw.org.test");
    assert_ne!(GATEWAY_HOST, crate::gateway_seed::IAM_HOST);
}

#[test]
fn the_document_is_the_json_text_of_the_snapshot_with_its_timestamps_as_strings() {
    let yaml = Inputs::from_checkout().expect("the checkout").openapi_yaml;
    assert!(
        yaml.contains("example: 2026-12-01T10:00:00Z"),
        "the snapshot has an unquoted timestamp"
    );
    let text = openapi_document(&yaml).expect("a document");
    let value: Value = serde_json::from_str(&text).expect("the document is JSON");
    assert!(value.is_object());
    assert!(value.get("openapi").is_some());
    assert!(value["paths"].is_object());
    assert!(
        text.contains("\"example\":\"2026-12-01T10:00:00Z\""),
        "the timestamp is a string"
    );
}

#[test]
fn a_document_that_is_not_a_mapping_or_not_yaml_is_refused() {
    assert!(openapi_document("- a\n- b\n").is_err());
    assert!(openapi_document("a: [unclosed").is_err());
}

#[test]
fn the_route_body_names_the_upstream_in_every_route() {
    let body = routes_body(ROUTES, "01a251e2-79af-7366-8acd-68110f6d98cb").expect("a body");
    assert!(!body.contains("UPSTREAM"));
    let value: Value = serde_json::from_str(&body).expect("JSON");
    for route in value["routes"].as_array().expect("routes") {
        assert_eq!(route["upstreamId"], "01a251e2-79af-7366-8acd-68110f6d98cb");
    }
}

#[test]
fn a_fixture_without_the_placeholder_or_the_list_is_refused() {
    assert!(routes_body("{}", "x").is_err());
    assert!(routes_body("not json", "x").is_err());
    assert!(routes_body(r#"{"routes":[{"pathPattern":"/a"}]}"#, "x").is_err());
    assert!(routes_body(r#"{"routes":[{"upstreamId":"other"}]}"#, "x").is_err());
}

// ---------------------------------------------------------------------------------------------------------------
// The fake IAM.

#[derive(Debug, Clone)]
struct Call {
    method: String,
    target: String,
    headers: Vec<(String, String)>,
    body: String,
}

impl Call {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(sent, _value)| sent.eq_ignore_ascii_case(name))
            .map(|(_name, value)| value.as_str())
    }

    fn json(&self) -> Value {
        serde_json::from_str(&self.body).expect("a JSON body")
    }
}

/// A step that the fake refuses, with the status and the body.
struct Refusal {
    prefix: &'static str,
    status: u16,
    body: String,
}

struct FakeIam {
    address: SocketAddr,
    calls: Arc<Mutex<Vec<Call>>>,
}

impl FakeIam {
    fn calls(&self) -> Vec<Call> {
        self.calls.lock().expect("no panic holds the log").clone()
    }

    fn lines(&self) -> Vec<String> {
        self.calls()
            .iter()
            .map(|call| format!("{} {}", call.method, call.target))
            .collect()
    }
}

/// The key of a request in the recordings: ids in the path become `{id}`.
fn key_of(method: &str, target: &str) -> String {
    let (path, query) = target
        .split_once('?')
        .map_or((target, None), |(p, q)| (p, Some(q)));
    let path: Vec<String> = path
        .split('/')
        .map(|segment| {
            let uuid = segment.len() == 36 && segment.matches('-').count() == 4;
            if uuid {
                "{id}".to_owned()
            } else {
                segment.to_owned()
            }
        })
        .collect();
    let query = query.map_or_else(String::new, |query| format!("?{query}"));
    format!("{method} {}{query}", path.join("/"))
}

async fn read_request(stream: &mut TcpStream) -> Option<Call> {
    let mut raw = Vec::new();
    let mut buffer = [0_u8; 4096];
    loop {
        if let Some(end) = raw.windows(4).position(|window| window == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&raw[..end]).into_owned();
            let length = head
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _value)| name.eq_ignore_ascii_case("content-length"))
                .and_then(|(_name, value)| value.trim().parse::<usize>().ok())
                .unwrap_or(0);
            if raw.len() >= end.saturating_add(4).saturating_add(length) {
                let mut lines = head.split("\r\n");
                let mut first = lines.next()?.split(' ');
                let method = first.next()?.to_owned();
                let target = first.next()?.to_owned();
                let headers = lines
                    .filter_map(|line| line.split_once(':'))
                    .map(|(name, value)| (name.to_owned(), value.trim().to_owned()))
                    .collect();
                let body = String::from_utf8_lossy(
                    &raw[end.saturating_add(4)..end.saturating_add(4).saturating_add(length)],
                )
                .into_owned();
                return Some(Call {
                    method,
                    target,
                    headers,
                    body,
                });
            }
        }
        let read = stream.read(&mut buffer).await.ok()?;
        if read == 0 {
            return None;
        }
        raw.extend_from_slice(&buffer[..read]);
    }
}

fn answer(call: &Call, refusal: Option<&Refusal>) -> Vec<u8> {
    if let Some(refusal) = refusal
        .filter(|refusal| format!("{} {}", call.method, call.target).starts_with(refusal.prefix))
    {
        return format!(
            "HTTP/1.1 {} Refused\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
            refusal.status,
            refusal.body.len(),
            refusal.body
        )
        .into_bytes();
    }
    let recordings: Vec<Value> = serde_json::from_str(RECORDINGS).expect("the recordings are JSON");
    let key = key_of(&call.method, &call.target);
    let found = recordings.iter().find(|entry| {
        format!(
            "{} {}",
            entry["method"].as_str().unwrap_or(""),
            entry["path"].as_str().unwrap_or("")
        ) == key
    });
    let Some(entry) = found else {
        return b"HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
            .to_vec();
    };
    let body = entry["body"].as_str().expect("a body");
    let mut head = format!("HTTP/1.1 {} Recorded\r\n", entry["status"]);
    for (name, value) in entry["headers"].as_object().expect("headers") {
        writeln!(head, "{name}: {}\r", value.as_str().expect("text"))
            .expect("a String takes any text");
    }
    write!(
        head,
        "content-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
    .expect("a String takes any text");
    head.into_bytes()
}

async fn fake_iam(refusal: Option<Refusal>) -> FakeIam {
    let (listener, address) = listen().await;
    let calls = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&calls);
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _peer)) = listener.accept().await else {
                return;
            };
            let Some(call) = read_request(&mut stream).await else {
                continue;
            };
            let reply = answer(&call, refusal.as_ref());
            log.lock().expect("no panic holds the log").push(call);
            drop(stream.write_all(&reply).await);
            drop(stream.shutdown().await);
        }
    });
    FakeIam { address, calls }
}

fn target(iam: &FakeIam) -> Target {
    Target {
        iam: iam.address,
        namespace: "org".to_owned(),
        recorder_port: 18095,
    }
}

fn principals() -> Principals {
    Principals {
        user_a: USER_A.to_owned(),
        user_b: USER_B.to_owned(),
        user_c: USER_C.to_owned(),
        operator: "org-operator".to_owned(),
    }
}

async fn seeded(
    refusal: Option<Refusal>,
) -> (FakeIam, Result<crate::gateway_seed::Seeded, SeedError>) {
    let iam = fake_iam(refusal).await;
    let inputs = Inputs::from_checkout().expect("the checkout");
    let result = within(gateway_seed(&target(&iam), &inputs, TOKEN, &principals())).await;
    (iam, result)
}

// ---------------------------------------------------------------------------------------------------------------
// The calls.

#[tokio::test]
async fn the_seed_calls_iam_in_the_order_of_the_spike() {
    let (iam, result) = seeded(None).await;
    let seeded = result.expect("the seed succeeds");
    assert_eq!(
        iam.lines(),
        [
            "POST /api/upstreams",
            "POST /api/openapi-specs",
            "POST /api/openapi-specs/01a251e2-8ff0-71e4-a4fd-c0e479841b0c/permissions",
            "POST /api/graphql-specs",
            "POST /api/graphql-specs/01a251e2-9077-7728-ac39-8120453523ba/permissions",
            "GET /api/route-configurations/gw.org.test",
            "PUT /api/route-configurations/gw.org.test?dryRun=true",
            "PUT /api/route-configurations/gw.org.test",
            "POST /api/roles",
            "PUT /api/roles/01a251e3-1c77-7179-af7a-e56621051fca/permissions",
            "POST /api/roles",
            "PUT /api/roles/01a251e3-1c77-7179-af7a-e56621051fca/permissions",
            "POST /api/user-roles",
            "POST /api/user-roles",
            "POST /api/user-roles",
            "POST /api/user-roles",
        ]
    );
    let calls = iam.calls();
    assert!(
        calls[2].target.contains(&seeded.openapi),
        "the activation names the spec that was made"
    );
    assert!(
        calls[4].target.contains(&seeded.graphql),
        "the activation names the spec that was made"
    );
    assert_eq!(
        calls[7].json()["routes"][0]["upstreamId"],
        seeded.upstream.as_str()
    );
    assert_ne!(seeded.openapi, seeded.graphql);
}

#[tokio::test]
async fn every_call_carries_the_token_and_every_post_an_idempotency_key() {
    let (iam, result) = seeded(None).await;
    result.expect("the seed succeeds");
    let mut keys = BTreeSet::new();
    for call in iam.calls() {
        assert_eq!(
            call.header("authorization"),
            Some(format!("Bearer {TOKEN}").as_str())
        );
        assert_eq!(call.header("host"), Some("iam.org.test"));
        if call.method == "POST" {
            keys.insert(call.header("idempotency-key").expect("a key").to_owned());
        }
    }
    assert_eq!(
        keys.len(),
        iam.calls()
            .iter()
            .filter(|call| call.method == "POST")
            .count(),
        "the keys are distinct"
    );
}

#[tokio::test]
async fn the_upstream_is_the_recorder_in_the_namespace_of_the_gateway() {
    let (iam, result) = seeded(None).await;
    result.expect("the seed succeeds");
    let body = iam.calls()[0].json();
    assert_eq!(body["name"], "notification-service");
    assert_eq!(body["namespace"], "org");
    assert_eq!(body["service"], "notification-service");
    assert_eq!(body["catalogService"], "notification");
    assert_eq!(body["port"], 18095);
    assert_eq!(body["protocol"], "http1");
    assert_eq!(body["forwardCredentials"], false);
}

#[tokio::test]
async fn the_specs_are_the_snapshots_of_the_checkout() {
    let (iam, result) = seeded(None).await;
    result.expect("the seed succeeds");
    let inputs = Inputs::from_checkout().expect("the checkout");
    let calls = iam.calls();
    let openapi = calls[1].json();
    assert_eq!(openapi["service"], "notification");
    assert_eq!(
        openapi["document"].as_str(),
        Some(
            openapi_document(&inputs.openapi_yaml)
                .expect("a document")
                .as_str()
        )
    );
    let graphql = calls[3].json();
    assert_eq!(graphql["service"], "notification");
    assert_eq!(graphql["sdl"].as_str(), Some(inputs.graphql_sdl.as_str()));
    assert_eq!(calls[2].json(), serde_json::json!({}));
}

#[tokio::test]
async fn the_routes_are_checked_with_the_etag_of_the_read_then_applied_with_the_published_wait() {
    let (iam, result) = seeded(None).await;
    result.expect("the seed succeeds");
    let calls = iam.calls();
    let (dry, apply) = (&calls[6], &calls[7]);
    assert_eq!(dry.header("if-match"), Some("\"3587885995934243\""));
    assert!(dry.header("prefer").is_none());
    assert_eq!(apply.header("if-match"), Some("\"3587885995934243\""));
    assert_eq!(apply.header("prefer"), Some("wait=published"));
    assert_eq!(dry.body, apply.body);
    let applied = apply.json();
    assert_eq!(
        applied["routes"].as_array().expect("routes").len(),
        routes().len()
    );
    assert_eq!(
        applied["routes"][0]["upstreamId"],
        "01a251e2-79af-7366-8acd-68110f6d98cb"
    );
}

#[tokio::test]
async fn the_roles_get_their_permissions_with_the_etag_of_their_creation() {
    let (iam, result) = seeded(None).await;
    result.expect("the seed succeeds");
    let calls = iam.calls();
    assert_eq!(calls[8].json()["name"], "org-subscriber");
    assert_eq!(calls[10].json()["name"], "org-operator");
    for index in [9, 11] {
        assert_eq!(calls[index].header("if-match"), Some("\"1\""));
        assert_eq!(calls[index].header("prefer"), Some("wait=published"));
        assert_eq!(
            calls[index].json(),
            serde_json::json!({"keys": ["rest:notification:*", "gql:notification:*"]})
        );
    }
}

#[tokio::test]
async fn the_users_and_the_operator_are_assigned_their_roles_globally() {
    let (iam, result) = seeded(None).await;
    result.expect("the seed succeeds");
    let calls = iam.calls();
    let subjects: Vec<(String, String)> = calls[12..]
        .iter()
        .map(|call| {
            let body = call.json();
            assert_eq!(body["scope"], serde_json::json!({"kind": "global"}));
            assert_eq!(body["roleId"], "01a251e3-1c77-7179-af7a-e56621051fca");
            (
                body["subject"]["kind"].as_str().expect("kind").to_owned(),
                body["subject"]["id"].as_str().expect("id").to_owned(),
            )
        })
        .collect();
    assert_eq!(
        subjects,
        [
            ("user".to_owned(), USER_A.to_owned()),
            ("user".to_owned(), USER_B.to_owned()),
            ("user".to_owned(), USER_C.to_owned()),
            ("service".to_owned(), "org-operator".to_owned()),
        ]
    );
}

#[tokio::test]
async fn a_refused_step_ends_the_run_with_the_component_the_step_and_the_answer() {
    let body = format!(r#"{{"detail":"bad document for {TOKEN}"}}"#);
    let (iam, result) = seeded(Some(Refusal {
        prefix: "POST /api/graphql-specs",
        status: 422,
        body,
    }))
    .await;
    let error = result.expect_err("the seed fails");
    assert_eq!(error.component, "iam");
    assert_eq!(error.step, "graphql-spec");
    assert_eq!(error.status, Some(422));
    assert!(error.detail.contains(REDACTED));
    assert!(!error.detail.contains(TOKEN));
    assert!(!error.to_string().contains(TOKEN));
    assert_eq!(iam.calls().len(), 4, "nothing runs after the failed call");
}

#[tokio::test]
async fn a_dry_run_that_does_not_only_add_routes_is_refused() {
    for body in [
        r#"{"dryRun":true,"added":[],"changed":[],"removed":[]}"#,
        r#"{"dryRun":true,"added":["a"],"changed":["b"],"removed":[]}"#,
        r#"{"dryRun":true,"added":["a"],"changed":[],"removed":["c"]}"#,
        r#"{"dryRun":true,"added":["a"],"removed":[]}"#,
        r#"{"dryRun":true,"added":["a"],"changed":[]}"#,
        r#"{"dryRun":true,"changed":[],"removed":[]}"#,
    ] {
        let (_iam, result) = seeded(Some(Refusal {
            prefix: "PUT /api/route-configurations/gw.org.test?dryRun",
            status: 200,
            body: body.to_owned(),
        }))
        .await;
        let error = result.expect_err("the seed fails");
        assert_eq!(error.step, "route dry run", "{body}");
        assert_eq!(error.status, Some(200), "{body}");
    }
}

#[tokio::test]
async fn a_token_at_the_cut_of_an_excerpt_is_replaced_before_the_cut() {
    let body = format!("{}{TOKEN} tail", "y".repeat(1990));
    let (_iam, result) = seeded(Some(Refusal {
        prefix: "POST /api/graphql-specs",
        status: 422,
        body,
    }))
    .await;
    let error = result.expect_err("the seed fails");
    assert!(error.detail.contains(REDACTED), "{}", error.detail);
    assert!(!error.detail.contains(TOKEN_HEAD), "{}", error.detail);
}

#[tokio::test]
async fn an_answer_without_an_id_or_an_etag_is_a_failure_of_the_step() {
    let (_iam, result) = seeded(Some(Refusal {
        prefix: "POST /api/upstreams",
        status: 201,
        body: "{}".to_owned(),
    }))
    .await;
    let error = result.expect_err("the seed fails");
    assert_eq!(error.step, "upstream");
    assert!(error.detail.contains("no `id`"));
    let (_iam, result) = seeded(Some(Refusal {
        prefix: "POST /api/upstreams",
        status: 201,
        body: "not json".to_owned(),
    }))
    .await;
    assert_eq!(result.expect_err("fails").step, "upstream");
}

#[tokio::test]
async fn an_unreachable_iam_is_a_failure_of_the_first_step() {
    let (listener, address) = listen().await;
    drop(listener);
    let inputs = Inputs::from_checkout().expect("the checkout");
    let target = Target {
        iam: address,
        namespace: "org".to_owned(),
        recorder_port: 1,
    };
    let error = within(gateway_seed(&target, &inputs, TOKEN, &principals()))
        .await
        .expect_err("fails");
    assert_eq!(
        (error.component, error.step.as_str(), error.status),
        ("iam", "upstream", None)
    );
}

// ---------------------------------------------------------------------------------------------------------------
// The probe.

/// A fake gateway: answers with `status` and, when `forward` is set, first sends the same request to `recorder`.
async fn fake_gateway(status: u16, forward: Option<SocketAddr>) -> SocketAddr {
    let (listener, address) = listen().await;
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _peer)) = listener.accept().await else {
                return;
            };
            let Some(call) = read_request(&mut stream).await else {
                continue;
            };
            if let Some(recorder) = forward {
                let mut upstream = dial(recorder).await;
                let request = format!(
                    "{} {} HTTP/1.1\r\nHost: gw.org.test\r\nX-IAM-Subject: x\r\n\r\n",
                    call.method, call.target
                );
                drop(upstream.write_all(request.as_bytes()).await);
                let mut sink = [0_u8; 256];
                drop(upstream.read(&mut sink).await);
            }
            let reply = format!(
                "HTTP/1.1 {status} X\r\ncontent-length: 4\r\nconnection: close\r\n\r\nbody"
            );
            drop(stream.write_all(reply.as_bytes()).await);
            drop(stream.shutdown().await);
        }
    });
    address
}

/// Answers every request head on a connection with an empty 200, until the peer closes.
async fn answer_empty(mut stream: TcpStream) {
    let mut buffer = [0_u8; 1024];
    while let Ok(read) = stream.read(&mut buffer).await {
        if read == 0 {
            return;
        }
        if buffer[..read]
            .windows(4)
            .any(|window| window == b"\r\n\r\n")
        {
            drop(
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
                    .await,
            );
        }
    }
}

/// A fake service for the recorder: answers every request with an empty 200.
async fn fake_service() -> SocketAddr {
    let (listener, address) = listen().await;
    tokio::spawn(async move {
        loop {
            let Ok((stream, _peer)) = listener.accept().await else {
                return;
            };
            tokio::spawn(answer_empty(stream));
        }
    });
    address
}

async fn recorder(allow: Allow) -> Recorder {
    let service = fake_service().await;
    Recorder::start("127.0.0.1:0".parse().expect("an address"), service, allow)
        .await
        .expect("the recorder listens")
}

const QUICK: Probe = Probe {
    deadline: Duration::from_millis(600),
    interval: Duration::from_millis(50),
};

#[tokio::test]
async fn the_probe_succeeds_when_the_gateway_answers_and_the_recorder_saw_the_request() {
    let recorder = recorder(Allow::default()).await;
    let gateway = fake_gateway(200, Some(recorder.address())).await;
    within(probe(gateway, TOKEN, &recorder, QUICK))
        .await
        .expect("the probe passes");
}

#[tokio::test]
async fn the_probe_blames_the_gateway_for_a_refusal_and_never_prints_the_token() {
    let recorder = recorder(Allow::default()).await;
    let gateway = fake_gateway(401, None).await;
    let error = within(probe(gateway, TOKEN, &recorder, QUICK))
        .await
        .expect_err("fails");
    assert_eq!(
        (error.component, error.status, error.step.as_str()),
        ("gateway", Some(401), "probe")
    );
    assert!(!error.to_string().contains(TOKEN));
}

#[tokio::test]
async fn the_probe_blames_the_recorder_for_a_bad_gateway_and_for_a_silent_recorder() {
    let recorder = recorder(Allow::default()).await;
    let gateway = fake_gateway(502, None).await;
    let error = within(probe(gateway, TOKEN, &recorder, QUICK))
        .await
        .expect_err("fails");
    assert_eq!((error.component, error.status), ("recorder", Some(502)));
    let gateway = fake_gateway(200, None).await;
    let error = within(probe(gateway, TOKEN, &recorder, QUICK))
        .await
        .expect_err("fails");
    assert_eq!(error.component, "recorder");
    assert!(error.detail.contains("saw nothing"));
}

#[tokio::test]
async fn the_probe_names_the_service_when_the_recorder_could_not_reach_it() {
    let (listener, dead) = listen().await;
    drop(listener);
    let recorder = Recorder::start(
        "127.0.0.1:0".parse().expect("an address"),
        dead,
        Allow::default(),
    )
    .await
    .expect("the recorder listens");
    let gateway = fake_gateway(502, Some(recorder.address())).await;
    let error = within(probe(gateway, TOKEN, &recorder, QUICK))
        .await
        .expect_err("fails");
    assert_eq!(
        (error.component, error.status),
        ("notification-service", Some(502))
    );
}

#[tokio::test]
async fn a_silent_recorder_names_the_variables_that_move_it() {
    let recorder = recorder(Allow::default()).await;
    let gateway = fake_gateway(502, None).await;
    let error = within(probe(gateway, TOKEN, &recorder, QUICK))
        .await
        .expect_err("fails");
    assert_eq!(error.component, "recorder");
    assert!(error.detail.contains("ORG_E2E_RECORDER_BIND"), "{error}");
}

/// An address of this host that is not loopback: the one that a route to an outside address would use.
async fn outside_address() -> std::net::IpAddr {
    let socket = tokio::net::UdpSocket::bind("0.0.0.0:0")
        .await
        .expect("a socket");
    socket
        .connect("192.0.2.1:9")
        .await
        .expect("a route to an outside address");
    let address = socket.local_addr().expect("a local address").ip();
    assert!(!address.is_loopback(), "{address}");
    address
}

#[tokio::test]
async fn the_probe_names_a_peer_that_the_recorder_rejected() {
    let service = fake_service().await;
    let recorder = Recorder::start(
        "0.0.0.0:0".parse().expect("an address"),
        service,
        Allow::default(),
    )
    .await
    .expect("the recorder listens");
    let outside = outside_address().await;
    let gateway = fake_gateway(
        502,
        Some(SocketAddr::new(outside, recorder.address().port())),
    )
    .await;
    let error = within(probe(gateway, TOKEN, &recorder, QUICK))
        .await
        .expect_err("fails");
    assert_eq!(
        (error.component, error.step.as_str()),
        ("recorder", "probe")
    );
    assert!(
        error.detail.contains(&outside.to_string()),
        "{}",
        error.detail
    );
    assert!(error.detail.contains("ORG_E2E_RECORDER_ALLOW"));
}

#[tokio::test]
async fn the_probe_reports_a_gateway_that_cannot_be_reached() {
    let recorder = recorder(Allow::default()).await;
    let (listener, address) = listen().await;
    drop(listener);
    let error = within(probe(address, TOKEN, &recorder, QUICK))
        .await
        .expect_err("fails");
    assert_eq!(error.component, "gateway");
    assert!(error.detail.contains("connection failed"));
}

// ---------------------------------------------------------------------------------------------------------------
// The HTTP client.

#[test]
fn a_body_with_a_length_a_chunked_body_and_a_body_to_the_end_are_read() {
    let reply = parse(b"HTTP/1.1 201 Created\r\nETag: \"1\"\r\nContent-Length: 2\r\n\r\nokEXTRA")
        .expect("a reply");
    assert_eq!(
        (reply.status, reply.body.as_str(), reply.header("etag")),
        (201, "ok", Some("\"1\""))
    );
    assert!(reply.is_success());
    let reply = parse(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n2;x=1\r\nde\r\n0\r\n\r\n").expect("a reply");
    assert_eq!(reply.body, "abcde");
    let reply = parse(b"HTTP/1.1 500 Oops\r\n\r\nto the end").expect("a reply");
    assert_eq!(
        (reply.status, reply.body.as_str(), reply.is_success()),
        (500, "to the end", false)
    );
}

#[test]
fn a_body_shorter_than_its_length_is_a_malformed_answer_and_not_a_short_body() {
    let error = parse(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nabc").expect_err("cut short");
    assert!(error.to_string().contains("cut short"), "{error}");
    assert_eq!(
        parse(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabc")
            .expect("whole")
            .body,
        "abc"
    );
}

#[test]
fn a_status_just_outside_the_success_range_is_not_a_success() {
    assert!(
        !parse(b"HTTP/1.1 199 X\r\n\r\n")
            .expect("a reply")
            .is_success()
    );
    assert!(
        parse(b"HTTP/1.1 299 X\r\n\r\n")
            .expect("a reply")
            .is_success()
    );
    assert!(
        !parse(b"HTTP/1.1 300 X\r\n\r\n")
            .expect("a reply")
            .is_success()
    );
}

#[test]
fn a_malformed_answer_is_named() {
    for raw in [
        &b"HTTP/1.1 200 OK\r\ncontent-length: 2"[..],
        b"garbage\r\n\r\n",
        b"HTTP/1.1 abc X\r\n\r\n",
        b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\nzz\r\n",
        b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n5\r\nab",
        b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n2\r\nab",
        b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n5",
        b"\xff\xfe\r\n\r\n",
    ] {
        assert!(
            matches!(parse(raw), Err(CallError::Malformed(_))),
            "{raw:?}"
        );
    }
}

#[tokio::test]
async fn a_server_that_never_answers_ends_the_call_at_the_limit() {
    let (listener, address) = listen().await;
    tokio::spawn(async move {
        let (stream, _peer) = listener.accept().await.expect("a connection");
        tokio::time::sleep(Duration::from_secs(30)).await;
        drop(stream);
    });
    let client = Client::new(address, "x.test", Duration::from_millis(200));
    let request = Request {
        method: "GET",
        target: "/",
        ..Request::default()
    };
    let error = within(client.send(&request)).await.expect_err("times out");
    assert!(matches!(error, CallError::TimedOut(_)));
    assert!(error.to_string().contains("no answer"));
}

#[tokio::test]
async fn the_request_has_the_host_the_headers_and_the_length_of_its_body() {
    let (listener, address) = listen().await;
    let server = tokio::spawn(async move {
        let (mut stream, _peer) = listener.accept().await.expect("a connection");
        let call = read_request(&mut stream).await.expect("a request");
        drop(stream.write_all(b"HTTP/1.1 204 No Content\r\n\r\n").await);
        call
    });
    let client = Client::new(address, "gw.org.test", LIMIT);
    let request = Request {
        method: "PUT",
        target: "/x?y=1",
        headers: vec![("X-A", "b".to_owned())],
        body: Some("{}"),
    };
    let reply = within(client.send(&request)).await.expect("a reply");
    assert_eq!(reply.status, 204);
    let call = within(server).await.expect("the server ends");
    assert_eq!(
        (
            call.method.as_str(),
            call.target.as_str(),
            call.body.as_str()
        ),
        ("PUT", "/x?y=1", "{}")
    );
    assert_eq!(call.header("host"), Some("gw.org.test"));
    assert_eq!(call.header("connection"), Some("close"));
    assert_eq!(call.header("content-length"), Some("2"));
    assert_eq!(call.header("x-a"), Some("b"));
}

#[tokio::test]
async fn a_refused_connection_is_an_io_error() {
    let (listener, address) = listen().await;
    drop(listener);
    let client = Client::new(address, "x.test", LIMIT);
    let request = Request {
        method: "GET",
        target: "/",
        ..Request::default()
    };
    let error = within(client.send(&request)).await.expect_err("fails");
    assert!(matches!(error, CallError::Io(_)));
    assert!(error.to_string().contains("connection failed"));
}

// ---------------------------------------------------------------------------------------------------------------
// The stack.

/// The seed and the probe on a real stack (`up` of story 3.1 has run and `ORG_E2E_RUN_DIR` names its run directory).
///
/// Run it with
/// `ORG_E2E_RUN_DIR=<dir> cargo test --locked -p e2e-tests --features org --test org_harness -- --ignored stack`.
#[tokio::test]
#[ignore = "needs the org stack: scripts/e2e-org.sh up"]
#[expect(
    clippy::disallowed_methods,
    reason = "the stack proof reads the run directory that the stack driver names, as the runner will"
)]
async fn stack_the_seed_runs_against_the_real_iam_and_the_gateway_reaches_the_recorder() {
    use std::process::Command;
    let run_dir =
        std::env::var("ORG_E2E_RUN_DIR").expect("ORG_E2E_RUN_DIR names the run directory");
    let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../scripts/e2e-org-credentials.sh");
    let token = |principal: &str| {
        let output = Command::new("bash")
            .arg(&script)
            .args(["token", principal])
            .env("ORG_E2E_RUN_DIR", &run_dir)
            .output()
            .expect("the script runs");
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout)
            .expect("text")
            .trim()
            .to_owned()
    };
    let principals_env =
        std::fs::read_to_string(format!("{run_dir}/principals.env")).expect("principals.env");
    let id = |name: &str| {
        principals_env
            .lines()
            .find_map(|line| line.strip_prefix(&format!("{name}=")))
            .expect("an id")
            .to_owned()
    };
    let principals = Principals {
        user_a: id("ORG_E2E_USER_A_ID"),
        user_b: id("ORG_E2E_USER_B_ID"),
        user_c: id("ORG_E2E_USER_C_ID"),
        operator: "org-operator".to_owned(),
    };
    let service: SocketAddr = "127.0.0.1:18081".parse().expect("an address");
    let docker = std::path::Path::new("docker");
    let bridge = gateway_of(&inspect(docker, "bridge").expect("the default bridge"));
    let over = std::env::var("ORG_E2E_RECORDER_BIND").ok();
    let bind = default_bind(true, bridge, over.as_deref()).expect("a bind address");
    let mut networks =
        subnets_of(&inspect(docker, "notification-org-e2e_org").expect("the org network"));
    networks.extend(
        bridge
            .map(|gateway| format!("{gateway}/32").parse::<Cidr>().expect("a network"))
            .into_iter(),
    );
    let recorder = Recorder::start(SocketAddr::new(bind, 18095), service, Allow::new(networks))
        .await
        .expect("the recorder listens");
    let target = Target {
        iam: "127.0.0.1:18082".parse().expect("an address"),
        namespace: "org".to_owned(),
        recorder_port: 18095,
    };
    let inputs = Inputs::from_checkout().expect("the checkout");
    gateway_seed(&target, &inputs, &token("org-admin"), &principals)
        .await
        .expect("the seed succeeds");
    let timing = Probe {
        deadline: Duration::from_secs(30),
        interval: Duration::from_millis(500),
    };
    probe(
        "127.0.0.1:18443".parse().expect("an address"),
        &token("user-a"),
        &recorder,
        timing,
    )
    .await
    .expect("the probe passes");
}

#[test]
fn a_seed_error_with_no_detail_has_no_trailing_colon() {
    let error = SeedError {
        component: "gateway",
        step: "probe".to_owned(),
        status: Some(502),
        detail: String::new(),
    };
    assert_eq!(error.to_string(), "gateway: step `probe` answered 502");
    let detailed = SeedError {
        detail: "bad".to_owned(),
        ..error
    };
    assert_eq!(
        detailed.to_string(),
        "gateway: step `probe` answered 502: bad"
    );
}
