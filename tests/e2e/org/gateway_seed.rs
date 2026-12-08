//! The seed of the gateway through the API of IAM: upstream, specs, routes, roles and assignments (story 2.4a).
//!
//! The calls and their order are the ones that the feasibility spike measured against the real IAM at the pinned
//! gateway commit (ADR 0033 D7): every call answers 2xx, the route set is applied with a dry run first, and every
//! route of the fixture is an operation of the `OpenAPI` snapshot. A call that is not 2xx ends the run with the
//! component `iam`, the step and the answer, with the token redacted.

pub(crate) mod http;

use std::fmt;
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::time::Instant;

use crate::recorder::Recorder;
use http::{CallError, Client, Reply, Request};

/// The route fixture of the service (replaced by `deploy/routes/notification-service.json` once gateway issue #17
/// has put it there, XR-2).
pub(crate) const ROUTES: &str = include_str!("routes/notification-service.json");

/// The placeholder of the upstream id in the route fixture.
const UPSTREAM_PLACEHOLDER: &str = "UPSTREAM";
/// The host of the routes; it must differ from the host of IAM.
pub(crate) const GATEWAY_HOST: &str = "gw.org.test";
/// The host of IAM, which `iam-bootstrap` was given.
pub(crate) const IAM_HOST: &str = "iam.org.test";
/// The role of users A and B.
const SUBSCRIBER: &str = "org-subscriber";
/// The role of the operator (the administrator may not assign a role to itself: IAM answers 403, `OwnAssignment`).
const OPERATOR: &str = "org-operator";
/// The permission keys of both roles.
const KEYS: [&str; 2] = ["rest:notification:*", "gql:notification:*"];
/// The longest part of an answer that an error keeps.
const EXCERPT: usize = 2000;
/// The limit of one call.
const CALL_LIMIT: Duration = Duration::from_secs(30);

/// The text that replaces a token in an error.
pub(crate) const REDACTED: &str = "[redacted]";

/// What went wrong, in the form of the report (D15).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SeedError {
    /// The component that failed: `iam`, `gateway` or `recorder`.
    pub(crate) component: &'static str,
    /// The step of the seed.
    pub(crate) step: String,
    /// The status of the answer, when there was one.
    pub(crate) status: Option<u16>,
    /// The body of the answer or the reason, with the token redacted.
    pub(crate) detail: String,
}

impl fmt::Display for SeedError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: step `{}`", self.component, self.step)?;
        if let Some(status) = self.status {
            write!(formatter, " answered {status}")?;
        }
        if self.detail.is_empty() {
            Ok(())
        } else {
            write!(formatter, ": {}", self.detail)
        }
    }
}

impl std::error::Error for SeedError {}

/// The files that the seed posts.
#[derive(Debug, Clone)]
pub(crate) struct Inputs {
    /// The `OpenAPI` snapshot, as YAML.
    pub(crate) openapi_yaml: String,
    /// The GraphQL SDL.
    pub(crate) graphql_sdl: String,
    /// The route fixture.
    pub(crate) routes: String,
}

impl Inputs {
    /// The snapshots of the checkout under test and the route fixture.
    pub(crate) fn from_checkout() -> std::io::Result<Self> {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        Ok(Self {
            openapi_yaml: std::fs::read_to_string(root.join(".github/openapi-spec/spec.yaml"))?,
            graphql_sdl: std::fs::read_to_string(root.join(".github/graphql-spec/spec"))?,
            routes: ROUTES.to_owned(),
        })
    }
}

/// Where IAM is and what the gateway calls things.
#[derive(Debug, Clone)]
pub(crate) struct Target {
    /// The published address of the control plane.
    pub(crate) iam: SocketAddr,
    /// The namespace of the gateway (`POD_NAMESPACE`).
    pub(crate) namespace: String,
    /// The port that the recorder listens on.
    pub(crate) recorder_port: u16,
}

/// The subjects that get a role.
#[derive(Debug, Clone)]
pub(crate) struct Principals {
    /// The user id of user A.
    pub(crate) user_a: String,
    /// The user id of user B.
    pub(crate) user_b: String,
    /// The user id of user C, the user whose session scenario 6 revokes.
    pub(crate) user_c: String,
    /// The service name of the operator, a service principal other than the administrator.
    pub(crate) operator: String,
}

/// The ids that the seed made.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Seeded {
    /// The upstream of the recorder.
    pub(crate) upstream: String,
    /// The `OpenAPI` spec.
    pub(crate) openapi: String,
    /// The GraphQL spec.
    pub(crate) graphql: String,
    /// The role of the users.
    pub(crate) subscriber: String,
    /// The role of the operator.
    pub(crate) operator: String,
}

/// The JSON text of the `OpenAPI` snapshot; IAM refuses YAML. The timestamps that the snapshot leaves unquoted stay
/// strings.
pub(crate) fn openapi_document(yaml: &str) -> Result<String, String> {
    let value: Value = yaml_serde::from_str(yaml).map_err(|error| error.to_string())?;
    if !value.is_object() {
        return Err("the snapshot is not a mapping".to_owned());
    }
    serde_json::to_string(&value).map_err(|error| error.to_string())
}

/// The body of the route PUT: the fixture with the id of the upstream in place of the placeholder.
pub(crate) fn routes_body(routes: &str, upstream: &str) -> Result<String, String> {
    let mut value: Value = serde_json::from_str(routes).map_err(|error| error.to_string())?;
    let list = value
        .get_mut("routes")
        .and_then(Value::as_array_mut)
        .ok_or("the fixture has no `routes` list")?;
    for route in list {
        let slot = route
            .get_mut("upstreamId")
            .ok_or("a route has no `upstreamId`")?;
        if slot.as_str() != Some(UPSTREAM_PLACEHOLDER) {
            return Err(format!(
                "a route's upstreamId is not `{UPSTREAM_PLACEHOLDER}`"
            ));
        }
        *slot = Value::String(upstream.to_owned());
    }
    Ok(value.to_string())
}

/// One authorised session of calls against IAM.
struct Session<'a> {
    client: Client,
    token: &'a str,
}

impl Session<'_> {
    /// The text with the token replaced.
    fn redact(&self, text: &str) -> String {
        // Replace first, then cut: a token that straddles the cut would otherwise keep its first part.
        text.replace(self.token, REDACTED)
            .chars()
            .take(EXCERPT)
            .collect()
    }

    fn error(&self, step: &str, status: Option<u16>, detail: &str) -> SeedError {
        SeedError {
            component: "iam",
            step: step.to_owned(),
            status,
            detail: self.redact(detail),
        }
    }

    /// Sends one call and fails unless the answer is 2xx. The token and the content type are added here.
    async fn call(&self, step: &str, mut request: Request<'_>) -> Result<Reply, SeedError> {
        request
            .headers
            .push(("Authorization", format!("Bearer {}", self.token)));
        request
            .headers
            .push(("Accept", "application/json".to_owned()));
        if request.body.is_some() {
            request
                .headers
                .push(("Content-Type", "application/json".to_owned()));
        }
        let reply = self
            .client
            .send(&request)
            .await
            .map_err(|error: CallError| self.error(step, None, &error.to_string()))?;
        if reply.is_success() {
            Ok(reply)
        } else {
            Err(self.error(step, Some(reply.status), &reply.body))
        }
    }

    /// A POST with an idempotency key named after the step.
    async fn post(&self, step: &str, target: &str, body: Value) -> Result<Reply, SeedError> {
        let body = body.to_string();
        let request = Request {
            method: "POST",
            target,
            headers: vec![("Idempotency-Key", format!("org-e2e-{step}"))],
            body: Some(&body),
        };
        self.call(step, request).await
    }

    /// The `id` member of an answer.
    fn id_of(&self, step: &str, reply: &Reply) -> Result<String, SeedError> {
        let value: Value = serde_json::from_str(&reply.body)
            .map_err(|error| self.error(step, Some(reply.status), &error.to_string()))?;
        value
            .get("id")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| self.error(step, Some(reply.status), "the answer has no `id`"))
    }

    /// The `ETag` header of an answer.
    fn etag_of(&self, step: &str, reply: &Reply) -> Result<String, SeedError> {
        reply
            .header("etag")
            .map(str::to_owned)
            .ok_or_else(|| self.error(step, Some(reply.status), "the answer has no `ETag`"))
    }
}

/// Runs the seed once: the upstream, both specs, the routes, the roles and the assignments.
///
/// `token` is the bearer token of the administrator, minted by the caller.
pub(crate) async fn gateway_seed(
    target: &Target,
    inputs: &Inputs,
    token: &str,
    principals: &Principals,
) -> Result<Seeded, SeedError> {
    let session = Session {
        client: Client::new(target.iam, IAM_HOST, CALL_LIMIT),
        token,
    };
    let upstream = register_upstream(&session, target).await?;
    let (openapi, graphql) = register_specs(&session, inputs).await?;
    apply_routes(&session, inputs, &upstream).await?;
    let (subscriber, operator) = grant_roles(&session, principals).await?;
    Ok(Seeded {
        upstream,
        openapi,
        graphql,
        subscriber,
        operator,
    })
}

async fn register_upstream(session: &Session<'_>, target: &Target) -> Result<String, SeedError> {
    let reply = session
        .post(
            "upstream",
            "/api/upstreams",
            json!({
                "name": "notification-service",
                "namespace": target.namespace,
                "service": "notification-service",
                "catalogService": "notification",
                "port": target.recorder_port,
                "protocol": "http1",
                "forwardCredentials": false,
            }),
        )
        .await?;
    session.id_of("upstream", &reply)
}

/// Creates and activates both specs.
async fn register_specs(
    session: &Session<'_>,
    inputs: &Inputs,
) -> Result<(String, String), SeedError> {
    let document = openapi_document(&inputs.openapi_yaml)
        .map_err(|reason| session.error("openapi document", None, &reason))?;
    let created = session
        .post(
            "openapi-spec",
            "/api/openapi-specs",
            json!({"service": "notification", "document": document}),
        )
        .await?;
    let openapi = session.id_of("openapi-spec", &created)?;
    session
        .post(
            "openapi-activation",
            &format!("/api/openapi-specs/{openapi}/permissions"),
            json!({}),
        )
        .await?;
    let created = session
        .post(
            "graphql-spec",
            "/api/graphql-specs",
            json!({"service": "notification", "sdl": inputs.graphql_sdl}),
        )
        .await?;
    let graphql = session.id_of("graphql-spec", &created)?;
    session
        .post(
            "graphql-activation",
            &format!("/api/graphql-specs/{graphql}/permissions"),
            json!({}),
        )
        .await?;
    Ok((openapi, graphql))
}

/// Reads the route configuration, checks the set with a dry run and applies it.
async fn apply_routes(
    session: &Session<'_>,
    inputs: &Inputs,
    upstream: &str,
) -> Result<(), SeedError> {
    let body = routes_body(&inputs.routes, upstream)
        .map_err(|reason| session.error("route fixture", None, &reason))?;
    let path = format!("/api/route-configurations/{GATEWAY_HOST}");
    let read_request = Request {
        method: "GET",
        target: &path,
        ..Request::default()
    };
    let read = session.call("route read", read_request).await?;
    let etag = session.etag_of("route read", &read)?;
    let dry_target = format!("{path}?dryRun=true");
    let dry_request = Request {
        method: "PUT",
        target: &dry_target,
        headers: vec![("If-Match", etag.clone())],
        body: Some(&body),
    };
    let dry = session.call("route dry run", dry_request).await?;
    check_dry_run(session, &dry)?;
    let apply = Request {
        method: "PUT",
        target: &path,
        headers: vec![
            ("If-Match", etag),
            ("Prefer", "wait=published".to_owned()),
            ("Idempotency-Key", "org-e2e-routes".to_owned()),
        ],
        body: Some(&body),
    };
    session.call("route apply", apply).await?;
    Ok(())
}

/// The dry run must add routes and change or remove none: the host starts empty.
fn check_dry_run(session: &Session<'_>, dry: &Reply) -> Result<(), SeedError> {
    let value: Value = serde_json::from_str(&dry.body)
        .map_err(|error| session.error("route dry run", Some(dry.status), &error.to_string()))?;
    let count = |member: &str| value.get(member).and_then(Value::as_array).map(Vec::len);
    if count("added").unwrap_or(0) > 0 && count("changed") == Some(0) && count("removed") == Some(0)
    {
        Ok(())
    } else {
        Err(session.error(
            "route dry run",
            Some(dry.status),
            &format!(
                "the dry run does not list the routes as added: {}",
                dry.body
            ),
        ))
    }
}

/// Creates both roles, sets their permissions and assigns them.
async fn grant_roles(
    session: &Session<'_>,
    principals: &Principals,
) -> Result<(String, String), SeedError> {
    let subscriber = make_role(session, SUBSCRIBER, "Subscriber of the org e2e suite.").await?;
    let operator = make_role(session, OPERATOR, "Operator of the org e2e suite.").await?;
    for (step, kind, subject, role) in [
        ("assign-user-a", "user", &principals.user_a, &subscriber),
        ("assign-user-b", "user", &principals.user_b, &subscriber),
        ("assign-user-c", "user", &principals.user_c, &subscriber),
        (
            "assign-operator",
            "service",
            &principals.operator,
            &operator,
        ),
    ] {
        session
            .post(
                step,
                "/api/user-roles",
                json!({
                    "subject": {"kind": kind, "id": subject},
                    "roleId": role,
                    "scope": {"kind": "global"},
                }),
            )
            .await?;
    }
    Ok((subscriber, operator))
}

async fn make_role(
    session: &Session<'_>,
    name: &str,
    description: &str,
) -> Result<String, SeedError> {
    let step = format!("role-{name}");
    let created = session
        .post(
            &step,
            "/api/roles",
            json!({"name": name, "description": description}),
        )
        .await?;
    let id = session.id_of(&step, &created)?;
    let etag = session.etag_of(&step, &created)?;
    let target = format!("/api/roles/{id}/permissions");
    let body = json!({"keys": KEYS}).to_string();
    let request = Request {
        method: "PUT",
        target: &target,
        headers: vec![
            ("If-Match", etag),
            ("Prefer", "wait=published".to_owned()),
            ("Idempotency-Key", format!("org-e2e-{step}-permissions")),
        ],
        body: Some(&body),
    };
    session
        .call(&format!("{step}-permissions"), request)
        .await?;
    Ok(id)
}

/// How the probe waits for the gateway to apply the policy.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Probe {
    /// How long the probe tries.
    pub(crate) deadline: Duration,
    /// The pause between two tries.
    pub(crate) interval: Duration,
}

/// Sends `GET /api/event-types` with the token of user A and the route host through the gateway and demands that
/// the recorder saw it: the end of the seed, which proves that the gateway reaches the recorder as
/// `host.docker.internal` (D6).
pub(crate) async fn probe(
    gateway: SocketAddr,
    token: &str,
    recorder: &Recorder,
    timing: Probe,
) -> Result<(), SeedError> {
    let client = Client::new(gateway, GATEWAY_HOST, CALL_LIMIT);
    let started = Instant::now();
    let mut last = String::from("no try ran");
    let mut component = "gateway";
    let mut status = None;
    while started.elapsed() < timing.deadline {
        let since = Instant::now();
        let request = Request {
            method: "GET",
            target: "/api/event-types",
            headers: vec![("Authorization", format!("Bearer {token}"))],
            body: None,
        };
        match client.send(&request).await {
            Ok(reply) if reply.status == 200 => {
                if !recorder
                    .query("/api/event-types", since, Instant::now())
                    .is_empty()
                {
                    return Ok(());
                }
                component = "recorder";
                last = "the gateway answered 200 but the recorder saw nothing".to_owned();
            }
            Ok(reply) => {
                status = Some(reply.status);
                last = reply
                    .body
                    .replace(token, REDACTED)
                    .chars()
                    .take(EXCERPT)
                    .collect::<String>();
                // A bare 502 or 503 is the recorder's unless the recorder tells that it could not reach the service;
                // a problem document of the gateway names what it waits on (`attribution`).
                component = if reply.status == 502 || reply.status == 503 || reply.status == 504 {
                    crate::attribution::of_probe(
                        &format!("answered {}: {last}", reply.status),
                        recorder.forward_failed_since(since),
                    )
                } else {
                    "gateway"
                };
            }
            Err(error) => last = error.to_string(),
        }
        tokio::time::sleep(timing.interval).await;
    }
    if let Some(rejected) = recorder.rejected().first() {
        return Err(SeedError {
            component: "recorder",
            step: "probe".to_owned(),
            status,
            detail: format!(
                "the recorder closed a connection from the peer {}; allow it with ORG_E2E_RECORDER_ALLOW",
                rejected.peer
            ),
        });
    }
    let detail = if component == "recorder" {
        format!("{last}; {}", crate::attribution::RECORDER_HINT)
    } else {
        last
    };
    Err(SeedError {
        component,
        step: "probe".to_owned(),
        status,
        detail,
    })
}
