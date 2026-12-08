//! The steps of scenario 7, a Kafka outage (story 4.6).
//!
//! The broker is paused for `W` (`ORG_E2E_OUTAGE`, 10 s by default) and unpaused: the service's readiness fails with the
//! event stream cause, the streams stay open and get keep-alives, the gateway keeps serving and its proof of freshness
//! stays below its bound, and delivery resumes with nothing lost. The timeline is in [`timeline`]; this module holds
//! the bounds of `W`, the verdicts on what the timeline observed, the rig of the real stack and the steps.
//!
//! An outage longer than the gateway's `FRESHNESS_HARD_BOUND` closes the streams through the gateway by design (the
//! spike: a 35 s pause fenced at 30 s and the clients saw the end about 5 s after the unpause). The suite does not
//! assert the opposite, and the bound is never raised to make a run pass.

pub(crate) mod timeline;

use std::time::Duration;

use cucumber::{given, then, when};
use futures_util::future::join_all;
use serde_json::Value;

use super::s1::{TRANSPORTS, broadcast_data, client_label};
use super::support::{DELIVERY, QUIET, expect_silence, poll_until, service_get};
use crate::clients::{ClientError, Extras, Gateway, Resume, Subscription, Transport};
use crate::gateway_seed::http::{Client, Request};
use crate::producer::Draft;
use crate::report::Outage;
use crate::stack::Stack;
use crate::tokens::{Principal, Token};
use crate::world::{Opening, OrgWorld};
use timeline::{HARD_BOUND, NOT_READY, RECOVERY_DEADLINE, Rig, run};

/// The compose file of the service: the source of the two settings that bound `W`.
pub(crate) const SERVICE_COMPOSE: &str = include_str!("../compose/compose.service.yml");
/// The default `W`.
pub(crate) const DEFAULT_WINDOW: Duration = Duration::from_secs(10);
/// The longest `W`: the bound of the gateway (30 s) with a margin of 15 s (the spike: 15 s is safe).
pub(crate) const MAX_WINDOW: Duration = Duration::from_secs(15);
/// How long `W` must exceed `EVENT_TAIL_STALE_AFTER`: the probe fails only after it plus one watermark period of 1 s
/// and the request time of the poll.
pub(crate) const STALE_MARGIN: Duration = Duration::from_secs(3);
/// How long the readiness of the service has to answer 204 after the unpause.
pub(crate) const READY_DEADLINE: Duration = Duration::from_secs(60);
/// The compose service of the broker.
const BROKER: &str = "kafka-tls";
/// The limit of one request of the rig.
const REQUEST_LIMIT: Duration = Duration::from_secs(5);
/// The longest wait of the drop guard for the broker's health: attempts and the pause between two.
const RECOVER_ATTEMPTS: u32 = 60;
const RECOVER_INTERVAL: Duration = Duration::from_secs(1);
/// The route that the rig asks through the gateway: the catalog, which reads no Kafka.
const GATEWAY_ROUTE: &str = "/api/event-types";
const TYPE: &str = "crm.broadcast";

/// The two settings of the service that bound the window and the keep-alive assertion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Bounds {
    /// `EVENT_TAIL_STALE_AFTER`.
    pub(crate) stale_after: Duration,
    /// `STREAM_KEEP_ALIVE`.
    pub(crate) keep_alive: Duration,
}

/// A duration such as `6s`, `500ms` or `2m`.
pub(crate) fn parse_duration(text: &str) -> Result<Duration, String> {
    let text = text.trim();
    let (number, unit) = text
        .find(|c: char| !c.is_ascii_digit())
        .map_or((text, ""), |at| text.split_at(at));
    let value: u64 = number
        .parse()
        .map_err(|_error| format!("{text:?} is not a duration such as 6s"))?;
    match unit {
        "ms" => Ok(Duration::from_millis(value)),
        "s" => Ok(Duration::from_secs(value)),
        "m" => Ok(Duration::from_secs(value.saturating_mul(60))),
        _ => Err(format!("{text:?} is not a duration such as 6s")),
    }
}

impl Bounds {
    /// The bounds from the text of a compose file of the service, read from the environment of
    /// `notification-service`.
    pub(crate) fn of(compose: &str) -> Result<Self, String> {
        let document: Value = yaml_serde::from_str(compose)
            .map_err(|error| format!("harness: compose.service.yml is not YAML: {error}"))?;
        let environment = &document["services"]["notification-service"]["environment"];
        let read = |name: &str| -> Result<Duration, String> {
            environment[name]
                .as_str()
                .ok_or_else(|| format!("harness: compose.service.yml sets no {name}"))
                .and_then(|text| {
                    parse_duration(text).map_err(|error| format!("harness: {name}: {error}"))
                })
        };
        let bounds = Self {
            stale_after: read("EVENT_TAIL_STALE_AFTER")?,
            keep_alive: read("STREAM_KEEP_ALIVE")?,
        };
        bounds.check()?;
        Ok(bounds)
    }

    /// The shortest window that the file admits.
    pub(crate) fn shortest(self) -> Duration {
        self.stale_after.saturating_add(STALE_MARGIN)
    }

    /// The keep-alive assertion needs a keep-alive in every window: at most a third of the shortest window.
    fn check(self) -> Result<(), String> {
        if self.keep_alive.saturating_mul(3) > self.shortest() {
            return Err(format!(
                "harness: STREAM_KEEP_ALIVE ({} ms) is more than a third of the shortest window ({} ms): a stream could see no keep-alive in it",
                self.keep_alive.as_millis(),
                self.shortest().as_millis()
            ));
        }
        Ok(())
    }

    /// `W`: the seconds of `ORG_E2E_OUTAGE`, or [`DEFAULT_WINDOW`]; accepted exactly when
    /// `EVENT_TAIL_STALE_AFTER + 3 s <= W <= 15 s`.
    pub(crate) fn window(self, requested: Option<&str>) -> Result<Duration, String> {
        let window = match requested {
            None => DEFAULT_WINDOW,
            Some(text) => Duration::from_secs(text.trim().parse::<u64>().map_err(|_error| {
                format!("harness: ORG_E2E_OUTAGE is whole seconds, not {text:?}")
            })?),
        };
        if window < self.shortest() || window > MAX_WINDOW {
            return Err(format!(
                "harness: ORG_E2E_OUTAGE is {} s; it must be from {} s (EVENT_TAIL_STALE_AFTER plus {} s) to {} s",
                window.as_secs(),
                self.shortest().as_secs(),
                STALE_MARGIN.as_secs(),
                MAX_WINDOW.as_secs()
            ));
        }
        Ok(window)
    }
}

/// The check of `ORG_E2E_OUTAGE` that the plan runs before any container starts, whether or not scenario 7 is
/// selected: a typo is never a silent green (B10 of the QA of #25).
pub(crate) fn check_setting(requested: Option<&str>) -> Result<(), String> {
    Bounds::of(SERVICE_COMPOSE)?.window(requested).map(drop)
}

/// The sum of the deadlines of the scenario for the window `window` (D8, D14): the delivery of E1, the timeline, the
/// readiness, the delivery of E2 and E3 and of the fourth client, with the windows of silence.
pub(crate) fn deadlines(window: Duration) -> Duration {
    let timeline = window.saturating_add(RECOVERY_DEADLINE);
    [
        DELIVERY,
        timeline,
        READY_DEADLINE,
        DELIVERY,
        DELIVERY,
        QUIET,
        QUIET,
    ]
    .into_iter()
    .fold(Duration::ZERO, Duration::saturating_add)
}

fn seconds(duration: Duration) -> String {
    format!("{:.1} s", duration.as_secs_f64())
}

/// The numbers of an outage in one line, for a fault.
pub(crate) fn numbers(observation: &timeline::Observation) -> String {
    format!(
        "W {} (measured {}), R {}, peak proof age {}, bound {}",
        seconds(observation.window),
        seconds(observation.measured),
        observation
            .recovery
            .map_or_else(|| "not reached".to_owned(), seconds),
        seconds(observation.peak),
        seconds(*HARD_BOUND)
    )
}

/// The ways in which the gateway fenced itself during the outage, empty when it did not: an answer 503, a stream that
/// ended inside the watch, or a proof age at or above the bound.
pub(crate) fn fence_signs(observation: &timeline::Observation) -> Vec<String> {
    let mut signs = Vec::new();
    if observation.fenced_answers > 0 {
        signs.push(format!(
            "{} requests with a valid token were answered 503",
            observation.fenced_answers
        ));
    }
    for (index, log) in observation.streams.iter().enumerate() {
        if let Some(end) = log.end {
            signs.push(format!(
                "stream {} ended {} after the unpause (close code {})",
                stream_name(index),
                if end.before_unpause {
                    "before".to_owned()
                } else {
                    seconds(end.after_unpause)
                },
                crate::clients::close_code_text(end.close_code)
            ));
        }
    }
    if observation.peak >= *HARD_BOUND {
        signs.push("the proof age reached the bound".to_owned());
    }
    signs
}

fn stream_name(index: usize) -> &'static str {
    TRANSPORTS.get(index).map_or("?", |(_transport, name)| name)
}

/// The gateway did not fence itself: no 503, no end of a stream, a proof age below its bound. A fence is blamed on the
/// component `gateway` with the numbers; it is not retried and the bound is not raised.
pub(crate) fn check_not_fenced(observation: &timeline::Observation) -> Result<(), String> {
    let signs = fence_signs(observation);
    if signs.is_empty() {
        return Ok(());
    }
    Err(format!(
        "gateway: the gateway fenced itself during the outage ({}); {}",
        signs.join("; "),
        numbers(observation)
    ))
}

/// The readiness of the service failed inside the window with the event stream cause.
pub(crate) fn check_readiness_failed(observation: &timeline::Observation) -> Result<(), String> {
    if observation.health_failed_at.is_some() {
        return Ok(());
    }
    Err(format!(
        "notification-service: GET /api/health never answered 500 with {NOT_READY:?} inside the window; {}",
        numbers(observation)
    ))
}

/// Every stream got a keep-alive inside the window, and none ended or failed.
pub(crate) fn check_keep_alives(observation: &timeline::Observation) -> Result<(), String> {
    for (index, log) in observation.streams.iter().enumerate() {
        if let Some(fault) = &log.fault {
            return Err(format!("client: stream {}: {fault}", stream_name(index)));
        }
        if log.keep_alives == 0 {
            return Err(format!(
                "notification-service: stream {} received no keep-alive inside the window; {}",
                stream_name(index),
                numbers(observation)
            ));
        }
    }
    Ok(())
}

/// A request with a valid token through the gateway was served inside the window.
pub(crate) fn check_served(observation: &timeline::Observation) -> Result<(), String> {
    if observation.served > 0 {
        return Ok(());
    }
    Err(format!(
        "gateway: no request with a valid token through the gateway was served inside the window; {}",
        numbers(observation)
    ))
}

/// The proof age stayed below the bound and fell below 1.5 s within 20 s of the unpause.
pub(crate) fn check_recovered(observation: &timeline::Observation) -> Result<(), String> {
    if observation.peak >= *HARD_BOUND {
        return Err(format!(
            "gateway: the proof age reached the bound; {}",
            numbers(observation)
        ));
    }
    if observation.recovery.is_none() {
        return Err(format!(
            "gateway: the proof age did not fall below 1.5 s within {} s of the unpause; {}",
            RECOVERY_DEADLINE.as_secs(),
            numbers(observation)
        ));
    }
    Ok(())
}

/// The numbers of the outage for the report; R that was not reached counts as its deadline.
pub(crate) fn outage_of(observation: &timeline::Observation) -> Outage {
    let millis = |duration: Duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX);
    Outage {
        window: millis(observation.measured),
        recovery: millis(observation.recovery.unwrap_or(RECOVERY_DEADLINE)),
        peak_proof_age: millis(observation.peak),
        bound: millis(*HARD_BOUND),
    }
}

/// The rig of the real stack: the compose project, the service, the gateway and its internal listener.
pub(crate) struct LiveRig {
    stack: Stack,
    service: Client,
    internal: Client,
    gateway: Gateway,
    token: Token,
}

impl LiveRig {
    /// The rig of `world`, with the token of user A.
    pub(crate) fn of(world: &OrgWorld) -> Self {
        Self {
            stack: world.stack().clone(),
            service: Client::new(world.endpoints().service, "127.0.0.1", REQUEST_LIMIT),
            internal: Client::new(world.endpoints().internal, "127.0.0.1", REQUEST_LIMIT),
            gateway: world.gateway().clone(),
            token: world.tokens().get(Principal::UserA).clone(),
        }
    }
}

fn fault(component: &'static str, what: impl std::fmt::Display) -> ClientError {
    ClientError {
        component,
        what: what.to_string(),
    }
}

impl Rig for LiveRig {
    async fn pause(&self) -> Result<(), ClientError> {
        self.stack
            .pause(BROKER)
            .await
            .map_err(|error| fault(error.component, error))
    }

    async fn unpause(&self) -> Result<(), ClientError> {
        self.stack
            .unpause(BROKER)
            .await
            .map_err(|error| fault(error.component, error))
    }

    fn recover_now(&self) {
        // The scenario is failing or panicking: say what the recovery found, the teardown and the logs come after it.
        if let Err(error) = self
            .stack
            .recover_blocking(BROKER, RECOVER_ATTEMPTS, RECOVER_INTERVAL)
        {
            eprintln!("e2e-org: the broker could not be recovered after the outage: {error}");
        }
    }

    async fn health(&self) -> Result<(u16, String), ClientError> {
        let request = Request {
            method: "GET",
            target: "/api/health",
            ..Request::default()
        };
        self.service
            .send(&request)
            .await
            .map(|reply| (reply.status, reply.body))
            .map_err(|error| fault("notification-service", format!("GET /api/health: {error}")))
    }

    async fn proof_age(&self) -> Result<Option<Duration>, ClientError> {
        let request = Request {
            method: "GET",
            target: "/internal/freshness",
            ..Request::default()
        };
        let reply = self
            .internal
            .send(&request)
            .await
            .map_err(|error| fault("gateway", format!("GET /internal/freshness: {error}")))?;
        if reply.status != 200 {
            return Err(fault(
                "gateway",
                format!("GET /internal/freshness answered {}", reply.status),
            ));
        }
        let json: Value = serde_json::from_str(&reply.body).map_err(|error| {
            fault(
                "gateway",
                format!("/internal/freshness is not JSON: {error}"),
            )
        })?;
        Ok(json["proofAgeMs"].as_u64().map(Duration::from_millis))
    }

    async fn gateway_status(&self) -> Result<u16, ClientError> {
        let extras = Extras {
            token: Some(&self.token),
            ..Extras::default()
        };
        self.gateway
            .get(GATEWAY_ROUTE, extras)
            .await
            .map(|reply| reply.status)
    }
}

fn outage_note(world: &OrgWorld) -> timeline::Observation {
    let text = world
        .noted("observation")
        .unwrap_or_else(|| panic!("harness: no step ran the outage"));
    serde_json::from_str(text).unwrap_or_else(|error| panic!("harness: the observation: {error}"))
}

fn names_of_streams() -> Vec<String> {
    TRANSPORTS
        .iter()
        .map(|(_transport, name)| client_label("A", name))
        .collect()
}

fn subscription_of(world: &OrgWorld) -> Subscription {
    Subscription {
        types: vec![TYPE.to_owned()],
        user_id: Some(world.subject(Principal::UserA)),
        project_id: None,
    }
}

#[given(
    "user A has an SSE, a WebSocket and a GraphQL stream open through the gateway for the outage"
)]
async fn the_streams_are_open(world: &mut OrgWorld) {
    let bounds = Bounds::of(SERVICE_COMPOSE).unwrap_or_else(|error| panic!("{error}"));
    let window = bounds
        .window(world.outage_setting())
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(
        crate::tokens::budget_fits(deadlines(window), Duration::ZERO),
        "harness: the deadlines of scenario 7 ({} s) leave less than the margin of the token lifetime",
        deadlines(window).as_secs()
    );
    world.note("window-ms", window.as_millis().to_string());
    for (transport, name) in TRANSPORTS {
        let subscription = subscription_of(world);
        let label = client_label("A", name);
        world
            .open_client_with(
                transport,
                Principal::UserA,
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

async fn write_broadcast(world: &mut OrgWorld, label: &str) {
    let draft = Draft {
        event_type: TYPE.to_owned(),
        user_id: None,
        project_id: None,
        data: broadcast_data(label, label, "info"),
    };
    let written = world
        .produce(&draft)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    world.note(label, written.id);
}

#[when("the stand-in producer writes the first broadcast E1")]
async fn writes_e1(world: &mut OrgWorld) {
    write_broadcast(world, "E1").await;
}

fn noted(world: &OrgWorld, key: &str) -> String {
    world
        .noted(key)
        .unwrap_or_else(|| panic!("harness: no step kept {key:?}"))
        .to_owned()
}

#[then("all three streams deliver E1")]
async fn all_deliver_e1(world: &mut OrgWorld) {
    let id = noted(world, "E1");
    let frames = join_all(
        world
            .clients_mut()
            .map(|client| client.next_frame(DELIVERY)),
    )
    .await;
    for (name, frame) in names_of_streams().iter().zip(frames) {
        let frame = frame.unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(
            frame.envelope_id(),
            Some(id.as_str()),
            "notification-service: {name} did not deliver E1"
        );
    }
    // The stream id of E1 on the SSE stream: the fourth client resumes after it.
    let sse = world.client_named(&client_label("A", "SSE"));
    let stream_id = sse.last_id().expect("E1 carried a stream id").to_owned();
    world.note("E1-stream-id", stream_id);
}

#[when("the broker is paused for the window and unpaused")]
async fn the_outage(world: &mut OrgWorld) {
    let window = Duration::from_millis(
        noted(world, "window-ms")
            .parse()
            .expect("harness: the window"),
    );
    let rig = LiveRig::of(world);
    let mut streams: Vec<_> = world.clients_mut().collect();
    let observation = run(&rig, &mut streams, window)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    world.record_outage(outage_of(&observation));
    world.report_note(numbers(&observation));
    world.note(
        "observation",
        serde_json::to_string(&observation).expect("harness: an observation is JSON"),
    );
}

#[then("the gateway did not fence itself")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
fn the_gateway_did_not_fence(world: &mut OrgWorld) {
    check_not_fenced(&outage_note(world)).unwrap_or_else(|error| panic!("{error}"));
}

#[then("the readiness of the service failed inside the window with the event stream cause")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
fn readiness_failed(world: &mut OrgWorld) {
    check_readiness_failed(&outage_note(world)).unwrap_or_else(|error| panic!("{error}"));
}

#[then("every stream received a keep-alive inside the window")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
fn keep_alives_arrived(world: &mut OrgWorld) {
    check_keep_alives(&outage_note(world)).unwrap_or_else(|error| panic!("{error}"));
}

#[then("a request with a valid token was served through the gateway inside the window")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
fn a_request_was_served(world: &mut OrgWorld) {
    check_served(&outage_note(world)).unwrap_or_else(|error| panic!("{error}"));
}

#[then("the proof age stayed below the bound and fell below 1.5 s after the unpause")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
fn the_proof_recovered(world: &mut OrgWorld) {
    check_recovered(&outage_note(world)).unwrap_or_else(|error| panic!("{error}"));
}

#[then("the readiness of the service answers 204 within 60 seconds")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
async fn readiness_returns(world: &mut OrgWorld) {
    let world_ref = &*world;
    poll_until(
        READY_DEADLINE,
        "GET /api/health answering 204",
        async || {
            let (status, _body) = service_get(world_ref, "/api/health").await.ok()?;
            (status == 204).then_some(())
        },
    )
    .await
    .unwrap_or_else(|error| panic!("notification-service: {error}"));
}

#[when("the stand-in producer writes the broadcasts E2 and E3")]
async fn writes_e2_and_e3(world: &mut OrgWorld) {
    write_broadcast(world, "E2").await;
    write_broadcast(world, "E3").await;
}

/// Reads two frames of `client` within one deadline each and checks that they are `first` and `second`, in order.
async fn two_in_order(
    client: &mut crate::clients::EventClient,
    name: &str,
    ids: [&str; 2],
) -> Result<(), String> {
    for want in ids {
        let frame = client
            .next_frame(DELIVERY)
            .await
            .map_err(|error| format!("{name}: {error}"))?;
        if frame.envelope_id() != Some(want) {
            return Err(format!(
                "notification-service: {name} received {:?} where {want} was due",
                frame.envelope_id()
            ));
        }
    }
    Ok(())
}

#[then("all three streams deliver E2 and E3 once each and in order")]
async fn all_deliver_e2_e3(world: &mut OrgWorld) {
    let (e2, e3) = (noted(world, "E2"), noted(world, "E3"));
    let names = names_of_streams();
    let results = join_all(
        world
            .clients_mut()
            .zip(&names)
            .map(|(client, name)| two_in_order(client, name, [&e2, &e3])),
    )
    .await;
    for result in results {
        result.unwrap_or_else(|error| panic!("{error}"));
    }
    let quiet = join_all(
        world
            .clients_mut()
            .map(|client| expect_silence(client, QUIET)),
    )
    .await;
    for (name, result) in names.iter().zip(quiet) {
        result.unwrap_or_else(|error| {
            panic!("notification-service: {name} received more than E2 and E3: {error}")
        });
    }
}

#[then("a fourth client with the Last-Event-ID of E1 receives exactly E2 and E3")]
async fn the_fourth_client(world: &mut OrgWorld) {
    let (e2, e3) = (noted(world, "E2"), noted(world, "E3"));
    let resume = Resume::LastEventId(noted(world, "E1-stream-id"));
    let subscription = subscription_of(world);
    world
        .open_client_with(
            Transport::Sse,
            Principal::UserA,
            &subscription,
            Opening {
                resume: Some(&resume),
                name: Some("fourth client"),
                ..Opening::default()
            },
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let client = world.client_named("fourth client");
    two_in_order(client, "fourth client", [&e2, &e3])
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    expect_silence(client, QUIET).await.unwrap_or_else(|error| {
        panic!("notification-service: the fourth client received more than E2 and E3: {error}")
    });
}
