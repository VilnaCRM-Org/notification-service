//! The world of one scenario: its principals, its ids and its clients (story 3.2a).
//!
//! The pieces that every scenario shares (the run directory, the principals, the endpoints, the recorder and the
//! result of the seed) are made once by the runner and held in a [`Suite`]; a world holds the part that belongs to
//! one scenario: its tokens, its open clients and the ids that it made.

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use crate::clients::{ClientError, Connect, EventClient, Gateway, Resume, Subscription, Transport};
use crate::contract::{Kit, Registry};
use crate::gateway_seed::Seeded;
use crate::gateway_seed::http::Reply;
use crate::producer::{self, Draft, KrafkaBroker, ProducerError, StandIn, SystemSource, Written};
use crate::recorder::Recorder;
use crate::report::Outage;
use crate::report::collect::Extras;
use crate::stack::Stack;
use crate::tokens::{
    Clock, Credentials, Principal, RunnerStderr, StderrSink, TokenError, Tokens, WallClock,
};
use tokio::sync::OnceCell;
use tokio::time::Instant;

/// The service name of the administrator, the subject of its token.
pub(crate) const ADMINISTRATOR: &str = "org-admin";
/// The service name of the operator.
pub(crate) const OPERATOR: &str = "org-operator";
/// The service name of the principal without a role.
pub(crate) const NOBODY: &str = "org-nobody";

/// The published ports of the stack and of the recorder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Ports {
    /// The data plane of the gateway (`ORG_E2E_GATEWAY_PORT`).
    pub(crate) gateway: u16,
    /// The control plane of IAM (`ORG_E2E_IAM_PORT`).
    pub(crate) iam: u16,
    /// The service itself (`ORG_E2E_SERVICE_PORT`).
    pub(crate) service: u16,
    /// The TLS and SCRAM listener of the broker (`ORG_E2E_KAFKA_PORT`).
    pub(crate) broker: u16,
    /// The recorder, the upstream of the gateway (`ORG_E2E_RECORDER_PORT`).
    pub(crate) recorder: u16,
    /// The internal listener of the gateway, which serves `/internal/freshness` (`ORG_E2E_GATEWAY_INTERNAL_PORT`).
    pub(crate) internal: u16,
}

impl Ports {
    /// The ports of the environment `lookup` reads; each default is the one of the compose files.
    pub(crate) fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let port = |name: &str, default: u16| {
            lookup(name).map_or(Ok(default), |text| match text.trim().parse::<u16>() {
                Ok(port) if port > 0 => Ok(port),
                _ => Err(format!("{name} is not a port number (1 to 65535): {text}")),
            })
        };
        Ok(Self {
            gateway: port("ORG_E2E_GATEWAY_PORT", 18443)?,
            iam: port("ORG_E2E_IAM_PORT", 18082)?,
            service: port("ORG_E2E_SERVICE_PORT", 18081)?,
            broker: port("ORG_E2E_KAFKA_PORT", 19097)?,
            recorder: port("ORG_E2E_RECORDER_PORT", 18095)?,
            internal: port("ORG_E2E_GATEWAY_INTERNAL_PORT", 19090)?,
        })
    }
}

/// Where everything is, as the runner reaches it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Endpoints {
    /// The data plane of the gateway.
    pub(crate) gateway: SocketAddr,
    /// The control plane of IAM.
    pub(crate) iam: SocketAddr,
    /// The service.
    pub(crate) service: SocketAddr,
    /// The broker.
    pub(crate) broker: SocketAddr,
    /// The recorder.
    pub(crate) recorder: SocketAddr,
    /// The internal listener of the gateway.
    pub(crate) internal: SocketAddr,
}

impl Endpoints {
    /// The endpoints of `ports` on loopback, with the recorder where it listens.
    pub(crate) const fn new(ports: Ports, recorder: SocketAddr) -> Self {
        let loopback = IpAddr::V4(Ipv4Addr::LOCALHOST);
        Self {
            gateway: SocketAddr::new(loopback, ports.gateway),
            iam: SocketAddr::new(loopback, ports.iam),
            service: SocketAddr::new(loopback, ports.service),
            broker: SocketAddr::new(loopback, ports.broker),
            recorder,
            internal: SocketAddr::new(loopback, ports.internal),
        }
    }
}

/// The subjects of the principals.
#[derive(Debug, Clone, PartialEq, Eq)]
#[expect(
    clippy::struct_field_names,
    reason = "the fields are the users of the lines `ORG_E2E_USER_<X>_ID` of `principals.env`"
)]
pub(crate) struct Principals {
    /// The user id of user A.
    pub(crate) user_a: String,
    /// The user id of user B.
    pub(crate) user_b: String,
    /// The user id of user C, the user whose session scenario 6 revokes.
    pub(crate) user_c: String,
}

impl Principals {
    /// Reads `principals.env` of the run directory `run_dir`, which `scripts/e2e-org-credentials.sh init` wrote.
    pub(crate) fn read(run_dir: &Path) -> Result<Self, String> {
        let path = run_dir.join("principals.env");
        let text = std::fs::read_to_string(&path)
            .map_err(|error| format!("{} cannot be read: {error}", path.display()))?;
        Self::parse(&text)
    }

    /// The ids of the lines `ORG_E2E_USER_A_ID=`, `ORG_E2E_USER_B_ID=` and `ORG_E2E_USER_C_ID=` of `text`.
    pub(crate) fn parse(text: &str) -> Result<Self, String> {
        let value = |name: &str| {
            text.lines()
                .find_map(|line| {
                    line.strip_prefix(name)
                        .and_then(|rest| rest.strip_prefix('='))
                })
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .map(str::to_owned)
                .ok_or_else(|| format!("principals.env has no {name}"))
        };
        Ok(Self {
            user_a: value("ORG_E2E_USER_A_ID")?,
            user_b: value("ORG_E2E_USER_B_ID")?,
            user_c: value("ORG_E2E_USER_C_ID")?,
        })
    }
}

/// What every scenario shares, made once by the runner before the first scenario.
#[derive(Debug)]
pub(crate) struct Suite {
    /// The directory of the run.
    pub(crate) run_dir: PathBuf,
    /// The users.
    pub(crate) principals: Principals,
    /// The addresses.
    pub(crate) endpoints: Endpoints,
    /// The credentials script of the run.
    pub(crate) credentials: Credentials,
    /// The recorder, which logs what reaches the service through the gateway.
    pub(crate) recorder: Recorder,
    /// The ids that the seed made.
    pub(crate) seeded: Seeded,
    /// The registry of event types, which the preflight read.
    pub(crate) registry: Arc<Registry>,
    /// The conformance kit, whose samples agree with the envelope rules.
    pub(crate) kit: Arc<Kit>,
    /// The compose project, which scenario 7 pauses the broker of.
    pub(crate) stack: Stack,
    /// The window of the outage of scenario 7 in seconds (`ORG_E2E_OUTAGE`), when the run sets one.
    pub(crate) outage_window: Option<String>,
    /// The stand-in producer, connected by the first scenario that writes an event and closed after the last one.
    pub(crate) stand_in: OnceCell<StandIn<KrafkaBroker, SystemSource>>,
}

impl Suite {
    /// The stand-in over a new connection to the broker.
    async fn connect_stand_in(&self) -> Result<StandIn<KrafkaBroker, SystemSource>, ProducerError> {
        let broker = KrafkaBroker::connect(self.endpoints.broker, &self.run_dir).await?;
        StandIn::new(
            Arc::clone(&self.registry),
            Arc::clone(&self.kit),
            broker,
            SystemSource,
        )
    }

    /// Closes the connection of the stand-in, when a scenario opened one.
    pub(crate) async fn close(&self) {
        if let Some(stand_in) = self.stand_in.get() {
            stand_in.close().await;
        }
    }
}

static SUITE: OnceLock<Arc<Suite>> = OnceLock::new();

/// Makes `suite` the one that every world uses; false when one was set already.
pub(crate) fn install(suite: Arc<Suite>) -> bool {
    SUITE.set(suite).is_ok()
}

/// How a client opens beyond its transport, principal and subscription.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Opening<'a> {
    /// Where the connection resumes.
    pub(crate) resume: Option<&'a Resume>,
    /// The `Origin` header of a page of the CRM.
    pub(crate) origin: Option<&'a str>,
    /// The name of the client in the scenario (see [`OrgWorld::client_named`]); a name that is in use is replaced.
    pub(crate) name: Option<&'a str>,
    /// Further request headers, by the names to send (scenario 3 forges identity headers).
    pub(crate) headers: &'a [(&'a str, &'a str)],
}

/// The world of one scenario.
#[derive(Debug, cucumber::World)]
#[world(init = Self::installed)]
pub(crate) struct OrgWorld {
    suite: Arc<Suite>,
    gateway: Gateway,
    tokens: Option<Tokens>,
    clients: Vec<Option<EventClient>>,
    names: BTreeMap<String, usize>,
    notes: BTreeMap<String, String>,
    reply: Option<Reply>,
    started: Instant,
    producer_label: Option<&'static str>,
    outage: Option<Outage>,
    report_notes: Vec<String>,
    marks: BTreeMap<String, Instant>,
}

impl OrgWorld {
    /// A world on the suite that the runner installed.
    pub(crate) fn installed() -> Self {
        let suite = SUITE
            .get()
            .cloned()
            .expect("the runner installs the suite before the first scenario");
        Self::on(suite)
    }

    /// A world on `suite`.
    pub(crate) fn on(suite: Arc<Suite>) -> Self {
        Self {
            gateway: Gateway::new(suite.endpoints.gateway),
            suite,
            tokens: None,
            clients: Vec::new(),
            names: BTreeMap::new(),
            notes: BTreeMap::new(),
            reply: None,
            started: Instant::now(),
            producer_label: None,
            outage: None,
            report_notes: Vec::new(),
            marks: BTreeMap::new(),
        }
    }

    /// The window of the outage that the run asks for, in seconds.
    pub(crate) fn outage_setting(&self) -> Option<&str> {
        self.suite.outage_window.as_deref()
    }

    /// The endpoints.
    pub(crate) fn endpoints(&self) -> &Endpoints {
        &self.suite.endpoints
    }

    /// The compose project of the run.
    pub(crate) fn stack(&self) -> &Stack {
        &self.suite.stack
    }

    /// The recorder of the run.
    pub(crate) fn recorder(&self) -> &Recorder {
        &self.suite.recorder
    }

    /// The gateway.
    pub(crate) const fn gateway(&self) -> &Gateway {
        &self.gateway
    }

    /// The subject of `principal`: a user id, or the name of a service principal.
    pub(crate) fn subject(&self, principal: Principal) -> String {
        match principal {
            Principal::UserA => self.suite.principals.user_a.clone(),
            Principal::UserB => self.suite.principals.user_b.clone(),
            Principal::UserC => self.suite.principals.user_c.clone(),
            Principal::Administrator => ADMINISTRATOR.to_owned(),
            Principal::Operator => OPERATOR.to_owned(),
            Principal::Nobody => NOBODY.to_owned(),
        }
    }

    /// Mints the tokens of every principal again; the `before` hook of the runner calls it, and a scenario that
    /// reconnects after more than five minutes calls it too. A failure is the component `harness`.
    pub(crate) async fn refresh_tokens(&mut self) -> Result<(), TokenError> {
        self.refresh_tokens_with(&WallClock, &mut RunnerStderr)
            .await
    }

    /// [`Self::refresh_tokens`] with the clock and the sink of the standard error of the script given.
    pub(crate) async fn refresh_tokens_with(
        &mut self,
        clock: &dyn Clock,
        stderr: &mut dyn StderrSink,
    ) -> Result<(), TokenError> {
        let tokens = Tokens::mint_all(&self.suite.credentials, clock, stderr).await?;
        self.tokens = Some(tokens);
        Ok(())
    }

    /// The tokens of the scenario.
    pub(crate) fn tokens(&self) -> &Tokens {
        self.tokens
            .as_ref()
            .expect("the before hook mints the tokens")
    }

    /// Opens a client of `transport` for `principal` and keeps it; the number is its place for [`Self::client`].
    pub(crate) async fn open_client(
        &mut self,
        transport: Transport,
        principal: Principal,
        subscription: &Subscription,
    ) -> Result<usize, ClientError> {
        self.open_client_with(transport, principal, subscription, Opening::default())
            .await
    }

    /// [`Self::open_client`] with a resume point, an origin or a name.
    pub(crate) async fn open_client_with(
        &mut self,
        transport: Transport,
        principal: Principal,
        subscription: &Subscription,
        opening: Opening<'_>,
    ) -> Result<usize, ClientError> {
        let token = self.tokens().get(principal).clone();
        let none = Resume::None;
        let connect = Connect {
            token: &token,
            subscription,
            resume: opening.resume.unwrap_or(&none),
            origin: opening.origin,
            headers: opening.headers,
        };
        let since = Instant::now();
        let client = EventClient::open_from(&self.gateway, transport, &connect)
            .await
            .map_err(|error| self.attributed(error, since))?;
        self.clients.push(Some(client));
        let index = self.clients.len().saturating_sub(1);
        if let Some(name) = opening.name {
            self.names.insert(name.to_owned(), index);
        }
        Ok(index)
    }

    /// The error of an open through the gateway, named after the evidence: a 502 while the recorder could not reach the
    /// service is the service's, a problem document of the gateway names what it waits on (`attribution`).
    fn attributed(&self, mut error: ClientError, since: Instant) -> ClientError {
        if error.component == "gateway"
            && let Some(component) = crate::attribution::of_refusal(
                &error.what,
                self.suite.recorder.forward_failed_since(since),
            )
        {
            error.component = component;
        }
        error
    }

    /// Opens an SSE client of `principal` on the service itself, not through the gateway, with `headers` as the only
    /// identity that the service gets (scenario 6 holds a stream that the gateway cannot end).
    pub(crate) async fn open_client_on_service(
        &mut self,
        principal: Principal,
        subscription: &Subscription,
        headers: &[(&str, &str)],
        name: &str,
    ) -> Result<usize, ClientError> {
        let token = self.tokens().get(principal).clone();
        let none = Resume::None;
        let connect = Connect {
            token: &token,
            subscription,
            resume: &none,
            origin: None,
            headers,
        };
        let direct = Gateway::new(self.suite.endpoints.service);
        let client = EventClient::open_from(&direct, Transport::Sse, &connect).await?;
        self.clients.push(Some(client));
        let index = self.clients.len().saturating_sub(1);
        self.names.insert(name.to_owned(), index);
        Ok(index)
    }

    /// The open client number `index`.
    pub(crate) fn client(&mut self, index: usize) -> &mut EventClient {
        self.clients
            .get_mut(index)
            .and_then(Option::as_mut)
            .expect("the client is open")
    }

    /// The open client that was opened under `name`.
    pub(crate) fn client_named(&mut self, name: &str) -> &mut EventClient {
        let index = *self
            .names
            .get(name)
            .unwrap_or_else(|| panic!("no client is named {name:?}"));
        self.client(index)
    }

    /// Closes the client that was opened under `name` and forgets the name.
    pub(crate) async fn close_client_named(&mut self, name: &str) {
        let index = self
            .names
            .remove(name)
            .unwrap_or_else(|| panic!("no client is named {name:?}"));
        if let Some(client) = self.clients.get_mut(index).and_then(Option::take) {
            client.close().await;
        }
    }

    /// Every open client, in the order they were opened.
    pub(crate) fn clients_mut(&mut self) -> impl Iterator<Item = &mut EventClient> {
        self.clients.iter_mut().flatten()
    }

    /// How many clients are open.
    pub(crate) fn open_clients(&self) -> usize {
        self.clients.iter().flatten().count()
    }

    /// Keeps `value` under `key` for a later step of the scenario.
    pub(crate) fn note(&mut self, key: &str, value: impl Into<String>) {
        self.notes.insert(key.to_owned(), value.into());
    }

    /// What a step kept under `key`.
    pub(crate) fn noted(&self, key: &str) -> Option<&str> {
        self.notes.get(key).map(String::as_str)
    }

    /// Marks the instant that it is now under `key`, for [`Self::since`].
    pub(crate) fn mark(&mut self, key: &str) {
        self.marks.insert(key.to_owned(), Instant::now());
    }

    /// The time since [`Self::mark`] was called with `key`; a key that was never marked is a fault of the harness.
    pub(crate) fn since(&self, key: &str) -> std::time::Duration {
        self.marks
            .get(key)
            .unwrap_or_else(|| panic!("harness: no step marked {key:?}"))
            .elapsed()
    }

    /// Keeps the answer of the last request, for the steps that read it.
    pub(crate) fn keep_reply(&mut self, reply: Reply) {
        self.reply = Some(reply);
    }

    /// The answer that the last step kept.
    pub(crate) fn reply(&self) -> &Reply {
        self.reply.as_ref().expect("a step kept an answer")
    }

    /// When the scenario began: the recorder is asked about what reached the service from then on.
    pub(crate) const fn started(&self) -> Instant {
        self.started
    }

    /// Records the numbers of the outage of scenario 7 for the report.
    pub(crate) fn record_outage(&mut self, outage: Outage) {
        self.outage = Some(outage);
    }

    /// Adds a line that the report shows under the observations of the scenario.
    pub(crate) fn report_note(&mut self, line: impl Into<String>) {
        self.report_notes.push(line.into());
    }

    /// What the report takes from the world when its scenario ends: the producer label, the outage numbers and the
    /// observations.
    pub(crate) fn extras(&self) -> Extras {
        Extras {
            producer: self.producer_label.map(str::to_owned),
            outage: self.outage,
            notes: self.report_notes.clone(),
        }
    }

    /// Writes one event with the stand-in producer, which connects on the first call and labels the world
    /// `producer=stand-in`.
    pub(crate) async fn produce(&mut self, draft: &Draft) -> Result<Written, ProducerError> {
        self.producer_label = Some(producer::LABEL);
        let suite = Arc::clone(&self.suite);
        let stand_in = suite
            .stand_in
            .get_or_try_init(|| suite.connect_stand_in())
            .await?;
        stand_in.produce(draft).await
    }

    /// Closes every client; the `after` hook of the runner calls it.
    pub(crate) async fn close_clients(&mut self) {
        self.names.clear();
        for client in std::mem::take(&mut self.clients).into_iter().flatten() {
            client.close().await;
        }
    }
}
