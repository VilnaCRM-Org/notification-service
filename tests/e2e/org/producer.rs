//! The stand-in producer that writes the envelopes of the producer contract to the broker (story 3.2b).
//!
//! It follows `docs/producer-contract.md`: a lowercase UUID version 7 as `id`, `occurredAt` in UTC with `Z`, the
//! registered `type`, the scope members that the registry says, `data` that follows the schema of the type, and the
//! settings `acks=all` with an idempotent producer and no transactions. An envelope that the rules of
//! `producer-kit/manifest.json` refuse is never written. Every use is labelled `producer=stand-in`: the stand-in is
//! not the pinned producer (D9).

use std::fmt;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use krafka::Kafka;
use krafka::auth::{AuthConfig, TlsConfig};
use krafka::producer::{Acks, Producer, Record as KafkaRecord};
use serde_json::{Map, Value};
use tokio::sync::{mpsc, oneshot};
use uuid::{Builder, Uuid};

use crate::contract::{Kit, Registry, check_envelope};

/// The component of a failed write.
pub(crate) const COMPONENT: &str = "producer";
/// The value of the label `producer=` of the report.
pub(crate) const LABEL: &str = "stand-in";
/// The topic of the deployment.
pub(crate) const TOPIC: &str = "notifications";
/// The SCRAM user of the stand-in (`kafka-init` of `compose.kafka.yml`).
pub(crate) const USER: &str = "org-producer";
/// How long a write may wait for its acknowledgement.
pub(crate) const ACK_LIMIT: Duration = Duration::from_secs(15);
/// How long the connection may take.
pub(crate) const CONNECT_LIMIT: Duration = Duration::from_secs(15);
/// How long the enqueue of a record may block (the queue of the producer is full, or the broker is paused).
const ENQUEUE_LIMIT: Duration = Duration::from_secs(15);
/// How long a caller waits for the task of the connection to answer a write: the enqueue, the acknowledgement and
/// a margin.
pub(crate) const SEND_LIMIT: Duration = Duration::from_secs(35);
/// How long a caller waits for the task of the connection to open and to close.
const SESSION_LIMIT: Duration = Duration::from_secs(35);

/// A failure of the producer, in the form of the report (D15).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProducerError {
    /// The component that failed: `producer`, or `kafka` for a record that the broker did not answer in time.
    pub(crate) component: &'static str,
    /// Why the envelope was refused or not written; it never holds a password.
    pub(crate) what: String,
}

impl ProducerError {
    /// A failure of the broker itself (it did not answer or refused the connection): the component `kafka`.
    fn broker(what: impl Into<String>) -> Self {
        Self {
            component: "kafka",
            what: what.into(),
        }
    }

    fn new(what: impl Into<String>) -> Self {
        Self {
            component: COMPONENT,
            what: what.into(),
        }
    }
}

impl fmt::Display for ProducerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.component, self.what)
    }
}

impl std::error::Error for ProducerError {}

impl From<crate::contract::ContractError> for ProducerError {
    fn from(error: crate::contract::ContractError) -> Self {
        Self::new(error.what)
    }
}

/// The settings of the producer of the contract (`docs/producer-contract.md`, "Kafka settings producers must use").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Settings {
    /// `acks=all`.
    pub(crate) acks: Acks,
    /// `enable.idempotence=true`.
    pub(crate) idempotent: bool,
    /// Whether the producer writes in transactions: the stand-in does not.
    pub(crate) transactional: bool,
}

/// The settings of the stand-in.
pub(crate) const SETTINGS: Settings = Settings {
    acks: Acks::All,
    idempotent: true,
    transactional: false,
};

/// One record for the broker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Record {
    /// The topic.
    pub(crate) topic: String,
    /// The record value: the envelope as UTF-8 JSON.
    pub(crate) value: Vec<u8>,
}

/// The connection to the broker that the stand-in writes through.
pub(crate) trait Broker: Sync {
    /// Writes `record` and waits for the acknowledgement of the broker.
    fn send(&self, record: Record) -> impl Future<Output = Result<(), String>> + Send;
    /// Closes the connection.
    fn close(&self) -> impl Future<Output = ()> + Send;
}

/// The clock and the random bytes of the envelopes.
pub(crate) trait Source: Sync {
    /// Milliseconds since the Unix epoch.
    fn unix_millis(&self) -> u64;
    /// Ten random bytes.
    fn random(&self) -> [u8; 10];
}

/// The wall clock and the random bytes of a version 4 UUID.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SystemSource;

impl Source for SystemSource {
    #[expect(
        clippy::disallowed_methods,
        reason = "the stand-in's clock is the clock of the machine that runs the suite, as a real producer's is"
    )]
    fn unix_millis(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |elapsed| {
                u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
            })
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the random bytes of the envelope id come from a version 4 UUID, as the contract allows"
    )]
    fn random(&self) -> [u8; 10] {
        let bytes = *Uuid::new_v4().as_bytes();
        let mut random = [0; 10];
        random.copy_from_slice(bytes.get(..10).unwrap_or(&[0; 10]));
        random
    }
}

/// What a scenario wants written.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Draft {
    /// The registered type.
    pub(crate) event_type: String,
    /// `userId`, present exactly when the scope of the type says so.
    pub(crate) user_id: Option<String>,
    /// `projectId`, present exactly when the scope of the type says so.
    pub(crate) project_id: Option<String>,
    /// `data`, which follows the schema of the type.
    pub(crate) data: Value,
}

/// What was written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Written {
    /// The `id` of the envelope.
    pub(crate) id: String,
    /// The record value.
    pub(crate) value: String,
}

/// The stand-in producer.
#[derive(Debug)]
pub(crate) struct StandIn<B, S> {
    registry: Arc<Registry>,
    kit: Arc<Kit>,
    broker: B,
    source: S,
}

impl<B: Broker, S: Source> StandIn<B, S> {
    /// A producer over `broker`. Every sample of the kit is run through the envelope rules first: a disagreement is a
    /// failure, so that a producer that does not follow the rules is never made.
    pub(crate) fn new(
        registry: Arc<Registry>,
        kit: Arc<Kit>,
        broker: B,
        source: S,
    ) -> Result<Self, ProducerError> {
        kit.verify()?;
        Ok(Self {
            registry,
            kit,
            broker,
            source,
        })
    }

    /// Builds the envelope of `draft` and checks it, without writing it.
    pub(crate) fn envelope(&self, draft: &Draft) -> Result<Written, ProducerError> {
        let name = draft.event_type.as_str();
        let registered = self
            .registry
            .get(name)
            .ok_or_else(|| ProducerError::new(format!("the type {name} is not registered")))?;
        if draft.user_id.is_some() != registered.scope.has_user()
            || draft.project_id.is_some() != registered.scope.has_project()
        {
            return Err(ProducerError::new(format!(
                "the scope of {name} is {:?}: userId and projectId are present exactly when it says so",
                registered.scope
            )));
        }
        crate::contract::validate(&registered.schema, &draft.data)
            .map_err(|error| ProducerError::new(format!("data of {name}: {error}")))?;
        let millis = self.source.unix_millis();
        let id = envelope_id(millis, &self.source.random());
        let mut members = Map::new();
        members.insert("id".to_owned(), Value::String(id.clone()));
        members.insert("type".to_owned(), Value::String(name.to_owned()));
        members.insert("occurredAt".to_owned(), Value::String(occurred_at(millis)?));
        if let Some(user) = &draft.user_id {
            members.insert("userId".to_owned(), Value::String(user.clone()));
        }
        if let Some(project) = &draft.project_id {
            members.insert("projectId".to_owned(), Value::String(project.clone()));
        }
        members.insert("data".to_owned(), draft.data.clone());
        let value = serde_json::to_string(&Value::Object(members)).map_err(|error| {
            ProducerError::new(format!("the envelope cannot be written: {error}"))
        })?;
        check_envelope(value.as_bytes(), self.kit.max_bytes).map_err(|refusal| {
            ProducerError::new(format!("the envelope rules refuse it: {refusal}"))
        })?;
        Ok(Written { id, value })
    }

    /// Writes one event and waits for the acknowledgement of the broker.
    pub(crate) async fn produce(&self, draft: &Draft) -> Result<Written, ProducerError> {
        let written = self.envelope(draft)?;
        let record = Record {
            topic: TOPIC.to_owned(),
            value: written.value.clone().into_bytes(),
        };
        self.broker
            .send(record)
            .await
            .map_err(|error| ProducerError {
                component: crate::attribution::of_producer(&error),
                what: format!("the record was not acknowledged: {error}"),
            })?;
        Ok(written)
    }

    /// Closes the connection to the broker.
    pub(crate) async fn close(&self) {
        self.broker.close().await;
    }
}

/// A lowercase UUID of version 7 (variant bits `10`) for the time `millis`.
pub(crate) fn envelope_id(millis: u64, random: &[u8; 10]) -> String {
    Builder::from_unix_timestamp_millis(millis, random)
        .into_uuid()
        .hyphenated()
        .to_string()
}

/// The time `millis` in UTC with a `Z`.
fn occurred_at(millis: u64) -> Result<String, ProducerError> {
    let millis =
        i64::try_from(millis).map_err(|_error| ProducerError::new("the clock is out of range"))?;
    jiff::Timestamp::from_millisecond(millis)
        .map(|time| time.to_string())
        .map_err(|error| ProducerError::new(format!("the clock is out of range: {error}")))
}

/// What the task of the connection is asked to do.
pub(crate) enum Request {
    Send(Record, oneshot::Sender<Result<(), String>>),
    Close(oneshot::Sender<()>),
}

/// The broker of the run, over `krafka` with TLS from the private CA of the run and SCRAM as `org-producer`. The
/// producer lives in a task of its own and the broker talks to it through a channel, so that the world of a scenario
/// holds no value that has to be dropped at a particular place.
#[derive(Debug)]
pub(crate) struct KrafkaBroker {
    pub(crate) requests: mpsc::Sender<Request>,
    /// How long a write may wait for its answer.
    pub(crate) limit: Duration,
}

impl KrafkaBroker {
    /// Connects to the broker at `address` with the CA and the SCRAM password of the run directory `run_dir`.
    pub(crate) async fn connect(
        address: SocketAddr,
        run_dir: &Path,
    ) -> Result<Self, ProducerError> {
        let password =
            std::fs::read_to_string(run_dir.join("kafka-password")).map_err(|error| {
                ProducerError::new(format!("kafka-password cannot be read: {error}"))
            })?;
        let ca = run_dir.join("kafka-ca/ca.pem");
        let security = AuthConfig::sasl_scram_sha512(USER, password.trim())
            .with_tls(TlsConfig::new().with_ca_cert(ca.to_string_lossy().into_owned()));
        // The certificate of the broker names `localhost`, which the broker also advertises.
        let bootstrap = format!("localhost:{}", address.port());
        let (requests, receiver) = mpsc::channel(16);
        let (ready, started) = oneshot::channel();
        tokio::spawn(session(bootstrap, security, ready, receiver));
        tokio::time::timeout(SESSION_LIMIT, started)
            .await
            .map_err(|_elapsed| ProducerError::new("the connection did not open in time"))?
            .map_err(|_closed| ProducerError::new("the connection task ended"))??;
        Ok(Self {
            requests,
            limit: SEND_LIMIT,
        })
    }
}

/// The connection to the broker and its producer.
async fn open(bootstrap: String, security: AuthConfig) -> Result<(Kafka, Producer), ProducerError> {
    let connect = Kafka::builder(bootstrap)
        .client_id("org-e2e-stand-in")
        .security(security)
        .request_timeout(ACK_LIMIT)
        .connect_timeout(CONNECT_LIMIT)
        .connect();
    let kafka = tokio::time::timeout(CONNECT_LIMIT, connect)
        .await
        .map_err(|_elapsed| ProducerError::broker("the broker did not answer in time"))?
        .map_err(|error| {
            ProducerError::broker(format!("the broker refused the connection: {error}"))
        })?;
    let build = kafka
        .producer()
        .acks(SETTINGS.acks)
        .idempotent(SETTINGS.idempotent)
        .compression(krafka::Compression::None)
        .linger(Duration::ZERO)
        .build();
    let producer = tokio::time::timeout(CONNECT_LIMIT, build)
        .await
        .map_err(|_elapsed| ProducerError::new("the producer did not start in time"))?
        .map_err(|error| ProducerError::new(format!("the producer cannot start: {error}")))?;
    Ok((kafka, producer))
}

/// Opens the connection, says whether that worked, then serves the requests.
async fn session(
    bootstrap: String,
    security: AuthConfig,
    ready: oneshot::Sender<Result<(), ProducerError>>,
    receiver: mpsc::Receiver<Request>,
) {
    match open(bootstrap, security).await {
        Ok((kafka, producer)) => {
            ready.send(Ok(())).unwrap_or(());
            serve(kafka, producer, receiver).await;
        }
        Err(error) => ready.send(Err(error)).unwrap_or(()),
    }
}

/// Writes what it is asked to write, one record at a time, until it is asked to close. The handle of the client lives
/// as long as the producer does.
async fn serve(kafka: Kafka, producer: Producer, mut receiver: mpsc::Receiver<Request>) {
    let mut closing = None;
    while let Some(request) = receiver.recv().await {
        match request {
            Request::Send(record, reply) => {
                reply.send(write(&producer, record).await).unwrap_or(());
            }
            Request::Close(reply) => {
                closing = Some(reply);
                break;
            }
        }
    }
    drop(producer.close().await);
    drop(producer);
    drop(kafka);
    if let Some(reply) = closing {
        reply.send(()).unwrap_or(());
    }
}

async fn write(producer: &Producer, record: Record) -> Result<(), String> {
    let enqueue = producer.enqueue(KafkaRecord::new(record.topic.as_str(), record.value));
    let delivery = tokio::time::timeout(ENQUEUE_LIMIT, enqueue)
        .await
        .map_err(|_elapsed| "the record could not be queued in time".to_owned())?
        .map_err(|error| error.to_string())?;
    tokio::time::timeout(ACK_LIMIT, delivery)
        .await
        .map_err(|_elapsed| "no acknowledgement in time".to_owned())?
        .map(drop)
        .map_err(|error| error.to_string())
}

impl Broker for KrafkaBroker {
    async fn send(&self, record: Record) -> Result<(), String> {
        let (reply, answer) = oneshot::channel();
        self.requests
            .send(Request::Send(record, reply))
            .await
            .map_err(|_closed| "the connection is closed".to_owned())?;
        tokio::time::timeout(self.limit, answer)
            .await
            .map_err(|_elapsed| "no answer from the connection in time".to_owned())?
            .map_err(|_closed| "the connection ended".to_owned())?
    }

    async fn close(&self) {
        let (reply, answer) = oneshot::channel();
        if self.requests.send(Request::Close(reply)).await.is_ok() {
            drop(tokio::time::timeout(SESSION_LIMIT, answer).await);
        }
    }
}
