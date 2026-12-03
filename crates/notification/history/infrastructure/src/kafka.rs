//! The Kafka adapters of the history: the consumer group that feeds the store ([`GroupSource`]) and
//! the writer of the unread count ([`UnreadProducer`]).
//!
//! The adapters reuse the `KAFKA_*` settings of the node ([`KafkaSettings`]); the history adds the two
//! variables of [`ConsumerGroup`] and [`BatchMax`] and nothing else. The settings are a copy of
//! those of the event stream, because a context never imports another one.
//!
//! Every client call runs inside a time limit of the service, because the client bounds a poll by
//! its request time-out and not by its argument. A failure is logged as a fixed reason
//! (`tls`, `credentials`, `timeout` or `broker`) and never as the message of the client, which can
//! name a user or a host; the port's error is [`HistoryError::Unavailable`].

pub mod group;
pub mod publisher;

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use history_domain::HistoryError;
use krafka::auth::{AuthConfig, TlsConfig};
use krafka::{Kafka, KafkaBuilder, KrafkaError};
use tokio::time::error::Elapsed;

use crate::warning::Bound;
use history_domain::WarningBound as _;

pub use group::GroupSource;
pub use publisher::UnreadProducer;

/// How long a handle may answer a metadata request from its cache.
const METADATA_MAX_AGE: Duration = Duration::from_secs(5);

/// A setting outside its bounds. It names the variable and never holds a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{variable} is outside its bounds")]
pub struct InvalidSetting {
    /// The name of the environment variable.
    pub variable: &'static str,
}

/// `HISTORY_CONSUMER_GROUP`: the consumer group of the history, 1 to 255 characters of
/// `A-Za-z0-9._-`, `notification-history` by default.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerGroup(String);

impl ConsumerGroup {
    /// The name of the environment variable.
    pub const VARIABLE: &'static str = "HISTORY_CONSUMER_GROUP";
    /// The default group.
    pub const DEFAULT: &'static str = "notification-history";
    /// The most characters of a name.
    pub const MAX_CHARS: usize = 255;

    /// Validates the name.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidSetting`] for an empty name, a name of more than 255 characters or a name
    /// with a character outside `A-Za-z0-9._-`.
    pub fn new(name: String) -> Result<Self, InvalidSetting> {
        let valid = (1..=Self::MAX_CHARS).contains(&name.chars().count())
            && name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
        if !valid {
            return Err(InvalidSetting {
                variable: Self::VARIABLE,
            });
        }
        Ok(Self(name))
    }

    /// The name.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Default for ConsumerGroup {
    fn default() -> Self {
        Self(Self::DEFAULT.to_owned())
    }
}

/// `HISTORY_BATCH_MAX_RECORDS`: the most records one poll returns, 1 to 10000, 500 by default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchMax(u32);

impl BatchMax {
    /// The name of the environment variable.
    pub const VARIABLE: &'static str = "HISTORY_BATCH_MAX_RECORDS";
    /// The smallest maximum.
    pub const MIN: u32 = 1;
    /// The largest maximum.
    pub const MAX: u32 = 10_000;
    /// The default maximum.
    pub const DEFAULT: Self = Self(500);

    /// Validates the maximum.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidSetting`] outside 1 to 10000.
    pub fn new(records: u32) -> Result<Self, InvalidSetting> {
        if !(Self::MIN..=Self::MAX).contains(&records) {
            return Err(InvalidSetting {
                variable: Self::VARIABLE,
            });
        }
        Ok(Self(records))
    }

    /// The number of records.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl Default for BatchMax {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// `HISTORY_SESSION_TIMEOUT`: the session time-out of the consumer, 6 seconds to 5 minutes, 10 by default.
///
/// It is how long the broker waits for a heartbeat of the consumer before it
/// takes the partitions away. It is also how long
/// a consumer waits to be assigned a partition again after the broker restarted, so a short value
/// shortens the gap in which no record is stored. The broker refuses a value below its
/// `group.min.session.timeout.ms` (6 seconds by default).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionTimeout(Duration);

impl SessionTimeout {
    /// The name of the environment variable.
    pub const VARIABLE: &'static str = "HISTORY_SESSION_TIMEOUT";
    /// The shortest timeout.
    pub const MIN: Duration = Duration::from_secs(6);
    /// The longest timeout.
    pub const MAX: Duration = Duration::from_mins(5);
    /// The default timeout.
    pub const DEFAULT: Self = Self(Duration::from_secs(10));

    /// Validates the timeout.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidSetting`] outside 6 seconds to 5 minutes.
    pub fn new(timeout: Duration) -> Result<Self, InvalidSetting> {
        if !(Self::MIN..=Self::MAX).contains(&timeout) {
            return Err(InvalidSetting {
                variable: Self::VARIABLE,
            });
        }
        Ok(Self(timeout))
    }

    /// The timeout.
    #[must_use]
    pub const fn get(self) -> Duration {
        self.0
    }
}

impl Default for SessionTimeout {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// The SASL mechanism of `KAFKA_SASL_MECHANISM`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SaslMechanism {
    /// `PLAIN`.
    Plain,
    /// `SCRAM-SHA-256`.
    ScramSha256,
    /// `SCRAM-SHA-512`.
    ScramSha512,
}

/// The SASL credentials of a connection. The `Debug` output prints the password as
/// `<redacted>`, so a logged or printed value never holds it.
#[derive(Clone, PartialEq, Eq)]
pub struct SaslCredentials {
    /// The mechanism.
    pub mechanism: SaslMechanism,
    /// The user name (`KAFKA_SASL_USERNAME`).
    pub username: String,
    /// The password (`KAFKA_SASL_PASSWORD`); never logged.
    pub password: String,
}

impl fmt::Debug for SaslCredentials {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SaslCredentials")
            .field("mechanism", &self.mechanism)
            .field("username", &self.username)
            .field("password", &format_args!("<redacted>"))
            .finish()
    }
}

/// The security protocol of `KAFKA_SECURITY_PROTOCOL`, with the credentials of the SASL ones.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KafkaSecurity {
    /// `plaintext`.
    Plaintext,
    /// `ssl`.
    Ssl,
    /// `sasl_plaintext`.
    SaslPlaintext(SaslCredentials),
    /// `sasl_ssl`.
    SaslSsl(SaslCredentials),
}

/// The connection settings of the Kafka clients of the history: the `KAFKA_*` settings of the node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KafkaSettings {
    /// The validated `host:port` entries of `KAFKA_BOOTSTRAP_SERVERS`, joined with `,`.
    pub bootstrap_servers: String,
    /// The topic (`KAFKA_TOPIC`).
    pub topic: String,
    /// The client id of every connection (`KAFKA_CLIENT_ID`).
    pub client_id: String,
    /// The security protocol and its credentials.
    pub security: KafkaSecurity,
    /// The PEM file of the certificate authorities the brokers' certificates must chain to
    /// (`KAFKA_TLS_CA_FILE`), only with a TLS protocol. The file is read again whenever a handle
    /// connects.
    pub tls_ca_file: Option<String>,
    /// The request time-out of the client (`KAFKA_REQUEST_TIMEOUT`).
    pub request_timeout: Duration,
    /// The connect time-out of the client (`KAFKA_CONNECT_TIMEOUT`).
    pub connect_timeout: Duration,
    /// The long-poll wait of a poll (`KAFKA_FETCH_MAX_WAIT`).
    pub fetch_wait: Duration,
}

/// Makes the builder of every new handle: its bootstrap servers and its transport.
type Handles = Arc<dyn Fn() -> KafkaBuilder + Send + Sync>;

/// Why a client call failed, as a fixed word for the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Failure {
    /// The TLS handshake failed: the certificate of the broker is not trusted, or the file of
    /// the authorities cannot be read.
    Tls,
    /// The broker refused the credentials.
    Credentials,
    /// The call did not end within its limit.
    Timeout,
    /// Any other failure of the broker or the connection.
    Broker,
}

/// The start of the message of a failed TLS handshake of the client (`KrafkaError::Auth`, whose
/// other messages are failed SASL exchanges).
const TLS_HANDSHAKE_FAILED: &str = "TLS handshake failed";

impl Failure {
    /// The value of the field `reason` of the log entry.
    #[must_use]
    pub(crate) const fn word(self) -> &'static str {
        match self {
            Self::Tls => "tls",
            Self::Credentials => "credentials",
            Self::Timeout => "timeout",
            Self::Broker => "broker",
        }
    }

    /// The failure that a client error means: the client reports a failed TLS handshake and a
    /// failed SASL exchange alike as an authentication error, and the handshake one says so in
    /// its message.
    pub(crate) fn of(error: &KrafkaError) -> Self {
        if let KrafkaError::Auth { message, .. } = error {
            return if message.contains(TLS_HANDSHAKE_FAILED) {
                Self::Tls
            } else {
                Self::Credentials
            };
        }
        if matches!(error, KrafkaError::Timeout { .. }) {
            Self::Timeout
        } else {
            Self::Broker
        }
    }

    /// Logs the failure of `operation`, at most one line per operation and reason in
    /// [`INTERVAL`](crate::warning::INTERVAL) with the number of the failures that the line stands for
    /// beyond itself, and answers the port's error.
    pub(crate) fn log(self, warnings: &Bound, operation: &'static str) -> HistoryError {
        if let Some(suppressed) = warnings.admit(operation, self.word()) {
            log_failure(operation, self.word(), suppressed);
        }
        HistoryError::Unavailable
    }
}

fn log_failure(operation: &'static str, reason: &'static str, suppressed: u64) {
    tracing::warn!(operation, reason, suppressed, "history kafka call failed");
}

/// Runs a client call within `limit`; an elapsed limit is [`Failure::Timeout`].
pub(crate) async fn bounded<T, F>(limit: Duration, call: F) -> Result<T, Failure>
where
    F: Future<Output = Result<T, KrafkaError>>,
{
    let answered = tokio::time::timeout(limit, call).await.map_err(timed_out)?;
    Ok(answered?)
}

/// The failure of a call whose limit elapsed. It is a function, not a closure of [`bounded`],
/// which would be one more uncovered function for every type that `bounded` is used with.
pub(crate) const fn timed_out(_elapsed: Elapsed) -> Failure {
    Failure::Timeout
}

impl From<KrafkaError> for Failure {
    /// The failure that a client error means: `?` converts with it, for every type of call.
    fn from(error: KrafkaError) -> Self {
        Self::of(&error)
    }
}

/// What the adapters share: the settings and how to start a handle.
#[derive(Clone)]
pub(crate) struct Connector {
    pub(crate) settings: Arc<KafkaSettings>,
    handles: Handles,
    /// The rate bound of the warning of a failed call, shared by the adapters on this connector.
    warnings: Arc<Bound>,
}

impl fmt::Debug for Connector {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Connector")
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}

impl Connector {
    /// The connector of the brokers of the bootstrap servers.
    pub(crate) fn new(settings: KafkaSettings) -> Self {
        let bootstrap_servers = settings.bootstrap_servers.clone();
        Self::with_builder(settings, move || Kafka::builder(bootstrap_servers.as_str()))
    }

    /// The connector of the handles that `builder` starts: an in-process test broker hands out
    /// builders of its own transport. Every other setting of a handle comes from `settings`.
    pub(crate) fn with_builder<B>(settings: KafkaSettings, builder: B) -> Self
    where
        B: Fn() -> KafkaBuilder + Send + Sync + 'static,
    {
        Self {
            settings: Arc::new(settings),
            handles: Arc::new(builder),
            warnings: Arc::new(Bound::default()),
        }
    }

    /// Logs the failure of `operation` within the rate bound and answers the port's error.
    pub(crate) fn failed(&self, failure: Failure, operation: &'static str) -> HistoryError {
        failure.log(&self.warnings, operation)
    }

    /// A new handle with the client id, the security and the time-outs of the settings.
    pub(crate) async fn connect(&self) -> Result<Kafka, Failure> {
        let settings = &self.settings;
        let connect = (self.handles)()
            .client_id(settings.client_id.as_str())
            .metadata_max_age(METADATA_MAX_AGE)
            .security(auth_config(
                &settings.security,
                settings.tls_ca_file.as_deref(),
            ))
            .request_timeout(settings.request_timeout)
            .connect_timeout(settings.connect_timeout)
            .connect();
        tokio::time::timeout(settings.connect_timeout, connect)
            .await
            .map_err(timed_out)?
            .map_err(|error| connect_failure(settings, &error))
    }
}

/// A failed connect: the failure of the error, except that a configuration error of a connection
/// with a CA file is a TLS failure (the file cannot be read or holds no certificate).
fn connect_failure(settings: &KafkaSettings, error: &KrafkaError) -> Failure {
    if settings.tls_ca_file.is_some() && matches!(error, KrafkaError::Config { .. }) {
        Failure::Tls
    } else {
        Failure::of(error)
    }
}

/// The security configuration of the client for `security`; a TLS protocol trusts the PEM file
/// `ca_file` when there is one and the public roots otherwise.
fn auth_config(security: &KafkaSecurity, ca_file: Option<&str>) -> AuthConfig {
    match security {
        KafkaSecurity::Plaintext => AuthConfig::plaintext(),
        KafkaSecurity::Ssl => AuthConfig::ssl(tls_config(ca_file)),
        KafkaSecurity::SaslPlaintext(credentials) => sasl(credentials),
        KafkaSecurity::SaslSsl(credentials) => sasl(credentials).with_tls(tls_config(ca_file)),
    }
}

/// The TLS configuration that trusts the PEM file `ca_file` alone, or the public roots.
fn tls_config(ca_file: Option<&str>) -> TlsConfig {
    ca_file.map_or_else(TlsConfig::new, |path| TlsConfig::new().with_ca_cert(path))
}

/// The SASL configuration over cleartext for `credentials`.
fn sasl(credentials: &SaslCredentials) -> AuthConfig {
    let (username, password) = (credentials.username.as_str(), credentials.password.as_str());
    match credentials.mechanism {
        SaslMechanism::Plain => AuthConfig::sasl_plain(username, password),
        SaslMechanism::ScramSha256 => AuthConfig::sasl_scram_sha256(username, password),
        SaslMechanism::ScramSha512 => AuthConfig::sasl_scram_sha512(username, password),
    }
}

#[cfg(test)]
mod tests;
