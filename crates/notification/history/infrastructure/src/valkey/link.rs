//! The link to the Valkey Cluster: the client, one cached connection and the time limits.
//!
//! Nothing connects before the first call, so a node starts while the cluster is down. The
//! cluster connection discovers the topology, follows `MOVED` and `ASK` itself and reconnects to a
//! node that came back; the link only drops its cached handle after a lost connection so that the next
//! call starts from a fresh topology; a timeout or a server error keeps it, because one slow node must
//! not take the others down with it. Calls that find no handle connect one at a time, and a failure drops
//! only the handle it was sent on, never a newer one. Every call, the connect included, is bounded by one timeout, so a
//! call never waits without bound (rule 3 of the port). The text of an error never holds a URL: a
//! URL may carry a password.

#[cfg(test)]
use std::collections::VecDeque;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use redis::cluster::{ClusterClient, ClusterClientBuilder};
use redis::cluster_async::ClusterConnection;
use redis::{Cmd, RedisError, TlsCertificates, Value};

use super::script::Eval;

/// The seeds that the link cannot use.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LinkError {
    /// No seed was given.
    #[error("no cluster seed was given")]
    Empty,
    /// A seed is not a `redis://` or `rediss://` URL, or the schemes are mixed.
    #[error("the cluster seeds must all be redis:// URLs or all rediss:// URLs")]
    Scheme,
    /// A seed is not a valid URL.
    #[error("a cluster seed is not a valid URL")]
    Url,
}

/// Why a call failed; the fixed word of the log and the metric.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failure {
    /// The call or the connect took longer than its limit.
    Timeout,
    /// The cluster could not be reached or the connection was lost.
    Connection,
    /// A node answered with an error.
    Server,
}

impl Failure {
    /// The word that the log shows.
    #[must_use]
    pub const fn reason(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::Connection => "connection",
            Self::Server => "server",
        }
    }

    /// Whether the cached cluster connection can no longer be used after this failure. Only a lost or
    /// refused connection breaks it, and the next call then connects again from the seeds. A timeout
    /// means that one node is slow and an error that a node answered: the cluster client recovers
    /// either per node, while a dropped handle would send every owner through a connect that blocks
    /// on the slow node.
    #[must_use]
    pub const fn breaks_connection(self) -> bool {
        matches!(self, Self::Connection)
    }

    /// The failure that `error` is.
    #[must_use]
    pub fn of(error: &RedisError) -> Self {
        if error.is_timeout() {
            Self::Timeout
        } else if error.is_io_error() || error.is_cluster_error() {
            // A dropped connection and a refusal are kinds of I/O error, so `is_io_error` holds them.
            Self::Connection
        } else {
            Self::Server
        }
    }
}

/// What a call asks of the cluster. `Debug` names the variant only: arguments hold owner ids.
pub enum Request {
    /// A script, loaded by its hash and sent whole when the node does not know it.
    Eval(Eval),
    /// A single command.
    Command(Cmd),
}

impl fmt::Debug for Request {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Eval(_) => "Request::Eval",
            Self::Command(_) => "Request::Command",
        })
    }
}

/// The cached handle, the number of the connect that made it, the number of the connects that failed
/// and the last of those failures with its number.
struct Slot<T> {
    handle: Option<T>,
    generation: u64,
    failures: u64,
    last_failure: Option<(u64, Failure)>,
}

/// One cached handle. Every handle that is put in has a generation of its own, so that the failure
/// of an old handle cannot drop a newer one.
struct Cache<T> {
    slot: Mutex<Slot<T>>,
}

impl<T: Clone> Cache<T> {
    const fn new() -> Self {
        Self {
            slot: Mutex::new(Slot {
                handle: None,
                generation: 0,
                failures: 0,
                last_failure: None,
            }),
        }
    }

    /// The handle and its generation, when there is one.
    fn get(&self) -> Option<(T, u64)> {
        let slot = self
            .slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        slot.handle.clone().map(|handle| (handle, slot.generation))
    }

    /// Keeps `handle` as the newest one and answers its generation.
    fn put(&self, handle: T) -> u64 {
        let mut slot = self
            .slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        slot.generation = slot.generation.saturating_add(1);
        slot.handle = Some(handle);
        slot.generation
    }

    /// The number of the failures so far: a call takes it when it arrives.
    fn arrival(&self) -> u64 {
        self.slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .failures
    }

    /// Keeps `failure` as the outcome that every call which arrived before it shares.
    fn fail(&self, failure: Failure) {
        let mut slot = self
            .slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        slot.failures = slot.failures.saturating_add(1);
        slot.last_failure = Some((slot.failures, failure));
    }

    /// The failure of a connect that ended after the call with `arrival` arrived.
    fn failed_since(&self, arrival: u64) -> Option<Failure> {
        let slot = self
            .slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        slot.last_failure
            .filter(|(number, _)| *number > arrival)
            .map(|(_, failure)| failure)
    }

    /// Drops the handle when it is still the one of `generation`.
    fn clear(&self, generation: u64) {
        let mut slot = self
            .slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if slot.generation == generation {
            slot.handle = None;
        }
    }
}

/// The cached handle, or the one that `connect` makes. The calls that find no handle take `gate`
/// one after the other and look at the cache again once they hold it, so a burst of calls after a
/// failure makes one connect, not one each. A call that queued while a connect failed shares that
/// failure and returns at once instead of connecting again. The wait for the gate and the connect
/// together end within `limit`; a call that runs out of it fails the connect for the calls that
/// queued before, like any other failure.
async fn connected<T: Clone>(
    cache: &Cache<T>,
    gate: &tokio::sync::Mutex<()>,
    limit: Duration,
    connect: impl Future<Output = Result<T, Failure>>,
) -> Result<(T, u64), Failure> {
    if let Some(hit) = cache.get() {
        return Ok(hit);
    }
    let arrival = cache.arrival();
    match tokio::time::timeout(limit, queued(cache, gate, arrival, connect)).await {
        Ok(answer) => answer,
        Err(_elapsed) => {
            cache.fail(Failure::Timeout);
            Err(Failure::Timeout)
        }
    }
}

/// The turn at the gate, then the cached handle, the failure that ended since `arrival`, or a connect.
async fn queued<T: Clone>(
    cache: &Cache<T>,
    gate: &tokio::sync::Mutex<()>,
    arrival: u64,
    connect: impl Future<Output = Result<T, Failure>>,
) -> Result<(T, u64), Failure> {
    let _flight = gate.lock().await;
    if let Some(hit) = cache.get() {
        return Ok(hit);
    }
    if let Some(failure) = cache.failed_since(arrival) {
        return Err(failure);
    }
    let made = connect.await;
    match made {
        Ok(handle) => {
            let generation = cache.put(handle.clone());
            Ok((handle, generation))
        }
        Err(failure) => {
            cache.fail(failure);
            Err(failure)
        }
    }
}

/// Passes `answer` on. A failure that [breaks the connection](Failure::breaks_connection) drops the
/// handle of `generation` from `cache` (a newer handle stays); any other answer leaves the cache as it is.
fn settled<T: Clone, V>(
    cache: &Cache<T>,
    answer: Result<V, Failure>,
    generation: u64,
) -> Result<V, Failure> {
    if answer
        .as_ref()
        .is_err_and(|failure| failure.breaks_connection())
    {
        cache.clear(generation);
    }
    answer
}

/// A cluster connection and the content of the CA file that it trusts. The client keeps that content
/// for its own reconnects, so a renewed file needs a new connection.
#[derive(Clone)]
struct Handle {
    connection: ClusterConnection,
    roots: Option<Arc<[u8]>>,
}

/// The client and its cached connection.
pub struct ValkeyLink {
    client: ClusterClient,
    urls: Vec<String>,
    ca_file: Option<PathBuf>,
    connection: Cache<Handle>,
    gate: tokio::sync::Mutex<()>,
    connect_timeout: Duration,
    command_timeout: Duration,
    /// Answers that the tests give in place of the cluster, oldest first; empty means the cluster answers.
    #[cfg(test)]
    canned: Mutex<VecDeque<Result<Value, Failure>>>,
}

impl fmt::Debug for ValkeyLink {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ValkeyLink")
            .field("ca_file", &self.ca_file)
            .finish_non_exhaustive()
    }
}

/// Checks that every seed has the same Valkey scheme.
fn check_schemes(urls: &[String]) -> Result<(), LinkError> {
    let first = urls.first().ok_or(LinkError::Empty)?;
    let secure = first.starts_with("rediss://");
    let scheme = if secure { "rediss://" } else { "redis://" };
    if urls.iter().all(|url| url.starts_with(scheme)) {
        Ok(())
    } else {
        Err(LinkError::Scheme)
    }
}

/// The most that the client waits to connect to one node.
///
/// A `MOVED` makes the client refresh its slot map, and while it does, no call is dispatched. The
/// refresh pings the existing connection of every node it knows (bounded by the response limit, one
/// command timeout), reconnects to a node that did not answer (bounded by this limit) and pings the
/// new connection (one command timeout again). A frozen node (its socket open, nothing answering)
/// therefore holds every call back for at most 2 × the command timeout + this limit, and the calls
/// for the owners of the healthy nodes fail meanwhile: 2.5 s with the defaults. The service keeps the
/// response limit at the command timeout, which is the bound of one call, so only this limit is
/// chosen: half of the command timeout, and never more than the connect limit of the link, which ends
/// a first connect that hangs.
fn node_connect_limit(connect_timeout: Duration, command_timeout: Duration) -> Duration {
    connect_timeout.min(command_timeout.div_f64(2.0))
}

/// The client of the seeds `urls` with the limits of the link.
fn builder(
    urls: &[String],
    connect_timeout: Duration,
    command_timeout: Duration,
) -> ClusterClientBuilder {
    ClusterClientBuilder::new(urls.iter().map(String::as_str))
        .connection_timeout(node_connect_limit(connect_timeout, command_timeout))
        .response_timeout(command_timeout)
        .overall_response_timeout(Some(command_timeout))
}

/// The most that a failed call waits for the CA file, which is a local file of a few kilobytes: the
/// answer of the call is known already, and only a disk that hangs takes this long.
const RENEWAL_LIMIT: Duration = Duration::from_millis(50);

impl ValkeyLink {
    /// The link over the seeds `urls`. It performs no I/O.
    ///
    /// # Errors
    ///
    /// Returns [`LinkError`] for no seed, mixed or other schemes, or a seed that is no URL.
    pub fn new(
        urls: &[String],
        connect_timeout: Duration,
        command_timeout: Duration,
    ) -> Result<Self, LinkError> {
        check_schemes(urls)?;
        let client = builder(urls, connect_timeout, command_timeout)
            .build()
            .map_err(|_invalid| LinkError::Url)?;
        Ok(Self {
            client,
            urls: urls.to_vec(),
            ca_file: None,
            connection: Cache::new(),
            gate: tokio::sync::Mutex::new(()),
            connect_timeout,
            command_timeout,
            #[cfg(test)]
            canned: Mutex::new(VecDeque::new()),
        })
    }

    /// The link that answers with `answers`, oldest first, before it asks the cluster.
    #[cfg(test)]
    pub(crate) fn answering(
        self,
        answers: impl IntoIterator<Item = Result<Value, Failure>>,
    ) -> Self {
        *self
            .canned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = answers.into_iter().collect();
        self
    }

    #[cfg(test)]
    fn next_canned(&self) -> Option<Result<Value, Failure>> {
        self.canned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pop_front()
    }

    /// The link whose nodes must present a certificate that an authority of the PEM file `path`
    /// signed, instead of a public one; only for `rediss://` seeds. The file is read at every
    /// connect and after every failed call: when its content changed, the next call connects again,
    /// so a renewed authority is trusted without a restart.
    #[must_use]
    pub fn with_ca_file(mut self, path: &Path) -> Self {
        self.ca_file = Some(path.to_path_buf());
        self
    }

    /// The content of the CA file now, or `None` without one. An unreadable file is a connection
    /// that cannot be made.
    async fn roots(&self) -> Result<Option<Arc<[u8]>>, Failure> {
        let Some(path) = &self.ca_file else {
            return Ok(None);
        };
        tokio::fs::read(path)
            .await
            .map(|content| Some(Arc::from(content)))
            .map_err(|_unreadable| Failure::Connection)
    }

    /// The client of the next connect: with `roots`, one that trusts these alone. Unusable ones are
    /// a connection that cannot be made.
    fn trusting_client(&self, roots: Option<&[u8]>) -> Result<ClusterClient, Failure> {
        let Some(root_cert) = roots else {
            return Ok(self.client.clone());
        };
        builder(&self.urls, self.connect_timeout, self.command_timeout)
            .certs(TlsCertificates {
                client_tls: None,
                root_cert: Some(root_cert.to_vec()),
            })
            .build()
            .map_err(|_unusable| Failure::Connection)
    }

    async fn open(&self) -> Result<Handle, Failure> {
        let roots = self.roots().await?;
        let connection = self
            .trusting_client(roots.as_deref())?
            .get_async_connection()
            .await
            .map_err(|error| Failure::of(&error))?;
        Ok(Handle { connection, roots })
    }

    /// Whether the CA file can be read within [`RENEWAL_LIMIT`] and no longer holds `trusted`. A file
    /// that takes longer is looked at again after the next failed call.
    async fn renewed(&self, trusted: Option<&[u8]>) -> bool {
        tokio::time::timeout(RENEWAL_LIMIT, self.roots())
            .await
            .is_ok_and(|read| read.is_ok_and(|current| current.as_deref() != trusted))
    }

    async fn send(
        request: &Request,
        connection: &mut (impl redis::aio::ConnectionLike + Send),
    ) -> Result<Value, Failure> {
        let sent = match request {
            Request::Eval(eval) => Self::evaluate(eval, connection).await,
            Request::Command(command) => command.query_async::<Value>(connection).await,
        };
        sent.map_err(|error| Failure::of(&error))
    }

    /// `EVALSHA` first; when the node answers `NOSCRIPT`, `EVAL` with the same keys, which caches the
    /// script on that node alone. Nothing else is retried.
    async fn evaluate(
        eval: &Eval,
        connection: &mut (impl redis::aio::ConnectionLike + Send),
    ) -> Result<Value, RedisError> {
        match eval.by_hash().query_async::<Value>(connection).await {
            Err(error)
                if error.kind() == redis::ErrorKind::Server(redis::ServerErrorKind::NoScript) =>
            {
                eval.by_body().query_async::<Value>(connection).await
            }
            answer => answer,
        }
    }

    /// Sends `request` within the command timeout. After a [`Failure::Connection`] the connection that
    /// the call used is dropped from the cache unless a newer one replaced it, so the next call connects
    /// and discovers the topology again. After a timeout or a server error it stays: one slow node
    /// must not make the owners of the other nodes wait for a new connect. The exception is a CA file
    /// with a new content: the connection could never trust a node with a renewed certificate.
    ///
    /// # Errors
    ///
    /// Returns the [`Failure`] of the call.
    pub async fn call(&self, request: &Request) -> Result<Value, Failure> {
        #[cfg(test)]
        if let Some(answer) = self.next_canned() {
            return answer;
        }
        self.exchange(request).await
    }

    async fn exchange(&self, request: &Request) -> Result<Value, Failure> {
        let (mut handle, generation) = connected(
            &self.connection,
            &self.gate,
            self.connect_timeout,
            self.open(),
        )
        .await?;
        let sent = tokio::time::timeout(
            self.command_timeout,
            Self::send(request, &mut handle.connection),
        );
        let answer = sent.await.unwrap_or(Err(Failure::Timeout));
        if answer.is_err() && self.renewed(handle.roots.as_deref()).await {
            self.connection.clear(generation);
        }
        settled(&self.connection, answer, generation)
    }
}

#[cfg(test)]
mod tests;
