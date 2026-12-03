//! The link to the Valkey Cluster: the client, one cached connection and the time limits.
//!
//! Nothing connects before the first call, so a node starts while the cluster is down. The
//! cluster connection discovers the topology, follows `MOVED` and `ASK` itself and reconnects to a
//! node that came back; the link only drops its cached handle after a failure so that the next call
//! starts from a fresh topology. Every call, the connect included, is bounded by one timeout, so a
//! call never waits without bound (rule 3 of the port). The text of an error never holds a URL: a
//! URL may carry a password.

#[cfg(test)]
use std::collections::VecDeque;
use std::fmt;
use std::sync::Mutex;
use std::time::Duration;

use redis::cluster::{ClusterClient, ClusterClientBuilder};
use redis::cluster_async::ClusterConnection;
use redis::{Cmd, RedisError, ScriptInvocation, Value};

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

    /// The failure that `error` is.
    #[must_use]
    pub fn of(error: &RedisError) -> Self {
        if error.is_timeout() {
            Self::Timeout
        } else if error.is_io_error()
            || error.is_connection_dropped()
            || error.is_connection_refusal()
            || error.is_cluster_error()
        {
            Self::Connection
        } else {
            Self::Server
        }
    }
}

/// What a call asks of the cluster. `Debug` names the variant only: arguments hold owner ids.
pub enum Request {
    /// A script, loaded by its hash and sent whole when the node does not know it.
    Eval(ScriptInvocation<'static>),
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

/// The client and its cached connection.
pub struct ValkeyLink {
    client: ClusterClient,
    connection: Mutex<Option<ClusterConnection>>,
    connect_timeout: Duration,
    command_timeout: Duration,
    /// Answers that the tests give in place of the cluster, oldest first; empty means the cluster answers.
    #[cfg(test)]
    canned: Mutex<VecDeque<Result<Value, Failure>>>,
}

impl fmt::Debug for ValkeyLink {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("ValkeyLink").finish_non_exhaustive()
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
        // The client's own limit is twice ours, so that the timeout of `connection` is the one that ends a
        // connect that hangs; the client's limit stays a safety net behind it.
        let client = ClusterClientBuilder::new(urls.iter().map(String::as_str))
            .connection_timeout(connect_timeout.saturating_mul(2))
            .response_timeout(command_timeout)
            .build()
            .map_err(|_invalid| LinkError::Url)?;
        Ok(Self {
            client,
            connection: Mutex::new(None),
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

    fn cached(&self) -> Option<ClusterConnection> {
        self.connection
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn remember(&self, connection: Option<ClusterConnection>) {
        *self
            .connection
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = connection;
    }

    async fn connection(&self) -> Result<ClusterConnection, Failure> {
        if let Some(connection) = self.cached() {
            return Ok(connection);
        }
        let connecting = self.client.get_async_connection();
        let connected = tokio::time::timeout(self.connect_timeout, connecting).await;
        let connection = match connected {
            Ok(Ok(connection)) => connection,
            Ok(Err(error)) => return Err(Failure::of(&error)),
            Err(_elapsed) => return Err(Failure::Timeout),
        };
        self.remember(Some(connection.clone()));
        Ok(connection)
    }

    async fn send(request: &Request, connection: &mut ClusterConnection) -> Result<Value, Failure> {
        let sent = match request {
            Request::Eval(invocation) => invocation.invoke_async::<Value>(connection).await,
            Request::Command(command) => command.query_async::<Value>(connection).await,
        };
        sent.map_err(|error| Failure::of(&error))
    }

    /// Sends `request` within the command timeout. After any failure the cached connection is
    /// dropped, so the next call connects and discovers the topology again.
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
        let mut connection = self.connection().await?;
        let sent = tokio::time::timeout(self.command_timeout, Self::send(request, &mut connection));
        let answer = sent.await.unwrap_or(Err(Failure::Timeout));
        if answer.is_err() {
            self.remember(None);
        }
        answer
    }
}

#[cfg(test)]
mod tests;
