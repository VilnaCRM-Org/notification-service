//! The recorder: the gateway's upstream, which records the principal headers that reach the service and forwards the
//! request (story 2.4b, ADR 0033 D6).
//!
//! It runs in the test process, listens on an address that the gateway container reaches as `host.docker.internal`
//! and forwards every connection to the service. The head of each request is read as sent (the names of the headers
//! by their exact spelling, so `X-IAM-Subject` and `x_iam_subject` stay two headers), appended to an in-memory log
//! and forwarded with the body; the answer, an event stream or a WebSocket included, is copied back as a byte
//! stream. Because it forwards forged `X-IAM-*` headers as they come, it keeps a peer allowlist (loopback, the
//! networks that were added) and closes any other connection before it reads a byte.
//!
//! Two limits are stated and kept (review of waves 1 to 3, N7): after an `Upgrade: websocket` request the bytes of
//! the client pass raw, also when the service answers something other than 101, so a later request on that
//! connection is not recorded (the gateway opens a connection per upgrade); and the upstream must be registered as
//! HTTP/1.1, because an h2c preface would be recorded as the request `PRI *` (the seed registers `http1`).

pub(crate) mod bind;
pub(crate) mod relay;

use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::AsyncWriteExt as _;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;

pub(crate) use bind::{
    Allow, bind_after_failed_probe, default_bind, gateway_of, inspect_async, subnets_of,
};

/// How long the accept loop waits after a failed accept before it tries again.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(50);

/// What happened to a request or to a connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// The request was forwarded to the service.
    Relayed,
    /// The request was recorded and refused with a 411: its body is chunked.
    Refused,
    /// The request could not be forwarded: the recorder could not connect to the service.
    ForwardFailed,
    /// The connection came from a peer outside the allowlist and was closed before a byte was read.
    PeerRejected,
}

/// One entry of the log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Record {
    /// The number of the entry; they rise in the order of arrival.
    pub(crate) id: u64,
    /// What happened.
    pub(crate) kind: Kind,
    /// When it was recorded.
    pub(crate) at: Instant,
    /// The address of the peer.
    pub(crate) peer: IpAddr,
    /// The method of the request; empty for a rejected peer.
    pub(crate) method: String,
    /// The path of the request, without its query; empty for a rejected peer.
    pub(crate) path: String,
    /// The headers by the names that were sent, with the value of a credential replaced by [`REDACTION`].
    pub(crate) headers: Vec<(String, String)>,
}

impl Record {
    /// The value of the first header called `name`, compared without regard to case: the gateway sends its own headers
    /// in lower case, as HTTP/1.1 clients of hyper do.
    pub(crate) fn header_ignoring_case(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(sent, _value)| sent.eq_ignore_ascii_case(name))
            .map(|(_name, value)| value.as_str())
    }

    /// The value of the first header called exactly `name`, in the spelling that was sent.
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(sent, _value)| sent == name)
            .map(|(_name, value)| value.as_str())
    }
}

/// What a request adds to the log besides its kind and its peer.
#[derive(Debug, Default)]
struct Entry {
    method: String,
    path: String,
    headers: Vec<(String, String)>,
}

/// The log of the recorder: shared by the connections and the harness.
#[derive(Debug, Default)]
pub(crate) struct Log {
    next: AtomicU64,
    records: Mutex<Vec<Record>>,
}

impl Log {
    /// Appends an entry.
    fn push(&self, kind: Kind, peer: IpAddr, entry: Entry) {
        // The number and the time are taken under the lock, so that both rise in the order of the vector.
        let mut records = self.records.lock().expect("no holder of the log panics");
        records.push(Record {
            id: self.next.fetch_add(1, Ordering::Relaxed),
            kind,
            at: Instant::now(),
            peer,
            method: entry.method,
            path: entry.path,
            headers: entry.headers,
        });
    }

    /// Every entry, in the order of arrival.
    fn all(&self) -> Vec<Record> {
        self.records
            .lock()
            .expect("no holder of the log panics")
            .clone()
    }

    /// The entries of the request path `path` recorded in `[since, until]`, in the order of arrival; a path with no
    /// entries gives an empty list.
    fn query(&self, path: &str, since: Instant, until: Instant) -> Vec<Record> {
        let records = self.records.lock().expect("no holder of the log panics");
        records
            .iter()
            .filter(|record| record.path == path && record.at >= since && record.at <= until)
            .cloned()
            .collect()
    }

    /// Every entry of `kind`, in the order of arrival.
    fn of_kind(&self, kind: Kind) -> Vec<Record> {
        let records = self.records.lock().expect("no holder of the log panics");
        records
            .iter()
            .filter(|record| record.kind == kind)
            .cloned()
            .collect()
    }
}

/// What every connection needs.
#[derive(Debug)]
struct Context {
    upstream: SocketAddr,
    allow: Allow,
    log: Log,
}

/// A running recorder; dropping it stops the listener and every connection.
#[derive(Debug)]
pub(crate) struct Recorder {
    address: SocketAddr,
    context: Arc<Context>,
    task: JoinHandle<()>,
}

#[expect(
    clippy::disallowed_methods,
    reason = "the recorder is a socket of the harness: the upstream of the gateway container"
)]
async fn listen(bind: SocketAddr) -> io::Result<TcpListener> {
    TcpListener::bind(bind).await
}

#[expect(
    clippy::disallowed_methods,
    reason = "the recorder connects to the service that it forwards to"
)]
async fn connect(address: SocketAddr) -> io::Result<TcpStream> {
    TcpStream::connect(address).await
}

impl Recorder {
    /// Listens on `bind` and forwards every connection of an allowed peer to `upstream`, the service.
    pub(crate) async fn start(
        bind: SocketAddr,
        upstream: SocketAddr,
        allow: Allow,
    ) -> io::Result<Self> {
        let listener = listen(bind).await?;
        let address = listener.local_addr()?;
        let context = Arc::new(Context {
            upstream,
            allow,
            log: Log::default(),
        });
        let task = tokio::spawn(accept_loop(listener, Arc::clone(&context)));
        Ok(Self {
            address,
            context,
            task,
        })
    }

    /// The address that the recorder listens on.
    pub(crate) const fn address(&self) -> SocketAddr {
        self.address
    }

    /// The entries of `path` recorded between `since` and `until`, in the order of arrival.
    pub(crate) fn query(&self, path: &str, since: Instant, until: Instant) -> Vec<Record> {
        self.context.log.query(path, since, until)
    }

    /// Every entry of the log, in the order of arrival: what a test asserts to prove that a refused head left no trace.
    pub(crate) fn all(&self) -> Vec<Record> {
        self.context.log.all()
    }

    /// Whether a connection failed to reach the service at or after `since`: the evidence that a 502 of the gateway is
    /// the service's and not the gateway's.
    pub(crate) fn forward_failed_since(&self, since: Instant) -> bool {
        self.context
            .log
            .of_kind(Kind::ForwardFailed)
            .iter()
            .any(|record| record.at >= since)
    }

    /// The connections that were closed because their peer is outside the allowlist.
    pub(crate) fn rejected(&self) -> Vec<Record> {
        self.context.log.of_kind(Kind::PeerRejected)
    }
}

impl Drop for Recorder {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Accepts connections until the task is aborted; the connections end with it.
async fn accept_loop(listener: TcpListener, context: Arc<Context>) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((client, peer)) => {
                    connections.spawn(handle(client, peer.ip(), Arc::clone(&context)));
                }
                Err(_error) => tokio::time::sleep(ACCEPT_BACKOFF).await,
            },
            Some(_finished) = connections.join_next(), if !connections.is_empty() => {}
        }
    }
}

/// One connection: closed unread when its peer is not allowed, else relayed to the service.
async fn handle(client: TcpStream, peer: IpAddr, context: Arc<Context>) {
    if !context.allow.contains(peer) {
        context.log.push(Kind::PeerRejected, peer, Entry::default());
        return;
    }
    match connect(context.upstream).await {
        Ok(upstream) => relay::relay(client, upstream, &context.log, peer).await,
        Err(_error) => {
            // The head was not read: only the failure and its peer are known (B1 of the QA of #25).
            context
                .log
                .push(Kind::ForwardFailed, peer, Entry::default());
            reject_gateway(client).await;
        }
    }
}

/// Answers a client that the service cannot be reached.
async fn reject_gateway(mut client: TcpStream) {
    drop(client.write_all(relay::BAD_GATEWAY).await);
    drop(client.shutdown().await);
}
