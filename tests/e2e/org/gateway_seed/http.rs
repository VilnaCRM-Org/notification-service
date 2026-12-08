//! A small HTTP/1.1 client for the calls of the seed: one request per connection, the answer read to its end.
//!
//! The harness has no HTTP client crate, and the seed needs only JSON calls with a few headers. The request asks for
//! `Connection: close`, so the answer ends with the connection, whatever framing the server uses; a `Content-Length`
//! or a chunked body is decoded and anything else is read to the end. Every await sits inside one time limit.

use std::fmt::{self, Write as _};
use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

/// The bytes that end the head of an HTTP message.
const HEAD_END: &[u8] = b"\r\n\r\n";

/// Why a call failed before an answer was whole.
#[derive(Debug)]
pub(crate) enum CallError {
    /// The socket failed.
    Io(io::Error),
    /// The call took longer than the limit.
    TimedOut(Duration),
    /// The bytes that came back are not an HTTP/1.1 answer.
    Malformed(&'static str),
}

impl fmt::Display for CallError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(formatter, "the connection failed: {error}"),
            Self::TimedOut(limit) => write!(formatter, "no answer within {} ms", limit.as_millis()),
            Self::Malformed(what) => write!(formatter, "the answer is malformed: {what}"),
        }
    }
}

impl std::error::Error for CallError {}

impl From<io::Error> for CallError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// One answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Reply {
    /// The status code.
    pub(crate) status: u16,
    /// The headers, by the names that were sent.
    pub(crate) headers: Vec<(String, String)>,
    /// The body as text; invalid UTF-8 is replaced.
    pub(crate) body: String,
}

impl Reply {
    /// The value of the first header called `name`, compared without regard to case.
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(sent, _value)| sent.eq_ignore_ascii_case(name))
            .map(|(_name, value)| value.as_str())
    }

    /// Whether the status is in the 2xx range.
    pub(crate) const fn is_success(&self) -> bool {
        self.status >= 200 && self.status < 300
    }
}

/// A request to send.
#[derive(Debug, Default)]
pub(crate) struct Request<'a> {
    /// The method.
    pub(crate) method: &'a str,
    /// The request target: the path and the query.
    pub(crate) target: &'a str,
    /// The headers besides `Host`, `Content-Length` and `Connection`.
    pub(crate) headers: Vec<(&'a str, String)>,
    /// The body, sent with a `Content-Length`.
    pub(crate) body: Option<&'a str>,
}

/// A server to call: its address and the `Host` header that every request carries.
#[derive(Debug, Clone)]
pub(crate) struct Client {
    address: SocketAddr,
    host: String,
    limit: Duration,
}

#[expect(
    clippy::disallowed_methods,
    reason = "the client of the seed calls IAM and the gateway on their published loopback ports"
)]
pub(crate) async fn connect(address: SocketAddr) -> io::Result<TcpStream> {
    TcpStream::connect(address).await
}

impl Client {
    /// A client of `address` that sends `host` as the `Host` header and gives up after `limit`.
    pub(crate) fn new(address: SocketAddr, host: &str, limit: Duration) -> Self {
        Self {
            address,
            host: host.to_owned(),
            limit,
        }
    }

    /// Sends `request` on a new connection and reads the whole answer.
    pub(crate) async fn send(&self, request: &Request<'_>) -> Result<Reply, CallError> {
        tokio::time::timeout(self.limit, self.exchange(request))
            .await
            .map_err(|_elapsed| CallError::TimedOut(self.limit))?
    }

    async fn exchange(&self, request: &Request<'_>) -> Result<Reply, CallError> {
        let mut stream = connect(self.address).await?;
        stream.write_all(&self.encode(request)).await?;
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await?;
        parse(&raw)
    }

    /// The bytes of `request` as this client sends them.
    pub(crate) fn encode(&self, request: &Request<'_>) -> Vec<u8> {
        let mut head = format!(
            "{} {} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n",
            request.method, request.target, self.host
        );
        for (name, value) in &request.headers {
            write!(head, "{name}: {value}\r\n").expect("a String takes any text");
        }
        let body = request.body.unwrap_or_default();
        if request.body.is_some() {
            write!(head, "Content-Length: {}\r\n", body.len()).expect("a String takes any text");
        }
        head.push_str("\r\n");
        let mut bytes = head.into_bytes();
        bytes.extend_from_slice(body.as_bytes());
        bytes
    }
}

/// The head of an answer: its status, its headers and where its body starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Head {
    /// The status code.
    pub(crate) status: u16,
    /// The headers, by the names that were sent.
    pub(crate) headers: Vec<(String, String)>,
    /// The offset of the first byte of the body in the bytes that were parsed.
    pub(crate) body_at: usize,
}

impl Head {
    /// The value of the first header called `name`, compared without regard to case.
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(sent, _value)| sent.eq_ignore_ascii_case(name))
            .map(|(_name, value)| value.as_str())
    }
}

/// Reads the head of an answer from the bytes received so far; `Malformed("no end of the head")` while the empty
/// line has not arrived.
pub(crate) fn parse_head(raw: &[u8]) -> Result<Head, CallError> {
    let end = find(raw, HEAD_END).ok_or(CallError::Malformed("no end of the head"))?;
    let head = std::str::from_utf8(&raw[..end])
        .map_err(|_error| CallError::Malformed("the head is not text"))?;
    let mut lines = head.split("\r\n");
    let status = lines
        .next()
        .and_then(|line| line.split(' ').nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or(CallError::Malformed("no status line"))?;
    let headers: Vec<(String, String)> = lines
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name.trim().to_owned(), value.trim().to_owned()))
        .collect();
    Ok(Head {
        status,
        headers,
        body_at: end.saturating_add(HEAD_END.len()),
    })
}

/// Reads the bytes of one answer.
pub(crate) fn parse(raw: &[u8]) -> Result<Reply, CallError> {
    let Head {
        status,
        headers,
        body_at,
    } = parse_head(raw)?;
    let rest = raw.get(body_at..).unwrap_or_default();
    let chunked = headers.iter().any(|(name, value)| {
        name.eq_ignore_ascii_case("transfer-encoding") && value.eq_ignore_ascii_case("chunked")
    });
    let length = headers
        .iter()
        .find(|(name, _value)| name.eq_ignore_ascii_case("content-length"))
        .and_then(|(_name, value)| value.parse::<usize>().ok());
    let body = if chunked {
        dechunk(rest)?
    } else if let Some(length) = length {
        rest.get(..length)
            .ok_or(CallError::Malformed("the body is cut short"))?
            .to_vec()
    } else {
        rest.to_vec()
    };
    Ok(Reply {
        status,
        headers,
        body: String::from_utf8_lossy(&body).into_owned(),
    })
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

/// Decodes a chunked body: size line, data, CRLF, until the chunk of size zero.
fn dechunk(mut rest: &[u8]) -> Result<Vec<u8>, CallError> {
    let mut body = Vec::new();
    loop {
        let line_end =
            find(rest, b"\r\n").ok_or(CallError::Malformed("a chunk size has no end"))?;
        let size_text = std::str::from_utf8(&rest[..line_end])
            .map_err(|_error| CallError::Malformed("a chunk size is not text"))?;
        let size = usize::from_str_radix(size_text.split(';').next().unwrap_or("").trim(), 16)
            .map_err(|_error| CallError::Malformed("a chunk size is not a number"))?;
        rest = rest
            .get(line_end.saturating_add(2)..)
            .ok_or(CallError::Malformed("a chunk size has no data"))?;
        if size == 0 {
            return Ok(body);
        }
        let data = rest
            .get(..size)
            .ok_or(CallError::Malformed("a chunk is cut short"))?;
        body.extend_from_slice(data);
        rest = rest
            .get(size.saturating_add(2)..)
            .ok_or(CallError::Malformed("a chunk has no end"))?;
    }
}
