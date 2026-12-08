//! The relay of one connection: the requests that the client sends are read head by head, recorded and forwarded
//! byte for byte; the answer is copied back as it comes, so that an event stream and a WebSocket pass untouched.

use std::io;
use std::net::IpAddr;

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

use super::{Entry, Kind, Log};

/// The longest head of a request that the relay reads.
const MAX_HEAD: usize = 64 * 1024;
/// The size of one read.
const READ_SIZE: usize = 8 * 1024;
/// The end of a head.
const HEAD_END: &[u8] = b"\r\n\r\n";
/// The headers whose value a record never holds.
const REDACTED: [&str; 3] = ["authorization", "proxy-authorization", "cookie"];
/// What the record holds in place of a redacted value.
pub(crate) const REDACTION: &str = "<redacted>";

/// Why the relay answers the client itself and closes the connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Refusal {
    /// The body is chunked; the gateway sends none on these routes.
    Chunked,
    /// The head is not a request head, or its `Content-Length` is not a number.
    Malformed,
    /// The head is longer than [`MAX_HEAD`].
    TooLarge,
}

impl Refusal {
    /// The answer that the client gets.
    const fn response(self) -> &'static [u8] {
        match self {
            Self::Chunked => {
                b"HTTP/1.1 411 Length Required\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
            }
            Self::Malformed => {
                b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
            }
            Self::TooLarge => {
                b"HTTP/1.1 431 Request Header Fields Too Large\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
            }
        }
    }
}

/// The answer when the service cannot be reached.
pub(super) const BAD_GATEWAY: &[u8] =
    b"HTTP/1.1 502 Bad Gateway\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";

/// A head that was read: what a record holds, and how the body is framed.
struct Head {
    entry: Entry,
    length: Option<usize>,
    chunked: bool,
    upgrade: bool,
}

/// The first position of the end of a head in `bytes`.
fn head_end(bytes: &[u8]) -> Option<usize> {
    bytes
        .windows(HEAD_END.len())
        .position(|window| window == HEAD_END)
        .map(|start| start.saturating_add(HEAD_END.len()))
}

/// The path of a request target: the part before the query.
fn path_of(target: &str) -> &str {
    target.split_once('?').map_or(target, |(path, _query)| path)
}

/// The head in `bytes` (up to and with the empty line), or `None` when it is not one.
fn parse_head(bytes: &[u8]) -> Option<Head> {
    let text = String::from_utf8_lossy(bytes);
    let mut lines = text.split("\r\n");
    let mut request_line = lines.next()?.split(' ');
    let method = request_line.next().filter(|method| !method.is_empty())?;
    let target = request_line.next().filter(|target| !target.is_empty())?;
    // A request line has exactly three parts and names HTTP/1.x: a status line (`HTTP/1.1 200 OK`) is no request.
    let version = request_line.next()?;
    if request_line.next().is_some() || !version.starts_with("HTTP/1.") {
        return None;
    }
    let mut head = Head {
        entry: Entry {
            method: method.to_owned(),
            path: path_of(target).to_owned(),
            headers: Vec::new(),
        },
        length: None,
        chunked: false,
        upgrade: false,
    };
    for line in lines.filter(|line| !line.is_empty()) {
        let (name, value) = line.split_once(':')?;
        head.read_header(name, value.trim())?;
    }
    Some(head)
}

/// The length that a `Content-Length` value names: one number, or a list of equal numbers, which the gateway's
/// framing accepts too. Any other value is `None`.
fn content_length(value: &str) -> Option<usize> {
    let mut numbers = value.split(',').map(|part| part.trim().parse::<usize>());
    let first = numbers.next()?.ok()?;
    for number in numbers {
        if number.ok()? != first {
            return None;
        }
    }
    Some(first)
}

impl Head {
    /// Takes one header: the framing it announces, and the entry of the record.
    fn read_header(&mut self, name: &str, value: &str) -> Option<()> {
        let lower = name.to_ascii_lowercase();
        match lower.as_str() {
            "content-length" => {
                let length = content_length(value)?;
                // Two headers that disagree leave the framing to the service: the request is refused.
                if self.length.is_some_and(|seen| seen != length) {
                    return None;
                }
                self.length = Some(length);
            }
            "transfer-encoding" => self.chunked |= value.to_ascii_lowercase().contains("chunked"),
            "upgrade" => self.upgrade = value.eq_ignore_ascii_case("websocket"),
            _ => {}
        }
        let shown = if REDACTED.contains(&lower.as_str()) {
            REDACTION
        } else {
            value
        };
        self.entry.headers.push((name.to_owned(), shown.to_owned()));
        Some(())
    }
}

/// How the requests of a connection ended.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum End {
    /// The client closed its side.
    Closed,
    /// The relay refuses the connection.
    Refused(Refusal),
}

/// Reads until `pending` holds a whole head and takes it off; `None` when the client closed before one came.
async fn read_head(
    reader: &mut OwnedReadHalf,
    pending: &mut Vec<u8>,
) -> io::Result<Result<Option<Vec<u8>>, Refusal>> {
    let mut buffer = vec![0_u8; READ_SIZE];
    loop {
        if let Some(end) = head_end(pending) {
            return Ok(Ok(Some(pending.drain(..end).collect())));
        }
        if pending.len() > MAX_HEAD {
            return Ok(Err(Refusal::TooLarge));
        }
        let read = reader.read(&mut buffer).await?;
        if read == 0 {
            return Ok(Ok(None));
        }
        pending.extend_from_slice(buffer.get(..read).unwrap_or_default());
    }
}

/// Forwards `length` bytes of body: the first from `pending`, the rest from `reader`. False when the client closed
/// inside the body.
async fn forward_body(
    reader: &mut OwnedReadHalf,
    writer: &mut OwnedWriteHalf,
    pending: &mut Vec<u8>,
    length: usize,
) -> io::Result<bool> {
    let taken = pending.len().min(length);
    writer
        .write_all(&pending.drain(..taken).collect::<Vec<u8>>())
        .await?;
    let mut remaining = length.saturating_sub(taken);
    let mut buffer = vec![0_u8; READ_SIZE];
    while remaining > 0 {
        let wanted = remaining.min(READ_SIZE);
        let read = reader
            .read(buffer.get_mut(..wanted).unwrap_or_default())
            .await?;
        if read == 0 {
            return Ok(false);
        }
        writer
            .write_all(buffer.get(..read).unwrap_or_default())
            .await?;
        remaining = remaining.saturating_sub(read);
    }
    Ok(true)
}

/// Reads the requests of the client, records each head and forwards the bytes to the service, until the client
/// closes or the relay refuses the connection. After a WebSocket upgrade the bytes of the client are not requests
/// any more and pass as they are.
pub(super) async fn forward_requests(
    reader: &mut OwnedReadHalf,
    writer: &mut OwnedWriteHalf,
    log: &Log,
    peer: IpAddr,
) -> io::Result<End> {
    let mut pending = Vec::new();
    loop {
        let bytes = match read_head(reader, &mut pending).await? {
            Ok(Some(bytes)) => bytes,
            Ok(None) => {
                writer.write_all(&pending).await?;
                return Ok(End::Closed);
            }
            Err(refusal) => return Ok(End::Refused(refusal)),
        };
        let Some(head) = parse_head(&bytes) else {
            return Ok(End::Refused(Refusal::Malformed));
        };
        let kind = if head.chunked {
            Kind::Refused
        } else {
            Kind::Relayed
        };
        log.push(kind, peer, head.entry);
        if head.chunked {
            return Ok(End::Refused(Refusal::Chunked));
        }
        writer.write_all(&bytes).await?;
        if head.upgrade {
            writer.write_all(&pending).await?;
            tokio::io::copy(reader, writer).await?;
            return Ok(End::Closed);
        }
        if !forward_body(reader, writer, &mut pending, head.length.unwrap_or(0)).await? {
            return Ok(End::Closed);
        }
    }
}

/// Relays one connection: the requests of the client to the service, recorded, and its answers back.
pub(super) async fn relay(client: TcpStream, upstream: TcpStream, log: &Log, peer: IpAddr) {
    let (mut client_read, mut client_write) = client.into_split();
    let (mut upstream_read, mut upstream_write) = upstream.into_split();
    let refusal = {
        let answers = tokio::io::copy(&mut upstream_read, &mut client_write);
        let requests = forward_requests(&mut client_read, &mut upstream_write, log, peer);
        tokio::select! {
            end = requests => match end {
                Ok(End::Refused(refusal)) => Some(refusal),
                Ok(End::Closed) | Err(_) => None,
            },
            _ = answers => None,
        }
    };
    if let Some(refusal) = refusal {
        drop(client_write.write_all(refusal.response()).await);
    }
    drop(client_write.shutdown().await);
}
