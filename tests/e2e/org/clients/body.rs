//! The body of a streaming answer as a stream of byte chunks: the decoder of the chunked transfer coding and the
//! opening of a request whose head is read and whose body stays open.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures_util::{StreamExt as _, stream};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

use crate::gateway_seed::http::{CallError, Client, Head, Request, connect, parse_head};
use crate::wire::Chunks;

/// The longest head that is read before the empty line.
const HEAD_LIMIT: usize = 64 * 1024;
/// The size of one read of the socket.
const READ: usize = 8192;

/// Where the decoder is in the chunked coding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    /// Before the size line of a chunk.
    Size,
    /// Inside the data of a chunk: the bytes that are still due.
    Data(usize),
    /// Before the line break that ends the data of a chunk.
    DataEnd,
    /// After the last chunk: the trailer lines up to the empty line.
    Trailer,
    /// The body is whole.
    Done,
}

/// The decoder of a chunked body, fed with the bytes as they come.
#[derive(Debug)]
pub(crate) struct Decoder {
    buffer: Vec<u8>,
    state: State,
}

impl Default for Decoder {
    fn default() -> Self {
        Self {
            buffer: Vec::new(),
            state: State::Size,
        }
    }
}

impl Decoder {
    /// Whether the last chunk and the trailer were read.
    pub(crate) fn is_done(&self) -> bool {
        self.state == State::Done
    }

    /// Takes `bytes` and gives back the body bytes that they completed.
    pub(crate) fn push(&mut self, bytes: &[u8]) -> Result<Vec<u8>, &'static str> {
        self.buffer.extend_from_slice(bytes);
        let mut out = Vec::new();
        while self.step(&mut out)? {}
        Ok(out)
    }

    /// Moves one step; false when more bytes are needed or the body is whole.
    fn step(&mut self, out: &mut Vec<u8>) -> Result<bool, &'static str> {
        match self.state {
            State::Size => self.size_line(),
            State::Data(due) => Ok(self.data(due, out)),
            State::DataEnd => self.data_end(),
            State::Trailer => Ok(self.trailer_line()),
            State::Done => Ok(false),
        }
    }

    /// Takes one line (without its line break) from the buffer, when a whole one is there.
    fn line(&mut self) -> Option<Vec<u8>> {
        let end = self.buffer.windows(2).position(|pair| pair == b"\r\n")?;
        let line = self.buffer.drain(..end).collect();
        self.buffer.drain(..2);
        Some(line)
    }

    fn size_line(&mut self) -> Result<bool, &'static str> {
        let Some(line) = self.line() else {
            return Ok(false);
        };
        let text = std::str::from_utf8(&line).map_err(|_error| "a chunk size is not text")?;
        let size = usize::from_str_radix(text.split(';').next().unwrap_or("").trim(), 16)
            .map_err(|_error| "a chunk size is not a number")?;
        self.state = if size == 0 {
            State::Trailer
        } else {
            State::Data(size)
        };
        Ok(true)
    }

    fn data(&mut self, due: usize, out: &mut Vec<u8>) -> bool {
        if self.buffer.is_empty() {
            return false;
        }
        let take = due.min(self.buffer.len());
        out.extend(self.buffer.drain(..take));
        let left = due.saturating_sub(take);
        self.state = if left == 0 {
            State::DataEnd
        } else {
            State::Data(left)
        };
        left == 0
    }

    fn data_end(&mut self) -> Result<bool, &'static str> {
        if self.buffer.len() < 2 {
            return Ok(false);
        }
        if !self.buffer.starts_with(b"\r\n") {
            return Err("a chunk has no end");
        }
        self.buffer.drain(..2);
        self.state = State::Size;
        Ok(true)
    }

    fn trailer_line(&mut self) -> bool {
        let Some(line) = self.line() else {
            return false;
        };
        if line.is_empty() {
            self.state = State::Done;
        }
        true
    }
}

/// How the body of an answer is framed.
#[derive(Debug)]
enum Framing {
    /// `Transfer-Encoding: chunked`.
    Chunked(Decoder),
    /// No coding: the body ends with the connection.
    Identity,
}

impl Framing {
    /// The framing that `head` announces.
    fn of(head: &Head) -> Self {
        match head.header("transfer-encoding") {
            Some(coding) if coding.eq_ignore_ascii_case("chunked") => {
                Self::Chunked(Decoder::default())
            }
            _ => Self::Identity,
        }
    }

    /// The body bytes of `bytes`; an error ends the stream.
    fn decode(&mut self, bytes: Vec<u8>) -> Result<Vec<u8>, &'static str> {
        match self {
            Self::Chunked(decoder) => decoder.push(&bytes),
            Self::Identity => Ok(bytes),
        }
    }

    fn is_done(&self) -> bool {
        matches!(self, Self::Chunked(decoder) if decoder.is_done())
    }
}

/// How the body of a stream ended, as the reader knows it once the stream of chunks is over: cleanly (the last chunk
/// of a chunked body, or the end of a body that has no framing) or cut (a read that failed, a connection that ended
/// before the last chunk, a chunk that does not decode).
#[derive(Debug, Clone, Default)]
pub(crate) struct Ending(Arc<AtomicBool>);

impl Ending {
    /// False when the body was cut or malformed.
    pub(crate) fn is_clean(&self) -> bool {
        !self.0.load(Ordering::Relaxed)
    }

    fn cut(&self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// What one read of the socket gave.
enum Read {
    Bytes(Vec<u8>),
    /// The peer closed its side.
    Eof,
    /// The read failed.
    Failed,
}

/// The state of the unfolding stream of body chunks.
struct Reader {
    socket: TcpStream,
    framing: Framing,
    first: Option<Vec<u8>>,
    ending: Ending,
}

impl Reader {
    /// The next non-empty chunk of the body, `None` at its end or when it cannot be decoded.
    async fn next_chunk(&mut self) -> Option<Vec<u8>> {
        loop {
            if self.framing.is_done() {
                return None;
            }
            let bytes = match self.first.take() {
                Some(bytes) => bytes,
                None => match self.read().await {
                    Read::Bytes(bytes) => bytes,
                    Read::Eof => {
                        if matches!(self.framing, Framing::Chunked(_)) {
                            self.ending.cut();
                        }
                        return None;
                    }
                    Read::Failed => {
                        self.ending.cut();
                        return None;
                    }
                },
            };
            let Ok(decoded) = self.framing.decode(bytes) else {
                self.ending.cut();
                return None;
            };
            if !decoded.is_empty() {
                return Some(decoded);
            }
        }
    }

    async fn read(&mut self) -> Read {
        let mut buffer = vec![0_u8; READ];
        match self.socket.read(&mut buffer).await {
            Ok(0) => Read::Eof,
            Err(_) => Read::Failed,
            Ok(read) => {
                buffer.truncate(read);
                Read::Bytes(buffer)
            }
        }
    }
}

/// An answer whose head was read and whose body is a stream.
pub(crate) struct Opened {
    /// The head of the answer.
    pub(crate) head: Head,
    /// The body, as the chunks that arrive.
    pub(crate) chunks: Chunks,
    /// How the body ended, readable once the chunks are over.
    pub(crate) ending: Ending,
}

/// Sends `request` to `address` as `client` would and reads the head of the answer; the rest of the body is the
/// stream of the result. The whole call stays within `limit`.
pub(crate) async fn open(
    address: SocketAddr,
    client: &Client,
    request: &Request<'_>,
    limit: Duration,
) -> Result<Opened, CallError> {
    tokio::time::timeout(limit, exchange(address, client, request))
        .await
        .map_err(|_elapsed| CallError::TimedOut(limit))?
}

async fn exchange(
    address: SocketAddr,
    client: &Client,
    request: &Request<'_>,
) -> Result<Opened, CallError> {
    let mut socket = connect(address).await.map_err(CallError::Io)?;
    socket
        .write_all(&client.encode(request))
        .await
        .map_err(CallError::Io)?;
    let mut raw = Vec::new();
    let head = loop {
        match parse_head(&raw) {
            Ok(head) => break head,
            Err(CallError::Malformed("no end of the head")) if raw.len() < HEAD_LIMIT => {}
            Err(error) => return Err(error),
        }
        let mut buffer = vec![0_u8; READ];
        let read = socket.read(&mut buffer).await.map_err(CallError::Io)?;
        if read == 0 {
            return Err(CallError::Malformed("the connection ended inside the head"));
        }
        raw.extend_from_slice(&buffer[..read]);
    };
    let rest = raw.get(head.body_at..).unwrap_or_default().to_vec();
    let ending = Ending::default();
    let reader = Reader {
        socket,
        framing: Framing::of(&head),
        first: (!rest.is_empty()).then_some(rest),
        ending: ending.clone(),
    };
    let chunks = stream::unfold(reader, async |mut reader| {
        reader.next_chunk().await.map(|chunk| (chunk, reader))
    });
    Ok(Opened {
        head,
        chunks: Box::pin(chunks.fuse()),
        ending,
    })
}
