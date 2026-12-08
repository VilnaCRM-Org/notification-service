//! The wire clients that both end-to-end suites share: the frames of an SSE stream and of a GraphQL event stream,
//! and the text frames of a WebSocket.
//!
//! The in-process suite (`tests/e2e/world.rs`) and the org suite (`tests/e2e/org/`, ADR 0033) read the answers of
//! the service with these parsers, so a frame means the same in both. The module depends on `tokio`,
//! `tokio-tungstenite` and `futures-util` and on nothing of the application or of an HTTP stack: a stream is any
//! stream of byte chunks ([`Chunks`]), whatever carried them. Its tests (`org/wire/tests.rs`) are included by `org/harness.rs` only (the
//! `e2e` target has `harness = false`), so no runner holds code that only tests use.

use std::fmt;
use std::sync::Mutex;
use std::time::Duration;

use futures_util::stream::BoxStream;
use futures_util::{SinkExt as _, StreamExt as _};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

/// The bytes of a body as they arrive, one item for each read: where a chunk ends says nothing about where a frame
/// ends.
pub(crate) type Chunks = BoxStream<'static, Vec<u8>>;

/// A WebSocket client of a node or of a gateway.
pub(crate) type WebSocket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// A field that an event stream may not carry: the parsers know `id`, `event` and `data`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UnexpectedField {
    /// The name of the field.
    field: String,
    /// The block that held it.
    block: String,
}

impl fmt::Display for UnexpectedField {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "unexpected field \"{}\" in the event-stream block \"{}\"",
            self.field.escape_debug(),
            self.block.escape_debug()
        )
    }
}

/// Why the next frame of an event stream could not be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StreamError {
    /// The body ended inside a block: the unread bytes.
    EndedInBlock(String),
    /// A block held a field that is none of `id`, `event` and `data`.
    Field(UnexpectedField),
    /// A whole block was not UTF-8: its bytes. The suite never replaces bytes it cannot read.
    NotUtf8(Vec<u8>),
}

impl fmt::Display for StreamError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EndedInBlock(unread) => {
                write!(
                    formatter,
                    "the stream ended inside a block: \"{}\"",
                    unread.escape_debug()
                )
            }
            Self::Field(field) => field.fmt(formatter),
            Self::NotUtf8(bytes) => {
                write!(
                    formatter,
                    "an event-stream block is not UTF-8: \"{}\"",
                    bytes.escape_ascii()
                )
            }
        }
    }
}

/// The name and the value of one line of a block: the value follows the first colon and one optional space.
fn field_of(line: &str) -> (&str, String) {
    let (field, value) = line.split_once(':').unwrap_or((line, ""));
    (field, value.strip_prefix(' ').unwrap_or(value).to_owned())
}

/// Appends `value` to the `data` fields read so far: they join with a line break.
fn append_data(data: &mut Option<String>, value: String) {
    *data = Some(match data.take() {
        Some(data) => format!("{data}\n{value}"),
        None => value,
    });
}

/// The fields of one SSE frame as a client reads them.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct SseEvent {
    /// The `id` field.
    pub(crate) id: Option<String>,
    /// The `event` field.
    pub(crate) event: Option<String>,
    /// The `data` fields, joined by line breaks.
    pub(crate) data: Option<String>,
}

impl SseEvent {
    /// The fields of `block`, the lines of one frame up to the empty line that ends it; `None` for a frame of
    /// comments only, such as the keep-alive.
    pub(crate) fn parse(block: &str) -> Result<Option<Self>, UnexpectedField> {
        let mut event = Self::default();
        let mut any = false;
        let fields = block
            .lines()
            .filter(|line| !line.is_empty() && !line.starts_with(':'));
        for line in fields {
            let (field, value) = field_of(line);
            match field {
                "id" => event.id = Some(value),
                "event" => event.event = Some(value),
                "data" => append_data(&mut event.data, value),
                other => {
                    return Err(UnexpectedField {
                        field: other.to_owned(),
                        block: block.to_owned(),
                    });
                }
            }
            any = true;
        }
        Ok(any.then_some(event))
    }
}

/// One block of an event stream of the GraphQL path as a client reads it: the lines up to the empty line that ends
/// it, comments included.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct StreamBlock {
    /// The bytes of the block, its closing empty line included.
    pub(crate) text: String,
    /// The `event` field.
    pub(crate) event: Option<String>,
    /// The `id` field.
    pub(crate) id: Option<String>,
    /// The `data` fields, joined by line breaks; `Some("")` for a bare `data:` line.
    pub(crate) data: Option<String>,
    /// The comment lines, each without its leading colon.
    pub(crate) comments: Vec<String>,
}

impl StreamBlock {
    /// The fields and comments of `text`, one whole block; a field other than `event`, `id` and `data` is an
    /// error.
    pub(crate) fn parse(text: String) -> Result<Self, UnexpectedField> {
        let mut block = Self::default();
        for line in text.lines().filter(|line| !line.is_empty()) {
            block.read_line(line, &text)?;
        }
        block.text = text;
        Ok(block)
    }

    /// Takes one non-empty line of the block: a comment when it starts with a colon, else a field.
    fn read_line(&mut self, line: &str, text: &str) -> Result<(), UnexpectedField> {
        if let Some(comment) = line.strip_prefix(':') {
            self.comments.push(comment.to_owned());
            return Ok(());
        }
        let (field, value) = field_of(line);
        match field {
            "event" => self.event = Some(value),
            "id" => self.id = Some(value),
            "data" => append_data(&mut self.data, value),
            other => {
                return Err(UnexpectedField {
                    field: other.to_owned(),
                    block: text.to_owned(),
                });
            }
        }
        Ok(())
    }

    /// True for a block of comments only, such as the keep-alive.
    pub(crate) const fn is_comment(&self) -> bool {
        self.event.is_none()
            && self.id.is_none()
            && self.data.is_none()
            && !self.comments.is_empty()
    }
}

/// An open event stream, of the SSE route or of the GraphQL path, and the bytes read from it that do not end a
/// block yet.
///
/// The chunks are `Send` but not `Sync`; behind the mutex the stream stays `Sync`, so the futures of the steps that
/// borrow it stay `Send`. The chunks are only reached through `Mutex::get_mut`, so no lock is ever taken.
pub(crate) struct SseStream {
    chunks: Mutex<Chunks>,
    unread: Vec<u8>,
}

impl fmt::Debug for SseStream {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SseStream")
            .field("unread", &self.unread.len())
            .finish_non_exhaustive()
    }
}

impl SseStream {
    /// An open stream over the `chunks` of an answer.
    pub(crate) const fn new(chunks: Chunks) -> Self {
        Self {
            chunks: Mutex::new(chunks),
            unread: Vec::new(),
        }
    }

    /// The next whole block of the stream, comments included, with no time limit; `None` once the body ended at
    /// the end of a block, an error when it ended inside one.
    pub(crate) async fn next_block(&mut self) -> Result<Option<String>, StreamError> {
        loop {
            if let Some(block) = self.take_block()? {
                return Ok(Some(block));
            }
            if !self.read_chunk().await {
                return if self.unread.is_empty() {
                    Ok(None)
                } else {
                    Err(StreamError::EndedInBlock(
                        String::from_utf8_lossy(&self.unread).into_owned(),
                    ))
                };
            }
        }
    }

    /// Reads the next chunk of the body into the unread bytes; false once the body ended.
    async fn read_chunk(&mut self) -> bool {
        let chunks = self
            .chunks
            .get_mut()
            .expect("the chunks are never locked, so the mutex is never poisoned");
        let Some(chunk) = chunks.next().await else {
            return false;
        };
        self.unread.extend_from_slice(&chunk);
        true
    }

    /// The first whole block of the bytes read, its closing empty line included, when there is one.
    fn take_block(&mut self) -> Result<Option<String>, StreamError> {
        let Some(end) = self.unread.windows(2).position(|pair| pair == b"\n\n") else {
            return Ok(None);
        };
        let block: Vec<u8> = self.unread.drain(..end.saturating_add(2)).collect();
        String::from_utf8(block)
            .map(Some)
            .map_err(|error| StreamError::NotUtf8(error.into_bytes()))
    }

    /// The next event of the stream, with no time limit; keep-alives are passed over. `None` once the body ended.
    pub(crate) async fn next_event(&mut self) -> Result<Option<SseEvent>, StreamError> {
        loop {
            if let Some(event) = self.take_event()? {
                return Ok(Some(event));
            }
            if !self.read_chunk().await {
                return Ok(None);
            }
        }
    }

    /// The next event of the stream when one is whole within `limit`; `None` when the time runs out or the body
    /// ended.
    pub(crate) async fn next_event_within(
        &mut self,
        limit: Duration,
    ) -> Result<Option<SseEvent>, StreamError> {
        tokio::time::timeout(limit, self.next_event())
            .await
            .unwrap_or(Ok(None))
    }

    /// The first whole event of the bytes read, when there is one.
    fn take_event(&mut self) -> Result<Option<SseEvent>, StreamError> {
        while let Some(block) = self.take_block()? {
            if let Some(event) = SseEvent::parse(&block).map_err(StreamError::Field)? {
                return Ok(Some(event));
            }
        }
        Ok(None)
    }
}

/// Why the next text frame of a WebSocket did not come.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SocketEnd {
    /// The peer sent a close frame: its code, when it named one.
    Closed(Option<u16>),
    /// The connection ended with no close frame.
    Ended,
    /// The connection failed: the reason.
    Failed(String),
    /// A frame that is neither text, ping nor pong: its kind.
    Unexpected(String),
}

impl fmt::Display for SocketEnd {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed(Some(code)) => {
                write!(formatter, "the peer closed the socket with code {code}")
            }
            Self::Closed(None) => formatter.write_str("the peer closed the socket without a code"),
            Self::Ended => formatter.write_str("the connection ended with no close frame"),
            Self::Failed(reason) => write!(formatter, "the connection failed: {reason}"),
            Self::Unexpected(kind) => write!(formatter, "a {kind} frame came where text was due"),
        }
    }
}

/// The reason a received message is not a frame to pass over: a close frame, a frame of another kind.
fn end_of(message: Message) -> SocketEnd {
    match message {
        Message::Close(frame) => SocketEnd::Closed(frame.map(|frame| u16::from(frame.code))),
        Message::Binary(_) => SocketEnd::Unexpected("binary".to_owned()),
        Message::Frame(_) => SocketEnd::Unexpected("raw".to_owned()),
        Message::Text(_) => SocketEnd::Unexpected("text".to_owned()),
        Message::Ping(_) => SocketEnd::Unexpected("ping".to_owned()),
        Message::Pong(_) => SocketEnd::Unexpected("pong".to_owned()),
    }
}

/// The next message of `socket`: an error when the connection failed or ended.
async fn next_message(socket: &mut WebSocket) -> Result<Message, SocketEnd> {
    match socket.next().await {
        Some(Ok(message)) => Ok(message),
        Some(Err(error)) => Err(SocketEnd::Failed(error.to_string())),
        None => Err(SocketEnd::Ended),
    }
}

/// The next text frame of `socket`, with no time limit: pings and pongs are passed over.
pub(crate) async fn next_text(socket: &mut WebSocket) -> Result<String, SocketEnd> {
    loop {
        match next_message(socket).await? {
            Message::Text(text) => return Ok(text.as_str().to_owned()),
            Message::Ping(_) | Message::Pong(_) => {}
            other @ (Message::Binary(_) | Message::Close(_) | Message::Frame(_)) => {
                return Err(end_of(other));
            }
        }
    }
}

/// Sends `command` as a text frame, then a ping with the payload `barrier`, and waits for its pong, with no time
/// limit: pings of the peer are passed over. A peer reads the messages of a connection in order and answers a ping
/// after it handled what came before, so the command has taken effect once the pong arrives.
pub(crate) async fn send_command(
    socket: &mut WebSocket,
    command: String,
    barrier: &str,
) -> Result<(), SocketEnd> {
    for message in [
        Message::text(command),
        Message::Ping(barrier.to_owned().into()),
    ] {
        socket
            .send(message)
            .await
            .map_err(|error| SocketEnd::Failed(error.to_string()))?;
    }
    loop {
        match next_message(socket).await? {
            Message::Pong(payload) if payload.as_ref() == barrier.as_bytes() => return Ok(()),
            Message::Ping(_) => {}
            other @ (Message::Text(_)
            | Message::Binary(_)
            | Message::Pong(_)
            | Message::Close(_)
            | Message::Frame(_)) => return Err(end_of(other)),
        }
    }
}
