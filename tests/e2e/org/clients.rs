//! The headless clients that connect through the gateway on SSE, WebSocket and GraphQL over SSE (story 3.2a).
//!
//! A client sends the bearer token of a principal and the route host of the seed (`gw.org.test`) to the gateway that
//! listens on loopback, and reads the answer with the shared wire module. A refused open fails with the component
//! `gateway`; a frame that does not arrive within its deadline fails with the component `notification-service`, the
//! one that should have produced it. Nothing here sleeps: every wait is a deadline.

pub(crate) mod body;
pub(crate) mod frames;
use body::Ending;

use std::fmt;
use std::net::SocketAddr;
use std::time::Duration;

use serde_json::json;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::tungstenite::http::{HeaderName, HeaderValue};
use tokio_tungstenite::tungstenite::{self, Error as WsError};
use tokio_tungstenite::{MaybeTlsStream, client_async};

use crate::gateway_seed::GATEWAY_HOST;
use crate::gateway_seed::http::{CallError, Client, Reply, Request, connect};
use crate::tokens::Token;
use crate::wire::{SocketEnd, SseStream, StreamBlock, WebSocket};
pub(crate) use frames::{Frame, Item};

/// How long a frame may take to arrive (D14).
pub(crate) const FRAME_DEADLINE: Duration = Duration::from_secs(15);
/// How long an open, a request or a handshake may take.
pub(crate) const OPEN_LIMIT: Duration = Duration::from_secs(15);
/// The frame waits that one scenario may spend (the budget of D8 counts them, see `tokens::budget_fits`).
pub(crate) const MAX_FRAME_WAITS: u32 = 12;
/// The longest part of a refusal that an error keeps.
const EXCERPT: usize = 500;
/// The component that a missing frame is blamed on.
const SERVICE: &str = "notification-service";

/// What went wrong, in the form of the report (D15).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ClientError {
    /// The component that failed: `gateway`, `notification-service` or `client`.
    pub(crate) component: &'static str,
    /// What was wanted or what came back; it never holds a token.
    pub(crate) what: String,
}

impl fmt::Display for ClientError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.component, self.what)
    }
}

impl std::error::Error for ClientError {}

/// The error of a frame that did not come: the service should have produced it.
fn missing(deadline: Duration) -> ClientError {
    ClientError {
        component: SERVICE,
        what: format!("no frame within {} ms", deadline.as_millis()),
    }
}

fn gateway_error(what: String) -> ClientError {
    ClientError {
        component: "gateway",
        what,
    }
}

fn client_error(what: String) -> ClientError {
    ClientError {
        component: "client",
        what,
    }
}

/// The extras of a request through the gateway.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Extras<'a> {
    /// The token of the `Authorization` header.
    pub(crate) token: Option<&'a Token>,
    /// The `Origin` header.
    pub(crate) origin: Option<&'a str>,
    /// Any other headers.
    pub(crate) headers: &'a [(&'a str, &'a str)],
}

/// The gateway, reached on loopback with the route host.
#[derive(Debug, Clone)]
pub(crate) struct Gateway {
    address: SocketAddr,
    client: Client,
}

impl Gateway {
    /// The gateway that listens on `address`.
    pub(crate) fn new(address: SocketAddr) -> Self {
        Self {
            address,
            client: Client::new(address, GATEWAY_HOST, OPEN_LIMIT),
        }
    }

    /// The address that the connection goes to.
    pub(crate) const fn address(&self) -> SocketAddr {
        self.address
    }

    /// A `GET` of `target`.
    pub(crate) async fn get(&self, target: &str, extras: Extras<'_>) -> Result<Reply, ClientError> {
        self.send("GET", target, None, extras).await
    }

    /// An `OPTIONS` of `target`.
    pub(crate) async fn options(
        &self,
        target: &str,
        extras: Extras<'_>,
    ) -> Result<Reply, ClientError> {
        self.send("OPTIONS", target, None, extras).await
    }

    /// A `POST` of `body` to `target`.
    pub(crate) async fn post(
        &self,
        target: &str,
        body: &str,
        extras: Extras<'_>,
    ) -> Result<Reply, ClientError> {
        self.send("POST", target, Some(body), extras).await
    }

    async fn send(
        &self,
        method: &str,
        target: &str,
        body: Option<&str>,
        extras: Extras<'_>,
    ) -> Result<Reply, ClientError> {
        let request = Request {
            method,
            target,
            headers: headers_of(extras),
            body,
        };
        self.client
            .send(&request)
            .await
            .map_err(|error: CallError| gateway_error(format!("{method} {target}: {error}")))
    }
}

fn headers_of(extras: Extras<'_>) -> Vec<(&str, String)> {
    let mut headers: Vec<(&str, String)> = extras
        .headers
        .iter()
        .map(|(name, value)| (*name, (*value).to_owned()))
        .collect();
    if let Some(token) = extras.token {
        headers.push(("Authorization", format!("Bearer {}", token.as_str())));
    }
    if let Some(origin) = extras.origin {
        headers.push(("Origin", origin.to_owned()));
    }
    headers
}

/// The way that a client reads the events.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Transport {
    /// `GET /api/events/stream`.
    Sse,
    /// `GET /api/events/ws`.
    WebSocket,
    /// `POST /api/graphql` with a subscription, answered as an event stream.
    GraphQl,
}

/// What a client subscribes to.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Subscription {
    /// The event types.
    pub(crate) types: Vec<String>,
    /// The `userId` of the scope.
    pub(crate) user_id: Option<String>,
    /// The `projectId` of the scope.
    pub(crate) project_id: Option<String>,
}

/// Where a connection resumes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) enum Resume {
    /// From the live end.
    #[default]
    None,
    /// After this id, sent as `Last-Event-ID`.
    LastEventId(String),
    /// After this cursor of the notification history, sent as `notificationCursor`.
    Cursor(String),
}

/// The characters that a query value may keep as they are.
pub(crate) fn percent_encode(text: &str) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(byte));
        } else {
            write!(out, "%{byte:02X}").expect("a String takes any text");
        }
    }
    out
}

/// The query of the SSE and WebSocket routes.
pub(crate) fn query_of(subscription: &Subscription, resume: &Resume) -> String {
    let mut pairs = vec![format!(
        "types={}",
        percent_encode(&subscription.types.join(","))
    )];
    if let Some(user) = &subscription.user_id {
        pairs.push(format!("userId={}", percent_encode(user)));
    }
    if let Some(project) = &subscription.project_id {
        pairs.push(format!("projectId={}", percent_encode(project)));
    }
    if let Resume::Cursor(cursor) = resume {
        pairs.push(format!("notificationCursor={}", percent_encode(cursor)));
    }
    pairs.join("&")
}

/// The subscription document of the GraphQL path.
pub(crate) fn document_of(subscription: &Subscription, resume: &Resume) -> String {
    let literal = |text: &str| json!(text).to_string();
    let types: Vec<String> = subscription
        .types
        .iter()
        .map(|name| literal(name))
        .collect();
    let mut arguments = vec![format!("types: [{}]", types.join(", "))];
    if let Some(user) = &subscription.user_id {
        arguments.push(format!("userId: {}", literal(user)));
    }
    if let Some(project) = &subscription.project_id {
        arguments.push(format!("projectId: {}", literal(project)));
    }
    if let Resume::Cursor(cursor) = resume {
        arguments.push(format!("notificationCursor: {}", literal(cursor)));
    }
    format!(
        "subscription {{ events({}) {{ id type data }} }}",
        arguments.join(", ")
    )
}

/// The body of an open client.
enum Body {
    Blocks(SseStream, Ending),
    Socket(Box<WebSocket>),
}

impl fmt::Debug for Body {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Blocks(..) => "Body::Blocks",
            Self::Socket(_) => "Body::Socket",
        })
    }
}

/// What a client opens with: the token, the subscription, where it resumes and the `Origin` of a page, if any.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Connect<'a> {
    /// The bearer token of the principal.
    pub(crate) token: &'a Token,
    /// What the client subscribes to.
    pub(crate) subscription: &'a Subscription,
    /// Where the connection resumes.
    pub(crate) resume: &'a Resume,
    /// The `Origin` header of a page of the CRM.
    pub(crate) origin: Option<&'a str>,
    /// Further request headers, by the names to send: a scenario that forges identity headers sets them here.
    pub(crate) headers: &'a [(&'a str, &'a str)],
}

/// An open event stream of one principal.
#[derive(Debug)]
pub(crate) struct EventClient {
    transport: Transport,
    subscription: Subscription,
    body: Body,
    last_id: Option<String>,
    head: Vec<(String, String)>,
}

impl EventClient {
    /// Opens a stream for `subscription` with the token, resuming as `resume` says. A refusal (any answer but 200 for
    /// a stream, 101 for a WebSocket) or a connection that fails is the component `gateway`.
    pub(crate) async fn open(
        gateway: &Gateway,
        transport: Transport,
        token: &Token,
        subscription: &Subscription,
        resume: &Resume,
    ) -> Result<Self, ClientError> {
        let connect = Connect {
            token,
            subscription,
            resume,
            origin: None,
            headers: &[],
        };
        Self::open_from(gateway, transport, &connect).await
    }

    /// [`Self::open`] with the extras of `connect`, such as the `Origin` header of a page of the CRM.
    pub(crate) async fn open_from(
        gateway: &Gateway,
        transport: Transport,
        connect: &Connect<'_>,
    ) -> Result<Self, ClientError> {
        let (body, head) = match transport {
            Transport::WebSocket => open_socket(gateway, connect).await?,
            Transport::Sse | Transport::GraphQl => open_blocks(gateway, transport, connect).await?,
        };
        Ok(Self {
            transport,
            subscription: connect.subscription.clone(),
            body,
            last_id: None,
            head,
        })
    }

    /// Every value of the response header `name` of the open (the head of the stream or the handshake answer), in
    /// the order sent, the name compared without regard to case.
    pub(crate) fn head_values(&self, name: &str) -> Vec<&str> {
        self.head
            .iter()
            .filter(|(sent, _value)| sent.eq_ignore_ascii_case(name))
            .map(|(_name, value)| value.as_str())
            .collect()
    }

    /// The transport of the client.
    pub(crate) const fn transport(&self) -> Transport {
        self.transport
    }

    /// The id of the last frame that carried one.
    pub(crate) fn last_id(&self) -> Option<&str> {
        self.last_id.as_deref()
    }

    /// Opens the stream again after the last id that was received (`Last-Event-ID`).
    pub(crate) async fn reconnect_after_last_id(
        &mut self,
        gateway: &Gateway,
        token: &Token,
    ) -> Result<(), ClientError> {
        let id = self
            .last_id
            .clone()
            .ok_or_else(|| client_error("no frame with an id was received yet".to_owned()))?;
        self.reconnect(gateway, token, &Resume::LastEventId(id))
            .await
    }

    /// Opens the stream again after `cursor` of the notification history (`notificationCursor`).
    pub(crate) async fn reconnect_after_cursor(
        &mut self,
        gateway: &Gateway,
        token: &Token,
        cursor: &str,
    ) -> Result<(), ClientError> {
        self.reconnect(gateway, token, &Resume::Cursor(cursor.to_owned()))
            .await
    }

    async fn reconnect(
        &mut self,
        gateway: &Gateway,
        token: &Token,
        resume: &Resume,
    ) -> Result<(), ClientError> {
        let fresh = Self::open(gateway, self.transport, token, &self.subscription, resume).await?;
        self.body = fresh.body;
        self.head = fresh.head;
        Ok(())
    }

    /// The next thing on the stream within `deadline`. A ping of a WebSocket is a keep-alive, as a comment is on the
    /// other transports; a pong is passed over.
    pub(crate) async fn next_item(&mut self, deadline: Duration) -> Result<Item, ClientError> {
        let item = match &mut self.body {
            Body::Blocks(stream, ending) => {
                let block = tokio::time::timeout(deadline, stream.next_block())
                    .await
                    .map_err(|_elapsed| missing(deadline))?
                    .map_err(|error| client_error(error.to_string()))?;
                block_item(self.transport, block, ending)?
            }
            Body::Socket(socket) => {
                let message = tokio::time::timeout(deadline, next_socket_item(socket))
                    .await
                    .map_err(|_elapsed| missing(deadline))?;
                text_item(message)?
            }
        };
        if let Item::Frame(Frame { id: Some(id), .. }) = &item {
            self.last_id = Some(id.clone());
        }
        Ok(item)
    }

    /// The next event within `deadline` (the whole wait, keep-alives passed over). The stream's end is an error.
    pub(crate) async fn next_frame(&mut self, deadline: Duration) -> Result<Frame, ClientError> {
        tokio::time::timeout(deadline, self.frame(deadline))
            .await
            .map_err(|_elapsed| missing(deadline))?
    }

    async fn frame(&mut self, deadline: Duration) -> Result<Frame, ClientError> {
        loop {
            match self.next_item(deadline).await? {
                Item::Frame(frame) => return Ok(frame),
                Item::KeepAlive => {}
                Item::Ended { close_code, .. } => {
                    return Err(ClientError {
                        component: SERVICE,
                        what: format!(
                            "the stream ended where a frame was due (close code {close_code:?})"
                        ),
                    });
                }
            }
        }
    }

    /// Closes the connection: a WebSocket sends its close frame first, within the open limit.
    pub(crate) async fn close(self) {
        if let Body::Socket(mut socket) = self.body {
            drop(tokio::time::timeout(OPEN_LIMIT, socket.close(None)).await);
        }
    }
}

fn block_item(
    transport: Transport,
    block: Option<String>,
    ending: &Ending,
) -> Result<Item, ClientError> {
    let Some(text) = block else {
        return Ok(Item::Ended {
            close_code: None,
            clean: ending.is_clean(),
        });
    };
    let block = StreamBlock::parse(text).map_err(|error| client_error(error.to_string()))?;
    let item = if transport == Transport::GraphQl {
        frames::graphql_item(&block)
    } else {
        frames::sse_item(&block)
    };
    item.map_err(client_error)
}

/// What the next message of a WebSocket is, for the client: text, or a ping.
enum SocketMessage {
    Text(String),
    Ping,
}

/// The next text frame or ping of `socket`, with no time limit; a pong is passed over. A close frame, a frame of
/// another kind and a failed connection are the ends that [`SocketEnd`] names.
async fn next_socket_item(socket: &mut WebSocket) -> Result<SocketMessage, SocketEnd> {
    use futures_util::StreamExt as _;
    loop {
        match socket.next().await {
            Some(Ok(Message::Text(text))) => {
                return Ok(SocketMessage::Text(text.as_str().to_owned()));
            }
            Some(Ok(Message::Ping(_))) => return Ok(SocketMessage::Ping),
            Some(Ok(Message::Pong(_))) => {}
            Some(Ok(Message::Close(frame))) => {
                return Err(SocketEnd::Closed(frame.map(|frame| u16::from(frame.code))));
            }
            Some(Ok(Message::Binary(_))) => return Err(SocketEnd::Unexpected("binary".to_owned())),
            Some(Ok(Message::Frame(_))) => return Err(SocketEnd::Unexpected("raw".to_owned())),
            Some(Err(error)) => return Err(SocketEnd::Failed(error.to_string())),
            None => return Err(SocketEnd::Ended),
        }
    }
}

fn text_item(message: Result<SocketMessage, SocketEnd>) -> Result<Item, ClientError> {
    match message {
        Ok(SocketMessage::Ping) => Ok(Item::KeepAlive),
        Ok(SocketMessage::Text(text)) => frames::text_item(&text).map_err(client_error),
        Err(SocketEnd::Closed(code)) => Ok(Item::Ended {
            close_code: code,
            clean: true,
        }),
        Err(SocketEnd::Ended) => Ok(Item::Ended {
            close_code: None,
            clean: false,
        }),
        Err(other) => Err(client_error(other.to_string())),
    }
}

fn excerpt(body: &[u8], token: &Token) -> String {
    let text = String::from_utf8_lossy(body);
    // Replace first, then cut: a token that straddles the cut would otherwise keep its first part.
    text.replace(token.as_str(), "[redacted]")
        .chars()
        .take(EXCERPT)
        .collect()
}

async fn open_blocks(
    gateway: &Gateway,
    transport: Transport,
    connect: &Connect<'_>,
) -> Result<(Body, Vec<(String, String)>), ClientError> {
    let Connect {
        token,
        subscription,
        resume,
        origin,
        headers: extra,
    } = *connect;
    let (method, target, payload) = if transport == Transport::GraphQl {
        let body = json!({"query": document_of(subscription, resume)}).to_string();
        ("POST", "/api/graphql".to_owned(), Some(body))
    } else {
        (
            "GET",
            format!("/api/events/stream?{}", query_of(subscription, resume)),
            None,
        )
    };
    let mut headers = vec![
        ("Authorization", format!("Bearer {}", token.as_str())),
        ("Accept", "text/event-stream".to_owned()),
    ];
    if payload.is_some() {
        headers.push(("Content-Type", "application/json".to_owned()));
    }
    if let Resume::LastEventId(id) = resume {
        headers.push(("Last-Event-ID", id.clone()));
    }
    if let Some(origin) = origin {
        headers.push(("Origin", origin.to_owned()));
    }
    headers.extend(
        extra
            .iter()
            .map(|(name, value)| (*name, (*value).to_owned())),
    );
    let request = Request {
        method,
        target: &target,
        headers,
        body: payload.as_deref(),
    };
    let opened = body::open(gateway.address, &gateway.client, &request, OPEN_LIMIT)
        .await
        .map_err(|error| gateway_error(format!("{method} {target}: {error}")))?;
    if opened.head.status != 200 {
        let status = opened.head.status;
        let mut refusal = Vec::new();
        let mut chunks = opened.chunks;
        let read = async {
            use futures_util::StreamExt as _;
            while let Some(chunk) = chunks.next().await {
                refusal.extend_from_slice(&chunk);
                // Read past the cut by a token's length, so that a token at the cut is whole when it is replaced.
                if refusal.len() >= EXCERPT.saturating_add(token.as_str().len()) {
                    break;
                }
            }
        };
        drop(tokio::time::timeout(OPEN_LIMIT, read).await);
        return Err(gateway_error(format!(
            "{method} {target} answered {status}: {}",
            excerpt(&refusal, token)
        )));
    }
    Ok((
        Body::Blocks(SseStream::new(opened.chunks), opened.ending),
        opened.head.headers,
    ))
}

async fn open_socket(
    gateway: &Gateway,
    settings: &Connect<'_>,
) -> Result<(Body, Vec<(String, String)>), ClientError> {
    let Connect {
        token,
        subscription,
        resume,
        origin,
        headers: extra,
    } = *settings;
    let target = format!("/api/events/ws?{}", query_of(subscription, resume));
    let refuse = |what: String| gateway_error(format!("WebSocket {target}: {what}"));
    let mut request = format!("ws://{GATEWAY_HOST}{target}")
        .into_client_request()
        .map_err(|error| refuse(error.to_string()))?;
    let bearer = HeaderValue::from_str(&format!("Bearer {}", token.as_str()))
        .map_err(|_error| refuse("the token is not a header value".to_owned()))?;
    request.headers_mut().insert("Authorization", bearer);
    if let Resume::LastEventId(id) = resume {
        let value = HeaderValue::from_str(id)
            .map_err(|_error| refuse("the id is not a header value".to_owned()))?;
        request.headers_mut().insert("Last-Event-ID", value);
    }
    if let Some(origin) = origin {
        let value = HeaderValue::from_str(origin)
            .map_err(|_error| refuse("the origin is not a header value".to_owned()))?;
        request.headers_mut().insert("Origin", value);
    }
    for (name, value) in extra {
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|_error| refuse("a header name is not valid".to_owned()))?;
        let value = HeaderValue::from_str(value)
            .map_err(|_error| refuse("a header value is not valid".to_owned()))?;
        request.headers_mut().append(name, value);
    }
    let handshake = async {
        let socket = connect(gateway.address).await.map_err(WsError::Io)?;
        client_async(request, MaybeTlsStream::Plain(socket)).await
    };
    let (socket, response) = tokio::time::timeout(OPEN_LIMIT, handshake)
        .await
        .map_err(|_elapsed| refuse(format!("no handshake within {} ms", OPEN_LIMIT.as_millis())))?
        .map_err(|error| refuse(refusal_of(&error, token)))?;
    let head = response
        .headers()
        .iter()
        .filter_map(|(name, value)| {
            value
                .to_str()
                .ok()
                .map(|text| (name.as_str().to_owned(), text.to_owned()))
        })
        .collect();
    Ok((Body::Socket(Box::new(socket)), head))
}

fn refusal_of(error: &tungstenite::Error, token: &Token) -> String {
    if let WsError::Http(response) = error {
        format!("answered {}", response.status())
    } else {
        error.to_string().replace(token.as_str(), "[redacted]")
    }
}
