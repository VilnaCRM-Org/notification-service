//! A started node of the event stream served on a loopback port of its own, behind the body limit
//! the service applies to every route, and a WebSocket client of it.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use std::time::SystemTime;

use axum::extract::DefaultBodyLimit;
use event_stream_application::StoreWait;
use event_stream_application::http::catch_up::CatchUpState;
use event_stream_application::http::{EventStreamState, StreamSettings, router};
use event_stream_application::{
    EventPublisher as _, Hub, HubSettings, ReplaySettings, StatusSource, Subscriptions, TailState,
    Window,
};
use event_stream_domain::{Cursor, TopicReplay};
use futures_util::{SinkExt as _, StreamExt as _};
use test_support::bus::FakeQueryBus;
use test_support::catch_up::FakeOwnerNotifications;
use test_support::catch_up::metrics::RecordingCatchUpMetrics;
use test_support::clock::FixedClock;
use test_support::fixture::{scoped_event, stored_event};
use test_support::metrics::RecordingIamMetrics;
use test_support::static_topic::StaticTopic;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::tungstenite::handshake::client::generate_key;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use tokio_tungstenite::{WebSocketStream, client_async};

/// The limit of every awaited call of a test; the sockets are real, so the clock is too.
pub(crate) const LIMIT: Duration = Duration::from_secs(10);

/// The keep-alive of a node whose test must see no ping.
pub(crate) const QUIET: Duration = Duration::from_secs(60);

/// The position at which every node starts, and the floor of its window.
pub(crate) const START: u64 = 900;

/// The request body limit of a node (`HTTP_MAX_BODY_BYTES` in the service), far below one
/// WebSocket message, so that a test reading a larger message shows the limit does not apply.
pub(crate) const BODY_LIMIT: usize = 1_024;

/// A WebSocket client over a plain TCP stream.
pub(crate) type Client = WebSocketStream<TcpStream>;

/// The settings of a node.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Settings {
    /// The queue of each subscriber.
    pub(crate) buffer: usize,
    /// The ping period and write deadline.
    pub(crate) keep_alive: Duration,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            buffer: 64,
            keep_alive: QUIET,
        }
    }
}

/// A started node at [`START`] whose routes are served on `address` behind [`BODY_LIMIT`].
pub(crate) struct Node {
    pub(crate) hub: Arc<Hub>,
    /// The IAM metrics the routes of the node report to.
    pub(crate) iam_metrics: RecordingIamMetrics,
    window: Arc<Window>,
    _tail: watch::Sender<TailState>,
    pub(crate) address: SocketAddr,
    _server: JoinHandle<()>,
}

/// Serves a started node with `settings` and an empty topic for its replays.
pub(crate) async fn node(settings: Settings) -> Node {
    node_with(settings, Arc::new(StaticTopic::empty())).await
}

/// Serves a started node with `settings` whose replays read `replay`.
pub(crate) async fn node_with(settings: Settings, replay: Arc<dyn TopicReplay>) -> Node {
    node_serving(settings, replay, None).await
}

/// Serves a started node with an empty topic whose notification history is the fake `store`,
/// which keeps `order.paid` and whose progress mark is at [`START`].
pub(crate) async fn node_catching(settings: Settings, store: &FakeOwnerNotifications) -> Node {
    store.keep(&["order.paid"]);
    store.set_mark(Some(Cursor::new(START)));
    let catch_up = CatchUpState {
        store: Arc::new(store.clone()),
        wait: StoreWait::new(Duration::from_millis(200)).unwrap(),
        metrics: Arc::new(RecordingCatchUpMetrics::new()),
    };
    node_serving(settings, Arc::new(StaticTopic::empty()), Some(catch_up)).await
}

async fn node_serving(
    settings: Settings,
    replay: Arc<dyn TopicReplay>,
    catch_up: Option<CatchUpState>,
) -> Node {
    let hub = Hub::new(
        HubSettings {
            max_subscribers: 16,
            buffer: settings.buffer,
        },
        Arc::new(FixedClock::at(SystemTime::UNIX_EPOCH)),
    );
    hub.start(Cursor::new(START));
    let window = Arc::new(Window::new(1_000, usize::MAX));
    window.restart(Cursor::new(START));
    let (tail, receiver) = watch::channel(TailState {
        started: true,
        ..TailState::default()
    });
    let subscriptions = Subscriptions::new(
        Arc::clone(&hub),
        Arc::clone(&window),
        replay,
        receiver.clone(),
        ReplaySettings {
            max_events: 1_000_000,
            max_data_bytes: 65_536,
            permits: 4,
        },
    );
    let iam_metrics = RecordingIamMetrics::new();
    let state = EventStreamState {
        query_bus: Arc::new(FakeQueryBus::unregistered()),
        subscriptions: Arc::new(subscriptions),
        status: Arc::new(StatusSource::new(
            receiver,
            Arc::clone(&window),
            Arc::<Hub>::clone(&hub),
        )),
        hub: Arc::clone(&hub),
        catch_up,
        settings: StreamSettings {
            keep_alive: settings.keep_alive,
        },
        iam_metrics: Arc::new(iam_metrics.clone()),
    };
    let (routes, _document) = router::<EventStreamState>().split_for_parts();
    let listener = listen().await;
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let app = routes
            .layer(DefaultBodyLimit::max(BODY_LIMIT))
            .with_state(state);
        axum::serve(listener, app).await.unwrap();
    });
    Node {
        hub,
        iam_metrics,
        window,
        _tail: tail,
        address,
        _server: server,
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "integration tests open the sockets their subject talks to"
)]
async fn listen() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}

#[expect(
    clippy::disallowed_methods,
    reason = "integration tests open the sockets their subject talks to"
)]
async fn dial(address: SocketAddr) -> TcpStream {
    bounded(TcpStream::connect(address)).await.unwrap()
}

/// Awaits `future` within [`LIMIT`].
pub(crate) async fn bounded<F: Future>(future: F) -> F::Output {
    timeout(LIMIT, future)
        .await
        .expect("the call must end within the limit")
}

/// The data of the event `id`.
pub(crate) fn event_json(id: u64) -> String {
    format!(r#"{{"n":{id}}}"#)
}

/// The WebSocket frame of the event `id` of `event_type`.
pub(crate) fn frame(id: u64, event_type: &str) -> String {
    format!(
        r#"{{"id":"{id}","type":"{event_type}","data":{}}}"#,
        event_json(id)
    )
}

impl Node {
    /// What the tail does with a valid event: the window first, then the hub.
    pub(crate) fn pass(&self, id: u64, event_type: &str) {
        let event = stored_event(id, event_type, &event_json(id));
        self.window.push(Arc::new(event.clone()));
        self.hub.publish(&event);
    }

    /// [`Node::pass`] for an event of the user `user` and the project `project`.
    pub(crate) fn pass_scoped(
        &self,
        id: u64,
        event_type: &str,
        user: Option<&str>,
        project: Option<&str>,
    ) {
        let event = event_stream_domain::StoredEvent {
            json: event_json(id),
            ..scoped_event(id, event_type, user, project)
        };
        self.window.push(Arc::new(event.clone()));
        self.hub.publish(&event);
    }

    /// Sends the handshake on `/events/ws` with `query`, which the node must refuse; returns the
    /// status, the content type and the complete body of its answer. The request goes over a raw
    /// stream, so that the whole body is read up to its `Content-Length` (or the end of the
    /// connection) and not only what arrived with the headers.
    pub(crate) async fn connect_refused(&self, query: &str) -> (u16, String, String) {
        let request = format!(
            "GET /events/ws{query} HTTP/1.1\r\nHost: {}\r\nConnection: Upgrade\r\n\
             Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: {}\r\n\r\n",
            self.address,
            generate_key(),
        );
        let mut stream = dial(self.address).await;
        bounded(stream.write_all(request.as_bytes())).await.unwrap();
        let mut raw = Vec::new();
        let head_end = loop {
            if let Some(position) = raw.windows(4).position(|window| window == b"\r\n\r\n") {
                break position.saturating_add(4);
            }
            let mut chunk = [0_u8; 1_024];
            let read = bounded(stream.read(&mut chunk)).await.unwrap();
            assert!(read > 0, "the connection ended inside the headers");
            raw.extend_from_slice(&chunk[..read]);
        };
        let head = String::from_utf8(raw[..head_end].to_vec()).unwrap();
        let mut lines = head.split("\r\n");
        let status: u16 = lines
            .next()
            .and_then(|line| line.split(' ').nth(1))
            .and_then(|code| code.parse().ok())
            .expect("a status line");
        let header = |name: &str| {
            lines
                .clone()
                .filter_map(|line| line.split_once(':'))
                .find(|(key, _)| key.eq_ignore_ascii_case(name))
                .map(|(_, value)| value.trim().to_owned())
        };
        let content_type = header("content-type").expect("a content type");
        let length: Option<usize> = header("content-length").map(|value| value.parse().unwrap());
        let mut body = raw[head_end..].to_vec();
        while length.is_none_or(|length| body.len() < length) {
            let mut chunk = [0_u8; 1_024];
            let read = bounded(stream.read(&mut chunk)).await.unwrap();
            if read == 0 {
                break;
            }
            body.extend_from_slice(&chunk[..read]);
        }
        (status, content_type, String::from_utf8(body).unwrap())
    }

    /// Sends a plain GET of `/events/ws` with `query` and the raw header lines `headers` (each
    /// ending in CRLF), without the upgrade headers, and returns the status of the answer.
    pub(crate) async fn refused_upgrade(&self, query: &str, headers: &str) -> u16 {
        let request = format!(
            "GET /events/ws{query} HTTP/1.1\r\nHost: {}\r\n{headers}Connection: close\r\n\r\n",
            self.address,
        );
        let mut stream = dial(self.address).await;
        bounded(stream.write_all(request.as_bytes())).await.unwrap();
        let mut raw = Vec::new();
        bounded(stream.read_to_end(&mut raw)).await.unwrap();
        String::from_utf8(raw)
            .unwrap()
            .split(' ')
            .nth(1)
            .and_then(|code| code.parse().ok())
            .expect("a status line")
    }

    /// Opens a WebSocket on `/events/ws` with `query` (empty or starting with `?`) and, when
    /// given, the `Last-Event-ID` header; returns the client and the status of the handshake.
    pub(crate) async fn connect(&self, query: &str, last_event_id: Option<&str>) -> (Client, u16) {
        self.connect_as(query, last_event_id, &[]).await
    }

    /// [`Node::connect`] with the principal headers `headers` of the gateway besides.
    pub(crate) async fn connect_as(
        &self,
        query: &str,
        last_event_id: Option<&str>,
        headers: &[(&'static str, &str)],
    ) -> (Client, u16) {
        let mut request = format!("ws://{}/events/ws{query}", self.address)
            .into_client_request()
            .unwrap();
        if let Some(id) = last_event_id {
            request
                .headers_mut()
                .insert("last-event-id", id.parse().unwrap());
        }
        for (name, value) in headers {
            request.headers_mut().insert(*name, value.parse().unwrap());
        }
        let stream = dial(self.address).await;
        let (client, response) = bounded(client_async(request, stream)).await.unwrap();
        (client, response.status().as_u16())
    }
}

/// The next message of the client.
pub(crate) async fn next(client: &mut Client) -> Option<Result<Message, WsError>> {
    bounded(client.next()).await
}

/// The text of the next message, which must be a text frame.
pub(crate) async fn text(client: &mut Client) -> String {
    match next(client).await {
        Some(Ok(Message::Text(text))) => text.as_str().to_owned(),
        other => panic!("not a text frame: {other:?}"),
    }
}

/// The texts of the next `count` messages, which must be text frames.
pub(crate) async fn texts(client: &mut Client, count: usize) -> Vec<String> {
    let mut texts = Vec::with_capacity(count);
    for _ in 0..count {
        texts.push(text(client).await);
    }
    texts
}

/// Sends one message.
pub(crate) async fn send(client: &mut Client, message: Message) {
    bounded(client.send(message)).await.unwrap();
}

/// Sends a ping and waits for its pong: the server reads inbound frames in order, so every frame
/// sent before the ping was handled once the pong arrives.
pub(crate) async fn barrier(client: &mut Client) {
    send(client, Message::Ping("barrier".into())).await;
    match next(client).await {
        Some(Ok(Message::Pong(payload))) => assert_eq!(payload.as_ref(), b"barrier"),
        other => panic!("not the pong of the barrier: {other:?}"),
    }
}
