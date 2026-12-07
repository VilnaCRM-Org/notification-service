//! The closure of streams on IAM events in a scenario: the IAM topic of the scenario, the records
//! a transactional producer commits to it as IAM does, and the streams of the principals that the
//! gateway would have admitted (SSE, WebSocket and GraphQL, each with the principal headers).
//!
//! The streams of a scenario are kept by name, so that a step can say which of them must end and
//! which must stay open and receive the next event.

use std::collections::BTreeMap;
use std::time::Duration;

use axum::body::Body;
use axum::http::request::Builder as RequestBuilder;
use axum::http::{Request, header};
use futures_util::StreamExt as _;
use jiff::{SignedDuration, Timestamp};
use krafka::producer::Record;
use serde_json::{Value, json};
use tokio::time::Instant;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tower::ServiceExt as _;

use super::{
    AppWorld, Broker, Config, EVENT_STREAM, GRAPHQL_PATH, SseEvent, SseStream, WebSocket, bounded,
    chunks, is_event_stream,
};

/// The principal headers that the gateway sets on every request it forwards.
const SUBJECT: &str = "x-iam-subject";
const SUBJECT_KIND: &str = "x-iam-subject-kind";
const SESSION: &str = "x-iam-session";
const POLICY_VERSION: &str = "x-iam-policy-version";

/// The kind of transport of a stream of a scenario.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Transport {
    Sse,
    WebSocket,
    GraphQl,
}

impl Transport {
    /// The transport a table of a scenario names.
    pub(crate) fn named(name: &str) -> Self {
        match name {
            "SSE" => Self::Sse,
            "WebSocket" => Self::WebSocket,
            "GraphQL" => Self::GraphQl,
            other => panic!("unknown transport {other:?}: SSE, WebSocket or GraphQL"),
        }
    }
}

/// Who the gateway says a stream belongs to.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Principal<'a> {
    /// The scenario name of the user, who is also the scope of the stream.
    pub(crate) user: &'a str,
    /// The session of the token.
    pub(crate) session: &'a str,
    /// The policy version the gateway decided on, absent for a stream without one.
    pub(crate) version: Option<&'a str>,
}

/// An open stream of a principal.
#[derive(Debug)]
enum Client {
    Sse(SseStream),
    WebSocket(Box<WebSocket>),
    GraphQl(SseStream),
}

/// What a scenario keeps about the IAM topic and its streams.
#[derive(Debug, Default)]
pub(super) struct IamWorld {
    /// The IAM topic of the node of the scenario; it is not created before a step creates it.
    topic: Option<String>,
    /// Set once the IAM topic was created.
    broker: Option<Broker>,
    /// The streams of the scenario by name.
    streams: BTreeMap<String, Client>,
    /// When the last commit was acknowledged.
    committed: Option<Instant>,
    /// The offset of the last record that was committed.
    offset: Option<u64>,
    /// The instant `t0` that a step took before the node started.
    t0: Option<Timestamp>,
    /// Counts the records and the transactions of the scenario.
    sequence: usize,
}

impl IamWorld {
    /// Drops every stream of the scenario.
    pub(super) fn close_streams(&mut self) {
        self.streams.clear();
    }
}

/// `time` as the `occurredAt` of an IAM record: RFC 3339, UTC, six fraction digits.
fn rfc3339_micros(time: Timestamp) -> String {
    time.strftime("%Y-%m-%dT%H:%M:%S%.6fZ").to_string()
}

/// The principal headers of `principal`: the subject of kind `user`, the session and, when it has
/// one, the policy version.
fn headers_of(user: &str, principal: &Principal<'_>) -> Vec<(&'static str, String)> {
    let mut headers = vec![
        (SUBJECT, user.to_owned()),
        (SUBJECT_KIND, "user".to_owned()),
        (SESSION, principal.session.to_owned()),
    ];
    if let Some(version) = principal.version {
        headers.push((POLICY_VERSION, version.to_owned()));
    }
    headers
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "the IAM steps of the world live in their own file"
)]
impl AppWorld {
    /// Gives the configuration of a node the IAM topic of the scenario, when it has one.
    pub(super) fn use_iam_topic(&self, config: &mut Config) {
        if let Some(topic) = &self.iam.topic {
            config.iam.topic.clone_from(topic);
        }
    }

    /// Deletes the IAM topic of the scenario, when it was created.
    pub(super) async fn end_iam_topic(&mut self) {
        if let (Some(broker), Some(topic)) = (self.iam.broker.take(), self.iam.topic.as_deref()) {
            broker.delete(topic).await;
        }
    }

    /// Takes the instant `t0`.
    pub(crate) fn take_t0(&mut self) {
        self.iam.t0 = Some(Timestamp::now());
    }

    /// The instant `t0` of the scenario.
    fn t0(&self) -> Timestamp {
        self.iam.t0.expect("a step took the instant t0")
    }

    /// Starts a node on a topic of its own and an IAM topic of its own, which has `partitions`
    /// partitions when that is set and otherwise only gets its name, and waits until the node is
    /// ready.
    pub(crate) async fn start_ready_node_with_iam_topic(&mut self, partitions: Option<i32>) {
        let topic = self.name_topic();
        let iam_topic = format!("{topic}.iam");
        self.broker = Some(Broker::create(&topic).await);
        if let Some(partitions) = partitions {
            self.iam.broker = Some(Broker::create_partitioned(&iam_topic, partitions).await);
        }
        self.iam.topic = Some(iam_topic);
        self.start_node(topic).await;
        super::wait_until_ready(&self.node().router).await;
    }

    /// Creates the IAM topic that the node of the scenario was started without.
    pub(crate) async fn create_iam_topic(&mut self) {
        let topic = self.iam.topic.clone().expect("the node has an IAM topic");
        assert!(self.iam.broker.is_none(), "the IAM topic already exists");
        self.iam.broker = Some(Broker::create(&topic).await);
        // The 2 s of the next commit are counted from a tail that already reads the topic: the
        // rounds that failed while the topic was missing sleep `KAFKA_RETRY_DELAY` each.
        self.wait_for_iam_state("running", None).await;
    }

    /// Opens the stream `name` of `principal` on `transport`; the user is the scope of the stream,
    /// made unique to the scenario.
    pub(crate) async fn open_principal_stream(
        &mut self,
        name: &str,
        transport: Transport,
        principal: Principal<'_>,
    ) {
        let user = self.history_user(principal.user);
        let headers = headers_of(&user, &principal);
        let client = match transport {
            Transport::Sse => {
                let path = format!("/api/events/stream?types=order.paid&userId={user}");
                Client::Sse(
                    self.open_body(Request::get(path), Body::empty(), &headers)
                        .await,
                )
            }
            Transport::GraphQl => {
                let document = format!(
                    r#"subscription {{ events(types: ["order.paid"], userId: "{user}") {{ id type data }} }}"#
                );
                let body = json!({ "query": document }).to_string();
                let request =
                    Request::post(GRAPHQL_PATH).header(header::CONTENT_TYPE, "application/json");
                Client::GraphQl(self.open_body(request, Body::from(body), &headers).await)
            }
            Transport::WebSocket => {
                Client::WebSocket(Box::new(self.open_socket(&user, &headers).await))
            }
        };
        self.iam.streams.insert(name.to_owned(), client);
    }

    /// Sends `request` with the principal `headers` and an event-stream `Accept` to the node; the
    /// answer must be 200 with an event stream.
    async fn open_body(
        &self,
        request: RequestBuilder,
        body: Body,
        headers: &[(&'static str, String)],
    ) -> SseStream {
        let mut request = request.header(header::ACCEPT, EVENT_STREAM);
        for (name, value) in headers {
            request = request.header(*name, value.as_str());
        }
        let request = request.body(body).expect("valid request");
        let response = bounded(self.node().router.clone().oneshot(request))
            .await
            .expect("infallible");
        assert_eq!(response.status().as_u16(), 200, "the stream opens");
        assert!(is_event_stream(response.headers()), "an event stream");
        SseStream::new(chunks(response.into_body()))
    }

    /// Opens a WebSocket of the user on the served node with the principal `headers`.
    async fn open_socket(&self, user: &str, headers: &[(&'static str, String)]) -> WebSocket {
        let url = format!(
            "ws://{}/api/events/ws?types=order.paid&userId={user}",
            self.node().address
        );
        let mut request = url.into_client_request().expect("a WebSocket request");
        for (name, value) in headers {
            request
                .headers_mut()
                .insert(*name, value.parse().expect("a header value"));
        }
        let (socket, response) = bounded(connect_async(request))
            .await
            .expect("the WebSocket opens");
        assert_eq!(response.status().as_u16(), 101);
        socket
    }

    /// Asserts that the instant now is before `t0` plus `seconds`.
    pub(crate) fn assert_before_t0_plus(&self, seconds: i64) {
        let limit = self
            .t0()
            .checked_add(SignedDuration::from_secs(seconds))
            .expect("an instant in range");
        assert!(
            Timestamp::now() < limit,
            "the step ran later than t0 + {seconds} s"
        );
    }

    /// Commits one IAM record of `event_type` with `data` in a transaction, as the relay of IAM
    /// does. The record carries the `occurredAt` and the Kafka timestamp of `at`, which is now
    /// when `None`; the acknowledgement of the commit is the instant that the 2 s are counted from.
    /// The record key and the `aggregateId` member of `data` are `key`, a stand-in for the
    /// aggregate id that the relay of IAM uses as the record key (`research.md` does not name it
    /// for each type, and the tail ignores record keys).
    pub(crate) async fn commit_iam_record(
        &mut self,
        event_type: &str,
        key: &str,
        mut data: Value,
        at: Option<Timestamp>,
    ) {
        let at = at.unwrap_or_else(Timestamp::now);
        data["aggregateId"] = json!(key);
        self.iam.sequence = self.iam.sequence.saturating_add(1);
        let number = self.iam.sequence;
        let value = json!({
            "id": format!("00000000-0000-4000-8000-{number:012x}"),
            "type": event_type,
            "occurredAt": rfc3339_micros(at),
            "data": data,
        })
        .to_string();
        self.commit_iam_value(key, value.into_bytes(), at).await;
    }

    /// Commits `value` as the only record of a transaction to partition 0 of the IAM topic, with
    /// the Kafka timestamp of `at`, and remembers the acknowledgement and the offset.
    async fn commit_iam_value(&mut self, key: &str, value: Vec<u8>, at: Timestamp) {
        self.iam.sequence = self.iam.sequence.saturating_add(1);
        let number = self.iam.sequence;
        let topic = self.iam.topic.clone().expect("the node has an IAM topic");
        let broker = self.iam.broker.as_ref().expect("the IAM topic exists");
        let producer = bounded(
            broker
                .kafka
                .producer()
                .build_transactional(format!("{topic}.tx{number}")),
        )
        .await
        .expect("a transactional producer");
        producer.begin().expect("a transaction begins");
        let record = Record::new(topic.as_str(), value)
            .key(key.as_bytes().to_vec())
            .partition(0)
            .timestamp(at.as_millisecond());
        let delivered = bounded(producer.send(record))
            .await
            .expect("the broker takes the record");
        bounded(producer.commit()).await.expect("the commit");
        self.iam.committed = Some(Instant::now());
        bounded(producer.close()).await.expect("close the producer");
        drop(producer);
        self.iam.offset = Some(u64::try_from(delivered.offset).expect("an offset"));
    }

    /// Commits a record whose value is not an envelope, which the tail must reject.
    pub(crate) async fn commit_invalid_iam_record(&mut self) {
        self.commit_iam_value(
            "invalid",
            b"this is not an envelope".to_vec(),
            Timestamp::now(),
        )
        .await;
    }

    /// `tokensValidAfter` as IAM writes it: an integer of microseconds.
    fn micros(time: Timestamp) -> i64 {
        time.as_microsecond()
    }

    /// Commits `iam.session.revoked` for the session `session`; `before_t0` puts the record that
    /// many seconds before `t0`.
    pub(crate) async fn commit_session_revoked(
        &mut self,
        session: &str,
        version: i64,
        before_t0: Option<i64>,
    ) {
        let data = json!({ "sessionId": session, "userId": "owner-of-the-session", "policyVersion": version });
        let at = before_t0.map(|seconds| {
            self.t0()
                .checked_sub(SignedDuration::from_secs(seconds))
                .expect("an instant in range")
        });
        self.commit_iam_record("iam.session.revoked", session, data, at)
            .await;
    }

    /// Commits `iam.user_tokens.cut_off` for the user `user`.
    pub(crate) async fn commit_user_cut_off(&mut self, user: &str, version: i64) {
        let user = self.history_user(user);
        let at = Timestamp::now();
        let data = json!({ "userId": user, "tokensValidAfter": Self::micros(at), "policyVersion": version });
        self.commit_iam_record("iam.user_tokens.cut_off", &user, data, Some(at))
            .await;
    }

    /// Commits `iam.global_tokens.cut_off`.
    pub(crate) async fn commit_global_cut_off(&mut self, version: i64) {
        let at = Timestamp::now();
        let data = json!({ "tokensValidAfter": Self::micros(at), "policyVersion": version });
        self.commit_iam_record("iam.global_tokens.cut_off", "global", data, Some(at))
            .await;
    }

    /// Commits `event_type`, `iam.user_role.revoked` or `iam.user_role.updated`, for the subject
    /// of kind `kind` and the user `user`.
    pub(crate) async fn commit_user_role_event(
        &mut self,
        event_type: &str,
        kind: &str,
        user: &str,
        version: i64,
    ) {
        let user = self.history_user(user);
        let data = json!({ "subject": { "kind": kind, "id": user }, "policyVersion": version });
        self.commit_iam_record(event_type, &user, data, None).await;
    }

    /// Waits until the stream `name` ended, at most `limit` after the last commit was
    /// acknowledged. A WebSocket must end with the close code 1008.
    pub(crate) async fn assert_ends_after_commit(&mut self, name: &str, limit: Duration) {
        let deadline = self
            .iam
            .committed
            .expect("a step committed a record")
            .checked_add(limit)
            .expect("a deadline the clock can hold");
        let client = self
            .iam
            .streams
            .get_mut(name)
            .unwrap_or_else(|| panic!("no stream is named {name:?}"));
        let ended = tokio::time::timeout_at(deadline, async {
            match client {
                Client::Sse(stream) | Client::GraphQl(stream) => {
                    while stream
                        .next_block()
                        .await
                        .unwrap_or_else(|error| panic!("{error}"))
                        .is_some()
                    {}
                }
                Client::WebSocket(socket) => loop {
                    match socket.next().await {
                        Some(Ok(Message::Close(frame))) => {
                            let frame = frame.expect("the node sends a close code");
                            assert_eq!(frame.code, CloseCode::Policy, "the close code is 1008");
                            return;
                        }
                        Some(Ok(_frame)) => {}
                        other => panic!("the WebSocket ended without a close frame: {other:?}"),
                    }
                },
            }
        })
        .await;
        assert!(
            ended.is_ok(),
            "the stream {name:?} did not end within {limit:?} of the commit"
        );
    }

    /// The id of the next event of the stream `name`, within [`STREAM_TIMEOUT`].
    async fn next_id(&mut self, name: &str) -> String {
        let client = self
            .iam
            .streams
            .get_mut(name)
            .unwrap_or_else(|| panic!("no stream is named {name:?}"));
        match client {
            Client::Sse(stream) => bounded(stream.next_event())
                .await
                .unwrap_or_else(|error| panic!("{error}"))
                .expect("the SSE stream stays open")
                .id
                .expect("an event with an id"),
            Client::GraphQl(stream) => bounded(next_graphql_id(stream)).await,
            Client::WebSocket(socket) => bounded(next_socket_id(socket)).await,
        }
    }

    /// Asserts that the stream `name` delivers the last event the scenario produced next.
    pub(crate) async fn assert_receives_last_produced(&mut self, name: &str) {
        let expected = self
            .produced()
            .last()
            .expect("the scenario produced an event")
            .cursor
            .to_string();
        let received = self.next_id(name).await;
        assert_eq!(
            received, expected,
            "the stream {name:?} received another event"
        );
    }

    /// Waits until the IAM tail of the node passed the last record that was committed, which is
    /// when the record was applied.
    pub(crate) async fn wait_until_iam_read(&self) {
        let offset = self.iam.offset.expect("a step committed a record");
        self.wait_for_status(&format!("an IAM position above {offset}"), move |status| {
            super::id_field(&status["iamEvents"], "position")
                .is_some_and(|position| position > offset)
        })
        .await;
    }

    /// Waits until the IAM tail of the node reports `state`; when `reason` is given, with it.
    pub(crate) async fn wait_for_iam_state(&self, state: &str, reason: Option<&str>) {
        let state = state.to_owned();
        let reason = reason.map(str::to_owned);
        self.wait_for_status(&format!("the IAM state {state}"), move |status| {
            let iam = &status["iamEvents"];
            iam["state"] == state.as_str()
                && reason
                    .as_deref()
                    .is_none_or(|reason| iam["reason"] == reason)
        })
        .await;
    }

    /// Waits until the status of the node counts `count` rejected records of the IAM tail.
    pub(crate) async fn wait_for_iam_rejected(&self, count: u64) {
        let expected = count.to_string();
        self.wait_for_status(&format!("{count} rejected IAM records"), move |status| {
            status["iamEvents"]["rejectedRecords"].as_str() == Some(expected.as_str())
        })
        .await;
    }

    /// Opens the SSE stream of the scenario on `path` for `user` with the principal headers, the
    /// tokens of the path resolved.
    pub(crate) async fn open_user_sse_as(&mut self, path: &str, principal: Principal<'_>) {
        let user = self.history_user(principal.user);
        let path = self.resolve_tokens(path, &user);
        let separator = if path.contains('?') { '&' } else { '?' };
        let headers = headers_of(&user, &principal);
        let borrowed: Vec<(&str, &str)> = headers
            .iter()
            .map(|(name, value)| (*name, value.as_str()))
            .collect();
        self.open_sse_with(&format!("{path}{separator}userId={user}"), None, &borrowed)
            .await;
    }

    /// Reads the SSE stream of the scenario until its body ends, within `limit` of the last
    /// commit. A revoked stream writes no frame and no `CatchUp` signal, so any event fails the
    /// step; keep-alive comments are passed over.
    pub(crate) async fn read_sse_until_revoked(&mut self, limit: Duration) {
        let deadline = self
            .iam
            .committed
            .expect("a step committed a record")
            .checked_add(limit)
            .expect("a deadline the clock can hold");
        let stream = self.sse.as_mut().expect("an SSE stream is open");
        let ended = tokio::time::timeout_at(deadline, async {
            while let Some(block) = stream
                .next_block()
                .await
                .unwrap_or_else(|error| panic!("{error}"))
            {
                if let Some(event) =
                    SseEvent::parse(&block).unwrap_or_else(|error| panic!("{error}"))
                {
                    panic!("a revoked stream writes no frame and no signal: {event:?}");
                }
            }
        })
        .await;
        assert!(
            ended.is_ok(),
            "the stream did not end within {limit:?} of the commit"
        );
        self.sse = None;
    }

    /// Reads the next notification of the SSE stream of the scenario and stores its `cursor`
    /// member as the cursor `name`: the cursor of the last notification the stream showed.
    pub(crate) async fn store_cursor_of_next_notification(&mut self, name: &str) {
        let event = self.next_sse_event().await;
        let object: Value = serde_json::from_str(event.data.as_deref().unwrap_or("null"))
            .expect("an event carries JSON");
        let cursor = object["cursor"]
            .as_str()
            .unwrap_or_else(|| panic!("the notification carries no cursor: {object}"));
        self.store_cursor(name, cursor);
    }
}

/// The stream names a step lists, comma separated.
pub(crate) fn names(list: &str) -> Vec<String> {
    list.split(',').map(|name| name.trim().to_owned()).collect()
}

/// The id of the next result of a GraphQL subscription stream.
async fn next_graphql_id(stream: &mut SseStream) -> String {
    loop {
        let block = stream
            .next_block()
            .await
            .unwrap_or_else(|error| panic!("{error}"))
            .expect("the GraphQL stream stays open");
        let Some(event) = SseEvent::parse(&block).unwrap_or_else(|error| panic!("{error}")) else {
            continue;
        };
        let data: Value = serde_json::from_str(event.data.as_deref().unwrap_or("null"))
            .expect("a result carries JSON");
        return data["data"]["events"]["id"]
            .as_str()
            .unwrap_or_else(|| panic!("no event in {data}"))
            .to_owned();
    }
}

/// The id of the next text frame of a WebSocket.
async fn next_socket_id(socket: &mut WebSocket) -> String {
    loop {
        match socket.next().await {
            Some(Ok(Message::Text(text))) => {
                let frame: Value =
                    serde_json::from_str(text.as_str()).expect("a frame carries JSON");
                return frame["id"].as_str().expect("a frame id").to_owned();
            }
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
            other => panic!("not a text frame: {other:?}"),
        }
    }
}
