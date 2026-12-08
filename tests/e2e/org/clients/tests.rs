//! Tests of the clients (story 3.2a): the request helper, the three stream transports, the frames, the keep-alives,
//! the end of a stream, the close code, the reconnects and the components of the failures, against fake servers on
//! loopback. Only the target `org_harness` includes this file.
//!
//! Every await sits inside [`within`] on a real clock, because a socket read is pending while a paused clock would
//! fire a timeout.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::Role;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

use crate::clients::body::Decoder;
use crate::clients::{
    ClientError, Connect, EventClient, Extras, FRAME_DEADLINE, Frame, Gateway, Item, Resume,
    Subscription, Transport, document_of, frames, percent_encode, query_of,
};
use crate::tokens::Token;
use crate::wire::StreamBlock;

const TOKEN_HEAD: &str = "eyJhbGci";
const LIMIT: Duration = Duration::from_secs(20);
/// A token whose payload is `{"iat":1000}`; the tests look for it in what they read.
const TOKEN: &str = "aGVhZGVy.eyJpYXQiOjEwMDB9.c2ln";

async fn within<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(LIMIT, future)
        .await
        .expect("the call ends within the time limit")
}

fn token() -> Token {
    Token::parse(TOKEN).expect("a token")
}

// ---------------------------------------------------------------------------------------------------------------
// The pieces that need no socket
// ---------------------------------------------------------------------------------------------------------------

#[test]
fn query_values_keep_the_unreserved_characters_and_encode_the_rest() {
    assert_eq!(percent_encode("aZ09-._~"), "aZ09-._~");
    assert_eq!(percent_encode("a,b c/é"), "a%2Cb%20c%2F%C3%A9");
}

fn subscription() -> Subscription {
    Subscription {
        types: vec!["crm.broadcast".to_owned(), "user.account.locked".to_owned()],
        user_id: Some("u 1".to_owned()),
        project_id: None,
    }
}

#[test]
fn the_query_names_the_types_the_scope_and_a_cursor_only_when_given() {
    let query = query_of(&subscription(), &Resume::None);
    assert_eq!(
        query,
        "types=crm.broadcast%2Cuser.account.locked&userId=u%201"
    );
    let query = query_of(
        &subscription(),
        &Resume::Cursor("n1.0000000000000001.5".to_owned()),
    );
    assert!(
        query.ends_with("&notificationCursor=n1.0000000000000001.5"),
        "{query}"
    );
    assert_eq!(
        query_of(&subscription(), &Resume::LastEventId("7".to_owned())),
        query_of(&subscription(), &Resume::None)
    );
    let both = Subscription {
        project_id: Some("p1".to_owned()),
        ..subscription()
    };
    assert!(query_of(&both, &Resume::None).contains("&projectId=p1"));
}

#[test]
fn the_document_is_a_subscription_with_quoted_arguments() {
    let document = document_of(&subscription(), &Resume::Cursor("0".to_owned()));
    assert_eq!(
        document,
        r#"subscription { events(types: ["crm.broadcast", "user.account.locked"], userId: "u 1", notificationCursor: "0") { id type data } }"#
    );
    let plain = document_of(
        &Subscription {
            types: vec!["a".to_owned()],
            project_id: Some("p".to_owned()),
            ..Subscription::default()
        },
        &Resume::LastEventId("9".to_owned()),
    );
    assert_eq!(
        plain,
        r#"subscription { events(types: ["a"], projectId: "p") { id type data } }"#
    );
}

/// The body of `wire` fed in pieces of `size` bytes, and whether the decoder is done at the end.
fn decode_in_pieces(wire: &[u8], size: usize) -> Result<(Vec<u8>, bool), &'static str> {
    let mut decoder = Decoder::default();
    let mut body = Vec::new();
    for piece in wire.chunks(size) {
        body.extend(decoder.push(piece)?);
    }
    Ok((body, decoder.is_done()))
}

#[test]
fn a_chunked_body_decodes_whatever_the_pieces_it_arrives_in() {
    let wire = b"5\r\nhello\r\n6;ext=1\r\n world\r\n0\r\nTrailer: x\r\n\r\n";
    for size in 1..=wire.len() {
        let (body, done) = decode_in_pieces(wire, size).expect("a body");
        assert_eq!(body, b"hello world", "size {size}");
        assert!(done, "the body is whole at size {size}");
    }
}

#[test]
fn a_chunk_whose_data_holds_line_breaks_is_not_cut() {
    let wire = b"8\r\na\r\nb\r\n\r\n\r\n0\r\n\r\n";
    let (body, done) = decode_in_pieces(wire, 3).expect("a body");
    assert_eq!(body, b"a\r\nb\r\n\r\n");
    assert!(done);
}

#[test]
fn a_bad_chunk_size_or_a_missing_chunk_end_is_an_error() {
    assert!(
        Decoder::default()
            .push(b"zz\r\n")
            .expect_err("not hex")
            .contains("number")
    );
    assert!(
        Decoder::default()
            .push(&[0xff, 0xfe, b'\r', b'\n'])
            .expect_err("not text")
            .contains("text")
    );
    let mut decoder = Decoder::default();
    assert!(
        decoder
            .push(b"2\r\nabXY")
            .expect_err("no line break")
            .contains("no end")
    );
}

#[test]
fn a_decoder_waits_for_more_and_is_not_done_before_the_last_chunk() {
    let mut decoder = Decoder::default();
    assert_eq!(decoder.push(b"3\r\nab").expect("part"), b"ab");
    assert!(!decoder.is_done());
    assert_eq!(decoder.push(b"c\r\n").expect("rest"), b"c");
    assert!(!decoder.is_done());
    assert_eq!(decoder.push(b"0\r\n").expect("last"), b"");
    assert!(!decoder.is_done(), "the trailer is still due");
    decoder.push(b"\r\n").expect("end");
    assert!(decoder.is_done());
}

fn block(text: &str) -> StreamBlock {
    StreamBlock::parse(text.to_owned()).expect("a block")
}

#[test]
fn an_sse_block_is_a_frame_with_its_id_type_scope_and_object() {
    let item = frames::sse_item(&block(
        "id: 42\nevent: user.account.locked\ndata: {\"id\":\"e\",\"type\":\"user.account.locked\",\"userId\":\"u\",\"data\":{\"code\":\"c\"}}\n\n",
    ))
    .expect("an item");
    let Item::Frame(frame) = item else {
        panic!("not a frame");
    };
    assert_eq!(frame.id.as_deref(), Some("42"));
    assert_eq!(frame.event_type, "user.account.locked");
    assert_eq!(frame.scope.user_id.as_deref(), Some("u"));
    assert_eq!(frame.scope.project_id, None);
    assert_eq!(frame.data["data"]["code"], "c");
}

#[test]
fn a_comment_is_a_keep_alive_and_a_block_without_its_parts_is_an_error() {
    assert_eq!(frames::sse_item(&block(":\n\n")), Ok(Item::KeepAlive));
    assert_eq!(
        frames::graphql_item(&block(": ping\n\n")),
        Ok(Item::KeepAlive)
    );
    assert!(
        frames::sse_item(&block("id: 1\ndata: {}\n\n"))
            .expect_err("no event")
            .contains("event")
    );
    assert!(
        frames::sse_item(&block("event: a\n\n"))
            .expect_err("no data")
            .contains("data")
    );
    assert!(
        frames::sse_item(&block("event: a\ndata: {not json\n\n"))
            .expect_err("bad JSON")
            .contains("JSON")
    );
}

#[test]
fn a_graphql_block_is_a_next_with_the_event_or_the_end() {
    let next = "event: next\nid: 5\ndata: {\"data\":{\"events\":{\"id\":\"5\",\"type\":\"crm.broadcast\",\"data\":{\"projectId\":\"p\"}}}}\n\n";
    let Ok(Item::Frame(frame)) = frames::graphql_item(&block(next)) else {
        panic!("not a frame");
    };
    assert_eq!(frame.id.as_deref(), Some("5"));
    assert_eq!(frame.event_type, "crm.broadcast");
    assert_eq!(frame.scope.project_id.as_deref(), Some("p"));
    assert_eq!(
        frames::graphql_item(&block("event: complete\ndata:\n\n")),
        Ok(Item::Ended {
            close_code: None,
            clean: true
        })
    );
}

#[test]
fn a_graphql_error_or_an_unknown_block_is_an_error() {
    let errors = "event: next\ndata: {\"errors\":[{\"message\":\"bad\"}]}\n\n";
    assert!(
        frames::graphql_item(&block(errors))
            .expect_err("errors")
            .contains("bad")
    );
    assert!(
        frames::graphql_item(&block("event: next\ndata: {\"data\":{}}\n\n"))
            .expect_err("no events")
            .contains("data.events")
    );
    assert!(
        frames::graphql_item(&block("event: next\n\n"))
            .expect_err("no data")
            .contains("data")
    );
    assert!(
        frames::graphql_item(&block("event: other\ndata: {}\n\n"))
            .expect_err("unknown")
            .contains("other")
    );
    assert!(
        frames::graphql_item(&block("data: {}\n\n"))
            .expect_err("no event")
            .contains("None")
    );
}

#[test]
fn a_websocket_text_frame_is_an_event_object_and_anything_else_is_an_error() {
    let Ok(Item::Frame(frame)) =
        frames::text_item(r#"{"id":"3","type":"a","data":{"userId":"u"}}"#)
    else {
        panic!("not a frame");
    };
    assert_eq!(
        (frame.id.as_deref(), frame.event_type.as_str()),
        (Some("3"), "a")
    );
    assert_eq!(frame.scope.user_id.as_deref(), Some("u"));
    assert!(
        frames::text_item("nope")
            .expect_err("not JSON")
            .contains("JSON")
    );
    assert!(
        frames::text_item(r#"{"id":"3","data":{}}"#)
            .expect_err("no type")
            .contains("type")
    );
    assert!(
        frames::text_item(r#"{"id":"3","type":"a"}"#)
            .expect_err("no data")
            .contains("data")
    );
}

#[test]
fn the_catch_up_text_frame_of_a_websocket_is_the_signal_of_the_other_transports() {
    let Ok(Item::Frame(frame)) = frames::text_item(
        r#"{"catchUp":{"status":"live","retentionGap":false,"cursor":"n1.00000000000000ff.7"}}"#,
    ) else {
        panic!("not a frame");
    };
    assert!(frame.is_catch_up());
    assert_eq!(frame.id, None);
    assert_eq!(frame.status(), Some("live"));
    assert_eq!(frame.cursor(), Some("n1.00000000000000ff.7"));
    let Ok(Item::Frame(reset)) = frames::text_item(r#"{"catchUp":{"status":"reset"}}"#) else {
        panic!("not a frame");
    };
    assert_eq!((reset.status(), reset.cursor()), (Some("reset"), None));
}

#[test]
fn a_frame_gives_its_envelope_id_and_its_cursor() {
    let Ok(Item::Frame(frame)) = frames::text_item(
        r#"{"id":"3","type":"a","data":{"id":"e-1","type":"a","data":{},"cursor":"n1.1.3"}}"#,
    ) else {
        panic!("not a frame");
    };
    assert!(!frame.is_catch_up());
    assert_eq!(frame.envelope_id(), Some("e-1"));
    assert_eq!(frame.cursor(), Some("n1.1.3"));
    assert_eq!(frame.status(), None);
}

// ---------------------------------------------------------------------------------------------------------------
// Fake servers on loopback
// ---------------------------------------------------------------------------------------------------------------

#[expect(
    clippy::disallowed_methods,
    reason = "the client tests serve fake gateways on a loopback port"
)]
async fn listen() -> (TcpListener, SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
    let address = listener.local_addr().expect("an address");
    (listener, address)
}

/// What a connection does after it read the request head and body.
enum Then {
    /// Close at once.
    Close,
    /// Keep the connection open until the test ends.
    Hold,
    /// Keep the connection open and write a keep-alive comment every 50 ms until the test ends.
    KeepAlives,
}

/// A fake server: for each connection in turn it reads one request, records its text, writes the next scripted reply
/// and then closes or holds the connection.
struct Fake {
    address: SocketAddr,
    requests: Arc<Mutex<Vec<String>>>,
    task: JoinHandle<()>,
}

impl Drop for Fake {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Fake {
    async fn start(script: Vec<(Vec<u8>, Then)>) -> Self {
        let (listener, address) = listen().await;
        let requests = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&requests);
        let task = tokio::spawn(async move {
            let mut held = Vec::new();
            for (reply, then) in script {
                let Ok((mut peer, _)) = listener.accept().await else {
                    return;
                };
                let request = read_request(&mut peer).await;
                seen.lock().expect("no panic holds the log").push(request);
                drop(peer.write_all(&reply).await);
                match then {
                    Then::Close => drop(peer.shutdown().await),
                    Then::Hold => held.push(peer),
                    Then::KeepAlives => {
                        drop(tokio::spawn(keep_alives(peer)));
                    }
                }
            }
            std::future::pending::<()>().await;
            drop(held);
        });
        Self {
            address,
            requests,
            task,
        }
    }

    fn request(&self, number: usize) -> String {
        self.requests.lock().expect("no panic holds the log")[number].clone()
    }
}

/// Writes a keep-alive comment every 50 ms until the peer is gone.
async fn keep_alives(mut peer: TcpStream) {
    while peer.write_all(chunk(": ka\n\n").as_bytes()).await.is_ok() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The head of a request and as many body bytes as its `Content-Length` says.
async fn read_request(peer: &mut TcpStream) -> String {
    let mut raw = Vec::new();
    let mut buffer = [0_u8; 2048];
    loop {
        let read = peer.read(&mut buffer).await.expect("a read");
        raw.extend_from_slice(&buffer[..read]);
        let text = String::from_utf8_lossy(&raw).into_owned();
        if let Some((head, body)) = text.split_once("\r\n\r\n") {
            let wanted = head
                .lines()
                .find_map(|line| {
                    line.to_ascii_lowercase()
                        .strip_prefix("content-length:")
                        .map(|v| v.trim().parse::<usize>().expect("a length"))
                })
                .unwrap_or(0);
            if body.len() >= wanted {
                return text;
            }
        }
        if read == 0 {
            return text;
        }
    }
}

fn chunk(data: &str) -> String {
    format!("{:x}\r\n{data}\r\n", data.len())
}

fn stream_head() -> String {
    "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n"
        .to_owned()
}

const EVENT: &str = "{\"id\":\"e1\",\"type\":\"crm.broadcast\",\"data\":{}}";

fn sse_frame(id: &str, data: &str) -> String {
    format!("id: {id}\nevent: crm.broadcast\ndata: {data}\n\n")
}

async fn open(
    fake: &Fake,
    transport: Transport,
    resume: &Resume,
) -> Result<EventClient, ClientError> {
    within(EventClient::open(
        &Gateway::new(fake.address),
        transport,
        &token(),
        &subscription(),
        resume,
    ))
    .await
}

// ---- the request helper ---------------------------------------------------------------------------------------

fn answer(headers: &str, body: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 200 OK\r\n{headers}content-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

#[tokio::test]
async fn a_request_carries_the_route_host_the_token_the_origin_and_the_extra_headers() {
    let fake = Fake::start(vec![(
        answer("X-Mixed-Case: Yes\r\nx_underscore: 1\r\n", "hello"),
        Then::Close,
    )])
    .await;
    let gateway = Gateway::new(fake.address);
    let token = token();
    let extras = Extras {
        token: Some(&token),
        origin: Some("https://crm.example.test"),
        headers: &[("X-IAM-Subject", "forged")],
    };
    let reply = within(gateway.get("/api/event-types", extras))
        .await
        .expect("an answer");
    assert_eq!(reply.status, 200);
    assert_eq!(reply.body, "hello");
    let names: Vec<&str> = reply
        .headers
        .iter()
        .map(|(name, _)| name.as_str())
        .collect();
    assert!(
        names.contains(&"X-Mixed-Case") && names.contains(&"x_underscore"),
        "{names:?}"
    );
    let request = fake.request(0);
    assert!(
        request.starts_with("GET /api/event-types HTTP/1.1\r\n"),
        "{request}"
    );
    assert!(request.contains("Host: gw.org.test\r\n"), "{request}");
    assert!(
        request.contains(&format!("Authorization: Bearer {TOKEN}\r\n")),
        "{request}"
    );
    assert!(
        request.contains("Origin: https://crm.example.test\r\n"),
        "{request}"
    );
    assert!(request.contains("X-IAM-Subject: forged\r\n"), "{request}");
}

#[tokio::test]
async fn options_and_post_send_their_method_and_a_post_its_body() {
    let fake = Fake::start(vec![
        (answer("", ""), Then::Close),
        (answer("", "{}"), Then::Close),
    ])
    .await;
    let gateway = Gateway::new(fake.address);
    let preflight = Extras {
        origin: Some("https://crm.example.test"),
        headers: &[("Access-Control-Request-Method", "GET")],
        ..Extras::default()
    };
    within(gateway.options("/api/events/stream", preflight))
        .await
        .expect("an answer");
    let reply = within(gateway.post("/api/graphql", "{\"query\":\"x\"}", Extras::default()))
        .await
        .expect("an answer");
    assert_eq!(reply.body, "{}");
    assert!(
        fake.request(0)
            .starts_with("OPTIONS /api/events/stream HTTP/1.1\r\n")
    );
    assert!(
        fake.request(0)
            .contains("Access-Control-Request-Method: GET\r\n")
    );
    let post = fake.request(1);
    assert!(post.starts_with("POST /api/graphql HTTP/1.1\r\n"), "{post}");
    assert!(
        post.contains("Content-Length: 13\r\n") && post.ends_with("{\"query\":\"x\"}"),
        "{post}"
    );
}

#[tokio::test]
async fn a_connect_failure_names_the_gateway() {
    let (listener, address) = listen().await;
    drop(listener);
    let error = within(Gateway::new(address).get("/api/event-types", Extras::default()))
        .await
        .expect_err("nothing listens");
    assert_eq!(error.component, "gateway");
    assert!(
        error.what.contains("GET /api/event-types"),
        "{}",
        error.what
    );
}

// ---- SSE -----------------------------------------------------------------------------------------------------

#[tokio::test]
async fn an_sse_client_sends_its_query_and_token_and_reads_frames_keep_alives_and_the_end() {
    let first = sse_frame("5", EVENT);
    let (cut, rest) = first.split_at(9);
    let reply = [
        stream_head(),
        chunk(cut),
        chunk(&format!("{rest}:\n\n")),
        chunk(&sse_frame("6", EVENT)),
        "0\r\n\r\n".to_owned(),
    ]
    .concat();
    let fake = Fake::start(vec![(reply.into_bytes(), Then::Close)]).await;
    let mut client = open(&fake, Transport::Sse, &Resume::None)
        .await
        .expect("open");
    assert_eq!(client.transport(), Transport::Sse);
    let request = fake.request(0);
    assert!(
        request.starts_with("GET /api/events/stream?types=crm.broadcast%2Cuser.account.locked&userId=u%201 HTTP/1.1\r\n"),
        "{request}"
    );
    assert!(
        request.contains("Host: gw.org.test\r\n")
            && request.contains("Accept: text/event-stream\r\n")
    );
    assert!(request.contains(&format!("Authorization: Bearer {TOKEN}\r\n")));
    assert!(!request.contains("Last-Event-ID"));
    let first = within(client.next_frame(FRAME_DEADLINE))
        .await
        .expect("a frame");
    assert_eq!(
        (first.id.as_deref(), first.event_type.as_str()),
        (Some("5"), "crm.broadcast")
    );
    assert_eq!(client.last_id(), Some("5"));
    assert_eq!(
        within(client.next_item(FRAME_DEADLINE)).await,
        Ok(Item::KeepAlive)
    );
    let second: Frame = within(client.next_frame(FRAME_DEADLINE))
        .await
        .expect("a frame");
    assert_eq!(second.id.as_deref(), Some("6"));
    assert_eq!(
        within(client.next_item(FRAME_DEADLINE)).await,
        Ok(Item::Ended {
            close_code: None,
            clean: true
        })
    );
    let error = within(client.next_frame(FRAME_DEADLINE))
        .await
        .expect_err("the end where a frame is due");
    assert_eq!(error.component, "notification-service");
}

#[tokio::test]
async fn a_chunked_body_that_loses_its_connection_is_cut_and_not_a_clean_end() {
    // No chunk of size zero: the connection closes in the middle of the stream.
    let reply = format!("{}{}", stream_head(), chunk(&sse_frame("1", EVENT)));
    let fake = Fake::start(vec![(reply.into_bytes(), Then::Close)]).await;
    let mut client = open(&fake, Transport::Sse, &Resume::None)
        .await
        .expect("open");
    within(client.next_frame(FRAME_DEADLINE))
        .await
        .expect("a frame");
    assert_eq!(
        within(client.next_item(FRAME_DEADLINE)).await,
        Ok(Item::Ended {
            close_code: None,
            clean: false
        })
    );
}

#[tokio::test]
async fn a_chunk_that_does_not_decode_is_a_cut_end() {
    let reply = format!("{}zz\r\nnot a size\r\n", stream_head());
    let fake = Fake::start(vec![(reply.into_bytes(), Then::Hold)]).await;
    let mut client = open(&fake, Transport::Sse, &Resume::None)
        .await
        .expect("open");
    assert_eq!(
        within(client.next_item(FRAME_DEADLINE)).await,
        Ok(Item::Ended {
            close_code: None,
            clean: false
        })
    );
}

#[tokio::test]
async fn a_body_without_a_transfer_coding_is_read_to_its_end() {
    let reply = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\n\r\n{}",
        sse_frame("1", EVENT)
    );
    let fake = Fake::start(vec![(reply.into_bytes(), Then::Close)]).await;
    let mut client = open(&fake, Transport::Sse, &Resume::None)
        .await
        .expect("open");
    let frame = within(client.next_frame(FRAME_DEADLINE))
        .await
        .expect("a frame");
    assert_eq!(frame.id.as_deref(), Some("1"));
}

#[tokio::test]
async fn a_missing_frame_names_the_service_and_the_deadline() {
    let fake = Fake::start(vec![(stream_head().into_bytes(), Then::Hold)]).await;
    let mut client = open(&fake, Transport::Sse, &Resume::None)
        .await
        .expect("open");
    let error = within(client.next_frame(Duration::from_millis(150)))
        .await
        .expect_err("no frame comes");
    assert_eq!(error.component, "notification-service");
    assert!(error.what.contains("150 ms"), "{}", error.what);
}

#[tokio::test]
async fn a_token_that_straddles_the_cut_of_a_refusal_is_hidden_whole() {
    let body = format!("{}{TOKEN} tail", "x".repeat(480));
    let reply = format!(
        "HTTP/1.1 403 Forbidden\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    let fake = Fake::start(vec![(reply.into_bytes(), Then::Close)]).await;
    let error = open(&fake, Transport::Sse, &Resume::None)
        .await
        .expect_err("refused");
    assert!(error.what.contains("[redacted]"), "{}", error.what);
    assert!(!error.what.contains(TOKEN_HEAD), "{}", error.what);
}

#[tokio::test]
async fn keep_alives_do_not_extend_the_deadline_of_a_frame() {
    let fake = Fake::start(vec![(stream_head().into_bytes(), Then::KeepAlives)]).await;
    let mut client = open(&fake, Transport::Sse, &Resume::None)
        .await
        .expect("open");
    let started = tokio::time::Instant::now();
    let error = within(client.next_frame(Duration::from_millis(300)))
        .await
        .expect_err("no frame comes");
    assert!(error.what.contains("300 ms"), "{}", error.what);
    assert!(
        started.elapsed() < Duration::from_millis(900),
        "the wait ended at the deadline, not at the first silence: {:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn a_refused_open_names_the_gateway_the_status_and_hides_the_token() {
    let body = format!("{{\"error\":\"denied {TOKEN}\"}}");
    let reply = format!(
        "HTTP/1.1 403 Forbidden\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    let fake = Fake::start(vec![(reply.into_bytes(), Then::Close)]).await;
    let error = open(&fake, Transport::Sse, &Resume::None)
        .await
        .expect_err("refused");
    assert_eq!(error.component, "gateway");
    assert!(
        error.what.contains("answered 403") && error.what.contains("denied"),
        "{}",
        error.what
    );
    assert!(!error.what.contains(TOKEN), "{}", error.what);
    assert!(error.what.contains("[redacted]"));
}

#[tokio::test]
async fn an_open_that_gets_no_head_in_time_or_a_cut_head_names_the_gateway() {
    let fake = Fake::start(vec![(b"HTTP/1.1 200 OK\r\n".to_vec(), Then::Close)]).await;
    let error = open(&fake, Transport::Sse, &Resume::None)
        .await
        .expect_err("a cut head");
    assert_eq!(error.component, "gateway");
    assert!(error.what.contains("inside the head"), "{}", error.what);
    let (listener, address) = listen().await;
    drop(listener);
    let error = within(EventClient::open(
        &Gateway::new(address),
        Transport::Sse,
        &token(),
        &subscription(),
        &Resume::None,
    ))
    .await
    .expect_err("nothing listens");
    assert_eq!(error.component, "gateway");
}

#[tokio::test]
async fn a_block_that_is_not_an_event_stream_block_is_the_component_client() {
    let reply = format!("{}{}0\r\n\r\n", stream_head(), chunk("bogus: field\n\n"));
    let fake = Fake::start(vec![(reply.into_bytes(), Then::Close)]).await;
    let mut client = open(&fake, Transport::Sse, &Resume::None)
        .await
        .expect("open");
    let error = within(client.next_frame(FRAME_DEADLINE))
        .await
        .expect_err("an unknown field");
    assert_eq!(error.component, "client");
    assert!(error.what.contains("bogus"), "{}", error.what);
}

#[tokio::test]
async fn a_resume_after_the_last_id_sends_last_event_id_and_one_after_a_cursor_sends_the_cursor() {
    let head = format!("{}{}", stream_head(), chunk(&sse_frame("8", EVENT)));
    let fake = Fake::start(vec![
        (head.clone().into_bytes(), Then::Hold),
        (head.into_bytes(), Then::Hold),
    ])
    .await;
    let mut client = open(&fake, Transport::Sse, &Resume::LastEventId("7".to_owned()))
        .await
        .expect("open");
    assert_eq!(client.last_id(), None);
    assert!(
        fake.request(0).contains("Last-Event-ID: 7\r\n"),
        "{}",
        fake.request(0)
    );
    assert!(!fake.request(0).contains("notificationCursor"));
    let frame = within(client.next_frame(FRAME_DEADLINE))
        .await
        .expect("a frame");
    assert_eq!(frame.id.as_deref(), Some("8"));
    assert_eq!(client.last_id(), Some("8"));
    open(
        &fake,
        Transport::Sse,
        &Resume::Cursor("n1.00000000000000ff.1".to_owned()),
    )
    .await
    .expect("open with a cursor");
    let request = fake.request(1);
    assert!(
        request.contains("&notificationCursor=n1.00000000000000ff.1 HTTP/1.1"),
        "{request}"
    );
    assert!(!request.contains("Last-Event-ID"));
}

#[tokio::test]
async fn a_graphql_client_posts_a_subscription_and_reads_next_blocks_and_the_completion() {
    let next = "event: next\nid: 9\ndata: {\"data\":{\"events\":{\"id\":\"9\",\"type\":\"crm.broadcast\",\"data\":{}}}}\n\n";
    let reply = format!(
        "{}{}{}{}0\r\n\r\n",
        stream_head(),
        chunk(next),
        chunk(":\n\n"),
        chunk("event: complete\ndata:\n\n")
    );
    let fake = Fake::start(vec![(reply.into_bytes(), Then::Close)]).await;
    let mut client = open(&fake, Transport::GraphQl, &Resume::Cursor("0".to_owned()))
        .await
        .expect("open");
    let request = fake.request(0);
    assert!(
        request.starts_with("POST /api/graphql HTTP/1.1\r\n"),
        "{request}"
    );
    assert!(
        request.contains("Content-Type: application/json\r\n")
            && request.contains("Accept: text/event-stream\r\n")
    );
    assert!(
        request.contains("subscription { events(types: [\\\"crm.broadcast\\\""),
        "{request}"
    );
    assert!(
        request.contains("notificationCursor: \\\"0\\\""),
        "{request}"
    );
    let frame = within(client.next_frame(FRAME_DEADLINE))
        .await
        .expect("a frame");
    assert_eq!(frame.id.as_deref(), Some("9"));
    assert_eq!(
        within(client.next_item(FRAME_DEADLINE)).await,
        Ok(Item::KeepAlive)
    );
    assert_eq!(
        within(client.next_item(FRAME_DEADLINE)).await,
        Ok(Item::Ended {
            close_code: None,
            clean: true
        })
    );
}

#[tokio::test]
async fn a_graphql_resume_sends_the_last_id_in_the_header() {
    let next = "event: next\nid: 4\ndata: {\"data\":{\"events\":{\"id\":\"4\",\"type\":\"a\",\"data\":{}}}}\n\n";
    let reply = format!("{}{}", stream_head(), chunk(next));
    let fake = Fake::start(vec![(reply.into_bytes(), Then::Hold)]).await;
    open(
        &fake,
        Transport::GraphQl,
        &Resume::LastEventId("4".to_owned()),
    )
    .await
    .expect("open");
    assert!(
        fake.request(0).contains("Last-Event-ID: 4\r\n"),
        "{}",
        fake.request(0)
    );
}

#[tokio::test]
async fn a_stream_opened_from_an_origin_sends_it_and_keeps_the_response_headers() {
    let reply = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nAccess-Control-Allow-Origin: https://crm.example.test\r\nvary: Origin\r\nvary: Accept\r\ntransfer-encoding: chunked\r\n\r\n{}",
        chunk(":\n\n")
    );
    let fake = Fake::start(vec![(reply.into_bytes(), Then::Hold)]).await;
    let client = within(EventClient::open_from(
        &Gateway::new(fake.address),
        Transport::Sse,
        &Connect {
            token: &token(),
            subscription: &subscription(),
            resume: &Resume::None,
            origin: Some("https://crm.example.test"),
            headers: &[],
        },
    ))
    .await
    .expect("open");
    assert!(
        fake.request(0)
            .contains("Origin: https://crm.example.test\r\n")
    );
    assert_eq!(
        client.head_values("access-control-allow-origin"),
        vec!["https://crm.example.test"]
    );
    assert_eq!(client.head_values("VARY"), vec!["Origin", "Accept"]);
    assert_eq!(client.head_values("x-absent"), Vec::<&str>::new());
}

// ---- WebSocket -----------------------------------------------------------------------------------------------

/// The frame of a fake WebSocket gateway that is sent as a ping.
const PING: &str = "<ping>";

/// A fake WebSocket gateway: accepts one handshake, records its request head, sends `frames` as text and then a close
/// frame with `close`, and keeps the connection until the test ends.
async fn socket_server(
    frames: Vec<String>,
    close: Option<u16>,
) -> (SocketAddr, Arc<Mutex<String>>, JoinHandle<()>) {
    let (listener, address) = listen().await;
    let head = Arc::new(Mutex::new(String::new()));
    let seen = Arc::clone(&head);
    let task = tokio::spawn(async move {
        let (mut peer, _) = listener.accept().await.expect("a connection");
        let request = read_request(&mut peer).await;
        let key = request
            .lines()
            .filter_map(|line| line.split_once(": "))
            .find_map(|(name, value)| {
                name.eq_ignore_ascii_case("sec-websocket-key")
                    .then_some(value)
            })
            .expect("a handshake key")
            .to_owned();
        *seen.lock().expect("no panic holds the head") = request;
        let reply = format!(
            "HTTP/1.1 101 Switching Protocols\r\nupgrade: websocket\r\nconnection: Upgrade\r\nsec-websocket-accept: {}\r\n\r\n",
            derive_accept_key(key.as_bytes())
        );
        peer.write_all(reply.as_bytes())
            .await
            .expect("a handshake reply");
        let mut socket = WebSocketStream::from_raw_socket(peer, Role::Server, None).await;
        for frame in frames {
            let message = if frame == PING {
                Message::Ping(Vec::new().into())
            } else {
                Message::text(frame)
            };
            socket.send(message).await.expect("a send");
        }
        if let Some(code) = close {
            let frame = CloseFrame {
                code: CloseCode::from(code),
                reason: "fenced".into(),
            };
            socket
                .send(Message::Close(Some(frame)))
                .await
                .expect("a close");
        }
        while socket.next().await.is_some() {}
    });
    (address, head, task)
}

#[tokio::test]
async fn a_websocket_client_sends_the_token_and_the_route_host_and_reads_frames_and_the_close_code()
{
    let text = r#"{"id":"11","type":"crm.broadcast","data":{"userId":"u 1"}}"#.to_owned();
    let (address, head, task) = socket_server(vec![text], Some(1013)).await;
    let mut client = within(EventClient::open(
        &Gateway::new(address),
        Transport::WebSocket,
        &token(),
        &subscription(),
        &Resume::LastEventId("10".to_owned()),
    ))
    .await
    .expect("open");
    let request = head.lock().expect("no panic holds the head").clone();
    let lines: Vec<&str> = request.split("\r\n").collect();
    assert_eq!(
        lines[0],
        "GET /api/events/ws?types=crm.broadcast%2Cuser.account.locked&userId=u%201 HTTP/1.1"
    );
    let has = |name: &str, value: &str| {
        lines
            .iter()
            .filter_map(|line| line.split_once(": "))
            .any(|(sent, got)| sent.eq_ignore_ascii_case(name) && got == value)
    };
    assert!(
        has("authorization", &format!("Bearer {TOKEN}")),
        "{request}"
    );
    assert!(has("host", "gw.org.test"), "{request}");
    assert!(has("last-event-id", "10"), "{request}");
    let frame = within(client.next_frame(FRAME_DEADLINE))
        .await
        .expect("a frame");
    assert_eq!(
        (frame.id.as_deref(), frame.scope.user_id.as_deref()),
        (Some("11"), Some("u 1"))
    );
    assert_eq!(client.last_id(), Some("11"));
    assert_eq!(
        within(client.next_item(FRAME_DEADLINE)).await,
        Ok(Item::Ended {
            close_code: Some(1013),
            clean: true
        })
    );
    within(client.close()).await;
    task.abort();
}

#[tokio::test]
async fn a_websocket_opened_from_an_origin_sends_it_and_keeps_the_handshake_headers() {
    let (address, head, task) = socket_server(Vec::new(), None).await;
    let client = within(EventClient::open_from(
        &Gateway::new(address),
        Transport::WebSocket,
        &Connect {
            token: &token(),
            subscription: &subscription(),
            resume: &Resume::None,
            origin: Some("https://crm.example.test"),
            headers: &[],
        },
    ))
    .await
    .expect("open");
    let request = head.lock().expect("no panic holds the head").clone();
    assert!(
        request
            .to_ascii_lowercase()
            .contains("origin: https://crm.example.test\r\n"),
        "{request}"
    );
    assert_eq!(client.head_values("Upgrade"), vec!["websocket"]);
    within(client.close()).await;
    task.abort();
}

#[tokio::test]
async fn a_websocket_ping_is_a_keep_alive_and_the_frame_after_it_is_read() {
    let text = r#"{"id":"12","type":"crm.broadcast","data":{}}"#.to_owned();
    let (address, _head, task) = socket_server(vec![PING.to_owned(), text], None).await;
    let mut client = within(EventClient::open(
        &Gateway::new(address),
        Transport::WebSocket,
        &token(),
        &subscription(),
        &Resume::None,
    ))
    .await
    .expect("open");
    assert_eq!(
        within(client.next_item(FRAME_DEADLINE)).await,
        Ok(Item::KeepAlive)
    );
    let frame = within(client.next_frame(FRAME_DEADLINE))
        .await
        .expect("a frame");
    assert_eq!(frame.id.as_deref(), Some("12"));
    within(client.close()).await;
    task.abort();
}

#[tokio::test]
async fn extra_headers_are_sent_on_the_handshake_by_the_names_given() {
    let (address, head, task) = socket_server(Vec::new(), None).await;
    let client = within(EventClient::open_from(
        &Gateway::new(address),
        Transport::WebSocket,
        &Connect {
            token: &token(),
            subscription: &subscription(),
            resume: &Resume::None,
            origin: None,
            headers: &[("X-IAM-Subject", "user-b"), ("X_IAM_Subject", "user-b")],
        },
    ))
    .await
    .expect("open");
    let request = head.lock().expect("no panic holds the head").clone();
    assert!(
        request.contains("X-IAM-Subject: user-b\r\n")
            || request
                .to_ascii_lowercase()
                .contains("x-iam-subject: user-b\r\n"),
        "{request}"
    );
    assert!(
        request
            .to_ascii_lowercase()
            .contains("x_iam_subject: user-b\r\n"),
        "{request}"
    );
    within(client.close()).await;
    task.abort();
}

#[tokio::test]
async fn a_websocket_that_ends_without_a_close_frame_and_a_bad_frame_are_told_apart() {
    let (address, _head, task) = socket_server(vec!["not json".to_owned()], None).await;
    let mut client = within(EventClient::open(
        &Gateway::new(address),
        Transport::WebSocket,
        &token(),
        &subscription(),
        &Resume::None,
    ))
    .await
    .expect("open");
    let error = within(client.next_frame(FRAME_DEADLINE))
        .await
        .expect_err("not JSON");
    assert_eq!(error.component, "client");
    task.abort();
    let (address, _head, task) = socket_server(Vec::new(), None).await;
    let mut client = within(EventClient::open(
        &Gateway::new(address),
        Transport::WebSocket,
        &token(),
        &subscription(),
        &Resume::None,
    ))
    .await
    .expect("open");
    let error = within(client.next_frame(Duration::from_millis(150)))
        .await
        .expect_err("no frame");
    assert_eq!(error.component, "notification-service");
    task.abort();
}

#[test]
fn a_websocket_that_failed_while_open_is_the_upstreams_and_an_unexpected_frame_is_the_clients() {
    use crate::clients::SocketMessage;
    use crate::wire::SocketEnd;
    let failed = crate::clients::text_item(Err(SocketEnd::Failed(
        "WebSocket protocol error: Connection reset without closing handshake".to_owned(),
    )))
    .expect_err("a failed stream");
    assert_eq!(failed.component, "notification-service");
    assert!(failed.what.contains("Connection reset"), "{}", failed.what);
    let binary = crate::clients::text_item(Err(SocketEnd::Unexpected("binary".to_owned())))
        .expect_err("a binary frame");
    assert_eq!(binary.component, "client");
    assert!(matches!(
        crate::clients::text_item(Ok(SocketMessage::Ping)),
        Ok(Item::KeepAlive)
    ));
}

#[tokio::test]
async fn a_refused_websocket_handshake_names_the_gateway_and_the_status() {
    let reply =
        b"HTTP/1.1 403 Forbidden\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".to_vec();
    let fake = Fake::start(vec![(reply, Then::Close)]).await;
    let error = within(EventClient::open(
        &Gateway::new(fake.address),
        Transport::WebSocket,
        &token(),
        &subscription(),
        &Resume::None,
    ))
    .await
    .expect_err("refused");
    assert_eq!(error.component, "gateway");
    assert!(error.what.contains("answered 403"), "{}", error.what);
    assert!(!error.what.contains(TOKEN));
}

/// B28r: the problem document of a refused handshake is part of the refusal, redacted, so that its type names the
/// component that the gateway waits on.
#[tokio::test]
async fn a_refused_websocket_handshake_carries_the_redacted_problem_document() {
    let body = format!(r#"{{"type":"/problems/iam_stale","detail":"{TOKEN}"}}"#);
    let reply = format!(
        "HTTP/1.1 503 Service Unavailable\r\ncontent-type: application/problem+json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
    .into_bytes();
    let fake = Fake::start(vec![(reply, Then::Close)]).await;
    let error = within(EventClient::open(
        &Gateway::new(fake.address),
        Transport::WebSocket,
        &token(),
        &subscription(),
        &Resume::None,
    ))
    .await
    .expect_err("refused");
    assert!(
        error.what.contains("answered 503 Service Unavailable: "),
        "{}",
        error.what
    );
    assert!(error.what.contains("/problems/iam_stale"), "{}", error.what);
    assert!(!error.what.contains(TOKEN), "{}", error.what);
    assert_eq!(
        crate::attribution::of_refusal(&error.what, false),
        Some("kafka")
    );
}

#[tokio::test]
async fn a_websocket_connect_failure_names_the_gateway() {
    let (listener, address) = listen().await;
    drop(listener);
    let error = within(EventClient::open(
        &Gateway::new(address),
        Transport::WebSocket,
        &token(),
        &subscription(),
        &Resume::None,
    ))
    .await
    .expect_err("nothing listens");
    assert_eq!(error.component, "gateway");
}
