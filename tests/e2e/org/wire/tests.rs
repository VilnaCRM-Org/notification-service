//! Tests of the wire clients: the parsers on chunks and on fake servers of a loopback socket. Only the target
//! `org_harness` includes this file (`tests/e2e/org/harness.rs`; it lives under `org/wire/`), because the `e2e` target has `harness = false`
//! and `make unit-tests` runs only libraries and binaries; the tests need no broker and no Docker daemon.
//!
//! Every await sits inside [`within`]; the tests that wait on a timer of the code under test run on paused time and
//! no test of a socket does, since a paused clock would fire a timeout while a real read is still pending.

use std::net::SocketAddr;
use std::time::Duration;

use futures_util::future::BoxFuture;
use futures_util::{FutureExt as _, SinkExt as _, StreamExt as _};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::{WebSocketStream, accept_async, connect_async};

use crate::wire::{
    Chunks, SocketEnd, SseEvent, SseStream, StreamBlock, StreamError, WebSocket, next_text,
    send_command,
};

/// The most that a call of a test may take on a real clock.
const LIMIT: Duration = Duration::from_secs(10);

/// The payload of the ping that follows a command.
const BARRIER: &str = "barrier";

/// Awaits `future` within [`LIMIT`].
async fn within<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(LIMIT, future)
        .await
        .expect("the call ends within the time limit")
}

/// The chunks of a body that arrives in `parts`.
fn chunks_of(parts: &[&str]) -> Chunks {
    let parts: Vec<Vec<u8>> = parts.iter().map(|part| part.as_bytes().to_vec()).collect();
    futures_util::stream::iter(parts).boxed()
}

/// A stream over `parts` of a body.
fn stream_of(parts: &[&str]) -> SseStream {
    SseStream::new(chunks_of(parts))
}

#[expect(
    clippy::disallowed_methods,
    reason = "the wire tests serve fake peers on a loopback port"
)]
async fn listen() -> (TcpListener, SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a loopback port");
    let address = listener.local_addr().expect("a bound address");
    (listener, address)
}

#[expect(
    clippy::disallowed_methods,
    reason = "the wire tests connect to their fake peers on a loopback port"
)]
async fn dial(address: SocketAddr) -> TcpStream {
    TcpStream::connect(address)
        .await
        .expect("the fake server accepts")
}

/// The chunks of a socket, `size` bytes at most for each read, so that the reads split every frame.
fn socket_chunks(socket: TcpStream, size: usize) -> Chunks {
    futures_util::stream::unfold(socket, move |socket| read_part(socket, size)).boxed()
}

/// One read of `size` bytes at most: the bytes and the socket, `None` once the peer closed it.
async fn read_part(mut socket: TcpStream, size: usize) -> Option<(Vec<u8>, TcpStream)> {
    let mut buffer = vec![0_u8; size];
    let read = socket.read(&mut buffer).await.ok()?;
    buffer.truncate(read);
    (read > 0).then_some((buffer, socket))
}

/// A fake server that writes `body` to its first client and closes the connection; the stream of a client that
/// reads `size` bytes at a time.
async fn served(body: &'static str, size: usize) -> SseStream {
    let (listener, address) = listen().await;
    tokio::spawn(async move {
        let (mut peer, _) = listener.accept().await.expect("a client");
        peer.write_all(body.as_bytes())
            .await
            .expect("the body is written");
        peer.flush().await.expect("the body is flushed");
    });
    SseStream::new(socket_chunks(within(dial(address)).await, size))
}

#[test]
fn an_event_has_its_id_type_and_joined_data() {
    let block = "id: 7\nevent: notification\ndata: first\ndata:  second\n\n";
    let event = SseEvent::parse(block)
        .expect("known fields")
        .expect("an event");
    assert_eq!(event.id.as_deref(), Some("7"));
    assert_eq!(event.event.as_deref(), Some("notification"));
    assert_eq!(event.data.as_deref(), Some("first\n second"));
}

#[test]
fn a_field_takes_no_space_or_has_no_colon() {
    let event = SseEvent::parse("id:5\ndata\n\n")
        .expect("known fields")
        .expect("an event");
    assert_eq!(event.id.as_deref(), Some("5"));
    assert_eq!(event.data.as_deref(), Some(""));
    assert_eq!(event.event, None);
}

#[test]
fn a_block_of_comments_or_no_lines_is_no_event() {
    assert_eq!(SseEvent::parse(": keep-alive\n\n"), Ok(None));
    assert_eq!(SseEvent::parse("\n"), Ok(None));
}

#[test]
fn an_unknown_field_is_an_error_that_names_it_and_its_block() {
    let error = SseEvent::parse("retry: 5\n\n").expect_err("retry is not read");
    assert_eq!(
        error.to_string(),
        "unexpected field \"retry\" in the event-stream block \"retry: 5\\n\\n\""
    );
}

#[test]
fn a_graphql_block_keeps_its_text_fields_and_comments() {
    let text = ": note\nevent: next\nid: 3\ndata: {\"data\":\ndata: 1}\n\n".to_owned();
    let block = StreamBlock::parse(text.clone()).expect("known fields");
    assert_eq!(block.text, text);
    assert_eq!(block.event.as_deref(), Some("next"));
    assert_eq!(block.id.as_deref(), Some("3"));
    assert_eq!(block.data.as_deref(), Some("{\"data\":\n1}"));
    assert_eq!(block.comments, vec![" note".to_owned()]);
    assert!(!block.is_comment());
}

#[test]
fn a_keep_alive_block_is_a_comment_and_a_bare_data_line_is_empty_data() {
    let keep_alive = StreamBlock::parse(":\n\n".to_owned()).expect("a comment");
    assert!(keep_alive.is_comment());
    assert_eq!(keep_alive.comments, vec![String::new()]);
    let complete = StreamBlock::parse("event: complete\ndata:\n\n".to_owned()).expect("fields");
    assert_eq!(complete.data.as_deref(), Some(""));
    assert!(!complete.is_comment());
    assert!(!StreamBlock::default().is_comment());
}

#[test]
fn an_unknown_field_of_a_graphql_block_is_an_error() {
    let error = StreamBlock::parse("retry: 5\n\n".to_owned()).expect_err("retry is not read");
    assert_eq!(
        error.to_string(),
        "unexpected field \"retry\" in the event-stream block \"retry: 5\\n\\n\""
    );
}

#[tokio::test]
async fn a_frame_split_over_two_chunks_is_read_once_whole() {
    let mut stream = stream_of(&["id: 1\nda", "ta: x\n", "\nid: 2\ndata: y\n", "\n"]);
    let first = within(stream.next_event())
        .await
        .expect("a frame")
        .expect("an event");
    assert_eq!(
        (first.id.as_deref(), first.data.as_deref()),
        (Some("1"), Some("x"))
    );
    let second = within(stream.next_event())
        .await
        .expect("a frame")
        .expect("an event");
    assert_eq!(
        (second.id.as_deref(), second.data.as_deref()),
        (Some("2"), Some("y"))
    );
    assert_eq!(within(stream.next_event()).await, Ok(None));
}

#[tokio::test]
async fn a_multi_byte_character_split_over_two_chunks_is_read_whole() {
    let mut stream = SseStream::new(
        futures_util::stream::iter(vec![b"data: \xC3".to_vec(), b"\xA9\n\n".to_vec()]).boxed(),
    );
    let event = within(stream.next_event())
        .await
        .expect("a frame")
        .expect("an event");
    assert_eq!(event.data.as_deref(), Some("\u{e9}"));
}

#[tokio::test]
async fn a_block_that_is_not_utf8_is_an_error_and_never_replaced() {
    let bytes = b"data: \xFF\n\n".to_vec();
    let mut events = SseStream::new(futures_util::stream::iter(vec![bytes.clone()]).boxed());
    let error = within(events.next_event()).await.expect_err("not UTF-8");
    assert_eq!(error, StreamError::NotUtf8(bytes.clone()));
    assert!(error.to_string().contains("not UTF-8"));
    let mut blocks = SseStream::new(futures_util::stream::iter(vec![bytes.clone()]).boxed());
    assert_eq!(
        within(blocks.next_block()).await,
        Err(StreamError::NotUtf8(bytes))
    );
}

#[tokio::test]
async fn keep_alives_are_passed_over_by_the_event_reader_and_kept_by_the_block_reader() {
    let mut events = stream_of(&[": a\n\n: b\n\nid: 1\ndata: x\n\n"]);
    let event = within(events.next_event())
        .await
        .expect("a frame")
        .expect("an event");
    assert_eq!(event.id.as_deref(), Some("1"));
    let mut blocks = stream_of(&[": a\n\n: b\n\nid: 1\ndata: x\n\n"]);
    assert_eq!(
        within(blocks.next_block()).await,
        Ok(Some(": a\n\n".to_owned()))
    );
    assert_eq!(
        within(blocks.next_block()).await,
        Ok(Some(": b\n\n".to_owned()))
    );
    assert_eq!(
        within(blocks.next_block()).await,
        Ok(Some("id: 1\ndata: x\n\n".to_owned()))
    );
    assert_eq!(within(blocks.next_block()).await, Ok(None));
}

#[tokio::test]
async fn a_body_that_ends_inside_a_block_is_an_error_of_the_block_reader_only() {
    let mut blocks = stream_of(&["event: next\ndata: {"]);
    let error = within(blocks.next_block()).await.expect_err("a cut block");
    assert_eq!(
        error,
        StreamError::EndedInBlock("event: next\ndata: {".to_owned())
    );
    assert_eq!(
        error.to_string(),
        "the stream ended inside a block: \"event: next\\ndata: {\""
    );
    let mut events = stream_of(&["event: next\ndata: {"]);
    assert_eq!(within(events.next_event()).await, Ok(None));
}

#[tokio::test]
async fn an_unknown_field_fails_the_event_reader() {
    let mut stream = stream_of(&["retry: 1\n\n"]);
    let error = within(stream.next_event())
        .await
        .expect_err("an unknown field");
    assert!(matches!(error, StreamError::Field(_)));
    assert!(error.to_string().contains("\"retry\""));
}

#[tokio::test(start_paused = true)]
async fn an_event_within_the_limit_is_read_and_a_silent_stream_gives_none_at_the_limit() {
    let limit = Duration::from_secs(5);
    let mut ready = stream_of(&["id: 1\ndata: x\n\n"]);
    let event = within(ready.next_event_within(limit))
        .await
        .expect("no error");
    assert_eq!(event.and_then(|event| event.id), Some("1".to_owned()));
    let mut silent = SseStream::new(futures_util::stream::pending().boxed());
    assert_eq!(within(silent.next_event_within(limit)).await, Ok(None));
    let mut cut = SseStream::new(
        futures_util::stream::iter(vec![b"id: 1\nda".to_vec()])
            .chain(futures_util::stream::pending())
            .boxed(),
    );
    assert_eq!(within(cut.next_event_within(limit)).await, Ok(None));
}

#[tokio::test(start_paused = true)]
async fn an_ended_stream_gives_none_before_the_limit() {
    let mut stream = stream_of(&[]);
    assert_eq!(
        within(stream.next_event_within(Duration::from_secs(5))).await,
        Ok(None)
    );
    assert!(format!("{stream:?}").starts_with("SseStream"));
}

#[tokio::test]
async fn an_sse_stream_of_a_socket_survives_reads_of_three_bytes() {
    let body = ": keep-alive\n\nid: 7\nevent: notification\ndata: {\"a\":1,\ndata:  \"b\":2}\n\n: ping\n\nid: 8\ndata: last\n\n";
    let mut stream = served(body, 3).await;
    let first = within(stream.next_event())
        .await
        .expect("a frame")
        .expect("an event");
    assert_eq!(first.id.as_deref(), Some("7"));
    assert_eq!(first.event.as_deref(), Some("notification"));
    assert_eq!(first.data.as_deref(), Some("{\"a\":1,\n \"b\":2}"));
    let second = within(stream.next_event())
        .await
        .expect("a frame")
        .expect("an event");
    assert_eq!((second.id.as_deref(), second.event), (Some("8"), None));
    assert_eq!(second.data.as_deref(), Some("last"));
    assert_eq!(within(stream.next_event()).await, Ok(None));
}

/// The data of `block` as JSON.
fn data_of(block: &str) -> Value {
    let block = StreamBlock::parse(block.to_owned()).expect("known fields");
    serde_json::from_str(block.data.as_deref().expect("a data field")).expect("JSON data")
}

#[tokio::test]
async fn a_graphql_stream_of_a_socket_gives_next_blocks_then_complete() {
    let body = "event: next\ndata: {\"data\":{\"n\":1}}\n\n: keep-alive\n\nevent: next\ndata: {\"data\":{\"n\":2}}\n\nevent: complete\ndata:\n\n";
    let mut stream = served(body, 4).await;
    let first = within(stream.next_block())
        .await
        .expect("a block")
        .expect("a block");
    assert_eq!(data_of(&first), json!({"data": {"n": 1}}));
    let keep_alive = within(stream.next_block())
        .await
        .expect("a block")
        .expect("a block");
    assert!(
        StreamBlock::parse(keep_alive)
            .expect("a comment")
            .is_comment()
    );
    let second = within(stream.next_block())
        .await
        .expect("a block")
        .expect("a block");
    assert_eq!(data_of(&second), json!({"data": {"n": 2}}));
    let complete = within(stream.next_block())
        .await
        .expect("a block")
        .expect("a block");
    let complete = StreamBlock::parse(complete).expect("fields");
    assert_eq!(
        (complete.event.as_deref(), complete.data.as_deref()),
        (Some("complete"), Some(""))
    );
    assert_eq!(within(stream.next_block()).await, Ok(None));
}

#[tokio::test]
async fn a_graphql_stream_that_ends_without_complete_ends_after_its_last_block() {
    let mut stream = served("event: next\ndata: {\"data\":{\"n\":1}}\n\n", 5).await;
    let block = within(stream.next_block())
        .await
        .expect("a block")
        .expect("a block");
    assert_eq!(data_of(&block), json!({"data": {"n": 1}}));
    assert_eq!(within(stream.next_block()).await, Ok(None));
}

#[tokio::test]
async fn a_socket_cut_inside_a_block_is_an_error() {
    let mut stream = served("event: next\ndata: {\"da", 4).await;
    let error = within(stream.next_block()).await.expect_err("a cut block");
    assert_eq!(
        error,
        StreamError::EndedInBlock("event: next\ndata: {\"da".to_owned())
    );
}

/// Serves one WebSocket client: `script` gets the accepted connection.
async fn socket_server<F>(script: F) -> WebSocket
where
    F: FnOnce(WebSocketStream<TcpStream>) -> BoxFuture<'static, ()> + Send + 'static,
{
    let (listener, address) = listen().await;
    tokio::spawn(async move {
        let (peer, _) = listener.accept().await.expect("a client");
        let socket = accept_async(peer).await.expect("the handshake");
        script(socket).await;
    });
    let (socket, response) = within(connect_async(format!("ws://{address}/")))
        .await
        .expect("the WebSocket opens");
    assert_eq!(response.status().as_u16(), 101);
    socket
}

/// A close frame with the code `Again` (1013, try again later).
fn again() -> Message {
    Message::Close(Some(CloseFrame {
        code: CloseCode::Again,
        reason: "fenced".into(),
    }))
}

/// Sends `messages` to the client, then reads on, so that a close handshake completes.
async fn send_then_drain(mut peer: WebSocketStream<TcpStream>, messages: Vec<Message>) {
    for message in messages {
        peer.send(message).await.expect("sent");
    }
    while peer.next().await.is_some() {}
}

/// Sends a ping, then reads until the client's command, which goes to `seen`; the ping of the client answers
/// itself while the peer reads.
async fn record_command(mut peer: WebSocketStream<TcpStream>, seen: oneshot::Sender<String>) {
    peer.send(Message::Ping("hello".into()))
        .await
        .expect("sent");
    let mut seen = Some(seen);
    while let Some(Ok(message)) = peer.next().await {
        if let (Message::Text(text), Some(seen)) = (message, seen.take()) {
            seen.send(text.as_str().to_owned()).expect("the test waits");
        }
    }
}

/// A peer that sends `messages` and reads on.
async fn scripted(messages: Vec<Message>) -> WebSocket {
    socket_server(|peer| send_then_drain(peer, messages).boxed()).await
}

#[tokio::test]
async fn text_frames_are_read_over_pings_and_a_close_names_its_code() {
    let mut socket = scripted(vec![
        Message::text("one"),
        Message::Ping("p".into()),
        Message::Pong("q".into()),
        Message::text("two"),
        again(),
    ])
    .await;
    assert_eq!(within(next_text(&mut socket)).await, Ok("one".to_owned()));
    assert_eq!(within(next_text(&mut socket)).await, Ok("two".to_owned()));
    assert_eq!(
        within(next_text(&mut socket)).await,
        Err(SocketEnd::Closed(Some(1013)))
    );
    assert_eq!(within(next_text(&mut socket)).await, Err(SocketEnd::Ended));
}

#[tokio::test]
async fn a_close_without_a_code_and_a_binary_frame_end_the_wait() {
    let mut socket = scripted(vec![
        Message::Binary(vec![1_u8].into()),
        Message::Close(None),
    ])
    .await;
    let binary = within(next_text(&mut socket)).await;
    assert_eq!(binary, Err(SocketEnd::Unexpected("binary".to_owned())));
    assert_eq!(
        within(next_text(&mut socket)).await,
        Err(SocketEnd::Closed(None))
    );
}

#[tokio::test]
async fn a_connection_dropped_with_no_close_frame_fails_the_wait() {
    let mut socket = socket_server(|peer| async move { drop(peer) }.boxed()).await;
    let end = within(next_text(&mut socket)).await.expect_err("no text");
    assert!(
        matches!(end, SocketEnd::Failed(_) | SocketEnd::Ended),
        "{end}"
    );
}

#[tokio::test]
async fn a_command_is_done_once_the_pong_of_its_barrier_arrives() {
    let (seen, command) = oneshot::channel();
    let mut socket = socket_server(|peer| record_command(peer, seen).boxed()).await;
    within(send_command(&mut socket, "{\"op\":1}".to_owned(), BARRIER))
        .await
        .expect("the pong arrives");
    assert_eq!(within(command).await.expect("a command"), "{\"op\":1}");
}

#[tokio::test]
async fn a_frame_before_the_pong_ends_the_command_with_its_kind() {
    for (message, kind) in [
        (Message::text("early"), "text"),
        (Message::Pong("other".into()), "pong"),
        (Message::Binary(vec![0_u8].into()), "binary"),
    ] {
        let mut socket = scripted(vec![message]).await;
        let end = within(send_command(&mut socket, "{}".to_owned(), BARRIER)).await;
        assert_eq!(end, Err(SocketEnd::Unexpected(kind.to_owned())));
    }
}

#[tokio::test]
async fn a_close_before_the_pong_and_a_send_on_a_closed_socket_end_the_command() {
    let mut socket = scripted(vec![again()]).await;
    let end = within(send_command(&mut socket, "{}".to_owned(), BARRIER)).await;
    assert_eq!(end, Err(SocketEnd::Closed(Some(1013))));
    assert_eq!(within(next_text(&mut socket)).await, Err(SocketEnd::Ended));
    let end = within(send_command(&mut socket, "{}".to_owned(), BARRIER)).await;
    assert!(matches!(end, Err(SocketEnd::Failed(_))), "{end:?}");
}

/// Writes the handshake answer and then `frame`, one byte at a time, to the first client of a raw server.
async fn raw_server(frame: Vec<u8>) -> WebSocket {
    let (listener, address) = listen().await;
    tokio::spawn(async move {
        let (mut peer, _) = listener.accept().await.expect("a client");
        peer.set_nodelay(true).expect("no delay");
        let mut request = Vec::new();
        let mut byte = [0_u8; 1];
        while !request.ends_with(b"\r\n\r\n") {
            peer.read_exact(&mut byte).await.expect("a request");
            request.push(byte[0]);
        }
        let request = String::from_utf8(request).expect("an ASCII request");
        let key = request
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case("sec-websocket-key"))
            .map(|(_, value)| value.trim().to_owned())
            .expect("a key");
        let answer = format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n\r\n",
            derive_accept_key(key.as_bytes())
        );
        peer.write_all(answer.as_bytes()).await.expect("the answer");
        for byte in frame {
            peer.write_all(&[byte]).await.expect("a byte");
            peer.flush().await.expect("flushed");
            tokio::task::yield_now().await;
        }
        while peer.read(&mut [0_u8; 64]).await.is_ok_and(|read| read > 0) {}
    });
    let (socket, _response) = within(connect_async(format!("ws://{address}/")))
        .await
        .expect("the WebSocket opens");
    socket
}

#[tokio::test]
async fn a_text_frame_split_over_many_reads_is_read_whole() {
    let text = "a frame that arrives byte by byte";
    let mut frame = vec![0x81, u8::try_from(text.len()).expect("a short frame")];
    frame.extend_from_slice(text.as_bytes());
    let mut socket = raw_server(frame).await;
    assert_eq!(within(next_text(&mut socket)).await, Ok(text.to_owned()));
}

#[test]
fn every_end_of_a_socket_says_what_happened() {
    assert_eq!(
        SocketEnd::Closed(Some(1013)).to_string(),
        "the peer closed the socket with code 1013"
    );
    assert_eq!(
        SocketEnd::Closed(None).to_string(),
        "the peer closed the socket without a code"
    );
    assert_eq!(
        SocketEnd::Ended.to_string(),
        "the connection ended with no close frame"
    );
    assert_eq!(
        SocketEnd::Failed("reset".to_owned()).to_string(),
        "the connection failed: reset"
    );
    assert_eq!(
        SocketEnd::Unexpected("binary".to_owned()).to_string(),
        "a binary frame came where text was due"
    );
}
