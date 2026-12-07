//! The WebSocket route over a real socket (FR-8 to FR-11, FR-24, NFR-9, NFR-14).

use std::sync::Arc;
use std::time::Duration;

use event_stream_domain::TopicError;
use serde_json::{Value, json};
use test_support::catch_up::{FakeNotification, FakeOwnerNotifications};
use test_support::topic::ScriptedTopicReplay;
use tokio::io::AsyncWriteExt as _;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::Frame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::{CloseCode, Data, OpCode};

use crate::support::{
    BODY_LIMIT, Client, Settings, barrier, bounded, frame, next, node, node_catching, node_with,
    send, text, texts,
};

/// The largest inbound message and frame the server reads.
const MAX_MESSAGE_BYTES: usize = 32_768;

fn subscribe(types: &[&str]) -> Message {
    Message::text(json!({"action": "subscribe", "types": types}).to_string())
}

fn unsubscribe(types: &[&str]) -> Message {
    Message::text(json!({"action": "unsubscribe", "types": types}).to_string())
}

/// The id of a WebSocket frame of an event.
fn id_of(text: &str) -> u64 {
    let frame: Value = serde_json::from_str(text).unwrap();
    frame["id"].as_str().unwrap().parse().unwrap()
}

/// True when the connection ended without a close frame: the next read reports the end of the
/// stream or an error.
async fn ended_without_a_close_frame(client: &mut Client) -> bool {
    match next(client).await {
        None | Some(Err(_)) => true,
        Some(Ok(message)) => panic!("a message after the end: {message:?}"),
    }
}

#[tokio::test]
async fn an_upgrade_answers_101_and_each_event_of_the_type_arrives_as_one_text_frame() {
    let node = node(Settings::default()).await;
    let (mut client, status) = node.connect("?types=user.created", None).await;

    node.pass(901, "user.created");
    node.pass(902, "order.paid");
    node.pass(903, "user.created");

    assert_eq!(status, 101);
    assert_eq!(node.hub.subscriber_count(), 1);
    assert_eq!(
        texts(&mut client, 2).await,
        [frame(901, "user.created"), frame(903, "user.created")]
    );
    let parsed: Value = serde_json::from_str(&frame(901, "user.created")).unwrap();
    assert_eq!(
        parsed,
        json!({"id": "901", "type": "user.created", "data": {"n": 901}})
    );
}

#[tokio::test]
async fn without_types_a_subscribe_adds_a_type_and_an_unsubscribe_removes_it() {
    let node = node(Settings::default()).await;
    let (mut client, status) = node.connect("", None).await;
    assert_eq!(status, 101);
    assert_eq!(node.hub.type_count(), 0);

    send(&mut client, subscribe(&["order.paid"])).await;
    barrier(&mut client).await;
    node.pass(901, "order.paid");
    let first = text(&mut client).await;
    send(&mut client, unsubscribe(&["order.paid"])).await;
    send(&mut client, subscribe(&["user.created"])).await;
    barrier(&mut client).await;
    node.pass(902, "order.paid");
    node.pass(903, "user.created");

    assert_eq!(first, frame(901, "order.paid"));
    assert_eq!(text(&mut client).await, frame(903, "user.created"));
    assert_eq!(node.hub.type_count(), 1);
}

#[tokio::test]
async fn an_invalid_command_is_answered_and_the_connection_stays_open() {
    let node = node(Settings::default()).await;
    let (mut client, _status) = node.connect("?types=user.created", None).await;

    send(&mut client, Message::text("subscribe")).await;
    let invalid = text(&mut client).await;
    send(&mut client, Message::binary(vec![1_u8, 2, 3])).await;
    let binary = text(&mut client).await;
    send(&mut client, subscribe(&["Bad"])).await;
    let name = text(&mut client).await;
    node.pass(901, "user.created");

    assert_eq!(invalid, r#"{"error":"invalid command"}"#);
    assert_eq!(binary, r#"{"error":"binary frames are not supported"}"#);
    assert_eq!(name, r#"{"error":"invalid event type name"}"#);
    assert_eq!(text(&mut client).await, frame(901, "user.created"));
}

#[tokio::test]
async fn a_client_ping_is_answered_with_a_pong() {
    let node = node(Settings::default()).await;
    let (mut client, _status) = node.connect("?types=user.created", None).await;

    send(&mut client, Message::Ping("probe".into())).await;

    match next(&mut client).await {
        Some(Ok(Message::Pong(payload))) => assert_eq!(payload.as_ref(), b"probe"),
        other => panic!("not a pong: {other:?}"),
    }
}

#[tokio::test]
async fn the_server_pings_every_keep_alive() {
    let node = node(Settings {
        keep_alive: Duration::from_millis(200),
        ..Settings::default()
    })
    .await;
    let (mut client, _status) = node.connect("?types=user.created", None).await;

    for _ in 0..2 {
        match next(&mut client).await {
            Some(Ok(Message::Ping(payload))) => assert!(payload.is_empty()),
            other => panic!("not a ping: {other:?}"),
        }
    }
}

#[test]
fn the_node_limits_request_bodies_to_1_024_bytes() {
    assert_eq!(BODY_LIMIT, 1_024);
}

/// The node serves its routes behind a body limit of [`BODY_LIMIT`] bytes: `HTTP_MAX_BODY_BYTES`
/// does not apply to the messages of a WebSocket.
#[tokio::test]
async fn a_frame_of_32_768_bytes_is_read_and_answered() {
    let node = node(Settings::default()).await;
    let (mut client, _status) = node.connect("?types=user.created", None).await;

    send(&mut client, Message::text("x".repeat(MAX_MESSAGE_BYTES))).await;
    let text_frame = text(&mut client).await;
    send(&mut client, Message::binary(vec![0_u8; MAX_MESSAGE_BYTES])).await;
    let binary_frame = text(&mut client).await;

    assert_eq!(text_frame, r#"{"error":"the command is too large"}"#);
    assert_eq!(
        binary_frame,
        r#"{"error":"binary frames are not supported"}"#
    );
}

/// Behind the body limit of [`BODY_LIMIT`] bytes, like the frame test above.
#[tokio::test]
async fn a_message_of_32_768_bytes_in_two_frames_is_read_and_answered() {
    let node = node(Settings::default()).await;
    let (mut client, _status) = node.connect("?types=user.created", None).await;
    let half = "x".repeat(MAX_MESSAGE_BYTES / 2);

    send(
        &mut client,
        Message::Frame(Frame::message(
            half.clone(),
            OpCode::Data(Data::Text),
            false,
        )),
    )
    .await;
    send(
        &mut client,
        Message::Frame(Frame::message(half, OpCode::Data(Data::Continue), true)),
    )
    .await;

    assert_eq!(
        text(&mut client).await,
        r#"{"error":"the command is too large"}"#
    );
}

#[tokio::test]
async fn a_message_of_32_769_bytes_in_two_frames_ends_the_connection_without_a_close_frame() {
    let node = node(Settings::default()).await;
    let (mut client, _status) = node.connect("?types=user.created", None).await;
    let first = "x".repeat(MAX_MESSAGE_BYTES / 2);
    let second = "x".repeat(MAX_MESSAGE_BYTES / 2 + 1);

    send(
        &mut client,
        Message::Frame(Frame::message(first, OpCode::Data(Data::Text), false)),
    )
    .await;
    send(
        &mut client,
        Message::Frame(Frame::message(second, OpCode::Data(Data::Continue), true)),
    )
    .await;

    assert!(ended_without_a_close_frame(&mut client).await);
    bounded(node.hub.drained()).await;
}

#[tokio::test]
async fn a_frame_header_declaring_32_769_bytes_ends_the_connection_before_its_payload() {
    let node = node(Settings::default()).await;
    let (mut client, _status) = node.connect("?types=user.created", None).await;
    // FIN and text, then the mask bit with the 16-bit length 32 769, then a mask key; no payload.
    let header = [0x81_u8, 0xFE, 0x80, 0x01, 0, 0, 0, 0];

    bounded(client.get_mut().write_all(&header)).await.unwrap();
    bounded(client.get_mut().flush()).await.unwrap();

    assert!(ended_without_a_close_frame(&mut client).await);
    bounded(node.hub.drained()).await;
}

#[tokio::test]
async fn a_cursor_on_the_query_resumes_from_the_window_and_the_header_wins() {
    let node = node(Settings::default()).await;
    for id in 901..=1_000 {
        node.pass(id, "user.created");
    }

    let (mut by_parameter, _status) = node
        .connect("?types=user.created&lastEventId=950", None)
        .await;
    let (mut by_header, _status) = node
        .connect("?types=user.created&lastEventId=950", Some("990"))
        .await;

    let resumed: Vec<u64> = texts(&mut by_parameter, 50)
        .await
        .iter()
        .map(|text| id_of(text))
        .collect();
    let from_header: Vec<u64> = texts(&mut by_header, 10)
        .await
        .iter()
        .map(|text| id_of(text))
        .collect();
    assert_eq!(resumed, (951..=1_000).collect::<Vec<_>>());
    assert_eq!(from_header, (991..=1_000).collect::<Vec<_>>());
    node.pass(1_001, "user.created");
    assert_eq!(id_of(&text(&mut by_parameter).await), 1_001);
    assert_eq!(id_of(&text(&mut by_header).await), 1_001);
}

#[tokio::test]
async fn a_burst_larger_than_the_queue_disconnects_nobody_and_every_event_arrives_once_in_order() {
    let node = node(Settings {
        buffer: 4,
        ..Settings::default()
    })
    .await;
    let (mut first, _status) = node.connect("?types=user.created", None).await;
    let (mut second, _status) = node.connect("?types=user.created,order.paid", None).await;

    for id in 901..=1_000 {
        node.pass(
            id,
            if id % 2 == 0 {
                "order.paid"
            } else {
                "user.created"
            },
        );
    }

    let odd: Vec<u64> = texts(&mut first, 50)
        .await
        .iter()
        .map(|text| id_of(text))
        .collect();
    let all: Vec<u64> = texts(&mut second, 100)
        .await
        .iter()
        .map(|text| id_of(text))
        .collect();
    assert_eq!(odd, (901..=1_000).step_by(2).collect::<Vec<_>>());
    assert_eq!(all, (901..=1_000).collect::<Vec<_>>());
    assert_eq!(node.hub.subscriber_count(), 2);
}

#[tokio::test]
async fn at_shutdown_the_queued_frames_arrive_then_close_code_1001() {
    let node = node(Settings::default()).await;
    let (mut client, _status) = node.connect("?types=user.created", None).await;
    node.pass(901, "user.created");
    node.pass(902, "user.created");

    node.hub.close();

    assert_eq!(
        texts(&mut client, 2).await,
        [frame(901, "user.created"), frame(902, "user.created")]
    );
    match next(&mut client).await {
        Some(Ok(Message::Close(Some(close)))) => assert_eq!(close.code, CloseCode::Away),
        other => panic!("not the close frame 1001: {other:?}"),
    }
    assert!(next(&mut client).await.is_none());
    bounded(node.hub.drained()).await;
}

#[tokio::test]
async fn a_replay_that_cannot_read_kafka_closes_with_code_1011() {
    let replay = ScriptedTopicReplay::new();
    replay.push_page(Err(TopicError::Unavailable("the broker is away".into())));
    let node = node_with(Settings::default(), Arc::new(replay.clone())).await;

    let (mut client, status) = node
        .connect("?types=user.created&lastEventId=10", None)
        .await;

    assert_eq!(status, 101);
    match next(&mut client).await {
        Some(Ok(Message::Close(Some(close)))) => assert_eq!(close.code, CloseCode::Error),
        other => panic!("not the close frame 1011: {other:?}"),
    }
    assert!(next(&mut client).await.is_none());
    bounded(node.hub.drained()).await;
}

#[tokio::test]
async fn a_client_close_frame_is_answered_and_ends_the_subscription() {
    let node = node(Settings::default()).await;
    let (mut client, _status) = node.connect("?types=user.created", None).await;

    bounded(client.close(Some(CloseFrame {
        code: CloseCode::Normal,
        reason: "done".into(),
    })))
    .await
    .unwrap();

    match next(&mut client).await {
        Some(Ok(Message::Close(Some(close)))) => assert_eq!(close.code, CloseCode::Normal),
        other => panic!("not the answer to the close frame: {other:?}"),
    }
    assert!(next(&mut client).await.is_none());
    bounded(node.hub.drained()).await;
}

#[tokio::test]
async fn two_sockets_of_one_type_receive_only_the_events_of_their_project() {
    let node = node(Settings::default()).await;
    let (mut first, first_status) = node.connect("?types=user.created&projectId=p1", None).await;
    let (mut second, second_status) = node.connect("?types=user.created&projectId=p2", None).await;
    let (mut unscoped, _status) = node.connect("?types=user.created", None).await;

    node.pass_scoped(901, "user.created", None, Some("p1"));
    node.pass_scoped(902, "user.created", None, Some("p2"));
    node.pass(903, "user.created");

    assert_eq!((first_status, second_status), (101, 101));
    assert_eq!(
        texts(&mut first, 2).await,
        [frame(901, "user.created"), frame(903, "user.created")]
    );
    assert_eq!(
        texts(&mut second, 2).await,
        [frame(902, "user.created"), frame(903, "user.created")]
    );
    assert_eq!(texts(&mut unscoped, 1).await, [frame(903, "user.created")]);
    barrier(&mut first).await;
    barrier(&mut second).await;
}

#[tokio::test]
async fn a_type_subscribed_by_a_command_keeps_the_scope_of_the_connection() {
    let node = node(Settings::default()).await;
    let (mut client, _status) = node.connect("?userId=u1", None).await;

    send(&mut client, subscribe(&["order.paid"])).await;
    barrier(&mut client).await;
    node.pass_scoped(901, "order.paid", Some("u2"), None);
    node.pass_scoped(902, "order.paid", Some("u1"), None);

    assert_eq!(text(&mut client).await, frame(902, "order.paid"));
}

#[tokio::test]
async fn a_cursor_replays_only_the_events_of_the_scope_in_id_order() {
    let node = node(Settings::default()).await;
    for id in 901..=910 {
        let user = if id % 2 == 0 { "u1" } else { "u2" };
        node.pass_scoped(id, "user.created", Some(user), None);
    }

    let (mut client, _status) = node
        .connect("?types=user.created&userId=u1&lastEventId=902", None)
        .await;

    let resumed: Vec<u64> = texts(&mut client, 4)
        .await
        .iter()
        .map(|text| id_of(text))
        .collect();
    assert_eq!(resumed, [904, 906, 908, 910]);
    node.pass_scoped(911, "user.created", Some("u2"), None);
    node.pass_scoped(912, "user.created", Some("u1"), None);
    assert_eq!(id_of(&text(&mut client).await), 912);
}

#[tokio::test]
async fn an_invalid_scope_is_a_422_problem_and_opens_no_socket() {
    let node = node(Settings::default()).await;

    let (status, content_type, body) = node
        .connect_refused("?types=user.created&projectId=a%20b")
        .await;

    assert_eq!(status, 422);
    assert_eq!(content_type, "application/problem+json");
    let problem: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(problem["violations"][0]["propertyPath"], "projectId");
    assert_eq!(problem["violations"][0]["code"], "pattern");
    assert_eq!(node.hub.subscriber_count(), 0);
}

#[tokio::test]
async fn a_notification_cursor_writes_the_missed_notifications_then_the_signal_then_the_live_frames()
 {
    let store = FakeOwnerNotifications::new();
    for key in 1..=3 {
        store.insert(FakeNotification::new(key, "order.paid"));
    }
    let node = node_catching(Settings::default(), &store).await;
    let query = "?types=order.paid&userId=u1&notificationCursor=n1.0123456789abcdef.1";
    let (mut client, status) = node.connect(query, None).await;

    let replayed = texts(&mut client, 3).await;
    node.pass_scoped(901, "order.paid", Some("u1"), None);
    let live = text(&mut client).await;

    assert_eq!(status, 101);
    let missed: Vec<Value> = replayed[..2]
        .iter()
        .map(|text| serde_json::from_str(text).unwrap())
        .collect();
    assert_eq!(missed[0]["data"]["cursor"], "n1.0123456789abcdef.2");
    assert_eq!(missed[1]["data"]["cursor"], "n1.0123456789abcdef.3");
    let signal: Value = serde_json::from_str(&replayed[2]).unwrap();
    assert_eq!(signal["catchUp"]["status"], "live");
    assert_eq!(id_of(&live), 901);
}

/// The ids of the texts of a catch-up socket, `"catchUp"` for a signal.
fn ids_of(texts: &[String]) -> Vec<String> {
    texts
        .iter()
        .map(|text| {
            let frame: Value = serde_json::from_str(text).unwrap();
            frame["id"]
                .as_str()
                .map_or_else(|| "catchUp".to_owned(), str::to_owned)
        })
        .collect()
}

#[tokio::test]
async fn a_mixed_type_connection_with_an_id_below_the_bound_replays_the_stored_notifications_and_goes_live_after_it()
 {
    // The documented limit: `user.created` is not kept by the store and 903 has no user. The
    // client holds the id 900 below the replay bound 906: the replay writes the stored
    // notifications 901, 904 and 906, the live part starts after the bound, and the events of
    // (900, 906] that the store does not keep (902, 903 and 905) are not replayed.
    let store = FakeOwnerNotifications::new();
    for key in [901, 904, 906] {
        store.insert(FakeNotification::new(key, "order.paid"));
    }
    let node = node_catching(Settings::default(), &store).await;
    node.pass_scoped(901, "order.paid", Some("u1"), None);
    node.pass_scoped(902, "user.created", Some("u1"), None);
    node.pass_scoped(903, "order.paid", None, None);
    node.pass_scoped(904, "order.paid", Some("u1"), None);
    node.pass_scoped(905, "user.created", None, None);
    node.pass_scoped(906, "order.paid", Some("u1"), None);
    store.set_mark(Some(event_stream_domain::Cursor::new(906)));
    let query = "?types=order.paid,user.created&userId=u1&notificationCursor=0&lastEventId=900";
    let (mut client, status) = node.connect(query, None).await;

    let written = texts(&mut client, 4).await;
    node.pass_scoped(907, "order.paid", Some("u1"), None);
    let live = text(&mut client).await;

    assert_eq!(status, 101);
    assert_eq!(ids_of(&written), ["901", "904", "906", "catchUp"]);
    let signal: Value = serde_json::from_str(&written[3]).unwrap();
    assert_eq!(signal["catchUp"]["status"], "live");
    assert!(
        signal["catchUp"]["cursor"]
            .as_str()
            .is_some_and(|cursor| cursor.starts_with("n1.") && cursor.ends_with(".906"))
    );
    assert_eq!(id_of(&live), 907);
}

#[tokio::test]
async fn a_notification_cursor_without_a_history_is_a_503_problem_and_opens_no_socket() {
    let node = node(Settings::default()).await;
    let query = "?types=order.paid&userId=u1&notificationCursor=n1.0123456789abcdef.1";

    let (status, content_type, _body) = node.connect_refused(query).await;

    assert_eq!(status, 503);
    assert_eq!(content_type, "application/problem+json");
    assert_eq!(node.hub.subscriber_count(), 0);
}

/// The principal headers of the gateway for the session `session` on policy version 5.
fn principal(session: &str) -> [(&'static str, &str); 4] {
    [
        ("x-iam-subject", "user-1"),
        ("x-iam-subject-kind", "user"),
        ("x-iam-session", session),
        ("x-iam-policy-version", "5"),
    ]
}

/// The closure of the session `session` by a policy version above that of the streams.
fn closure_of(session: &str) -> event_stream_domain::Closure {
    event_stream_domain::Closure::new(
        event_stream_domain::ClosureTarget::Session(
            event_stream_domain::PrincipalText::new(session.to_owned()).unwrap(),
        ),
        std::time::SystemTime::UNIX_EPOCH,
        Some(event_stream_domain::PolicyVersion::from_i64(6).unwrap()),
    )
}

const WINDOW: event_stream_domain::CloseWindow =
    event_stream_domain::CloseWindow::new(Duration::from_secs(30), Duration::from_secs(600));

#[tokio::test]
async fn a_revoked_socket_gets_close_code_1008_with_an_empty_reason_and_the_others_go_on() {
    use event_stream_application::StreamCloser as _;
    let node = node(Settings::default()).await;
    let (mut revoked, _status) = node
        .connect_as("?types=user.created", None, &principal("sid-1"))
        .await;
    let (mut other, _status) = node
        .connect_as("?types=user.created", None, &principal("sid-2"))
        .await;
    node.pass(901, "user.created");
    assert_eq!(text(&mut revoked).await, frame(901, "user.created"));
    assert_eq!(text(&mut other).await, frame(901, "user.created"));

    let ended = node.hub.close_streams(&closure_of("sid-1"), WINDOW);
    node.pass(902, "user.created");

    assert_eq!(ended, 1);
    match next(&mut revoked).await {
        Some(Ok(Message::Close(Some(close)))) => {
            assert_eq!(close.code, CloseCode::Policy);
            assert_eq!(close.reason.as_str(), "");
        }
        other => panic!("not the close frame 1008: {other:?}"),
    }
    assert!(next(&mut revoked).await.is_none());
    assert_eq!(text(&mut other).await, frame(902, "user.created"));
}

#[tokio::test]
async fn a_revoked_catch_up_socket_gets_close_code_1008_and_no_other_close() {
    use event_stream_application::StreamCloser as _;
    let store = FakeOwnerNotifications::new();
    store.insert(FakeNotification::new(1, "order.paid"));
    let node = node_catching(Settings::default(), &store).await;
    let query = "?types=order.paid&userId=u1&notificationCursor=0";
    let (mut client, status) = node.connect_as(query, None, &principal("sid-1")).await;
    let replayed = texts(&mut client, 2).await;

    let ended = node.hub.close_streams(&closure_of("sid-1"), WINDOW);

    assert_eq!(status, 101);
    assert_eq!(replayed.len(), 2);
    assert_eq!(ended, 1);
    match next(&mut client).await {
        Some(Ok(Message::Close(Some(close)))) => {
            assert_eq!(close.code, CloseCode::Policy);
            assert_eq!(close.reason.as_str(), "");
        }
        other => panic!("not the close frame 1008: {other:?}"),
    }
    assert!(next(&mut client).await.is_none());
}

#[tokio::test]
async fn an_invalid_header_is_counted_once_when_the_socket_opens_and_not_when_the_upgrade_is_refused()
 {
    let node = node(Settings::default()).await;

    let refused = node
        .refused_upgrade("?types=user.created", "x-iam-session: a b\r\n")
        .await;
    let (_client, status) = node
        .connect_as("?types=user.created", None, &[("x-iam-session", "a b")])
        .await;

    assert_eq!(refused, 400);
    assert_eq!(status, 101);
    assert_eq!(
        node.iam_metrics.calls(),
        vec![test_support::metrics::IamCall::HeaderInvalid(
            event_stream_domain::IamHeader::Session
        )]
    );
}
