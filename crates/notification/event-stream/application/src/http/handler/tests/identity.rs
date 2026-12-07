//! The principal headers of the gateway on the streaming routes: the identity of the stream, the
//! counter of an invalid value and the end of a revoked stream (D8, D10).

use event_stream_domain::{
    CloseWindow, Closure, ClosureTarget, IamHeader, PolicyVersion, PrincipalText,
};
use test_support::metrics::{IamCall, RecordingIamMetrics};

use super::*;
use crate::http::dto::PRINCIPAL_HEADERS_TEXT;
use crate::http::hub::StreamCloser as _;

const WINDOW: CloseWindow = CloseWindow::new(Duration::from_secs(30), Duration::from_secs(600));

fn principal(text: &str) -> PrincipalText {
    PrincipalText::new(text.to_owned()).unwrap()
}

fn version(value: i64) -> PolicyVersion {
    PolicyVersion::from_i64(value).unwrap()
}

/// A GET of `uri` with the given headers.
fn get_with(uri: &str, headers: &[(&str, &str)]) -> Request<Body> {
    let mut builder = Request::builder().uri(uri);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    builder.body(Body::empty()).unwrap()
}

/// A handshake of `uri` with the principal headers `headers` besides the upgrade headers.
fn handshake_with(uri: &str, headers: &[(&str, &str)]) -> Request<Body> {
    let mut request = handshake(uri);
    for (name, value) in headers {
        request.headers_mut().append(
            HeaderName::from_bytes(name.as_bytes()).unwrap(),
            HeaderValue::from_str(value).unwrap(),
        );
    }
    request
}

/// The principal headers of a user session on policy version 5.
const USER_HEADERS: [(&str, &str); 4] = [
    ("x-iam-subject", "user-1"),
    ("x-iam-subject-kind", "user"),
    ("x-iam-session", "sid-1"),
    ("x-iam-policy-version", "5"),
];

fn session_closure(session: &str, policy_version: i64) -> Closure {
    Closure::new(
        ClosureTarget::Session(principal(session)),
        SystemTime::UNIX_EPOCH,
        Some(version(policy_version)),
    )
}

/// A ready node whose hub reads `at` from its clock.
fn node_at(at: SystemTime) -> Node {
    let hub = Hub::new(HUB, Arc::new(FixedClock::at(at)));
    hub.start(Cursor::new(1_000));
    let window = Arc::new(Window::new(100, usize::MAX));
    window.restart(Cursor::new(1_000));
    let (tail, receiver) = watch::channel(TailState {
        started: true,
        ..TailState::default()
    });
    let state = state_on(
        idle_bus(),
        &receiver,
        Arc::<Window>::clone(&window),
        Arc::<Hub>::clone(&hub),
        Arc::new(StaticTopic::empty()),
    );
    Node {
        hub,
        window,
        _tail: tail,
        state,
    }
}

/// The state of `node` that reports to `metrics`.
fn reporting(node: &Node, metrics: &RecordingIamMetrics) -> EventStreamState {
    EventStreamState {
        iam_metrics: Arc::new(metrics.clone()),
        ..node.state.clone()
    }
}

#[tokio::test(start_paused = true)]
async fn an_sse_stream_registers_the_identity_of_the_headers_and_the_instant_it_opened() {
    let opened = SystemTime::UNIX_EPOCH + Duration::from_secs(77);
    let node = node_at(opened);

    let (_head, _body) = open(
        node.state.clone(),
        get_with("/events/stream?types=user.created", &USER_HEADERS),
    )
    .await;

    let identity = node.hub.identity_of(0).unwrap();
    assert_eq!(identity.subject, Some(principal("user-1")));
    assert_eq!(identity.session, Some(principal("sid-1")));
    assert_eq!(identity.policy_version, Some(version(5)));
    assert_eq!(node.hub.opened_at_of(0), Some(opened));
}

#[tokio::test(start_paused = true)]
async fn a_service_subject_is_not_kept_on_an_sse_stream() {
    let node = ready(1_000);
    let headers = [
        ("x-iam-subject", "svc"),
        ("x-iam-subject-kind", "service"),
        ("x-iam-session", "sid-1"),
    ];

    let (_head, _body) = open(
        node.state.clone(),
        get_with("/events/stream?types=user.created", &headers),
    )
    .await;

    let identity = node.hub.identity_of(0).unwrap();
    assert_eq!(identity.subject, None);
    assert_eq!(identity.session, Some(principal("sid-1")));
    assert_eq!(identity.policy_version, None);
}

#[tokio::test(start_paused = true)]
async fn a_stream_without_the_headers_has_no_identity_and_opens() {
    let node = ready(1_000);
    let metrics = RecordingIamMetrics::new();

    let (head, _body) = open(
        reporting(&node, &metrics),
        get("/events/stream?types=user.created"),
    )
    .await;

    assert_eq!(head.status, StatusCode::OK);
    assert_eq!(node.hub.identity_of(0), Some(StreamIdentity::unknown()));
    assert_eq!(metrics.calls(), vec![]);
}

#[rstest]
#[case::subject("x-iam-subject", "a b", IamHeader::Subject)]
#[case::kind("x-iam-subject-kind", "robot", IamHeader::SubjectKind)]
#[case::session("x-iam-session", "a b", IamHeader::Session)]
#[case::version("x-iam-policy-version", "-1", IamHeader::PolicyVersion)]
#[tokio::test(start_paused = true)]
async fn an_invalid_header_is_counted_when_an_sse_stream_opens_and_not_when_a_socket_is_refused(
    #[case] name: &str,
    #[case] value: &str,
    #[case] header: IamHeader,
) {
    let node = ready(1_000);
    let metrics = RecordingIamMetrics::new();
    let (head, _body) = open(
        reporting(&node, &metrics),
        get_with("/events/stream?types=a", &[(name, value)]),
    )
    .await;
    assert_eq!(head.status, StatusCode::OK);
    assert_eq!(metrics.calls(), vec![IamCall::HeaderInvalid(header)]);

    let node = ready(1_000);
    let metrics = RecordingIamMetrics::new();
    let reply = send_request(
        reporting(&node, &metrics),
        handshake_with("/events/ws?types=a", &[(name, value)]),
    )
    .await;
    assert_eq!(reply.status, StatusCode::UPGRADE_REQUIRED);
    assert_eq!(metrics.calls(), vec![]);
}

#[tokio::test(start_paused = true)]
async fn an_invalid_header_does_not_refuse_the_stream_and_a_request_the_route_refuses_counts_nothing()
 {
    let node = ready(1_000);
    let metrics = RecordingIamMetrics::new();

    let refused = send_request(
        reporting(&node, &metrics),
        get_with("/events/stream?types=Bad", &[("x-iam-session", "a b")]),
    )
    .await;
    let (head, _body) = open(
        reporting(&node, &metrics),
        get_with("/events/stream?types=a", &[("x-iam-session", "a b")]),
    )
    .await;

    assert_eq!(refused.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(head.status, StatusCode::OK);
    assert_eq!(
        metrics.calls(),
        vec![IamCall::HeaderInvalid(IamHeader::Session)]
    );
}

#[rstest]
#[case::sse_cursor_without_user("/events/stream?types=a&notificationCursor=0")]
#[case::sse_bad_cursor("/events/stream?types=a&userId=u1&notificationCursor=zz")]
#[case::sse_no_history("/events/stream?types=a&userId=u1&notificationCursor=0")]
#[case::sse_bad_types("/events/stream?types=Bad")]
#[tokio::test(start_paused = true)]
async fn an_sse_request_that_a_check_refuses_counts_no_invalid_header(#[case] uri: &str) {
    let node = ready(1_000);
    let metrics = RecordingIamMetrics::new();

    let reply = send_request(
        reporting(&node, &metrics),
        get_with(uri, &[("x-iam-session", "a b")]),
    )
    .await;

    assert!(reply.status.is_client_error() || reply.status == StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(node.hub.subscriber_count(), 0);
    assert_eq!(metrics.calls(), vec![]);
}

#[rstest]
#[case::sse("/events/stream?types=a")]
#[case::ws("/events/ws?types=a")]
#[tokio::test(start_paused = true)]
async fn a_request_the_node_refuses_with_503_counts_no_invalid_header(#[case] uri: &str) {
    let metrics = RecordingIamMetrics::new();
    let state = EventStreamState {
        iam_metrics: Arc::new(metrics.clone()),
        ..three()
    };
    let request = if uri.starts_with("/events/ws") {
        handshake_with(uri, &[("x-iam-session", "a b")])
    } else {
        get_with(uri, &[("x-iam-session", "a b")])
    };

    let reply = send_request(state, request).await;

    assert_eq!(reply.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(metrics.calls(), vec![]);
}

#[tokio::test(start_paused = true)]
async fn a_catch_up_request_without_a_history_counts_no_invalid_header_on_a_socket() {
    let node = ready(1_000);
    let metrics = RecordingIamMetrics::new();

    let reply = send_request(
        reporting(&node, &metrics),
        handshake_with(
            "/events/ws?types=a&userId=u1&notificationCursor=0",
            &[("x-iam-session", "a b")],
        ),
    )
    .await;

    assert_eq!(reply.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(metrics.calls(), vec![]);
}

#[tokio::test(start_paused = true)]
async fn a_revoked_sse_stream_ends_without_a_final_frame_and_the_others_go_on() {
    let node = ready(1_000);
    let (_head, mut revoked) = open(
        node.state.clone(),
        get_with("/events/stream?types=user.created", &USER_HEADERS),
    )
    .await;
    let (_head, mut other) = open(
        node.state.clone(),
        get_with(
            "/events/stream?types=user.created",
            &[("x-iam-session", "sid-2"), ("x-iam-policy-version", "5")],
        ),
    )
    .await;
    node.pass(&event(1_001, "user.created"));
    assert_eq!(
        chunk(&mut revoked).await,
        Some(frames(&[(1_001, "user.created")]))
    );
    assert_eq!(
        chunk(&mut other).await,
        Some(frames(&[(1_001, "user.created")]))
    );

    let ended = node.hub.close_streams(&session_closure("sid-1", 6), WINDOW);
    node.pass(&event(1_002, "user.created"));

    assert_eq!(ended, 1);
    assert_eq!(chunk(&mut revoked).await, None);
    assert_eq!(
        chunk(&mut other).await,
        Some(frames(&[(1_002, "user.created")]))
    );
}

#[tokio::test(start_paused = true)]
async fn a_revoked_sse_stream_drops_the_frames_queued_for_it() {
    let node = ready(1_000);
    let (_head, mut body) = open(
        node.state.clone(),
        get_with("/events/stream?types=user.created", &USER_HEADERS),
    )
    .await;
    node.pass(&event(1_001, "user.created"));
    node.pass(&event(1_002, "user.created"));

    node.hub.close_streams(&session_closure("sid-1", 6), WINDOW);

    assert_eq!(chunk(&mut body).await, None);
}

#[tokio::test(start_paused = true)]
async fn a_stream_that_opens_with_the_version_of_the_closure_stays_open() {
    let node = ready(1_000);
    let (_head, mut body) = open(
        node.state.clone(),
        get_with("/events/stream?types=user.created", &USER_HEADERS),
    )
    .await;

    let ended = node.hub.close_streams(&session_closure("sid-1", 5), WINDOW);
    node.pass(&event(1_001, "user.created"));

    assert_eq!(ended, 0);
    assert_eq!(
        chunk(&mut body).await,
        Some(frames(&[(1_001, "user.created")]))
    );
}

#[tokio::test(start_paused = true)]
async fn a_stream_without_the_headers_ends_on_the_closure_of_its_user_scope() {
    let node = ready(1_000);
    let (_head, mut body) = open(
        node.state.clone(),
        get("/events/stream?types=user.created&userId=u1"),
    )
    .await;

    let ended = node.hub.close_streams(
        &Closure::new(
            ClosureTarget::User(principal("u1")),
            SystemTime::UNIX_EPOCH,
            None,
        ),
        WINDOW,
    );

    assert_eq!(ended, 1);
    assert_eq!(chunk(&mut body).await, None);
}

#[tokio::test(start_paused = true)]
async fn a_stream_that_registers_after_the_closure_of_its_session_ends_at_once() {
    let node = ready(1_000);
    node.hub.close_streams(&session_closure("sid-1", 6), WINDOW);

    let (head, mut body) = open(
        node.state.clone(),
        get_with("/events/stream?types=user.created", &USER_HEADERS),
    )
    .await;

    assert_eq!(head.status, StatusCode::OK);
    assert_eq!(chunk(&mut body).await, None);
}

#[tokio::test(start_paused = true)]
async fn a_catch_up_stream_registers_the_identity_and_ends_revoked_without_another_block() {
    use super::catch_up::{blocks, catching, cursor_of, store_of, stream_uri};

    let store = store_of(1..=9);
    let node = catching(1_000, &store);
    let (_head, mut body) = open(
        node.state.clone(),
        get_with(&stream_uri(&cursor_of(5)), &USER_HEADERS),
    )
    .await;
    let replayed = blocks(&mut body, 5).await;

    let identity = node.hub.identity_of(0).unwrap();
    let ended = node.hub.close_streams(&session_closure("sid-1", 6), WINDOW);
    node.pass(&scoped(1_001, "order.paid", Some("u1"), None));

    assert_eq!(replayed.len(), 5);
    assert_eq!(identity.session, Some(principal("sid-1")));
    assert_eq!(identity.subject, Some(principal("user-1")));
    assert_eq!(identity.policy_version, Some(version(5)));
    assert_eq!(ended, 1);
    assert_eq!(chunk(&mut body).await, None);
}

#[test]
fn both_streaming_routes_document_the_four_principal_headers_as_optional_strings_of_the_gateway() {
    let (_routes, document) = router::<EventStreamState>().split_for_parts();
    let document = serde_json::to_value(&document).unwrap();

    for path in ["/events/stream", "/events/ws"] {
        let parameters = document["paths"][path]["get"]["parameters"]
            .as_array()
            .unwrap();
        let principal: Vec<&Value> = parameters
            .iter()
            .filter(|parameter| parameter["name"].as_str().unwrap().starts_with("X-IAM-"))
            .collect();
        let names: Vec<&str> = principal
            .iter()
            .map(|parameter| parameter["name"].as_str().unwrap())
            .collect();
        assert_eq!(
            names,
            [
                "X-IAM-Subject",
                "X-IAM-Subject-Kind",
                "X-IAM-Session",
                "X-IAM-Policy-Version"
            ],
            "{path}"
        );
        for parameter in principal {
            assert_eq!(parameter["in"], "header", "{path}");
            assert_eq!(parameter["required"], false, "{path}");
            assert_eq!(parameter["description"], PRINCIPAL_HEADERS_TEXT, "{path}");
            assert_eq!(parameter["schema"], json!({"type": "string"}), "{path}");
        }
    }
    assert_eq!(
        PRINCIPAL_HEADERS_TEXT,
        "Set by the API gateway; a value sent by a client is removed by the gateway. Used only to end the stream when IAM revokes the session or the user's access."
    );
}
