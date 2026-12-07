//! The principal headers of the gateway on the subscription `events`: the identity of the stream,
//! the counter of an invalid value and the end of a revoked stream (D8, D10).

use event_stream_domain::{
    CloseWindow, Closure, ClosureTarget, IamHeader, PolicyVersion, PrincipalText, StreamIdentity,
};
use test_support::metrics::{IamCall, RecordingIamMetrics};

use super::*;
use crate::http::hub::StreamCloser as _;
use crate::http::identity::IamHeaders;

const WINDOW_OF_CLOSURE: CloseWindow =
    CloseWindow::new(Duration::from_secs(30), Duration::from_secs(600));

fn principal(text: &str) -> PrincipalText {
    PrincipalText::new(text.to_owned()).unwrap()
}

fn version(value: i64) -> PolicyVersion {
    PolicyVersion::from_i64(value).unwrap()
}

/// The headers of the gateway for the user `user-1` on the session `session` and policy version 5.
fn gateway_headers(session: &str) -> IamHeaders {
    let mut headers = axum::http::HeaderMap::new();
    for (name, value) in [
        ("x-iam-subject", "user-1"),
        ("x-iam-subject-kind", "user"),
        ("x-iam-session", session),
        ("x-iam-policy-version", "5"),
    ] {
        headers.insert(name, header(value));
    }
    IamHeaders::of(&headers)
}

fn session_closure(session: &str, policy_version: i64) -> Closure {
    Closure::new(
        ClosureTarget::Session(principal(session)),
        SystemTime::UNIX_EPOCH,
        Some(version(policy_version)),
    )
}

/// The fixture whose schema reports invalid headers to `metrics`.
fn reporting(metrics: &RecordingIamMetrics) -> Fixture {
    let mut fixture = Fixture::ready();
    let mut state = state_of(
        &fixture.node.hub,
        &fixture.node.window,
        &fixture.node.tail,
        Arc::new(StaticTopic::empty()),
    );
    state.iam_metrics = Arc::new(metrics.clone());
    fixture.schema = stream_schema(state);
    fixture
}

#[tokio::test(start_paused = true)]
async fn the_field_registers_the_identity_of_the_headers_of_the_link() {
    let fixture = Fixture::ready();
    let link = StreamLink::with_iam_headers(None, gateway_headers("sid-1"));
    let mut responses = fixture.subscribe(EVENTS, &link);

    assert!(quiet(&mut responses).await);

    assert_eq!(
        fixture.node.hub.identity_of(0),
        Some(StreamIdentity::new(
            Some(principal("user-1")),
            Some(principal("sid-1")),
            Some(version(5))
        ))
    );
}

#[tokio::test(start_paused = true)]
async fn a_link_without_headers_registers_the_unknown_identity() {
    let fixture = Fixture::ready();
    let link = StreamLink::new(None);
    let mut responses = fixture.subscribe(EVENTS, &link);

    assert!(quiet(&mut responses).await);

    assert_eq!(
        fixture.node.hub.identity_of(0),
        Some(StreamIdentity::unknown())
    );
}

#[rstest]
#[case::subject("x-iam-subject", "a b", IamHeader::Subject)]
#[case::kind("x-iam-subject-kind", "robot", IamHeader::SubjectKind)]
#[case::session("x-iam-session", "a b", IamHeader::Session)]
#[case::version("x-iam-policy-version", "-1", IamHeader::PolicyVersion)]
#[tokio::test(start_paused = true)]
async fn an_invalid_header_is_counted_and_the_subscription_still_opens(
    #[case] name: &str,
    #[case] value: &str,
    #[case] which: IamHeader,
) {
    let metrics = RecordingIamMetrics::new();
    let fixture = reporting(&metrics);
    let mut headers = axum::http::HeaderMap::new();
    headers.insert(
        axum::http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
        header(value),
    );
    let link = StreamLink::with_iam_headers(None, IamHeaders::of(&headers));
    let mut responses = fixture.subscribe(EVENTS, &link);

    assert!(quiet(&mut responses).await);

    assert_eq!(link.phase(), StreamPhase::Opened);
    assert_eq!(fixture.subscribers(), 1);
    assert_eq!(metrics.calls(), vec![IamCall::HeaderInvalid(which)]);
}

#[tokio::test(start_paused = true)]
async fn a_subscription_that_fails_its_arguments_counts_no_header() {
    let metrics = RecordingIamMetrics::new();
    let fixture = reporting(&metrics);
    let mut headers = axum::http::HeaderMap::new();
    headers.insert("x-iam-session", header("a b"));
    let link = StreamLink::with_iam_headers(None, IamHeaders::of(&headers));

    let mut responses = fixture.subscribe(
        r#"subscription { events(types: ["Bad Name"]) { id } }"#,
        &link,
    );
    let answer = next(&mut responses).await.unwrap();

    assert!(answer["errors"].is_array());
    assert_eq!(fixture.subscribers(), 0);
    assert_eq!(metrics.calls(), vec![]);
}

#[rstest::rstest]
#[case::malformed_cursor(
    r#"subscription { events(types: ["a"], userId: "u1", notificationCursor: "zz") { id } }"#
)]
#[case::cursor_without_user(
    r#"subscription { events(types: ["a"], notificationCursor: "0") { id } }"#
)]
#[case::no_history(
    r#"subscription { events(types: ["a"], userId: "u1", notificationCursor: "0") { id } }"#
)]
#[tokio::test(start_paused = true)]
async fn a_subscription_that_a_check_refuses_after_the_arguments_counts_no_invalid_header(
    #[case] document: &str,
) {
    let metrics = RecordingIamMetrics::new();
    let fixture = reporting(&metrics);
    let mut headers = axum::http::HeaderMap::new();
    headers.insert("x-iam-session", header("a b"));
    let link = StreamLink::with_iam_headers(None, IamHeaders::of(&headers));

    let mut responses = fixture.subscribe(document, &link);
    let answer = next(&mut responses).await.unwrap();

    assert!(answer["errors"].is_array());
    assert_eq!(fixture.subscribers(), 0);
    assert_eq!(metrics.calls(), vec![]);
}

#[tokio::test(start_paused = true)]
async fn a_subscription_that_the_hub_refuses_counts_no_invalid_header() {
    let metrics = RecordingIamMetrics::new();
    let fixture = reporting(&metrics);
    fixture.node.hub.close();
    let mut headers = axum::http::HeaderMap::new();
    headers.insert("x-iam-session", header("a b"));
    let link = StreamLink::with_iam_headers(None, IamHeaders::of(&headers));

    let mut responses = fixture.subscribe(EVENTS, &link);
    let answer = next(&mut responses).await.unwrap();

    assert!(answer["errors"].is_array());
    assert_eq!(fixture.subscribers(), 0);
    assert_eq!(metrics.calls(), vec![]);
}

#[tokio::test(start_paused = true)]
async fn a_revoked_subscription_ends_without_another_result_and_without_complete() {
    let fixture = Fixture::ready();
    let link = StreamLink::with_iam_headers(None, gateway_headers("sid-1"));
    let other = StreamLink::with_iam_headers(None, gateway_headers("sid-2"));
    let mut responses = fixture.subscribe(EVENTS, &link);
    let mut survivor = fixture.subscribe(EVENTS, &other);
    assert!(quiet(&mut responses).await);
    assert!(quiet(&mut survivor).await);
    link.release();
    other.release();
    fixture.pass(1_001, "a");
    assert_eq!(next(&mut responses).await.unwrap(), result(1_001, "a"));
    assert_eq!(next(&mut survivor).await.unwrap(), result(1_001, "a"));

    let ended = fixture
        .node
        .hub
        .close_streams(&session_closure("sid-1", 6), WINDOW_OF_CLOSURE);
    fixture.pass(1_002, "a");

    assert_eq!(ended, 1);
    assert_eq!(next(&mut responses).await, None);
    assert!(!link.completes());
    assert_eq!(next(&mut survivor).await.unwrap(), result(1_002, "a"));
    assert_eq!(fixture.subscribers(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_subscription_that_registers_after_the_closure_of_its_session_ends_at_once() {
    let fixture = Fixture::ready();
    fixture
        .node
        .hub
        .close_streams(&session_closure("sid-1", 6), WINDOW_OF_CLOSURE);
    let link = StreamLink::with_iam_headers(None, gateway_headers("sid-1"));
    let mut responses = fixture.subscribe(EVENTS, &link);
    assert!(quiet(&mut responses).await);
    assert_eq!(link.phase(), StreamPhase::Opened);

    link.release();

    assert_eq!(next(&mut responses).await, None);
    assert!(!link.completes());
}
