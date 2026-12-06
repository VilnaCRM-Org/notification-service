//! The state route and the GraphQL query `notificationState` over one history (story 3.2): the
//! headers, the `304`, the refusals, the tag that follows every visible change, and the parity of
//! the two transports.

use async_graphql::{EmptySubscription, Request, Schema};
use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request as HttpRequest, StatusCode};
use history_domain::{Notification, NotificationId, OccurredAt, OwnerId, Parameters, TypeCode};
use http_body_util::BodyExt as _;
use serde_json::Value;
use test_support::log::LogRecorder;
use tower::ServiceExt as _;

use crate::graphql::{NotificationsMutation, NotificationsQuery};
use crate::http::HistoryApi;
use crate::http::tests::{Fixture, READY, app, disabled, fixture};

const OWNER: &str = "owner-a";

type TestSchema = Schema<NotificationsQuery, NotificationsMutation, EmptySubscription>;

fn made(owner: &str, number: u128, key: u64) -> Notification {
    Notification {
        id: NotificationId::parse(&format!("00000000-0000-4000-8000-{number:012}")).unwrap(),
        owner: OwnerId::new(owner.to_owned()).unwrap(),
        type_code: TypeCode::new("order.paid".to_owned()).unwrap(),
        occurred_at: OccurredAt::parse("2026-12-01T10:00:00Z".to_owned()).unwrap(),
        parameters: Parameters::default(),
        read: false,
        event_id: Some(key),
        project_id: None,
    }
}

fn seeded() -> Fixture {
    let fixture = fixture(READY);
    fixture.repository.seed(made(OWNER, 1, 1));
    fixture.repository.seed(made(OWNER, 2, 2));
    fixture.repository.seed(made("owner-b", 90, 3));
    fixture
}

/// What the route answered: status, `ETag`, `Cache-Control` and the body text.
struct Reply {
    status: StatusCode,
    etag: Option<String>,
    cache_control: Option<String>,
    body: String,
}

async fn rest(api: &HistoryApi, query: &str, if_none_match: Option<&HeaderValue>) -> Reply {
    let mut request = HttpRequest::builder().uri(format!("/notifications/state?{query}"));
    if let Some(value) = if_none_match {
        request = request.header("if-none-match", value);
    }
    let response = app(api.clone())
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let etag = text_of(response.headers(), "etag");
    let cache_control = text_of(response.headers(), "cache-control");
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    Reply {
        status,
        etag,
        cache_control,
        body: String::from_utf8(bytes.to_vec()).unwrap(),
    }
}

fn text_of(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .map(|value| value.to_str().unwrap().to_owned())
}

fn tag(value: &str) -> HeaderValue {
    HeaderValue::from_str(value).unwrap()
}

async fn current(api: &HistoryApi, owner: &str) -> String {
    let reply = rest(api, &format!("userId={owner}"), None).await;
    assert_eq!(reply.status, StatusCode::OK);
    reply.etag.unwrap()
}

async fn graphql(api: &HistoryApi, arguments: &str) -> Value {
    let schema: TestSchema =
        Schema::build(NotificationsQuery, NotificationsMutation, EmptySubscription)
            .data(api.clone())
            .finish();
    let document =
        format!("{{ notificationState({arguments}) {{ etag newestCursor unread unchanged }} }}");
    serde_json::to_value(schema.execute(Request::new(document)).await).unwrap()
}

#[tokio::test]
async fn the_state_is_the_tag_the_newest_cursor_and_the_unread_count_with_the_headers() {
    let fixture = seeded();

    let reply = rest(&fixture.api, "userId=owner-a", None).await;

    let body: Value = serde_json::from_str(&reply.body).unwrap();
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.cache_control.as_deref(), Some("private, no-cache"));
    assert_eq!(reply.etag.as_deref(), body["etag"].as_str());
    assert!(body["etag"].as_str().unwrap().starts_with("\"d1."));
    assert!(body["newestCursor"].as_str().unwrap().ends_with(".2"));
    assert_eq!(body["unread"], 2);
}

#[tokio::test]
async fn an_owner_with_nothing_has_the_all_zero_tag_and_no_cursor() {
    let fixture = fixture(READY);

    let reply = rest(&fixture.api, "userId=nobody", None).await;

    let body: Value = serde_json::from_str(&reply.body).unwrap();
    assert_eq!(body["etag"], "\"d1.0.0.0.0.0\"");
    assert_eq!(body["newestCursor"], Value::Null);
    assert_eq!(body["unread"], 0);
}

#[tokio::test]
async fn the_current_tag_answers_304_with_no_body_and_the_headers() {
    let fixture = seeded();
    let etag = current(&fixture.api, OWNER).await;

    let reply = rest(&fixture.api, "userId=owner-a", Some(&tag(&etag))).await;

    assert_eq!(reply.status, StatusCode::NOT_MODIFIED);
    assert_eq!(reply.body, "");
    assert_eq!(reply.etag.as_deref(), Some(etag.as_str()));
    assert_eq!(reply.cache_control.as_deref(), Some("private, no-cache"));
}

#[tokio::test]
async fn a_list_a_weak_tag_and_the_star_are_matched_by_weak_comparison() {
    let fixture = seeded();
    let etag = current(&fixture.api, OWNER).await;

    for header in [
        format!("\"stale\", {etag}"),
        format!("W/{etag}"),
        "*".to_owned(),
    ] {
        let reply = rest(&fixture.api, "userId=owner-a", Some(&tag(&header))).await;
        assert_eq!(reply.status, StatusCode::NOT_MODIFIED, "{header}");
    }
}

#[tokio::test]
async fn a_stale_tag_garbage_an_empty_value_and_the_tag_of_another_owner_answer_200() {
    let fixture = seeded();
    let other = current(&fixture.api, "owner-b").await;
    let stale = {
        let before = current(&fixture.api, OWNER).await;
        fixture.repository.seed(made(OWNER, 3, 4));
        before
    };

    for header in [stale.as_str(), "garbage", "", other.as_str()] {
        let reply = rest(&fixture.api, "userId=owner-a", Some(&tag(header))).await;
        assert_eq!(reply.status, StatusCode::OK, "{header}");
        assert_ne!(reply.body, "", "{header}");
    }
}

async fn rest_lines(api: &HistoryApi, lines: &[HeaderValue]) -> StatusCode {
    let mut request = HttpRequest::builder().uri("/notifications/state?userId=owner-a");
    for line in lines {
        request = request.header("if-none-match", line);
    }
    app(api.clone())
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap()
        .status()
}

#[tokio::test]
async fn a_list_of_tags_sent_as_several_header_lines_is_read_as_one_list() {
    let fixture = seeded();
    let etag = current(&fixture.api, OWNER).await;

    let current_last = rest_lines(&fixture.api, &[tag("\"x\""), tag(&etag)]).await;
    let current_first = rest_lines(&fixture.api, &[tag(&etag), tag("\"x\"")]).await;
    let neither = rest_lines(&fixture.api, &[tag("\"x\""), tag("\"y\"")]).await;

    assert_eq!(current_last, StatusCode::NOT_MODIFIED);
    assert_eq!(current_first, StatusCode::NOT_MODIFIED);
    assert_eq!(neither, StatusCode::OK);
}

#[tokio::test]
async fn a_header_line_that_is_not_text_makes_the_whole_header_no_match() {
    let fixture = seeded();
    let etag = current(&fixture.api, OWNER).await;
    let binary = HeaderValue::from_bytes(&[0xff, 0xfe]).unwrap();

    let after = rest_lines(&fixture.api, &[tag(&etag), binary.clone()]).await;
    let before = rest_lines(&fixture.api, &[binary, tag(&etag)]).await;

    assert_eq!(after, StatusCode::OK);
    assert_eq!(before, StatusCode::OK);
}

#[tokio::test]
async fn a_header_that_is_not_text_is_no_match() {
    let fixture = seeded();
    let binary = HeaderValue::from_bytes(&[0xff, 0xfe]).unwrap();

    let reply = rest(&fixture.api, "userId=owner-a", Some(&binary)).await;

    assert_eq!(reply.status, StatusCode::OK);
}

#[tokio::test]
async fn the_tag_follows_what_a_client_can_see() {
    let fixture = seeded();
    let operations = fixture.api.operations().unwrap().clone();
    let owner = OwnerId::new(OWNER.to_owned()).unwrap();
    let first = current(&fixture.api, OWNER).await;

    fixture.repository.seed(made(OWNER, 3, 3));
    let stored = current(&fixture.api, OWNER).await;
    operations
        .mark_read
        .run(&owner, made(OWNER, 1, 1).id)
        .await
        .unwrap();
    let marked = current(&fixture.api, OWNER).await;
    operations
        .mark_read
        .run(&owner, made(OWNER, 1, 1).id)
        .await
        .unwrap();
    let repeated = current(&fixture.api, OWNER).await;
    operations
        .delete
        .run(&owner, made(OWNER, 2, 2).id)
        .await
        .unwrap();
    let deleted = current(&fixture.api, OWNER).await;
    operations.mark_all_read.run(&owner).await.unwrap();
    let all = current(&fixture.api, OWNER).await;
    operations.mark_all_read.run(&owner).await.unwrap();
    let empty = current(&fixture.api, OWNER).await;

    assert_ne!(first, stored);
    assert_ne!(stored, marked);
    assert_eq!(marked, repeated);
    assert_ne!(repeated, deleted);
    assert_ne!(deleted, all);
    assert_eq!(all, empty);
}

#[tokio::test]
async fn the_two_transports_answer_alike_for_every_value_of_if_none_match() {
    let fixture = seeded();
    let etag = current(&fixture.api, OWNER).await;
    let body: Value =
        serde_json::from_str(&rest(&fixture.api, "userId=owner-a", None).await.body).unwrap();

    let absent = graphql(&fixture.api, "userId: \"owner-a\"").await;
    let same = graphql(
        &fixture.api,
        &format!("userId: \"owner-a\", ifNoneMatch: {}", Value::String(etag)),
    )
    .await;
    let other = graphql(
        &fixture.api,
        "userId: \"owner-a\", ifNoneMatch: \"\\\"stale\\\"\"",
    )
    .await;

    for (answer, unchanged) in [(&absent, false), (&same, true), (&other, false)] {
        let state = &answer["data"]["notificationState"];
        assert_eq!(state["etag"], body["etag"]);
        assert_eq!(state["newestCursor"], body["newestCursor"]);
        assert_eq!(state["unread"], body["unread"]);
        assert_eq!(state["unchanged"], unchanged);
    }
}

#[tokio::test]
async fn a_user_who_is_missing_or_malformed_is_the_422_problem_on_both_transports() {
    let fixture = seeded();

    let missing = rest(&fixture.api, "", None).await;
    let malformed = rest(&fixture.api, "userId=a%20b", None).await;
    let in_graphql = graphql(&fixture.api, "userId: \"a b\"").await;

    for reply in [&missing, &malformed] {
        assert_eq!(reply.status, StatusCode::UNPROCESSABLE_ENTITY);
        let problem: Value = serde_json::from_str(&reply.body).unwrap();
        assert_eq!(problem["violations"][0]["propertyPath"], "userId");
    }
    let error = &in_graphql["errors"][0]["extensions"];
    assert_eq!(error["code"], "VALIDATION_FAILED");
    assert_eq!(error["violations"][0]["propertyPath"], "userId");
}

#[tokio::test]
async fn a_repeated_user_is_the_400_problem() {
    let fixture = seeded();

    let reply = rest(&fixture.api, "userId=a&userId=b", None).await;

    assert_eq!(reply.status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn a_disabled_history_and_a_store_that_is_down_are_the_503_problem_on_both_transports() {
    let fixture = seeded();
    fixture.repository.set_unavailable(true);

    let disabled = disabled();
    let off = rest(&disabled, "userId=owner-a", None).await;
    let down = rest(&fixture.api, "userId=owner-a", None).await;
    let off_graphql = graphql(&disabled, "userId: \"owner-a\"").await;
    let down_graphql = graphql(&fixture.api, "userId: \"owner-a\"").await;

    for reply in [&off, &down] {
        assert_eq!(reply.status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(reply.etag.is_none());
    }
    assert_eq!(off.body, down.body);
    for answer in [&off_graphql, &down_graphql] {
        assert_eq!(
            answer["errors"][0]["extensions"]["code"],
            "SERVICE_UNAVAILABLE"
        );
    }
}

#[tokio::test]
async fn no_log_entry_holds_a_tag() {
    let (recorder, _guard) = LogRecorder::install();
    let fixture = seeded();
    let etag = current(&fixture.api, OWNER).await;

    rest(&fixture.api, "userId=owner-a", Some(&tag(&etag))).await;
    graphql(&fixture.api, "userId: \"owner-a\"").await;
    fixture.repository.set_unavailable(true);
    rest(&fixture.api, "userId=owner-a", Some(&tag(&etag))).await;

    let text = format!("{:?}", recorder.lines());
    assert!(!text.contains("d1."), "{text}");
}
