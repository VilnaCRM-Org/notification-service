use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use history_domain::{
    HistoryState, HistoryStatus, Notification, NotificationId, OccurredAt, OwnerId, Parameters,
    TypeCode,
};
use http_body_util::BodyExt as _;
use rstest::rstest;
use serde_json::{Value, json};
use tower::ServiceExt as _;

use crate::http::tests::{READY, app, disabled, fixture};

const A: &str = "owner-a";
const B: &str = "owner-b";

/// What a route answered: the status, the content type and the body as text.
struct Reply {
    status: StatusCode,
    content_type: Option<String>,
    body: String,
}

impl Reply {
    fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap()
    }

    /// The violations of a 422 problem as `(propertyPath, code)`.
    fn violations(&self) -> Vec<(String, String)> {
        self.json()["violations"]
            .as_array()
            .unwrap()
            .iter()
            .map(|violation| {
                (
                    violation["propertyPath"].as_str().unwrap().to_owned(),
                    violation["code"].as_str().unwrap().to_owned(),
                )
            })
            .collect()
    }
}

async fn call(app: &Router, method: Method, uri: &str) -> Reply {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let (parts, body) = response.into_parts();
    let bytes = body.collect().await.unwrap().to_bytes();
    Reply {
        status: parts.status,
        content_type: parts
            .headers
            .get(header::CONTENT_TYPE)
            .map(|value| value.to_str().unwrap().to_owned()),
        body: String::from_utf8(bytes.to_vec()).unwrap(),
    }
}

async fn get(app: &Router, uri: &str) -> Reply {
    call(app, Method::GET, uri).await
}

/// The id of notification `number`.
fn id(number: u128) -> NotificationId {
    NotificationId::parse(&format!("00000000-0000-4000-8000-{number:012}")).unwrap()
}

/// An unread notification of `owner` that occurred at 2026-12-01T10:00:00Z.
fn notification(owner: &str, number: u128) -> Notification {
    Notification {
        id: id(number),
        owner: OwnerId::new(owner.to_owned()).unwrap(),
        type_code: TypeCode::new("order.paid".to_owned()).unwrap(),
        occurred_at: OccurredAt::parse("2026-12-01T10:00:00Z".to_owned()).unwrap(),
        parameters: Parameters::default(),
        read: false,
        event_id: None,
        project_id: None,
    }
}

/// The ids of the items of a list answer, as the last group of their UUID.
fn item_numbers(reply: &Reply) -> Vec<u128> {
    reply.json()["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| {
            let text = item["id"].as_str().unwrap();
            text.rsplit('-').next().unwrap().parse().unwrap()
        })
        .collect()
}

fn path_of(number: u128) -> String {
    id(number).to_string()
}

#[tokio::test]
async fn the_list_holds_the_notifications_of_the_owner_newest_first_in_the_wire_shape() {
    let fixture = fixture(READY);
    fixture.repository.seed(notification(A, 1));
    fixture.repository.seed(notification(B, 2));
    let mut paid = notification(A, 3);
    paid.read = true;
    paid.parameters = Parameters::new(
        [
            (
                "orderNumber".to_owned(),
                history_domain::ParameterValue::number("1043".to_owned()).unwrap(),
            ),
            (
                "paid".to_owned(),
                history_domain::ParameterValue::flag(true),
            ),
            (
                "note".to_owned(),
                history_domain::ParameterValue::text("hello".to_owned()).unwrap(),
            ),
            (
                "ratio".to_owned(),
                history_domain::ParameterValue::number("0.5".to_owned()).unwrap(),
            ),
            (
                "huge".to_owned(),
                history_domain::ParameterValue::number("1e999".to_owned()).unwrap(),
            ),
        ]
        .into_iter()
        .collect(),
    )
    .unwrap();
    paid.event_id = Some(7);
    fixture.repository.seed(paid);
    let app = app(fixture.api);

    let reply = get(&app, "/notifications?userId=owner-a").await;

    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.content_type.as_deref(), Some("application/json"));
    assert_eq!(
        reply.json(),
        json!({
            "items": [
                {
                    "id": path_of(3),
                    "type": "order.paid",
                    "occurredAt": "2026-12-01T10:00:00Z",
                    "read": true,
                    "parameters": {
                        "huge": "1e999",
                        "note": "hello",
                        "orderNumber": 1043,
                        "paid": true,
                        "ratio": 0.5
                    },
                    "syncCursor": "n1.fa4e000000000001.7"
                },
                {
                    "id": path_of(1),
                    "type": "order.paid",
                    "occurredAt": "2026-12-01T10:00:00Z",
                    "read": false,
                    "parameters": {},
                    "syncCursor": null
                }
            ],
            "nextCursor": null,
            "resumeCursor": "n1.fa4e000000000001.7",
            "retentionGap": false
        })
    );
}

#[tokio::test]
async fn an_empty_history_is_an_empty_page() {
    let app = app(fixture(READY).api);

    let reply = get(&app, "/notifications?userId=nobody").await;

    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(
        reply.json(),
        json!({"items": [], "nextCursor": null, "resumeCursor": null, "retentionGap": false})
    );
}

#[tokio::test]
async fn three_pages_of_100_hold_the_250_notifications_of_the_owner_once_newest_first() {
    let fixture = fixture(READY);
    for number in 1..=250 {
        fixture.repository.seed(notification(A, number));
    }
    fixture.repository.seed(notification(B, 999));
    let app = app(fixture.api);

    let first = get(&app, "/notifications?userId=owner-a&limit=100").await;
    let cursor_1 = first.json()["nextCursor"].as_str().unwrap().to_owned();
    let second = get(
        &app,
        &format!("/notifications?userId=owner-a&limit=100&cursor={cursor_1}"),
    )
    .await;
    let cursor_2 = second.json()["nextCursor"].as_str().unwrap().to_owned();
    let third = get(
        &app,
        &format!("/notifications?userId=owner-a&limit=100&cursor={cursor_2}"),
    )
    .await;

    let seen: Vec<u128> = [&first, &second, &third]
        .into_iter()
        .flat_map(item_numbers)
        .collect();
    assert_eq!(seen, (1..=250).rev().collect::<Vec<u128>>());
    assert_eq!(item_numbers(&first).len(), 100);
    assert_eq!(item_numbers(&second).len(), 100);
    assert_eq!(item_numbers(&third).len(), 50);
    assert_eq!(cursor_1, "3678452121600150");
    assert_eq!(cursor_2, "3678452121600050");
    assert_eq!(third.json()["nextCursor"], Value::Null);
}

#[tokio::test]
async fn the_page_has_30_notifications_without_a_limit() {
    let fixture = fixture(READY);
    for number in 1..=31 {
        fixture.repository.seed(notification(A, number));
    }
    let app = app(fixture.api);

    let reply = get(&app, "/notifications?userId=owner-a").await;

    assert_eq!(item_numbers(&reply).len(), 30);
    assert_eq!(reply.json()["nextCursor"], "3678452121600001");
}

#[rstest]
#[case("limit=1", 1)]
#[case("limit=100", 100)]
#[tokio::test]
async fn the_limit_accepts_both_of_its_bounds(#[case] query: &str, #[case] expected: usize) {
    let fixture = fixture(READY);
    for number in 1..=101 {
        fixture.repository.seed(notification(A, number));
    }
    let app = app(fixture.api);

    let reply = get(&app, &format!("/notifications?userId=owner-a&{query}")).await;

    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(item_numbers(&reply).len(), expected);
}

#[rstest]
#[case::missing_user("", "userId", "required")]
#[case::empty_user("userId=", "userId", "length")]
#[case::user_pattern("userId=bad%20user%21", "userId", "pattern")]
#[case::cursor_letters("userId=u&cursor=12a", "cursor", "format")]
#[case::cursor_sign("userId=u&cursor=-1", "cursor", "format")]
#[case::cursor_empty("userId=u&cursor=", "cursor", "format")]
#[case::cursor_too_big("userId=u&cursor=9223372036854775808", "cursor", "format")]
#[case::cursor_two_to_the_53("userId=u&cursor=9007199254740992", "cursor", "format")]
#[case::limit_zero("userId=u&limit=0", "limit", "range")]
#[case::limit_above("userId=u&limit=101", "limit", "range")]
#[case::limit_text("userId=u&limit=many", "limit", "range")]
#[case::limit_negative("userId=u&limit=-5", "limit", "range")]
#[case::limit_empty("userId=u&limit=", "limit", "range")]
#[case::user_before_cursor("userId=%21&cursor=x&limit=0", "userId", "pattern")]
#[case::cursor_before_limit("userId=u&cursor=x&limit=0", "cursor", "format")]
#[tokio::test]
async fn a_faulty_list_parameter_is_one_422_violation_on_its_name_in_a_fixed_order(
    #[case] query: &str,
    #[case] property: &str,
    #[case] code: &str,
) {
    let app = app(fixture(READY).api);

    let reply = get(&app, &format!("/notifications?{query}")).await;

    assert_eq!(reply.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        reply.content_type.as_deref(),
        Some("application/problem+json")
    );
    assert_eq!(
        reply.violations(),
        vec![(property.to_owned(), code.to_owned())]
    );
    assert_eq!(reply.json()["type"], "/problems/validation-failed");
}

#[tokio::test]
async fn the_largest_cursor_is_two_to_the_53_minus_one() {
    let app = app(fixture(READY).api);

    let largest = get(&app, "/notifications?userId=u&cursor=9007199254740991").await;
    let above = get(&app, "/notifications?userId=u&cursor=9007199254740992").await;

    assert_eq!(largest.status, StatusCode::OK);
    assert_eq!(above.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        above.violations(),
        vec![("cursor".to_owned(), "format".to_owned())]
    );
}

#[tokio::test]
async fn a_violation_never_echoes_a_value_of_the_request() {
    let app = app(fixture(READY).api);

    let user = get(&app, "/notifications?userId=secret%20owner%21").await;
    let cursor = get(&app, "/notifications?userId=u&cursor=secret-cursor").await;
    let limit = get(&app, "/notifications?userId=u&limit=secret-limit").await;
    let id = call(&app, Method::PUT, "/notifications/secret-id/read?userId=u").await;

    for reply in [user, cursor, limit, id] {
        assert!(!reply.body.contains("secret"), "{}", reply.body);
    }
}

#[tokio::test]
async fn a_repeated_parameter_is_the_400_problem_of_the_query_string() {
    let app = app(fixture(READY).api);

    let reply = get(&app, "/notifications?userId=a&userId=b").await;

    assert_eq!(reply.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        reply.json()["detail"],
        "Failed to deserialize query string: duplicate field `userId`"
    );
}

#[tokio::test]
async fn a_user_id_of_129_characters_is_refused() {
    let app = app(fixture(READY).api);
    let too_long = "u".repeat(129);

    let reply = get(&app, &format!("/notifications?userId={too_long}")).await;

    assert_eq!(reply.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        reply.violations(),
        vec![("userId".to_owned(), "length".to_owned())]
    );
}

#[tokio::test]
async fn a_user_id_of_128_characters_is_accepted() {
    let app = app(fixture(READY).api);
    let longest = "u".repeat(128);

    let reply = get(&app, &format!("/notifications?userId={longest}")).await;

    assert_eq!(reply.status, StatusCode::OK);
}

#[tokio::test]
async fn the_unread_count_is_the_exact_count_of_the_owner() {
    let fixture = fixture(READY);
    fixture.repository.seed(notification(A, 1));
    fixture.repository.seed(notification(A, 2));
    let mut read = notification(A, 3);
    read.read = true;
    fixture.repository.seed(read);
    fixture.repository.seed(notification(B, 4));
    let app = app(fixture.api);

    let a = get(&app, "/notifications/unread-count?userId=owner-a").await;
    let nobody = get(&app, "/notifications/unread-count?userId=nobody").await;

    assert_eq!(a.status, StatusCode::OK);
    assert_eq!(a.json(), json!({"unread": 2}));
    assert_eq!(nobody.json(), json!({"unread": 0}));
}

#[rstest]
#[case::missing("", "required")]
#[case::empty("userId=", "length")]
#[case::pattern("userId=a%2Fb", "pattern")]
#[tokio::test]
async fn the_routes_of_the_owner_only_check_the_user_id(#[case] query: &str, #[case] code: &str) {
    let app = app(fixture(READY).api);

    let count = get(&app, &format!("/notifications/unread-count?{query}")).await;
    let all = call(
        &app,
        Method::POST,
        &format!("/notifications/mark-all-read?{query}"),
    )
    .await;

    for reply in [count, all] {
        assert_eq!(reply.status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(
            reply.violations(),
            vec![("userId".to_owned(), code.to_owned())]
        );
    }
}

#[tokio::test]
async fn marking_one_read_changes_the_count_tells_the_streams_and_may_be_repeated() {
    let fixture = fixture(READY);
    fixture.repository.seed(notification(A, 1));
    fixture.repository.seed(notification(A, 2));
    let app = app(fixture.api);
    let uri = format!("/notifications/{}/read?userId=owner-a", path_of(1));

    let first = call(&app, Method::PUT, &uri).await;
    let again = call(&app, Method::PUT, &uri).await;
    let count = get(&app, "/notifications/unread-count?userId=owner-a").await;

    assert_eq!(first.status, StatusCode::NO_CONTENT);
    assert_eq!(first.body, "");
    assert_eq!(again.status, StatusCode::NO_CONTENT);
    assert_eq!(count.json(), json!({"unread": 1}));
    assert_eq!(
        fixture.publisher.published(),
        vec![(A.to_owned(), 1), (A.to_owned(), 1)]
    );
}

#[tokio::test]
async fn marking_all_read_reads_every_notification_of_the_owner_only() {
    let fixture = fixture(READY);
    fixture.repository.seed(notification(A, 1));
    fixture.repository.seed(notification(A, 2));
    fixture.repository.seed(notification(B, 3));
    let app = app(fixture.api);

    let reply = call(
        &app,
        Method::POST,
        "/notifications/mark-all-read?userId=owner-a",
    )
    .await;
    let a = get(&app, "/notifications/unread-count?userId=owner-a").await;
    let b = get(&app, "/notifications/unread-count?userId=owner-b").await;

    assert_eq!(reply.status, StatusCode::NO_CONTENT);
    assert_eq!(a.json(), json!({"unread": 0}));
    assert_eq!(b.json(), json!({"unread": 1}));
    assert_eq!(fixture.publisher.published(), vec![(A.to_owned(), 0)]);
}

#[tokio::test]
async fn deleting_one_removes_it_from_the_list_and_the_count_and_a_second_delete_is_404() {
    let fixture = fixture(READY);
    fixture.repository.seed(notification(A, 1));
    fixture.repository.seed(notification(A, 2));
    let app = app(fixture.api);
    let uri = format!("/notifications/{}?userId=owner-a", path_of(1));

    let first = call(&app, Method::DELETE, &uri).await;
    let second = call(&app, Method::DELETE, &uri).await;
    let list = get(&app, "/notifications?userId=owner-a").await;
    let count = get(&app, "/notifications/unread-count?userId=owner-a").await;

    assert_eq!(first.status, StatusCode::NO_CONTENT);
    assert_eq!(second.status, StatusCode::NOT_FOUND);
    assert_eq!(item_numbers(&list), vec![2]);
    assert_eq!(count.json(), json!({"unread": 1}));
    assert_eq!(fixture.publisher.published(), vec![(A.to_owned(), 1)]);
}

#[rstest]
#[case(Method::PUT, "/notifications/:id/read")]
#[case(Method::DELETE, "/notifications/:id")]
#[tokio::test]
async fn a_foreign_a_deleted_and_an_unknown_notification_give_the_same_404_byte_for_byte(
    #[case] method: Method,
    #[case] template: &str,
) {
    let fixture = fixture(READY);
    fixture.repository.seed(notification(A, 1));
    fixture.repository.seed(notification(A, 2));
    let app = app(fixture.api);
    let uri = |number: u128, owner: &str| {
        format!(
            "{}?userId={owner}",
            template.replace(":id", &path_of(number))
        )
    };
    let deletion = format!("/notifications/{}?userId=owner-a", path_of(2));
    drop(call(&app, Method::DELETE, &deletion).await);

    let foreign = call(&app, method.clone(), &uri(1, B)).await;
    let deleted = call(&app, method.clone(), &uri(2, A)).await;
    let unknown = call(&app, method, &uri(77, B)).await;

    assert_eq!(foreign.status, StatusCode::NOT_FOUND);
    assert_eq!(foreign.body, unknown.body);
    assert_eq!(deleted.body, unknown.body);
    assert_eq!(
        foreign.content_type.as_deref(),
        Some("application/problem+json")
    );
    assert_eq!(foreign.json()["detail"], "The notification was not found.");
    let untouched = get(&app, "/notifications/unread-count?userId=owner-a").await;
    assert_eq!(untouched.json(), json!({"unread": 1}));
}

#[rstest]
#[case(Method::PUT, "/notifications/:id/read")]
#[case(Method::DELETE, "/notifications/:id")]
#[tokio::test]
async fn a_faulty_id_or_user_is_a_422_with_the_user_first(
    #[case] method: Method,
    #[case] template: &str,
) {
    let app = app(fixture(READY).api);
    let at = |id: &str, query: &str| format!("{}{query}", template.replace(":id", id));

    let bad_id = call(&app, method.clone(), &at("not-a-uuid", "?userId=owner-a")).await;
    let simple_id = call(
        &app,
        method.clone(),
        &at("00000000000040008000000000000001", "?userId=owner-a"),
    )
    .await;
    let no_user = call(&app, method.clone(), &at(&path_of(1), "")).await;
    let both = call(&app, method, &at("not-a-uuid", "?userId=%21")).await;

    for reply in [&bad_id, &simple_id] {
        assert_eq!(reply.status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(
            reply.violations(),
            vec![("id".to_owned(), "format".to_owned())]
        );
    }
    assert_eq!(
        no_user.violations(),
        vec![("userId".to_owned(), "required".to_owned())]
    );
    assert_eq!(
        both.violations(),
        vec![("userId".to_owned(), "pattern".to_owned())]
    );
}

#[tokio::test]
async fn a_disabled_history_answers_the_503_problem_to_every_valid_operation() {
    let app = app(disabled());
    let id = path_of(1);

    let replies = [
        get(&app, "/notifications?userId=owner-a").await,
        get(&app, "/notifications/unread-count?userId=owner-a").await,
        call(
            &app,
            Method::PUT,
            &format!("/notifications/{id}/read?userId=owner-a"),
        )
        .await,
        call(
            &app,
            Method::POST,
            "/notifications/mark-all-read?userId=owner-a",
        )
        .await,
        call(
            &app,
            Method::DELETE,
            &format!("/notifications/{id}?userId=owner-a"),
        )
        .await,
    ];

    for reply in replies {
        assert_eq!(reply.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            reply.content_type.as_deref(),
            Some("application/problem+json")
        );
        assert_eq!(
            reply.json()["detail"],
            "The notification history is unavailable."
        );
    }
}

#[tokio::test]
async fn a_disabled_history_still_answers_422_to_an_invalid_input_before_the_503() {
    let app = app(disabled());

    let reply = get(&app, "/notifications").await;

    assert_eq!(reply.status, StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn an_unavailable_store_is_the_503_problem_and_the_status_route_still_answers() {
    let fixture = fixture(HistoryStatus {
        state: HistoryState::Degraded,
        database_reachable: false,
        consumer_running: false,
    });
    fixture.repository.set_unavailable(true);
    let app = app(fixture.api);

    let list = get(&app, "/notifications?userId=owner-a").await;
    let status = get(&app, "/notifications/status").await;

    assert_eq!(list.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(status.status, StatusCode::OK);
}

#[rstest]
#[case(HistoryState::Ready, true, true, "ready")]
#[case(HistoryState::Starting, false, false, "starting")]
#[case(HistoryState::Degraded, true, false, "degraded")]
#[tokio::test]
async fn the_status_route_reports_the_state_the_source_gives(
    #[case] state: HistoryState,
    #[case] database_reachable: bool,
    #[case] consumer_running: bool,
    #[case] label: &str,
) {
    let status = HistoryStatus {
        state,
        database_reachable,
        consumer_running,
    };

    let reply = get(&app(fixture(status).api), "/notifications/status").await;

    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.content_type.as_deref(), Some("application/json"));
    assert_eq!(
        reply.json(),
        json!({"state": label, "databaseReachable": database_reachable, "consumerRunning": consumer_running})
    );
}

#[tokio::test]
async fn the_status_route_answers_while_the_history_is_disabled() {
    let reply = get(&app(disabled()), "/notifications/status").await;

    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(
        reply.json(),
        json!({"state": "degraded", "databaseReachable": false, "consumerRunning": false})
    );
}

#[rstest]
#[case(Method::POST, "/notifications")]
#[case(Method::PUT, "/notifications/mark-all-read?userId=u")]
#[case(Method::GET, "/notifications/mark-all-read?userId=u")]
#[case(Method::DELETE, "/notifications/status")]
#[tokio::test]
async fn a_static_route_is_not_taken_for_a_notification_id(
    #[case] method: Method,
    #[case] uri: &str,
) {
    let app = app(fixture(READY).api);

    let reply = call(&app, method, uri).await;

    assert_eq!(reply.status, StatusCode::METHOD_NOT_ALLOWED);
}

#[tokio::test]
async fn the_list_and_the_catch_up_are_counted_by_mode_and_result() {
    use history_domain::{CatchUpMode, CatchUpResult};
    use test_support::history::HistoryMetricCall;

    let fixture = fixture(READY);
    let mut keyed = notification(A, 1);
    keyed.event_id = Some(3);
    fixture.repository.seed(keyed);
    let metrics = fixture.metrics.clone();
    let app = app(fixture.api);

    get(&app, "/notifications?userId=owner-a").await;
    get(&app, "/notifications?userId=owner-a&after=0").await;
    get(
        &app,
        "/notifications?userId=owner-a&since=2026-12-01T10:00:00Z",
    )
    .await;
    get(
        &app,
        "/notifications?userId=owner-a&after=n1.0123456789abcdef.1",
    )
    .await;

    assert_eq!(
        metrics.calls(),
        [
            HistoryMetricCall::CatchUpRequest(CatchUpMode::List, CatchUpResult::Ok),
            HistoryMetricCall::CatchUpRequest(CatchUpMode::After, CatchUpResult::Ok),
            HistoryMetricCall::CatchUpRequest(CatchUpMode::Since, CatchUpResult::Ok),
            HistoryMetricCall::CatchUpRequest(CatchUpMode::After, CatchUpResult::CursorUnknown),
        ]
    );
}

#[tokio::test]
async fn a_repeated_catch_up_parameter_is_the_400_problem() {
    let app = app(fixture(READY).api);

    for parameter in [
        "after=0",
        "since=2026-12-01T10:00:00Z",
        "types=a",
        "projectId=p",
        "withoutProject=true",
    ] {
        let name = parameter.split('=').next().unwrap();
        let reply = get(
            &app,
            &format!("/notifications?userId=u&{parameter}&{parameter}"),
        )
        .await;
        assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{name}");
    }
}

#[tokio::test]
async fn the_largest_after_key_is_two_to_the_53_minus_one_and_the_refusal_states_it() {
    let app = app(fixture(READY).api);

    let largest = get(
        &app,
        "/notifications?userId=u&after=n1.0123456789abcdef.9007199254740991",
    )
    .await;
    let above = get(
        &app,
        "/notifications?userId=u&after=n1.0123456789abcdef.9007199254740992",
    )
    .await;

    assert_eq!(largest.status, StatusCode::CONFLICT);
    assert_eq!(above.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        above.violations(),
        vec![("after".to_owned(), "format".to_owned())]
    );
    assert_eq!(
        above.json()["violations"][0]["message"],
        "An after cursor must be 0 or n1.<16 hexadecimal digits>.<key>, the key at most 9007199254740991."
    );
}

#[tokio::test]
async fn an_unknown_cursor_is_the_409_problem_and_a_violation_never_echoes_a_catch_up_value() {
    let app = app(fixture(READY).api);

    let unknown = get(&app, "/notifications?userId=u&after=n1.0123456789abcdef.1").await;
    let faulty = get(&app, "/notifications?userId=u&after=secret-after").await;
    let since = get(&app, "/notifications?userId=u&since=secret-since").await;
    let types = get(&app, "/notifications?userId=u&after=0&types=Secret-Type").await;

    assert_eq!(unknown.status, StatusCode::CONFLICT);
    assert_eq!(
        unknown.content_type.as_deref(),
        Some("application/problem+json")
    );
    assert_eq!(unknown.json()["type"], "/problems/cursor-unknown");
    assert!(!unknown.body.contains("0123456789abcdef"));
    for reply in [faulty, since, types] {
        assert_eq!(reply.status, StatusCode::UNPROCESSABLE_ENTITY);
        assert!(
            !reply.body.to_lowercase().contains("secret"),
            "{}",
            reply.body
        );
    }
}

#[rstest]
#[case::cursor_with_after("cursor=5&after=0", "after")]
#[case::cursor_with_since("cursor=5&since=2026-12-01T10:00:00Z", "since")]
#[case::types_alone("types=order.paid", "types")]
#[case::project_alone("projectId=p1", "projectId")]
#[case::flag_alone("withoutProject=true", "withoutProject")]
#[case::project_with_flag("after=0&projectId=p1&withoutProject=true", "withoutProject")]
#[tokio::test]
async fn a_conflict_between_valid_parameters_is_the_409_problem_of_the_validation_body(
    #[case] query: &str,
    #[case] field: &str,
) {
    let app = app(fixture(READY).api);

    let reply = get(&app, &format!("/notifications?userId=u&{query}")).await;

    assert_eq!(reply.status, StatusCode::CONFLICT);
    assert_eq!(
        reply.content_type.as_deref(),
        Some("application/problem+json")
    );
    assert_eq!(reply.json()["type"], "/problems/validation-failed");
    assert_eq!(reply.json()["title"], "Conflict");
    assert_eq!(reply.json()["status"], 409);
    assert_eq!(
        reply.violations(),
        vec![(field.to_owned(), "conflict".to_owned())]
    );
}

#[tokio::test]
async fn a_faulty_parameter_beside_a_conflict_is_still_the_422_problem() {
    let app = app(fixture(READY).api);

    let reply = get(&app, "/notifications?userId=u&cursor=5&after=0&types=Bad").await;

    assert_eq!(reply.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        reply.violations(),
        vec![("types".to_owned(), "pattern".to_owned())]
    );
}
