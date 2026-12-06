use async_graphql::{EmptySubscription, Request, Schema};
use history_domain::{
    HistoryError, Notification, NotificationId, OccurredAt, OwnerId, ParameterValue, Parameters,
    TypeCode,
};
use rstest::rstest;
use serde_json::{Value, json};

use super::{
    NotificationObject, NotificationPageObject, NotificationsMutation, NotificationsQuery,
    failure_to_error,
};
use crate::error::HistoryFailure;
use crate::http::HistoryApi;
use crate::http::dto::{ListParams, NotificationPageResponse, NotificationResponse};
use crate::http::handler::list;
use crate::http::tests::{Fixture, READY, disabled, fixture};

type TestSchema = Schema<NotificationsQuery, NotificationsMutation, EmptySubscription>;

const A: &str = "owner-a";
const B: &str = "owner-b";

fn schema(api: HistoryApi) -> TestSchema {
    Schema::build(NotificationsQuery, NotificationsMutation, EmptySubscription)
        .data(api)
        .finish()
}

/// The whole GraphQL response of `document` as JSON.
async fn run(schema: &TestSchema, document: &str) -> Value {
    serde_json::to_value(schema.execute(Request::new(document)).await).unwrap()
}

fn id(number: u128) -> NotificationId {
    NotificationId::parse(&format!("00000000-0000-4000-8000-{number:012}")).unwrap()
}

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

fn seeded(count: u128) -> (Fixture, TestSchema) {
    let fixture = fixture(READY);
    for number in 1..=count {
        fixture.repository.seed(notification(A, number));
    }
    let schema = schema(fixture.api.clone());
    (fixture, schema)
}

/// The first error of a response as `(message, code)`.
fn error_of(response: &Value) -> (String, String) {
    let error = &response["errors"][0];
    (
        error["message"].as_str().unwrap().to_owned(),
        error["extensions"]["code"].as_str().unwrap().to_owned(),
    )
}

/// The violations of the first error as `(propertyPath, code)`.
fn violations_of(response: &Value) -> Vec<(String, String)> {
    response["errors"][0]["extensions"]["violations"]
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

#[tokio::test]
async fn a_page_holds_the_notifications_newest_first_with_every_field_and_the_cursor() {
    let fixture = fixture(READY);
    let mut rich = notification(A, 2);
    rich.read = true;
    rich.parameters = Parameters::new(
        [
            (
                "orderNumber".to_owned(),
                ParameterValue::number("1043".to_owned()).unwrap(),
            ),
            ("paid".to_owned(), ParameterValue::flag(true)),
            (
                "note".to_owned(),
                ParameterValue::text("hello".to_owned()).unwrap(),
            ),
        ]
        .into_iter()
        .collect(),
    )
    .unwrap();
    fixture.repository.seed(notification(A, 1));
    fixture.repository.seed(rich);
    fixture.repository.seed(notification(A, 3));
    fixture.repository.seed(notification(B, 4));
    let schema = schema(fixture.api);

    let response = run(
        &schema,
        r#"{ notifications(userId: "owner-a", limit: 2) { items { id type occurredAt read parameters } nextCursor } }"#,
    )
    .await;

    assert_eq!(
        response,
        json!({"data": {"notifications": {
            "items": [
                {
                    "id": "00000000-0000-4000-8000-000000000003",
                    "type": "order.paid",
                    "occurredAt": "2026-12-01T10:00:00Z",
                    "read": false,
                    "parameters": {}
                },
                {
                    "id": "00000000-0000-4000-8000-000000000002",
                    "type": "order.paid",
                    "occurredAt": "2026-12-01T10:00:00Z",
                    "read": true,
                    "parameters": {"note": "hello", "orderNumber": 1043, "paid": true}
                }
            ],
            "nextCursor": "3678452121600001"
        }}})
    );
}

#[tokio::test]
async fn the_next_page_follows_the_cursor_and_the_last_page_has_none() {
    let (_fixture, schema) = seeded(5);

    let first = run(
        &schema,
        r#"{ notifications(userId: "owner-a", limit: 3) { items { id } nextCursor } }"#,
    )
    .await;
    let cursor = first["data"]["notifications"]["nextCursor"]
        .as_str()
        .unwrap();
    let second = run(
        &schema,
        &format!(
            r#"{{ notifications(userId: "owner-a", limit: 3, cursor: "{cursor}") {{ items {{ id }} nextCursor }} }}"#
        ),
    )
    .await;

    assert_eq!(
        first["data"]["notifications"]["items"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    assert_eq!(cursor, "3678452121600002");
    assert_eq!(
        second["data"]["notifications"]["items"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(second["data"]["notifications"]["nextCursor"], Value::Null);
}

#[tokio::test]
async fn the_page_has_30_notifications_without_a_limit() {
    let (_fixture, schema) = seeded(31);

    let response = run(
        &schema,
        r#"{ notifications(userId: "owner-a") { items { id } } }"#,
    )
    .await;

    assert_eq!(
        response["data"]["notifications"]["items"]
            .as_array()
            .unwrap()
            .len(),
        30
    );
}

#[tokio::test]
async fn the_unread_count_is_the_exact_count_of_the_owner() {
    let (fixture, schema) = seeded(3);
    fixture.repository.seed(notification(B, 9));

    let a = run(&schema, r#"{ unreadNotificationCount(userId: "owner-a") }"#).await;
    let nobody = run(&schema, r#"{ unreadNotificationCount(userId: "nobody") }"#).await;

    assert_eq!(a, json!({"data": {"unreadNotificationCount": 3}}));
    assert_eq!(nobody, json!({"data": {"unreadNotificationCount": 0}}));
}

#[tokio::test]
async fn the_page_equals_the_answer_of_the_rest_operation_for_the_same_history() {
    let (fixture, schema) = seeded(4);
    let rest = list(
        &fixture.api,
        ListParams::list(Some(A.to_owned()), None, Some("3".to_owned())),
    )
    .await
    .unwrap();
    let rest = serde_json::to_value(NotificationPageResponse::from(rest)).unwrap();

    let graphql = run(
        &schema,
        r#"{ notifications(userId: "owner-a", limit: 3) { items { id type occurredAt read parameters syncCursor } nextCursor resumeCursor retentionGap } }"#,
    )
    .await;

    assert_eq!(graphql["data"]["notifications"], rest);
}

#[tokio::test]
async fn marking_one_read_returns_true_changes_the_count_and_may_be_repeated() {
    let (fixture, schema) = seeded(2);
    let mark = format!(
        r#"mutation {{ markNotificationRead(userId: "owner-a", id: "{}") }}"#,
        id(1)
    );

    let first = run(&schema, &mark).await;
    let again = run(&schema, &mark).await;
    let count = run(&schema, r#"{ unreadNotificationCount(userId: "owner-a") }"#).await;

    assert_eq!(first, json!({"data": {"markNotificationRead": true}}));
    assert_eq!(again, first);
    assert_eq!(count["data"]["unreadNotificationCount"], 1);
    assert_eq!(
        fixture.publisher.published(),
        vec![(A.to_owned(), 1), (A.to_owned(), 1)]
    );
}

#[tokio::test]
async fn marking_all_read_reads_the_notifications_of_the_owner_only() {
    let (fixture, schema) = seeded(2);
    fixture.repository.seed(notification(B, 9));

    let response = run(
        &schema,
        r#"mutation { markAllNotificationsRead(userId: "owner-a") }"#,
    )
    .await;
    let a = run(&schema, r#"{ unreadNotificationCount(userId: "owner-a") }"#).await;
    let b = run(&schema, r#"{ unreadNotificationCount(userId: "owner-b") }"#).await;

    assert_eq!(
        response,
        json!({"data": {"markAllNotificationsRead": true}})
    );
    assert_eq!(a["data"]["unreadNotificationCount"], 0);
    assert_eq!(b["data"]["unreadNotificationCount"], 1);
    assert_eq!(fixture.publisher.published(), vec![(A.to_owned(), 0)]);
}

#[tokio::test]
async fn deleting_one_removes_it_and_a_second_delete_is_not_found() {
    let (fixture, schema) = seeded(2);
    let delete = format!(
        r#"mutation {{ deleteNotification(userId: "owner-a", id: "{}") }}"#,
        id(1)
    );

    let first = run(&schema, &delete).await;
    let second = run(&schema, &delete).await;
    let list = run(
        &schema,
        r#"{ notifications(userId: "owner-a") { items { id } } }"#,
    )
    .await;

    assert_eq!(first, json!({"data": {"deleteNotification": true}}));
    assert_eq!(error_of(&second).1, "NOT_FOUND");
    assert_eq!(
        list["data"]["notifications"]["items"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(fixture.publisher.published(), vec![(A.to_owned(), 1)]);
}

#[rstest]
#[case("markNotificationRead")]
#[case("deleteNotification")]
#[tokio::test]
async fn a_foreign_a_deleted_and_an_unknown_notification_are_one_not_found_with_one_message(
    #[case] field: &str,
) {
    let (fixture, schema) = seeded(2);
    let mutation = |owner: &str, number: u128| {
        format!(
            r#"mutation {{ {field}(userId: "{owner}", id: "{}") }}"#,
            id(number)
        )
    };
    drop(
        run(
            &schema,
            &mutation(A, 2).replace(field, "deleteNotification"),
        )
        .await,
    );

    let foreign = run(&schema, &mutation(B, 1)).await;
    let deleted = run(&schema, &mutation(A, 2)).await;
    let unknown = run(&schema, &mutation(B, 77)).await;

    assert_eq!(
        error_of(&foreign),
        (
            "The notification was not found.".to_owned(),
            "NOT_FOUND".to_owned()
        )
    );
    assert_eq!(error_of(&deleted), error_of(&foreign));
    assert_eq!(error_of(&unknown), error_of(&foreign));
    assert_eq!(foreign["data"], Value::Null);
    let count = run(&schema, r#"{ unreadNotificationCount(userId: "owner-a") }"#).await;
    assert_eq!(count["data"]["unreadNotificationCount"], 1);
    assert_eq!(
        fixture.publisher.published().len(),
        1,
        "only the first delete told the streams"
    );
}

#[rstest]
#[case::empty_user(
    r#"{ notifications(userId: "") { items { id } } }"#,
    "userId",
    "length"
)]
#[case::pattern_user(
    r#"{ notifications(userId: "a b") { items { id } } }"#,
    "userId",
    "pattern"
)]
#[case::cursor(
    r#"{ notifications(userId: "u", cursor: "x") { items { id } } }"#,
    "cursor",
    "format"
)]
#[case::cursor_two_to_the_53(
    r#"{ notifications(userId: "u", cursor: "9007199254740992") { items { id } } }"#,
    "cursor",
    "format"
)]
#[case::limit_zero(
    r#"{ notifications(userId: "u", limit: 0) { items { id } } }"#,
    "limit",
    "range"
)]
#[case::limit_above(
    r#"{ notifications(userId: "u", limit: 101) { items { id } } }"#,
    "limit",
    "range"
)]
#[case::limit_negative(
    r#"{ notifications(userId: "u", limit: -3) { items { id } } }"#,
    "limit",
    "range"
)]
#[case::count_user(r#"{ unreadNotificationCount(userId: "a/b") }"#, "userId", "pattern")]
#[case::read_user(
    r#"mutation { markNotificationRead(userId: "", id: "x") }"#,
    "userId",
    "length"
)]
#[case::read_id(
    r#"mutation { markNotificationRead(userId: "u", id: "nope") }"#,
    "id",
    "format"
)]
#[case::all_user(
    r#"mutation { markAllNotificationsRead(userId: "a b") }"#,
    "userId",
    "pattern"
)]
#[case::delete_id(
    r#"mutation { deleteNotification(userId: "u", id: "0000") }"#,
    "id",
    "format"
)]
#[tokio::test]
async fn a_faulty_input_is_validation_failed_with_the_violation_of_the_rest_problem(
    #[case] document: &str,
    #[case] property: &str,
    #[case] code: &str,
) {
    let schema = schema(fixture(READY).api);

    let response = run(&schema, document).await;

    assert_eq!(error_of(&response).1, "VALIDATION_FAILED");
    assert_eq!(
        violations_of(&response),
        vec![(property.to_owned(), code.to_owned())]
    );
    assert!(!response.to_string().contains("nope"), "{response}");
}

#[tokio::test]
async fn the_largest_cursor_is_two_to_the_53_minus_one() {
    let schema = schema(fixture(READY).api);

    let largest = run(
        &schema,
        r#"{ notifications(userId: "u", cursor: "9007199254740991") { items { id } } }"#,
    )
    .await;

    assert_eq!(largest["errors"], Value::Null, "{largest}");
    assert_eq!(largest["data"]["notifications"]["items"], json!([]));
}

#[tokio::test]
async fn a_disabled_history_is_service_unavailable_for_every_field() {
    let schema = schema(disabled());
    let id = id(1);

    let documents = [
        r#"{ notifications(userId: "u") { items { id } } }"#.to_owned(),
        r#"{ unreadNotificationCount(userId: "u") }"#.to_owned(),
        format!(r#"mutation {{ markNotificationRead(userId: "u", id: "{id}") }}"#),
        r#"mutation { markAllNotificationsRead(userId: "u") }"#.to_owned(),
        format!(r#"mutation {{ deleteNotification(userId: "u", id: "{id}") }}"#),
    ];

    for document in documents {
        let response = run(&schema, &document).await;
        assert_eq!(
            error_of(&response),
            (
                "The notification history is unavailable.".to_owned(),
                "SERVICE_UNAVAILABLE".to_owned()
            ),
            "{document}"
        );
    }
}

#[tokio::test]
async fn an_unavailable_store_is_service_unavailable() {
    let (fixture, schema) = seeded(1);
    fixture.repository.set_unavailable(true);

    let response = run(&schema, r#"{ unreadNotificationCount(userId: "owner-a") }"#).await;

    assert_eq!(error_of(&response).1, "SERVICE_UNAVAILABLE");
}

#[tokio::test]
async fn a_schema_without_the_state_is_an_internal_error_without_detail() {
    let schema: TestSchema =
        Schema::build(NotificationsQuery, NotificationsMutation, EmptySubscription).finish();

    let query = run(&schema, r#"{ unreadNotificationCount(userId: "u") }"#).await;
    let mutation = run(
        &schema,
        r#"mutation { markAllNotificationsRead(userId: "u") }"#,
    )
    .await;

    let state = run(&schema, r#"{ notificationState(userId: "u") { etag } }"#).await;

    for response in [query, mutation, state] {
        assert_eq!(
            error_of(&response),
            (
                "Internal server error".to_owned(),
                "INTERNAL_SERVER_ERROR".to_owned()
            )
        );
    }
}

#[rstest]
#[case(HistoryError::NotFound, "The notification was not found.", "NOT_FOUND")]
#[case(
    HistoryError::CursorUnknown,
    "The cursor does not belong to this user or is no longer valid; list the notifications from scratch.",
    "CURSOR_UNKNOWN"
)]
#[case(
    HistoryError::Unavailable,
    "The notification history is unavailable.",
    "SERVICE_UNAVAILABLE"
)]
fn a_failure_is_the_fixed_text_with_its_code(
    #[case] error: HistoryError,
    #[case] message: &str,
    #[case] code: &str,
) {
    let converted = failure_to_error(HistoryFailure(error));

    assert_eq!(converted.message, message);
    let extensions = converted.extensions.unwrap();
    assert_eq!(
        extensions.get("code"),
        Some(&async_graphql::Value::from(code))
    );
}

#[test]
fn the_objects_are_built_from_the_rest_responses() {
    let response = NotificationResponse {
        id: "0b0a5d5e-2d34-4a53-8e1d-6f5f6f1c8a10".to_owned(),
        type_code: "order.paid".to_owned(),
        occurred_at: "2026-12-01T10:00:00Z".to_owned(),
        read: true,
        parameters: serde_json::Map::from_iter([("n".to_owned(), json!(1))]),
        sync_cursor: Some("n1.00000000000000ff.5".to_owned()),
    };

    let object = NotificationObject::from(response.clone());
    let page = NotificationPageObject::from(NotificationPageResponse {
        items: vec![response],
        next_cursor: Some("9".to_owned()),
        resume_cursor: Some("n1.00000000000000ff.5".to_owned()),
        retention_gap: true,
    });

    assert_eq!(object.id.0, "0b0a5d5e-2d34-4a53-8e1d-6f5f6f1c8a10");
    assert_eq!(object.type_code, "order.paid");
    assert_eq!(object.occurred_at, "2026-12-01T10:00:00Z");
    assert!(object.read);
    assert_eq!(object.parameters.0.get("n"), Some(&json!(1)));
    assert_eq!(object.sync_cursor.as_deref(), Some("n1.00000000000000ff.5"));
    assert_eq!(page.items, vec![object]);
    assert_eq!(page.next_cursor.as_deref(), Some("9"));
    assert_eq!(page.resume_cursor.as_deref(), Some("n1.00000000000000ff.5"));
    assert!(page.retention_gap);
}

/// A root that holds the query root as the type of one of its fields, so that the query root is
/// resolved as an output type and not only as the root of a schema.
struct Holder;

#[async_graphql::Object]
impl Holder {
    async fn history(&self) -> NotificationsQuery {
        NotificationsQuery
    }
}

#[tokio::test]
async fn the_query_root_resolves_as_the_type_of_a_field() {
    let fixture = fixture(READY);
    for number in 1..=2 {
        fixture.repository.seed(notification(A, number));
    }
    let schema = Schema::build(Holder, async_graphql::EmptyMutation, EmptySubscription)
        .data(fixture.api.clone())
        .finish();

    let answer = serde_json::to_value(
        schema
            .execute(Request::new(
                r#"{ history { unreadNotificationCount(userId: "owner-a") } }"#,
            ))
            .await,
    )
    .unwrap();

    assert_eq!(
        answer,
        json!({"data": {"history": {"unreadNotificationCount": 2}}})
    );
}

#[test]
fn a_registry_without_the_query_fields_gets_no_argument() {
    let mut registry = async_graphql::registry::Registry::default();

    super::declare_arguments(&mut registry);

    assert!(registry.types.is_empty());
}
