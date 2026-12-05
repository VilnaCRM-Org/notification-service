use history_domain::{
    HistoryCursor, HistoryError, HistoryState, HistoryStatus, InvalidValue, Notification,
    NotificationId, OccurredAt, OwnerId, ParameterValue, Parameters, TypeCode, UnreadCount,
};
use rstest::rstest;
use serde_json::{Value, json};
use utoipa::openapi::path::ParameterIn;
use utoipa::{IntoParams, PartialSchema as _};

use super::{
    EXAMPLE_ID, HistoryStatusResponse, IdPath, ListParams, ListQuery, NotificationPageResponse,
    NotificationResponse, OwnedId, OwnerParams, UnreadCountResponse, example_notification,
    owned_id, parameters_schema,
};
use crate::error::HistoryFailure;
use crate::owner::NotificationPage;

fn invalid(value: InvalidValue) -> HistoryFailure {
    HistoryFailure(HistoryError::InvalidInput(value))
}

fn params(user: Option<&str>, cursor: Option<&str>, limit: Option<&str>) -> ListParams {
    ListParams {
        user_id: user.map(str::to_owned),
        cursor: cursor.map(str::to_owned),
        limit: limit.map(str::to_owned),
    }
}

fn owner(name: &str) -> OwnerId {
    OwnerId::new(name.to_owned()).unwrap()
}

#[test]
fn a_list_query_without_a_cursor_or_limit_is_the_first_page_of_30() {
    let query = params(Some("u1"), None, None).query().unwrap();

    assert_eq!(
        query,
        ListQuery {
            owner: owner("u1"),
            cursor: None,
            limit: history_domain::PageSize::DEFAULT,
        }
    );
}

#[test]
fn a_list_query_reads_its_cursor_and_limit() {
    let query = params(Some("u1"), Some("151"), Some("100"))
        .query()
        .unwrap();

    assert_eq!(query.cursor, Some(HistoryCursor::new(151).unwrap()));
    assert_eq!(query.limit.get(), 100);
}

#[rstest]
#[case::missing(None, None, None, InvalidValue::OwnerRequired)]
#[case::empty(Some(""), None, None, InvalidValue::OwnerLength)]
#[case::pattern(Some("a b"), None, None, InvalidValue::OwnerPattern)]
#[case::cursor(Some("u"), Some("x"), None, InvalidValue::Cursor)]
#[case::cursor_empty(Some("u"), Some(""), None, InvalidValue::Cursor)]
#[case::limit_zero(Some("u"), None, Some("0"), InvalidValue::PageSize)]
#[case::limit_above(Some("u"), None, Some("101"), InvalidValue::PageSize)]
#[case::limit_text(Some("u"), None, Some("x"), InvalidValue::PageSize)]
#[case::limit_empty(Some("u"), None, Some(""), InvalidValue::PageSize)]
#[case::limit_negative(Some("u"), None, Some("-1"), InvalidValue::PageSize)]
#[case::limit_huge(Some("u"), None, Some("99999999999999999999"), InvalidValue::PageSize)]
#[case::user_first(Some(""), Some("x"), Some("0"), InvalidValue::OwnerLength)]
#[case::cursor_second(Some("u"), Some("x"), Some("0"), InvalidValue::Cursor)]
fn the_first_faulty_parameter_is_the_failure(
    #[case] user: Option<&str>,
    #[case] cursor: Option<&str>,
    #[case] limit: Option<&str>,
    #[case] expected: InvalidValue,
) {
    assert_eq!(params(user, cursor, limit).query(), Err(invalid(expected)));
}

#[rstest]
#[case(None, InvalidValue::OwnerRequired)]
#[case(Some(""), InvalidValue::OwnerLength)]
#[case(Some("a/b"), InvalidValue::OwnerPattern)]
fn the_owner_of_a_request_is_required_and_a_user_id(
    #[case] user: Option<&str>,
    #[case] expected: InvalidValue,
) {
    let outcome = OwnerParams {
        user_id: user.map(str::to_owned),
    }
    .owner();

    assert_eq!(outcome, Err(invalid(expected)));
}

#[test]
fn a_valid_owner_is_read() {
    let outcome = OwnerParams {
        user_id: Some("u1".to_owned()),
    }
    .owner();

    assert_eq!(outcome, Ok(owner("u1")));
}

#[test]
fn an_owned_id_checks_the_owner_before_the_id() {
    let id = "00000000-0000-4000-8000-000000000001";

    assert_eq!(
        owned_id(Some("u1".to_owned()), id),
        Ok(OwnedId {
            owner: owner("u1"),
            id: NotificationId::parse(id).unwrap(),
        })
    );
    assert_eq!(
        owned_id(Some("u1".to_owned()), "nope"),
        Err(invalid(InvalidValue::NotificationId))
    );
    assert_eq!(
        owned_id(None, "nope"),
        Err(invalid(InvalidValue::OwnerRequired))
    );
}

fn parameters() -> Parameters {
    Parameters::new(
        [
            (
                "a".to_owned(),
                ParameterValue::text("x".to_owned()).unwrap(),
            ),
            (
                "b".to_owned(),
                ParameterValue::number("7".to_owned()).unwrap(),
            ),
            (
                "c".to_owned(),
                ParameterValue::number("-1.5e2".to_owned()).unwrap(),
            ),
            (
                "d".to_owned(),
                ParameterValue::number("1e999".to_owned()).unwrap(),
            ),
            ("e".to_owned(), ParameterValue::flag(false)),
        ]
        .into_iter()
        .collect(),
    )
    .unwrap()
}

fn notification() -> Notification {
    Notification {
        id: NotificationId::parse("00000000-0000-4000-8000-000000000001").unwrap(),
        owner: owner("u1"),
        type_code: TypeCode::new("order.paid".to_owned()).unwrap(),
        occurred_at: OccurredAt::parse("2026-12-01T10:00:00Z".to_owned()).unwrap(),
        parameters: parameters(),
        read: true,
        event_id: None,
        project_id: None,
    }
}

#[test]
fn a_notification_is_written_with_its_type_code_and_scalar_parameters_and_without_its_owner() {
    let value = serde_json::to_value(NotificationResponse::from(notification())).unwrap();

    assert_eq!(
        value,
        json!({
            "id": "00000000-0000-4000-8000-000000000001",
            "type": "order.paid",
            "occurredAt": "2026-12-01T10:00:00Z",
            "read": true,
            "parameters": {"a": "x", "b": 7, "c": -150.0, "d": "1e999", "e": false}
        })
    );
    assert!(!value.to_string().contains("u1"));
}

#[test]
fn a_page_carries_its_items_and_its_cursor_as_text_or_null() {
    let more = NotificationPage {
        items: vec![notification()],
        next_cursor: Some(HistoryCursor::new(1043).unwrap()),
    };
    let last = NotificationPage {
        items: Vec::new(),
        next_cursor: None,
    };

    let more = serde_json::to_value(NotificationPageResponse::from(more)).unwrap();
    let last = serde_json::to_value(NotificationPageResponse::from(last)).unwrap();

    assert_eq!(more["nextCursor"], "1043");
    assert_eq!(more["items"].as_array().unwrap().len(), 1);
    assert_eq!(last, json!({"items": [], "nextCursor": null}));
}

#[test]
fn the_unread_count_is_written_as_a_number() {
    let value = serde_json::to_value(UnreadCountResponse::from(UnreadCount::new(12))).unwrap();

    assert_eq!(value, json!({"unread": 12}));
}

#[rstest]
#[case(HistoryState::Ready, "ready")]
#[case(HistoryState::Starting, "starting")]
#[case(HistoryState::Degraded, "degraded")]
fn the_status_names_its_state_and_both_flags_in_camel_case(
    #[case] state: HistoryState,
    #[case] label: &str,
) {
    let response = HistoryStatusResponse::from(HistoryStatus {
        state,
        database_reachable: true,
        consumer_running: false,
    });

    assert_eq!(
        serde_json::to_value(&response).unwrap(),
        json!({"state": label, "databaseReachable": true, "consumerRunning": false})
    );
}

/// The parameters of `T` as `(name, in, required)`.
fn described<T: IntoParams>() -> Vec<(String, &'static str, bool)> {
    T::into_params(|| None)
        .into_iter()
        .map(|parameter| {
            let required = matches!(parameter.required, utoipa::openapi::Required::True);
            let place = match parameter.parameter_in {
                ParameterIn::Path => "path",
                ParameterIn::Query => "query",
                ParameterIn::Header => "header",
                ParameterIn::Cookie => "cookie",
                ParameterIn::QueryString => "querystring",
            };
            (parameter.name, place, required)
        })
        .collect()
}

#[test]
fn the_document_lists_the_parameters_of_every_route_with_the_user_id_required() {
    assert_eq!(
        described::<OwnerParams>(),
        vec![("userId".to_owned(), "query", true)]
    );
    assert_eq!(
        described::<ListParams>(),
        vec![
            ("userId".to_owned(), "query", true),
            ("cursor".to_owned(), "query", false),
            ("limit".to_owned(), "query", false),
        ]
    );
    assert_eq!(described::<IdPath>(), vec![("id".to_owned(), "path", true)]);
}

#[test]
fn the_user_id_schema_states_the_grammar_and_the_limit_schema_its_bounds() {
    let list = serde_json::to_value(ListParams::into_params(|| None)).unwrap();

    assert_eq!(list[0]["schema"]["minLength"], 1);
    assert_eq!(list[0]["schema"]["maxLength"], 128);
    assert_eq!(list[0]["schema"]["pattern"], "^[A-Za-z0-9._:-]+$");
    assert_eq!(list[1]["schema"]["pattern"], "^[0-9]{1,19}$");
    assert_eq!(list[2]["schema"]["minimum"], 1.0);
    assert_eq!(list[2]["schema"]["maximum"], 100.0);
    assert_eq!(list[2]["schema"]["default"], 30);
    for parameter in list.as_array().unwrap() {
        assert!(
            parameter["description"]
                .as_str()
                .is_some_and(|text| !text.is_empty())
        );
        assert!(parameter.get("example").is_some());
    }
}

#[test]
fn the_id_schema_is_a_uuid() {
    let id = serde_json::to_value(IdPath::into_params(|| None)).unwrap();

    assert_eq!(id[0]["schema"]["format"], "uuid");
    assert_eq!(id[0]["in"], "path");
}

#[test]
fn the_parameters_schema_admits_texts_numbers_and_booleans() {
    let schema = serde_json::to_value(parameters_schema()).unwrap();

    assert_eq!(schema["type"], "object");
    let kinds: Vec<&Value> = schema["additionalProperties"]["oneOf"]
        .as_array()
        .unwrap()
        .iter()
        .map(|kind| &kind["type"])
        .collect();
    assert_eq!(
        kinds,
        [&json!("string"), &json!("number"), &json!("boolean")]
    );
    assert_eq!(schema["additionalProperties"]["oneOf"][0]["maxLength"], 256);
}

#[test]
fn the_response_schemas_are_named_as_the_document_names_them() {
    use utoipa::ToSchema as _;

    assert_eq!(NotificationResponse::name(), "Notification");
    assert_eq!(NotificationPageResponse::name(), "NotificationPage");
    assert_eq!(UnreadCountResponse::name(), "UnreadCount");
    assert_eq!(HistoryStatusResponse::name(), "NotificationHistoryStatus");
    drop(NotificationResponse::schema());
}

#[test]
fn the_example_of_the_document_is_a_notification_as_the_service_writes_it() {
    let example = Notification {
        id: NotificationId::parse(EXAMPLE_ID).unwrap(),
        owner: owner("user-42"),
        type_code: TypeCode::new("order.paid".to_owned()).unwrap(),
        occurred_at: OccurredAt::parse("2026-12-01T10:00:00Z".to_owned()).unwrap(),
        parameters: Parameters::new(
            [
                (
                    "orderNumber".to_owned(),
                    ParameterValue::number("1043".to_owned()).unwrap(),
                ),
                ("paid".to_owned(), ParameterValue::flag(true)),
            ]
            .into_iter()
            .collect(),
        )
        .unwrap(),
        read: false,
        event_id: None,
        project_id: None,
    };

    assert_eq!(
        serde_json::to_value(NotificationResponse::from(example)).unwrap(),
        example_notification()
    );
}
