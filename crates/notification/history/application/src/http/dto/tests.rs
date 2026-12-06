use history_domain::{
    CatchUpStart, Digest, Epoch, HistoryCursor, HistoryError, HistoryState, HistoryStatus,
    InvalidValue, Notification, NotificationId, OccurredAt, OwnerId, ParameterValue, Parameters,
    SyncCursor, TypeCode, UnreadCount,
};
use rstest::rstest;
use serde_json::{Value, json};
use utoipa::openapi::path::ParameterIn;
use utoipa::{IntoParams, PartialSchema as _};

use super::{
    EXAMPLE_ID, HistoryStatusResponse, IdPath, IfNoneMatchHeader, ListParams, ListQuery,
    NotificationPageResponse, NotificationResponse, NotificationStateResponse, OwnedId,
    OwnerParams, UnreadCountResponse, example_notification, flag_of, owned_id, parameters_schema,
    project_of, since_of, types_of,
};
use crate::catch_up::{CatchUpSpec, ProjectChoice, ViewSpec};
use crate::error::HistoryFailure;
use crate::owner::{NextCursor, NotificationPage, PageItem};
use crate::state::NotificationState;

fn invalid(value: InvalidValue) -> HistoryFailure {
    HistoryFailure(HistoryError::InvalidInput(value))
}

fn params(user: Option<&str>, cursor: Option<&str>, limit: Option<&str>) -> ListParams {
    ListParams::list(
        user.map(str::to_owned),
        cursor.map(str::to_owned),
        limit.map(str::to_owned),
    )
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
            catch_up: None,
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
            "syncCursor": null,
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
        items: vec![PageItem {
            notification: notification(),
            sync_cursor: None,
        }],
        next_cursor: Some(NextCursor::Score(HistoryCursor::new(1043).unwrap())),
        resume_cursor: None,
        retention_gap: false,
    };
    let last = NotificationPage {
        items: Vec::new(),
        next_cursor: None,
        resume_cursor: None,
        retention_gap: false,
    };

    let more = serde_json::to_value(NotificationPageResponse::from(more)).unwrap();
    let last = serde_json::to_value(NotificationPageResponse::from(last)).unwrap();

    assert_eq!(more["nextCursor"], "1043");
    assert_eq!(more["items"].as_array().unwrap().len(), 1);
    assert_eq!(
        last,
        json!({"items": [], "nextCursor": null, "resumeCursor": null, "retentionGap": false})
    );
}

#[test]
fn the_unread_count_is_written_as_a_number() {
    let value = serde_json::to_value(UnreadCountResponse::from(UnreadCount::new(12))).unwrap();

    assert_eq!(value, json!({"unread": 12}));
}

#[test]
fn the_state_is_written_with_its_tag_its_newest_cursor_and_its_unread_count() {
    let state = NotificationState::from(Digest {
        epoch: Some(Epoch::new(0xab)),
        high: 7,
        floor: 2,
        revision: 5,
        unread: UnreadCount::new(3),
    });
    let nothing = NotificationState::from(Digest {
        epoch: None,
        high: 0,
        floor: 0,
        revision: 0,
        unread: UnreadCount::new(0),
    });

    let value = serde_json::to_value(NotificationStateResponse::from(state)).unwrap();
    let empty = serde_json::to_value(NotificationStateResponse::from(nothing)).unwrap();

    assert_eq!(
        value,
        json!({
            "etag": "\"d1.00000000000000ab.7.2.5.3\"",
            "newestCursor": "n1.00000000000000ab.7",
            "unread": 3
        })
    );
    assert_eq!(
        empty,
        json!({"etag": "\"d1.0.0.0.0.0\"", "newestCursor": null, "unread": 0})
    );
}

#[test]
fn the_if_none_match_header_is_an_optional_string_parameter_of_the_document() {
    use utoipa::ToSchema as _;

    let parameters = serde_json::to_value(IfNoneMatchHeader::into_params(|| None)).unwrap();

    assert_eq!(parameters[0]["name"], "If-None-Match");
    assert_eq!(parameters[0]["in"], "header");
    assert_eq!(parameters[0]["required"], false);
    assert_eq!(parameters[0]["schema"]["type"], "string");
    assert_eq!(NotificationStateResponse::name(), "NotificationState");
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
            ("after".to_owned(), "query", false),
            ("since".to_owned(), "query", false),
            ("types".to_owned(), "query", false),
            ("projectId".to_owned(), "query", false),
            ("withoutProject".to_owned(), "query", false),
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

    let item = PageItem {
        notification: example,
        sync_cursor: Some(SyncCursor::parse(super::EXAMPLE_SYNC_CURSOR).unwrap()),
    };

    assert_eq!(
        serde_json::to_value(NotificationResponse::from(item)).unwrap(),
        example_notification()
    );
}

const CURSOR: &str = "n1.00000000000000ff.12";

/// The parameters of a request of the owner `u1` with the changes of `change`.
fn with(change: impl FnOnce(&mut ListParams)) -> ListParams {
    let mut params = params(Some("u1"), None, None);
    change(&mut params);
    params
}

fn text(value: &str) -> Option<String> {
    Option::from(value.to_owned())
}

fn types(names: &[&str]) -> Option<Vec<String>> {
    Option::from(
        names
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<Vec<_>>(),
    )
}

fn spec_of(params: ListParams) -> CatchUpSpec {
    params.query().unwrap().catch_up.unwrap()
}

#[test]
fn a_request_without_after_or_since_is_the_list_of_17() {
    let query = with(|_| {}).query().unwrap();

    assert_eq!(query.catch_up, None);
}

#[test]
fn after_since_or_both_make_a_catch_up_of_every_type_and_project() {
    let after = spec_of(with(|params| params.after = text("0")));
    let since = spec_of(with(|params| params.since = text("2026-12-01T10:00:00Z")));
    let both = spec_of(with(|params| {
        params.after = text(CURSOR);
        params.since = text("2026-12-01T10:00:00+00:00");
    }));

    assert_eq!(after.start, Some(CatchUpStart::Origin));
    assert_eq!(after.since, None);
    assert_eq!(after.view, ViewSpec::all());
    assert_eq!(since.start, None);
    assert_eq!(
        since.since,
        Some(OccurredAt::parse("2026-12-01T10:00:00Z".to_owned()).unwrap())
    );
    assert_eq!(
        both.start.map(|start| start.to_string()).as_deref(),
        Some(CURSOR)
    );
    assert!(both.since.is_some());
}

#[test]
fn the_view_reads_types_a_project_and_the_user_only_flag() {
    let typed = spec_of(with(|params| {
        params.after = text("0");
        params.types = types(&["order.paid", "order.shipped", "order.paid"]);
    }));
    let scoped = spec_of(with(|params| {
        params.since = text("2026-12-01T10:00:00Z");
        params.project_id = text("project-7");
    }));
    let user_only = spec_of(with(|params| {
        params.after = text("0");
        params.without_project = text("true");
    }));

    assert_eq!(
        typed
            .view
            .types
            .unwrap()
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>(),
        ["order.paid", "order.shipped"]
    );
    assert_eq!(typed.view.project, ProjectChoice::All);
    assert_eq!(
        scoped.view.project,
        ProjectChoice::Project(owner("project-7"))
    );
    assert_eq!(scoped.view.types, None);
    assert_eq!(user_only.view.project, ProjectChoice::UserOnly);
}

#[test]
fn without_project_false_is_the_same_as_an_absent_one() {
    let absent = spec_of(with(|params| params.after = text("0")));
    let off = spec_of(with(|params| {
        params.after = text("0");
        params.without_project = text("false");
    }));
    let scoped = spec_of(with(|params| {
        params.after = text("0");
        params.project_id = text("p1");
        params.without_project = text("false");
    }));
    let list = with(|params| params.without_project = text("false"))
        .query()
        .unwrap();

    assert_eq!(off, absent);
    assert_eq!(scoped.view.project, ProjectChoice::Project(owner("p1")));
    assert_eq!(list.catch_up, None);
}

#[rstest]
#[case::user_missing(|_: &mut ListParams| {}, None)]
#[case::cursor(|p: &mut ListParams| p.cursor = text("x"), Some(("cursor", "format")))]
#[case::limit(|p: &mut ListParams| p.limit = text("0"), Some(("limit", "range")))]
#[case::after_format(|p: &mut ListParams| p.after = text("n1.x"), Some(("after", "format")))]
#[case::after_empty(|p: &mut ListParams| p.after = text(""), Some(("after", "format")))]
#[case::since_format(|p: &mut ListParams| p.since = text("yesterday"), Some(("since", "format")))]
#[case::since_local_time(|p: &mut ListParams| p.since = text("2026-12-01T10:00:00+02:00"), Some(("since", "format")))]
#[case::types_empty_list(|p: &mut ListParams| p.types = types(&[]), Some(("types", "required")))]
#[case::types_blank(|p: &mut ListParams| p.types = types(&["a", ""]), Some(("types", "required")))]
#[case::types_pattern(|p: &mut ListParams| p.types = types(&["Order"]), Some(("types", "pattern")))]
#[case::types_length(|p: &mut ListParams| p.types = Some(vec!["a".repeat(129)]), Some(("types", "length")))]
#[case::types_count(|p: &mut ListParams| p.types = Some((0..101).map(|n| format!("t{n}")).collect()), Some(("types", "max_items")))]
#[case::project_length(|p: &mut ListParams| p.project_id = Some("a".repeat(129)), Some(("projectId", "length")))]
#[case::project_empty(|p: &mut ListParams| p.project_id = text(""), Some(("projectId", "length")))]
#[case::project_pattern(|p: &mut ListParams| p.project_id = text("a b"), Some(("projectId", "pattern")))]
#[case::flag(|p: &mut ListParams| p.without_project = text("yes"), Some(("withoutProject", "format")))]
#[case::flag_case(|p: &mut ListParams| p.without_project = text("TRUE"), Some(("withoutProject", "format")))]
fn the_first_faulty_parameter_is_the_one_violation(
    #[case] change: fn(&mut ListParams),
    #[case] expected: Option<(&str, &str)>,
) {
    let result = with(|params| {
        params.after = text("0");
        change(params);
    })
    .query();

    match expected {
        None => assert!(result.is_ok()),
        Some((field, code)) => {
            let HistoryFailure(HistoryError::InvalidInput(fault)) = result.unwrap_err() else {
                panic!("not an invalid input");
            };
            assert_eq!((fault.field(), fault.code()), (field, code));
        }
    }
}

#[test]
fn the_faulty_parameters_are_reported_in_the_order_of_the_contract() {
    let mut params = ListParams {
        user_id: text("u1"),
        cursor: text("x"),
        limit: text("0"),
        after: text("x"),
        since: text("x"),
        types: types(&["Bad"]),
        project_id: text("a b"),
        without_project: text("x"),
    };
    let mut seen = Vec::new();

    for (clear, expected) in [
        (0, "cursor"),
        (1, "limit"),
        (2, "after"),
        (3, "since"),
        (4, "types"),
        (5, "projectId"),
        (6, "withoutProject"),
    ] {
        let HistoryFailure(HistoryError::InvalidInput(fault)) = params.clone().query().unwrap_err()
        else {
            panic!("not an invalid input");
        };
        assert_eq!(fault.field(), expected);
        seen.push(fault.field());
        match clear {
            0 => params.cursor = None,
            1 => params.limit = None,
            2 => params.after = None,
            3 => params.since = None,
            4 => params.types = None,
            5 => params.project_id = None,
            _ => params.without_project = None,
        }
    }

    assert_eq!(seen.len(), 7);
    assert_eq!(params.query().map(|query| query.catch_up), Ok(None));
}

#[rstest]
#[case::cursor_with_after(|p: &mut ListParams| { p.cursor = text("5"); p.after = text("0"); }, ("after", "conflict"))]
#[case::cursor_with_since(|p: &mut ListParams| { p.cursor = text("5"); p.since = text("2026-12-01T10:00:00Z"); }, ("since", "conflict"))]
#[case::cursor_with_both_is_on_since(|p: &mut ListParams| { p.cursor = text("5"); p.after = text("0"); p.since = text("2026-12-01T10:00:00Z"); }, ("since", "conflict"))]
#[case::types_alone(|p: &mut ListParams| p.types = types(&["a"]), ("types", "conflict"))]
#[case::project_alone(|p: &mut ListParams| p.project_id = text("p"), ("projectId", "conflict"))]
#[case::flag_alone(|p: &mut ListParams| p.without_project = text("true"), ("withoutProject", "conflict"))]
#[case::types_and_project_alone_is_on_types(|p: &mut ListParams| { p.types = types(&["a"]); p.project_id = text("p"); }, ("types", "conflict"))]
#[case::project_and_flag_alone_is_on_project(|p: &mut ListParams| { p.project_id = text("p"); p.without_project = text("true"); }, ("projectId", "conflict"))]
#[case::project_with_flag(|p: &mut ListParams| { p.after = text("0"); p.project_id = text("p"); p.without_project = text("true"); }, ("withoutProject", "conflict"))]
#[case::cursor_wins_over_the_view_conflict(|p: &mut ListParams| { p.cursor = text("5"); p.after = text("0"); p.project_id = text("p"); p.without_project = text("true"); }, ("after", "conflict"))]
fn the_conflicts_are_one_violation_in_a_fixed_order(
    #[case] change: fn(&mut ListParams),
    #[case] expected: (&str, &str),
) {
    let HistoryFailure(HistoryError::InvalidInput(fault)) = with(change).query().unwrap_err()
    else {
        panic!("not an invalid input");
    };

    assert_eq!((fault.field(), fault.code()), expected);
}

#[test]
fn a_fault_of_a_parameter_comes_before_any_conflict() {
    let params = with(|params| {
        params.cursor = text("5");
        params.after = text("0");
        params.types = types(&["Bad"]);
    });

    let HistoryFailure(HistoryError::InvalidInput(fault)) = params.query().unwrap_err() else {
        panic!("not an invalid input");
    };

    assert_eq!((fault.field(), fault.code()), ("types", "pattern"));
}

#[test]
fn the_query_string_names_are_split_at_every_comma() {
    let names = |value: Value| {
        let params: ListParams = serde_json::from_value(value).unwrap();
        params.types
    };

    assert_eq!(names(json!({"types": "a,b"})), types(&["a", "b"]));
    assert_eq!(names(json!({"types": "a,"})), types(&["a", ""]));
    assert_eq!(names(json!({"types": ""})), types(&[""]));
    assert_eq!(names(json!({})), None);
}

#[test]
fn the_helpers_have_one_fault_each() {
    assert_eq!(since_of("x"), Err(InvalidValue::Since));
    assert_eq!(flag_of("1"), Err(InvalidValue::WithoutProject));
    assert_eq!(flag_of("true"), Ok(true));
    assert_eq!(flag_of("false"), Ok(false));
    assert_eq!(project_of(String::new()), Err(InvalidValue::ProjectLength));
    assert_eq!(
        project_of("a/b".to_owned()),
        Err(InvalidValue::ProjectPattern)
    );
    assert_eq!(types_of(&[]), Err(InvalidValue::TypesEmpty));
    assert_eq!(types_of(&[String::new()]), Err(InvalidValue::TypesBlank));
    assert_eq!(types_of(&["A".to_owned()]), Err(InvalidValue::TypesPattern));
    assert_eq!(types_of(&["a".repeat(129)]), Err(InvalidValue::TypesLength));
    let hundred: Vec<String> = (0..100).map(|n| format!("t{n}")).collect();
    assert_eq!(types_of(&hundred).map(|set| set.len()), Ok(100));
    let repeated: Vec<String> = hundred
        .iter()
        .cloned()
        .chain(hundred.iter().cloned())
        .collect();
    assert_eq!(types_of(&repeated).map(|set| set.len()), Ok(100));
}

#[test]
fn a_page_carries_the_resume_cursor_the_gap_and_the_cursor_of_each_item() {
    let start = CatchUpStart::parse(CURSOR).unwrap();
    let page = NotificationPage {
        items: vec![PageItem {
            notification: notification(),
            sync_cursor: SyncCursor::parse(CURSOR).ok(),
        }],
        next_cursor: Some(NextCursor::Arrival(start)),
        resume_cursor: Some(start),
        retention_gap: true,
    };

    let value = serde_json::to_value(NotificationPageResponse::from(page)).unwrap();

    assert_eq!(value["nextCursor"], CURSOR);
    assert_eq!(value["resumeCursor"], CURSOR);
    assert_eq!(value["retentionGap"], true);
    assert_eq!(value["items"][0]["syncCursor"], CURSOR);
}

#[rstest]
#[case::upper("2026-12-05T22:33:35.621Z")]
#[case::lower_t_and_z("2026-12-05t22:33:35.621z")]
#[case::lower_z_only("2026-12-05T22:33:35.621z")]
fn since_accepts_a_lower_case_t_and_z_as_the_upper_case_time(#[case] text: &str) {
    assert_eq!(
        since_of(text),
        since_of("2026-12-05T22:33:35.621Z"),
        "{text}"
    );
    assert!(since_of(text).is_ok(), "{text}");
}

#[rstest]
#[case("yesterday")]
#[case("2026-12-05 22:33:35Z")]
#[case("2026-12-05t22:33:35")]
#[case("2026-12-05t22:33:35+02:00")]
#[case("")]
fn since_still_refuses_a_value_that_is_not_rfc_3339_in_utc(#[case] text: &str) {
    assert_eq!(since_of(text), Err(InvalidValue::Since), "{text}");
}
