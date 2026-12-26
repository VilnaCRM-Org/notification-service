use std::collections::BTreeSet;

use axum::http::header::HeaderName;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use rstest::rstest;
use serde_json::{Value, json};
use shared_application::http::{Problem, Violation};
use shared_domain::PageRequest;
use utoipa::{IntoParams, PartialSchema as _, ToSchema as _};
use validator::Validate as _;

use event_stream_domain::{Cursor, EventType, InvalidEvent, Scope, Sequence};

use super::{
    CONNECTION_TEXT, CURSOR_HEADER_TEXT, CURSOR_PARAMETER_TEXT, CURSOR_PATTERN, Command,
    CursorFault, CursorHeader, EXAMPLE_CURSOR, EXAMPLE_EVENT, EXAMPLE_TYPE,
    EventStreamStatusResponse, EventTypeResponse, HandshakeHeaders, IamEventsStatusResponse,
    KEY_TEXT, ListEventTypesParams, NAME_PATTERN, NOTIFICATION_CURSOR_PATTERN,
    NOTIFICATION_CURSOR_TEXT, PROJECT_ID_TEXT, STREAM_TYPES, SseFrame, StreamParams, TypesError,
    UPGRADE_TEXT, USER_ID_TEXT, VERSION_TEXT, WS_TYPES, WsParams, parse_cursor, parse_names,
    parse_notification_cursor, parse_scope, parse_types, read_cursor, types_problem,
};
use crate::http::subscription::Subscription;
use crate::iam_tail::{IamReason, IamState};
use crate::query::EventTypeView;
use crate::status::{IamStatus, NodeState, NodeStatus, StartReason};
use crate::tail::TopicFault;

const fn params(page: i32, items_per_page: i32) -> ListEventTypesParams {
    ListEventTypesParams {
        page,
        items_per_page,
    }
}

#[test]
fn the_parameters_default_to_the_first_page_of_30() {
    let parsed: ListEventTypesParams = serde_json::from_value(json!({})).unwrap();

    assert_eq!(parsed, params(1, 30));
    assert_eq!(ListEventTypesParams::default(), params(1, 30));
}

#[test]
fn the_parameters_read_the_camel_case_names() {
    let parsed: ListEventTypesParams =
        serde_json::from_value(json!({"page": 4, "itemsPerPage": 9})).unwrap();

    assert_eq!(parsed, params(4, 9));
}

#[rstest]
#[case(0, 0)]
#[case(-1, 101)]
#[case(i32::MIN, i32::MIN)]
fn the_parameters_leave_the_bounds_to_the_page_request(#[case] page: i32, #[case] items: i32) {
    assert!(params(page, items).validate().is_ok());
}

#[rstest]
#[case(1, 30, 1, 30)]
#[case(7, 100, 7, 100)]
#[case(i32::MAX, 1, 2_147_483_647, 1)]
#[case(0, 0, 0, 0)]
#[case(-1, -5, 0, 0)]
#[case(i32::MIN, 101, 0, 101)]
#[case(3, i32::MIN, 3, 0)]
fn the_query_carries_both_values_and_turns_a_negative_value_into_0(
    #[case] page: i32,
    #[case] items: i32,
    #[case] expected_page: u32,
    #[case] expected_items: u32,
) {
    let query = params(page, items).into_query();

    assert_eq!(query.page, expected_page);
    assert_eq!(query.items_per_page, expected_items);
}

#[test]
fn the_default_parameters_are_the_page_request_defaults() {
    let query = ListEventTypesParams::default().into_query();

    assert_eq!(query.page, PageRequest::DEFAULT_PAGE);
    assert_eq!(query.items_per_page, PageRequest::DEFAULT_ITEMS_PER_PAGE);
}

#[test]
fn the_response_is_built_from_the_view_and_serializes_to_the_name() {
    let response = EventTypeResponse::from(EventTypeView {
        name: "user.created".to_owned(),
    });

    assert_eq!(
        serde_json::to_value(&response).unwrap(),
        json!({"name": "user.created"})
    );
}

#[test]
fn the_response_schema_is_named_event_type_and_carries_the_grammar() {
    let schema: Value = serde_json::to_value(EventTypeResponse::schema()).unwrap();

    assert_eq!(EventTypeResponse::name(), "EventType");
    let name = &schema["properties"]["name"];
    assert_eq!(name["minLength"], 1);
    assert_eq!(name["maxLength"], 128);
    assert_eq!(name["pattern"], "^[a-z][a-z0-9]*([._-][a-z0-9]+)*$");
    assert_eq!(name["example"], "user.created");
    assert_eq!(schema["required"], json!(["name"]));
}

fn unknown_status() -> NodeStatus {
    NodeStatus {
        state: NodeState::Starting,
        reason: Some(StartReason::CatchingUp),
        broker_reachable: false,
        position: None,
        end_offset: None,
        lag: None,
        window_first: None,
        window_last: None,
        subscribers: 0,
        rejected_records: 0,
        retention_losses: 0,
        replay_capped: 0,
        iam: disabled_iam(),
        recent_closures_evicted: 0,
        registrations_revoked: 0,
    }
}

/// The status of a node whose IAM tail is off.
fn disabled_iam() -> IamStatus {
    IamStatus {
        state: None,
        reason: None,
        position: None,
        end_offset: None,
        lag: None,
        rejected_records: 0,
        closed_streams: 0,
    }
}

fn known_status() -> NodeStatus {
    NodeStatus {
        state: NodeState::Ready,
        reason: None,
        broker_reachable: true,
        position: Some(Cursor::new(u64::MAX)),
        end_offset: Some(Cursor::new(40)),
        lag: Some(5),
        window_first: Some(Cursor::new(30)),
        window_last: Some(Sequence::new(35).unwrap()),
        subscribers: 7,
        rejected_records: 3,
        retention_losses: 2,
        replay_capped: 9,
        iam: IamStatus {
            state: Some(IamState::Down),
            reason: Some(IamReason::Fault(TopicFault::Missing)),
            position: Some(Cursor::new(u64::MAX)),
            end_offset: Some(Cursor::new(12)),
            lag: Some(7),
            rejected_records: 4,
            closed_streams: 11,
        },
        recent_closures_evicted: 5,
        registrations_revoked: 6,
    }
}

#[test]
fn a_known_status_serializes_every_field_with_its_wire_type() {
    let response = EventStreamStatusResponse::from(known_status());

    assert_eq!(
        serde_json::to_value(&response).unwrap(),
        json!({
            "state": "ready",
            "reason": null,
            "brokerReachable": true,
            "position": "18446744073709551615",
            "endOffset": "40",
            "lag": "5",
            "windowFirst": "30",
            "windowLast": "35",
            "subscribers": 7,
            "rejectedRecords": "3",
            "retentionLosses": "2",
            "replayCapped": "9",
            "iamEvents": {
                "state": "down",
                "reason": "the topic does not exist",
                "position": "18446744073709551615",
                "endOffset": "12",
                "lag": "7",
                "rejectedRecords": "4",
                "closedStreams": "11"
            }
        })
    );
}

#[test]
fn an_unknown_position_serializes_to_nulls_and_zero_counters() {
    let response = EventStreamStatusResponse::from(unknown_status());

    assert_eq!(
        serde_json::to_value(&response).unwrap(),
        json!({
            "state": "starting",
            "reason": "catching-up",
            "brokerReachable": false,
            "position": null,
            "endOffset": null,
            "lag": null,
            "windowFirst": null,
            "windowLast": null,
            "subscribers": 0,
            "rejectedRecords": "0",
            "retentionLosses": "0",
            "replayCapped": "0",
            "iamEvents": {
                "state": "disabled",
                "reason": null,
                "position": null,
                "endOffset": null,
                "lag": null,
                "rejectedRecords": "0",
                "closedStreams": "0"
            }
        })
    );
}

#[rstest]
#[case::starting(NodeState::Starting, "starting")]
#[case::ready(NodeState::Ready, "ready")]
#[case::shutting_down(NodeState::ShuttingDown, "shutting-down")]
fn each_state_has_its_wire_name(#[case] state: NodeState, #[case] expected: &str) {
    let response = EventStreamStatusResponse::from(NodeStatus {
        state,
        ..known_status()
    });

    assert_eq!(response.state, expected);
}

#[rstest]
#[case::disabled(None, "disabled")]
#[case::starting(Some(IamState::Starting), "starting")]
#[case::running(Some(IamState::Running), "running")]
#[case::down(Some(IamState::Down), "down")]
fn each_state_of_the_iam_tail_has_its_wire_name(
    #[case] state: Option<IamState>,
    #[case] expected: &str,
) {
    let response = IamEventsStatusResponse::from(IamStatus {
        state,
        ..disabled_iam()
    });

    assert_eq!(response.state, expected);
}

#[rstest]
#[case::starting(IamReason::Starting, "the IAM tail is starting")]
#[case::unreachable(IamReason::Fault(TopicFault::Unreachable), "the topic is unreachable")]
#[case::partitions(
    IamReason::Fault(TopicFault::Partitions(2)),
    "the topic must have exactly one partition, it has 2"
)]
#[case::failed(IamReason::Failed, "the IAM tail task died")]
fn the_reason_of_the_iam_tail_is_its_fixed_text(#[case] reason: IamReason, #[case] text: &str) {
    let response = IamEventsStatusResponse::from(IamStatus {
        reason: Some(reason),
        ..disabled_iam()
    });

    assert_eq!(response.reason.as_deref(), Some(text));
}

#[rstest]
#[case::unreachable(StartReason::BrokerUnreachable, "broker-unreachable")]
#[case::missing(StartReason::TopicNotFound, "topic-not-found")]
#[case::partitions(StartReason::PartitionCount, "partition-count")]
#[case::catching_up(StartReason::CatchingUp, "catching-up")]
fn each_reason_has_its_wire_name(#[case] reason: StartReason, #[case] expected: &str) {
    let response = EventStreamStatusResponse::from(NodeStatus {
        reason: Some(reason),
        ..unknown_status()
    });

    assert_eq!(response.reason.as_deref(), Some(expected));
}

#[test]
fn the_status_schema_is_named_and_requires_the_thirteen_fields() {
    let schema: Value = serde_json::to_value(EventStreamStatusResponse::schema()).unwrap();

    assert_eq!(EventStreamStatusResponse::name(), "EventStreamStatus");
    let properties = schema["properties"].as_object().unwrap();
    let mut names: Vec<&str> = properties.keys().map(String::as_str).collect();
    names.sort_unstable();
    assert_eq!(
        names,
        [
            "brokerReachable",
            "endOffset",
            "iamEvents",
            "lag",
            "position",
            "reason",
            "rejectedRecords",
            "replayCapped",
            "retentionLosses",
            "state",
            "subscribers",
            "windowFirst",
            "windowLast"
        ]
    );
    assert_eq!(
        schema["required"],
        json!([
            "state",
            "reason",
            "brokerReachable",
            "position",
            "endOffset",
            "lag",
            "windowFirst",
            "windowLast",
            "subscribers",
            "rejectedRecords",
            "retentionLosses",
            "replayCapped",
            "iamEvents"
        ])
    );
    for name in [
        "reason",
        "position",
        "endOffset",
        "lag",
        "windowFirst",
        "windowLast",
    ] {
        assert_eq!(
            properties[name]["type"],
            json!(["string", "null"]),
            "{name} stays nullable"
        );
    }
    for (name, property) in properties {
        let description = property["description"].as_str().unwrap_or_default();
        assert!(!description.is_empty(), "{name} has no description");
    }
}

#[test]
fn the_iam_status_schema_is_named_and_requires_its_seven_fields() {
    let schema: Value = serde_json::to_value(IamEventsStatusResponse::schema()).unwrap();

    assert_eq!(IamEventsStatusResponse::name(), "IamEventsStatus");
    assert_eq!(
        schema["required"],
        json!([
            "state",
            "reason",
            "position",
            "endOffset",
            "lag",
            "rejectedRecords",
            "closedStreams"
        ])
    );
    let properties = schema["properties"].as_object().unwrap();
    for name in ["reason", "position", "endOffset", "lag"] {
        assert_eq!(
            properties[name]["type"],
            json!(["string", "null"]),
            "{name}"
        );
    }
    for (name, property) in properties {
        let description = property["description"].as_str().unwrap_or_default();
        assert!(!description.is_empty(), "{name} has no description");
    }
}

// ---- streaming parameters ----

fn event_types(names: &[&str]) -> BTreeSet<EventType> {
    names
        .iter()
        .map(|name| EventType::new((*name).to_owned()).unwrap())
        .collect()
}

/// `count` distinct valid names: `t0`, `t1`, ...
fn distinct(count: usize) -> Vec<String> {
    (0..count).map(|index| format!("t{index}")).collect()
}

#[test]
fn the_stream_parameters_read_the_camel_case_names_and_need_no_validation() {
    let parsed: StreamParams =
        serde_json::from_value(json!({"types": "a,b", "lastEventId": "7"})).unwrap();

    assert_eq!(parsed.types, "a,b");
    assert_eq!(parsed.last_event_id.as_deref(), Some("7"));
    assert!(parsed.validate().is_ok());
}

#[test]
fn the_stream_parameters_require_types_and_leave_the_cursor_optional() {
    let without_cursor: StreamParams = serde_json::from_value(json!({"types": ""})).unwrap();
    let missing = serde_json::from_value::<StreamParams>(json!({"lastEventId": "7"})).unwrap_err();

    assert_eq!(without_cursor.types, "");
    assert_eq!(without_cursor.last_event_id, None);
    assert_eq!(missing.to_string(), "missing field `types`");
}

#[test]
fn the_websocket_parameters_read_both_values_in_camel_case() {
    let parsed: WsParams =
        serde_json::from_value(json!({"types": "a,b", "lastEventId": "7"})).unwrap();

    assert_eq!(parsed.types.as_deref(), Some("a,b"));
    assert_eq!(parsed.last_event_id.as_deref(), Some("7"));
    assert!(parsed.validate().is_ok());
}

#[test]
fn the_websocket_parameters_leave_both_values_optional() {
    let empty: WsParams = serde_json::from_value(json!({})).unwrap();
    let blank: WsParams = serde_json::from_value(json!({"types": ""})).unwrap();

    assert_eq!(empty.types, None);
    assert_eq!(empty.last_event_id, None);
    assert_eq!(blank.types.as_deref(), Some(""));
}

fn command(text: &str) -> Result<Command, String> {
    serde_json::from_str::<Command>(text).map_err(|error| error.to_string())
}

#[test]
fn a_subscribe_command_reads_its_types() {
    assert_eq!(
        command(r#"{"action":"subscribe","types":["user.created","order.paid"]}"#),
        Ok(Command::Subscribe {
            types: vec!["user.created".to_owned(), "order.paid".to_owned()]
        })
    );
}

#[test]
fn an_unsubscribe_command_reads_its_types_in_any_member_order() {
    assert_eq!(
        command(r#"{"types":["order.paid"],"action":"unsubscribe"}"#),
        Ok(Command::Unsubscribe {
            types: vec!["order.paid".to_owned()]
        })
    );
}

#[test]
fn an_empty_list_of_types_is_a_command_whose_names_the_session_checks() {
    assert_eq!(
        command(r#"{"action":"subscribe","types":[]}"#),
        Ok(Command::Subscribe { types: Vec::new() })
    );
}

#[rstest]
#[case::not_json("subscribe")]
#[case::not_an_object(r#"["subscribe"]"#)]
#[case::unknown_action(r#"{"action":"replay","types":["a"]}"#)]
#[case::action_in_another_case(r#"{"action":"Subscribe","types":["a"]}"#)]
#[case::missing_action(r#"{"types":["a"]}"#)]
#[case::unknown_member(r#"{"action":"subscribe","types":["a"],"since":"1"}"#)]
#[case::unknown_member_of_unsubscribe(r#"{"action":"unsubscribe","types":["a"],"x":1}"#)]
#[case::missing_types(r#"{"action":"subscribe"}"#)]
#[case::types_not_a_list(r#"{"action":"subscribe","types":"a"}"#)]
#[case::name_not_a_string(r#"{"action":"subscribe","types":[1]}"#)]
#[case::types_twice(r#"{"action":"subscribe","types":["a"],"types":["b"]}"#)]
fn a_text_that_is_not_a_command_does_not_parse(#[case] text: &str) {
    assert!(command(text).is_err(), "{text}");
}

#[rstest]
#[case::empty(TypesError::Empty, "types must hold 1 to 100 event type names")]
#[case::too_many(TypesError::TooMany, "types must hold 1 to 100 event type names")]
#[case::blank(TypesError::Blank, "invalid event type name")]
#[case::length(TypesError::Name(InvalidEvent::TypeLength), "invalid event type name")]
#[case::pattern(TypesError::Name(InvalidEvent::TypePattern), "invalid event type name")]
fn each_fault_has_the_reason_of_its_error_frame(#[case] error: TypesError, #[case] reason: &str) {
    assert_eq!(error.reason(), reason);
}

/// Parses `names` through one instantiation of the generic `parse_names`: the coverage report
/// scores a generic function by its best instantiation, so every case goes through the same one.
fn names_of<S: AsRef<str>>(names: &[S]) -> Result<BTreeSet<EventType>, TypesError> {
    let owned: Vec<String> = names.iter().map(|name| name.as_ref().to_owned()).collect();
    parse_names(owned.iter().map(String::as_str))
}

#[test]
fn no_name_at_all_is_empty() {
    assert_eq!(names_of::<&str>(&[]), Err(TypesError::Empty));
}

#[rstest]
#[case::one(&["user.created"], &["user.created"])]
#[case::repeated_once(&["b", "a", "b", "a"], &["a", "b"])]
fn valid_names_are_one_set(#[case] given: &[&str], #[case] expected: &[&str]) {
    assert_eq!(names_of(given), Ok(event_types(expected)));
}

#[rstest]
#[case::blank(&[""], TypesError::Blank)]
#[case::blank_between(&["a", "", "b"], TypesError::Blank)]
#[case::blank_before_a_bad_name(&["a", "", "B"], TypesError::Blank)]
#[case::bad_name_before_a_blank(&["B", ""], TypesError::Name(InvalidEvent::TypePattern))]
#[case::pattern(&["User.Created"], TypesError::Name(InvalidEvent::TypePattern))]
#[case::blank_space(&[" "], TypesError::Name(InvalidEvent::TypePattern))]
fn the_first_faulty_name_decides(#[case] given: &[&str], #[case] expected: TypesError) {
    assert_eq!(names_of(given), Err(expected));
}

#[test]
fn a_name_of_128_characters_is_valid_and_one_of_129_is_a_length_fault() {
    let longest = "a".repeat(128);
    let too_long = "a".repeat(129);

    assert_eq!(names_of(&[&longest]), Ok(event_types(&[&longest])));
    assert_eq!(
        names_of(&[&too_long]),
        Err(TypesError::Name(InvalidEvent::TypeLength))
    );
}

#[test]
fn a_hundred_distinct_names_with_repeats_are_accepted() {
    let mut names = distinct(100);
    names.extend(distinct(100));

    let parsed = names_of(&names).unwrap();

    assert_eq!(parsed.len(), 100);
}

#[test]
fn the_101st_distinct_name_is_too_many_before_any_later_fault() {
    let mut names = distinct(101);
    names.push(String::new());
    names.push("B".to_owned());

    assert_eq!(names_of(&names), Err(TypesError::TooMany));
}

#[test]
fn a_faulty_101st_name_is_a_name_fault() {
    let mut names = distinct(100);
    names.push("B".to_owned());

    assert_eq!(
        names_of(&names),
        Err(TypesError::Name(InvalidEvent::TypePattern))
    );
}

fn violation(problem: &Problem) -> Value {
    assert_eq!(problem.status, 422);
    assert_eq!(problem.r#type, "/problems/validation-failed");
    assert_eq!(
        problem.detail.as_deref(),
        Some("The request failed validation.")
    );
    assert_eq!(problem.violations.len(), 1);
    serde_json::to_value(&problem.violations[0]).unwrap()
}

#[rstest]
#[case::empty(
    TypesError::Empty,
    "required",
    "types must hold 1 to 100 event type names"
)]
#[case::blank(
    TypesError::Blank,
    "required",
    "types must not hold an empty event type name"
)]
#[case::length(
    TypesError::Name(InvalidEvent::TypeLength),
    "length",
    "An event type must contain between 1 and 128 characters."
)]
#[case::pattern(
    TypesError::Name(InvalidEvent::TypePattern),
    "pattern",
    "An event type must match ^[a-z][a-z0-9]*([._-][a-z0-9]+)*$."
)]
#[case::too_many(
    TypesError::TooMany,
    "max_items",
    "types must hold 1 to 100 event type names"
)]
fn each_fault_is_one_violation_on_types(
    #[case] error: TypesError,
    #[case] code: &str,
    #[case] message: &str,
) {
    let problem = types_problem(error);

    assert_eq!(
        violation(&problem),
        json!({"propertyPath": "types", "message": message, "code": code})
    );
}

#[rstest]
#[case::empty_parameter("", "required")]
#[case::empty_entry("a,,b", "required")]
#[case::trailing_comma("a,", "required")]
#[case::pattern("User.Created", "pattern")]
#[case::too_long(&"a".repeat(129), "length")]
#[case::too_many(&distinct(101).join(","), "max_items")]
fn the_types_parameter_splits_at_commas_and_answers_422(#[case] raw: &str, #[case] code: &str) {
    let problem = parse_types(raw).unwrap_err();

    assert_eq!(violation(&problem)["code"], code);
}

#[test]
fn the_types_parameter_gives_the_distinct_names() {
    assert_eq!(
        parse_types("user.created,order.paid,user.created"),
        Ok(event_types(&["order.paid", "user.created"]))
    );
    assert_eq!(parse_types(&distinct(100).join(",")).unwrap().len(), 100);
}

#[rstest]
#[case::pattern("User.Created")]
#[case::too_long(&"x".repeat(129))]
#[case::blank_among("first.ok,,Secret.Name")]
fn a_problem_on_types_never_holds_a_name_of_the_request(#[case] raw: &str) {
    let problem = parse_types(raw).unwrap_err();

    let text = serde_json::to_string(&problem).unwrap();
    for name in raw.split(',').filter(|name| !name.is_empty()) {
        assert!(!text.contains(name), "{text} holds {name}");
    }
}

const LAST_EVENT_ID: HeaderName = HeaderName::from_static("last-event-id");

fn header(value: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(LAST_EVENT_ID, HeaderValue::from_str(value).unwrap());
    headers
}

fn bad_request(problem: &Problem) -> &str {
    assert_eq!(problem.status, 400);
    assert_eq!(problem.r#type, "about:blank");
    assert_eq!(problem.title, "Bad Request");
    assert_eq!(problem.violations, Vec::<Violation>::new());
    problem.detail.as_deref().unwrap()
}

#[test]
fn without_a_carrier_there_is_no_cursor() {
    assert_eq!(parse_cursor(&HeaderMap::new(), None), Ok(None));
}

#[rstest]
#[case::zero("0", 0)]
#[case::number("950", 950)]
#[case::leading_zeros("007", 7)]
#[case::largest("18446744073709551615", u64::MAX)]
fn each_carrier_reads_a_decimal_u64(#[case] text: &str, #[case] expected: u64) {
    let cursor = Some(Cursor::new(expected));

    assert_eq!(parse_cursor(&header(text), None), Ok(cursor));
    assert_eq!(parse_cursor(&HeaderMap::new(), Some(text)), Ok(cursor));
}

#[rstest]
#[case::both_valid(Some("5"))]
#[case::parameter_above_the_header(Some("9"))]
#[case::parameter_absent(None)]
fn the_header_wins_over_a_valid_parameter(#[case] parameter: Option<&str>) {
    assert_eq!(
        parse_cursor(&header("8"), parameter),
        Ok(Some(Cursor::new(8)))
    );
}

#[rstest]
#[case::empty("")]
#[case::text("abc")]
#[case::negative("-1")]
#[case::overflow("18446744073709551616")]
fn an_invalid_parameter_beside_a_valid_header_is_400_naming_the_parameter(#[case] text: &str) {
    let problem = parse_cursor(&header("1043"), Some(text)).unwrap_err();

    assert_eq!(
        bad_request(&problem),
        "lastEventId must be a decimal unsigned 64-bit integer"
    );
}

#[rstest]
#[case::text("abc")]
#[case::negative("-1")]
#[case::plus("+1")]
#[case::blank_inside("1 2")]
#[case::fraction("1.5")]
#[case::empty("")]
#[case::overflow("18446744073709551616")]
fn an_invalid_header_is_400_naming_the_header(#[case] text: &str) {
    let problem = parse_cursor(&header(text), Some("5")).unwrap_err();

    assert_eq!(
        bad_request(&problem),
        "Last-Event-ID must be a decimal unsigned 64-bit integer"
    );
}

#[test]
fn a_header_that_is_not_text_is_400_naming_the_header() {
    let mut headers = HeaderMap::new();
    headers.insert(LAST_EVENT_ID, HeaderValue::from_bytes(b"\xff1").unwrap());

    let problem = parse_cursor(&headers, None).unwrap_err();

    assert_eq!(
        bad_request(&problem),
        "Last-Event-ID must be a decimal unsigned 64-bit integer"
    );
}

#[rstest]
#[case::text("abc")]
#[case::negative("-1")]
#[case::empty("")]
#[case::overflow("18446744073709551616")]
fn an_invalid_parameter_is_400_naming_the_parameter(#[case] text: &str) {
    let problem = parse_cursor(&HeaderMap::new(), Some(text)).unwrap_err();

    assert_eq!(
        bad_request(&problem),
        "lastEventId must be a decimal unsigned 64-bit integer"
    );
    assert_eq!(
        StatusCode::from_u16(problem.status).unwrap(),
        StatusCode::BAD_REQUEST
    );
}

/// The fault of the `Last-Event-ID` header.
const HEADER_FAULT: CursorFault = CursorFault {
    carrier: "Last-Event-ID",
};

/// The fault of the `lastEventId` parameter.
const PARAMETER_FAULT: CursorFault = CursorFault {
    carrier: "lastEventId",
};

const HEADER_MESSAGE: &str = "Last-Event-ID must be a decimal unsigned 64-bit integer";
const PARAMETER_MESSAGE: &str = "lastEventId must be a decimal unsigned 64-bit integer";

/// The parameters a faulty header is read with: none, a valid one and a malformed one.
const ANY_PARAMETER: [Option<&str>; 3] = [None, Some("5"), Some("abc")];

fn header_value(text: &str) -> HeaderValue {
    HeaderValue::from_str(text).unwrap()
}

#[test]
fn each_carrier_has_its_fault() {
    assert_eq!(CursorFault::HEADER, HEADER_FAULT);
    assert_eq!(CursorFault::PARAMETER, PARAMETER_FAULT);
}

#[test]
fn read_cursor_answers_none_without_a_carrier() {
    assert_eq!(read_cursor(None, None), Ok(None));
}

#[rstest]
#[case::zero("0", 0)]
#[case::one("1", 1)]
#[case::largest("18446744073709551615", u64::MAX)]
fn read_cursor_answers_the_cursor_of_the_carrier_given(#[case] text: &str, #[case] expected: u64) {
    let cursor = Ok(Some(Cursor::new(expected)));

    assert_eq!(read_cursor(Some(&header_value(text)), None), cursor);
    assert_eq!(read_cursor(None, Some(text)), cursor);
}

#[rstest]
#[case::parameter_below_the_header(Some("5"))]
#[case::parameter_above_the_header(Some("9"))]
#[case::parameter_equal_to_the_header(Some("8"))]
#[case::parameter_largest(Some("18446744073709551615"))]
#[case::parameter_absent(None)]
fn read_cursor_answers_the_header_over_a_valid_parameter(#[case] parameter: Option<&str>) {
    assert_eq!(
        read_cursor(Some(&header_value("8")), parameter),
        Ok(Some(Cursor::new(8)))
    );
}

#[rstest]
#[case::empty("")]
#[case::text("abc")]
#[case::negative("-1")]
#[case::overflow("18446744073709551616")]
#[case::plus("+1")]
#[case::leading_blank(" 1")]
#[case::not_ascii("\u{ff}1")]
fn a_malformed_parameter_beside_a_valid_header_is_the_parameter_fault(#[case] text: &str) {
    for header in ["0", "8", "1043", "18446744073709551615"] {
        assert_eq!(
            read_cursor(Some(&header_value(header)), Some(text)),
            Err(PARAMETER_FAULT),
            "{header} beside {text:?}"
        );
    }
}

#[rstest]
#[case::text("abc")]
#[case::negative("-1")]
#[case::plus("+1")]
#[case::leading_blank(" 1")]
#[case::empty("")]
#[case::overflow("18446744073709551616")]
fn a_faulty_header_is_the_header_fault_whatever_the_parameter_holds(#[case] text: &str) {
    let header = header_value(text);

    for parameter in ANY_PARAMETER {
        assert_eq!(read_cursor(Some(&header), parameter), Err(HEADER_FAULT));
    }
}

#[test]
fn a_header_that_is_not_visible_ascii_text_is_the_header_fault() {
    let header = HeaderValue::from_bytes(b"\xff1").unwrap();

    for parameter in ANY_PARAMETER {
        assert_eq!(read_cursor(Some(&header), parameter), Err(HEADER_FAULT));
    }
}

#[rstest]
#[case::text("abc")]
#[case::negative("-1")]
#[case::plus("+1")]
#[case::leading_blank(" 1")]
#[case::empty("")]
#[case::overflow("18446744073709551616")]
#[case::not_ascii("\u{ff}1")]
fn a_faulty_parameter_without_a_header_is_the_parameter_fault(#[case] text: &str) {
    assert_eq!(read_cursor(None, Some(text)), Err(PARAMETER_FAULT));
}

#[rstest]
#[case::header(HEADER_FAULT, HEADER_MESSAGE)]
#[case::parameter(PARAMETER_FAULT, PARAMETER_MESSAGE)]
fn each_cursor_fault_message_names_its_carrier(#[case] fault: CursorFault, #[case] expected: &str) {
    assert_eq!(fault.message(), expected);
}

#[rstest]
#[case::text("abc")]
#[case::negative("-1")]
#[case::overflow("18446744073709551616")]
fn a_cursor_fault_message_never_holds_the_value(#[case] text: &str) {
    let header = read_cursor(Some(&header_value(text)), None).unwrap_err();
    let parameter = read_cursor(None, Some(text)).unwrap_err();

    assert_eq!(header.message(), HEADER_MESSAGE);
    assert_eq!(parameter.message(), PARAMETER_MESSAGE);
    assert!(!header.message().contains(text));
    assert!(!parameter.message().contains(text));
}

#[rstest]
#[case::header(HEADER_FAULT, HEADER_MESSAGE)]
#[case::parameter(PARAMETER_FAULT, PARAMETER_MESSAGE)]
fn each_cursor_fault_is_the_400_problem_naming_its_carrier(
    #[case] fault: CursorFault,
    #[case] detail: &str,
) {
    assert_eq!(bad_request(&fault.bad_request()), detail);
}

#[rstest]
#[case::header(HEADER_FAULT, "Last-Event-ID", HEADER_MESSAGE)]
#[case::parameter(PARAMETER_FAULT, "lastEventId", PARAMETER_MESSAGE)]
fn each_cursor_fault_is_the_422_problem_with_one_format_violation_on_its_carrier(
    #[case] fault: CursorFault,
    #[case] carrier: &str,
    #[case] message: &str,
) {
    let problem = fault.violation();

    assert_eq!(
        serde_json::to_value(&problem).unwrap(),
        json!({
            "type": "/problems/validation-failed",
            "title": "Unprocessable Entity",
            "status": 422,
            "detail": "The request failed validation.",
            "violations": [{"propertyPath": carrier, "message": message, "code": "format"}],
        })
    );
    assert_eq!(
        violation(&problem),
        json!({"propertyPath": carrier, "message": message, "code": "format"})
    );
}

#[rstest]
#[case::text("abc")]
#[case::negative("-1")]
#[case::overflow("18446744073709551616")]
fn a_cursor_violation_never_holds_the_value(#[case] text: &str) {
    for fault in [
        read_cursor(Some(&header_value(text)), None).unwrap_err(),
        read_cursor(None, Some(text)).unwrap_err(),
    ] {
        let written = serde_json::to_string(&fault.violation()).unwrap();

        assert!(!written.contains(text), "{written}");
    }
}

// ---- documentation of the streaming routes ----

fn parameters<P: IntoParams>() -> Value {
    serde_json::to_value(P::into_params(|| None)).unwrap()
}

fn documented_types(required: bool, description: &str) -> Value {
    json!({
        "name": "types",
        "in": "query",
        "description": description,
        "required": required,
        "schema": {
            "type": "array",
            "items": {"type": "string", "minLength": 1, "maxLength": 128, "pattern": NAME_PATTERN},
            "minItems": 1,
            "maxItems": 100,
        },
        "style": "form",
        "explode": false,
        "example": ["load.test"],
    })
}

fn documented_cursor(name: &str, location: &str, description: &str) -> Value {
    json!({
        "name": name,
        "in": location,
        "description": description,
        "required": false,
        "schema": {"type": "string", "pattern": CURSOR_PATTERN},
        "example": "1043",
    })
}

fn documented_notification_cursor() -> Value {
    json!({
        "name": "notificationCursor",
        "in": "query",
        "description": NOTIFICATION_CURSOR_TEXT,
        "required": false,
        "schema": {"type": "string", "pattern": NOTIFICATION_CURSOR_PATTERN},
        "example": "n1.0123456789abcdef.1043",
    })
}

fn documented_scope(name: &str, description: &str, example: &str) -> Value {
    json!({
        "name": name,
        "in": "query",
        "description": description,
        "required": false,
        "schema": {
            "type": "string",
            "minLength": 1,
            "maxLength": 128,
            "pattern": "^[A-Za-z0-9._:-]+$",
        },
        "example": example,
    })
}

#[test]
fn the_stream_parameters_document_the_required_names_the_scope_and_the_cursor() {
    assert_eq!(
        parameters::<StreamParams>(),
        json!([
            documented_types(true, STREAM_TYPES),
            documented_scope("userId", USER_ID_TEXT, "5f2c9a1e"),
            documented_scope("projectId", PROJECT_ID_TEXT, "acme-web"),
            documented_cursor("lastEventId", "query", CURSOR_PARAMETER_TEXT),
            documented_notification_cursor(),
        ])
    );
}

#[test]
fn the_websocket_parameters_document_the_optional_names_the_scope_and_the_cursor() {
    assert_eq!(
        parameters::<WsParams>(),
        json!([
            documented_types(false, WS_TYPES),
            documented_scope("userId", USER_ID_TEXT, "5f2c9a1e"),
            documented_scope("projectId", PROJECT_ID_TEXT, "acme-web"),
            documented_cursor("lastEventId", "query", CURSOR_PARAMETER_TEXT),
            documented_notification_cursor(),
        ])
    );
}

#[test]
fn the_scope_descriptions_state_the_matching_rule_and_the_gateway() {
    for text in [USER_ID_TEXT, PROJECT_ID_TEXT] {
        assert!(text.contains("API gateway"), "{text}");
        assert!(text.contains("422"), "{text}");
        assert!(text.contains("`^[A-Za-z0-9._:-]+$`"), "{text}");
    }
    assert!(PROJECT_ID_TEXT.contains("only when both match"));
}

fn scope_violation(path: &str, code: &str) -> Value {
    json!({"propertyPath": path, "message": "", "code": code})
}

/// The violations of the 422 problem of `parse_scope`, with the messages cleared.
fn scope_violations(user: Option<&str>, project: Option<&str>) -> Value {
    let problem = parse_scope(user, project).unwrap_err();
    let mut body = serde_json::to_value(&problem).unwrap();
    assert_eq!(body["status"], 422, "{body}");
    let violations = body["violations"].as_array_mut().unwrap();
    for entry in violations.iter_mut() {
        assert!(
            entry["message"]
                .as_str()
                .is_some_and(|text| !text.is_empty())
        );
        entry["message"] = json!("");
    }
    Value::Array(violations.clone())
}

#[test]
fn no_scope_member_is_an_unscoped_subscription() {
    assert_eq!(parse_scope(None, None).unwrap(), Scope::default());
}

#[test]
fn a_valid_scope_keeps_each_id_as_given() {
    let scope = parse_scope(Some("u1"), Some("Acme:web.1_a-b")).unwrap();

    assert_eq!(scope.user.unwrap().as_str(), "u1");
    assert_eq!(scope.project.unwrap().as_str(), "Acme:web.1_a-b");
}

#[test]
fn one_member_alone_makes_a_scope() {
    let user = parse_scope(Some("u1"), None).unwrap();
    let project = parse_scope(None, Some("p1")).unwrap();

    assert!(user.user.is_some() && user.project.is_none());
    assert!(project.user.is_none() && project.project.is_some());
}

#[rstest]
#[case::empty_user(Some(""), None, json!([scope_violation("userId", "length")]))]
#[case::empty_project(None, Some(""), json!([scope_violation("projectId", "length")]))]
#[case::space_in_user(Some("a b"), None, json!([scope_violation("userId", "pattern")]))]
#[case::slash_in_project(None, Some("a/b"), json!([scope_violation("projectId", "pattern")]))]
#[case::both_faulty(
    Some(""),
    Some("a b"),
    json!([scope_violation("projectId", "pattern"), scope_violation("userId", "length")])
)]
#[case::valid_user_faulty_project(Some("u1"), Some("a b"), json!([scope_violation("projectId", "pattern")]))]
#[case::faulty_user_valid_project(Some("a b"), Some("p1"), json!([scope_violation("userId", "pattern")]))]
fn a_faulty_id_is_one_422_violation_on_its_parameter(
    #[case] user: Option<&str>,
    #[case] project: Option<&str>,
    #[case] expected: Value,
) {
    assert_eq!(scope_violations(user, project), expected);
}

#[test]
fn a_too_long_id_is_a_length_violation_that_never_echoes_the_value() {
    let long = "a".repeat(129);

    let problem = parse_scope(Some(&long), None).unwrap_err();

    let body = serde_json::to_string(&problem).unwrap();
    assert!(body.contains(r#""code":"length""#), "{body}");
    assert!(!body.contains(&long), "{body}");
}

#[test]
fn the_cursor_header_is_an_optional_header_with_the_grammar_of_the_cursor() {
    assert_eq!(
        parameters::<CursorHeader>(),
        json!([documented_cursor(
            "Last-Event-ID",
            "header",
            CURSOR_HEADER_TEXT
        )])
    );
}

fn documented_header(name: &str, description: &str, schema: &Value, example: &str) -> Value {
    json!({
        "name": name,
        "in": "header",
        "description": description,
        "required": true,
        "schema": schema,
        "example": example,
    })
}

#[test]
fn the_handshake_headers_are_required_with_the_values_the_upgrade_accepts() {
    assert_eq!(
        parameters::<HandshakeHeaders>(),
        json!([
            documented_header(
                "Connection",
                CONNECTION_TEXT,
                &json!({"type": "string", "pattern": "[Uu][Pp][Gg][Rr][Aa][Dd][Ee]"}),
                "Upgrade"
            ),
            documented_header(
                "Upgrade",
                UPGRADE_TEXT,
                &json!({"type": "string", "pattern": "^[Ww][Ee][Bb][Ss][Oo][Cc][Kk][Ee][Tt]$"}),
                "websocket"
            ),
            documented_header(
                "Sec-WebSocket-Version",
                VERSION_TEXT,
                &json!({"type": "string", "enum": ["13"]}),
                "13"
            ),
            documented_header(
                "Sec-WebSocket-Key",
                KEY_TEXT,
                &json!({"type": "string"}),
                "AAAAAAAAAAAAAAAAAAAAAA=="
            ),
        ])
    );
}

#[test]
fn the_parameter_texts_name_the_rules_and_what_the_schemas_cannot_express() {
    for text in [STREAM_TYPES, WS_TYPES] {
        assert!(
            text.contains("1 to 100 distinct event type names"),
            "{text}"
        );
        assert!(text.contains("A repeated name counts once"), "{text}");
        assert!(text.contains("cannot express"), "{text}");
        assert!(text.contains("given twice is the 400 problem"), "{text}");
        assert!(text.contains("the 422 problem"), "{text}");
    }
    assert!(WS_TYPES.contains("Optional"));
    assert!(CURSOR_PARAMETER_TEXT.contains("at most 18446744073709551615"));
    assert!(CURSOR_PARAMETER_TEXT.contains("leading zeros accepted"));
    assert!(CURSOR_HEADER_TEXT.contains("wins over a valid `lastEventId`"));
    assert!(CURSOR_HEADER_TEXT.contains("still the 400 problem of `lastEventId`"));
    assert!(CURSOR_PARAMETER_TEXT.contains("also beside a valid `Last-Event-ID` header"));
    for text in [CURSOR_HEADER_TEXT, CURSOR_PARAMETER_TEXT] {
        assert!(!text.contains("not read"), "{text}");
        assert!(!text.contains("is absent"), "{text}");
    }
    for text in [CONNECTION_TEXT, UPGRADE_TEXT, VERSION_TEXT, KEY_TEXT] {
        assert!(text.contains("400 problem"), "{text}");
    }
}

#[test]
fn the_name_pattern_is_the_grammar_of_the_event_type_schema() {
    let event_type = serde_json::to_value(EventTypeResponse::schema()).unwrap();

    assert_eq!(event_type["properties"]["name"]["pattern"], NAME_PATTERN);
    assert_eq!(NAME_PATTERN, "^[a-z][a-z0-9]*([._-][a-z0-9]+)*$");
}

#[test]
fn the_texts_of_the_parameters_state_the_limits_of_the_rules() {
    let names = format!(
        "1 to {} distinct event type names separated by commas",
        Subscription::MAX_TYPES
    );
    for text in [STREAM_TYPES, WS_TYPES] {
        assert!(text.contains(&names), "{text}");
    }
    let name = format!(
        "each of 1 to {} characters matching `{NAME_PATTERN}`",
        EventType::MAX_CHARS
    );
    assert!(STREAM_TYPES.contains(&name), "{STREAM_TYPES}");
    let largest = format!("at most {}", u64::MAX);
    assert!(
        CURSOR_PARAMETER_TEXT.contains(&largest),
        "{CURSOR_PARAMETER_TEXT}"
    );
}

#[test]
fn the_cursor_pattern_bounds_the_digits_at_the_largest_unsigned_64_bit_integer() {
    assert!(CURSOR_PATTERN.starts_with("^0*([0-9]{1,19}|"));
    assert!(CURSOR_PATTERN.ends_with("|1844674407370955161[0-5])$"));
    assert_eq!(u64::MAX.to_string(), "18446744073709551615");
}

fn event_object() -> Value {
    json!({
        "type": "object",
        "description": "The event object, the same on both streaming transports.",
        "required": ["id", "type", "occurredAt", "data"],
        "properties": {
            "id": {
                "type": "string",
                "format": "uuid",
                "description": "The envelope id the producer wrote, a UUID in lower case. It identifies the event, not its position: a client deduplicates by it.",
            },
            "type": {
                "type": "string",
                "description": "The event type name.",
                "minLength": 1,
                "maxLength": 128,
                "pattern": NAME_PATTERN,
            },
            "occurredAt": {
                "type": "string",
                "format": "date-time",
                "description": "The time the producer wrote, an RFC 3339 time in UTC with the suffix `Z` or `+00:00`, unchanged.",
            },
            "data": {"description": "The producer's data, any JSON value."},
            "cursor": {
                "type": "string",
                "description": super::EVENT_CURSOR_TEXT,
                "pattern": NOTIFICATION_CURSOR_PATTERN,
            },
        },
        "additionalProperties": false,
    })
}

/// The keys of an object in byte order.
fn sorted_keys(object: &Value) -> Vec<&str> {
    let mut keys: Vec<&str> = object
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    keys
}

#[test]
fn the_frame_schema_is_one_event_whose_data_is_the_event_object_as_json() {
    let schema = serde_json::to_value(SseFrame::schema()).unwrap();

    assert_eq!(SseFrame::name(), "SseFrame");
    assert_eq!(schema["type"], "object");
    assert!(
        schema["description"]
            .as_str()
            .unwrap()
            .contains("keep-alive")
    );
    assert_eq!(schema["required"], json!(["event", "data"]));
    assert!(
        schema["properties"]["id"]["description"]
            .as_str()
            .unwrap()
            .contains("absent"),
        "the id line is absent from a frame after behind, a skip or a view change"
    );
    let properties = &schema["properties"];
    assert_eq!(
        properties.as_object().unwrap().keys().collect::<Vec<_>>(),
        ["data", "event", "id"]
    );
    let event = &properties["event"];
    assert_eq!(
        sorted_keys(event),
        [
            "description",
            "examples",
            "maxLength",
            "minLength",
            "pattern",
            "type"
        ]
    );
    assert_eq!(event["type"], "string");
    assert_eq!(event["minLength"], 1);
    assert_eq!(event["maxLength"], EventType::MAX_CHARS);
    assert_eq!(event["pattern"], NAME_PATTERN);
    assert_eq!(event["examples"], json!([EXAMPLE_TYPE]));
    assert!(
        event["description"]
            .as_str()
            .unwrap()
            .contains("EventSource")
    );
    let id = &properties["id"];
    assert_eq!(
        sorted_keys(id),
        [
            "description",
            "examples",
            "maxLength",
            "minLength",
            "pattern",
            "type"
        ]
    );
    assert_eq!(id["type"], "string");
    assert_eq!(id["minLength"], 1);
    assert_eq!(id["maxLength"], u64::MAX.to_string().len());
    assert_eq!(id["pattern"], "^(0|[1-9][0-9]*)$");
    assert_eq!(id["examples"], json!([EXAMPLE_CURSOR]));
    assert!(id["description"].as_str().unwrap().contains("resumes"));
    assert_eq!(
        properties["data"],
        json!({
            "type": "string",
            "description": "The event object as one line of compact JSON: `id`, `type`, `occurredAt` and `data`, in this order.",
            "contentMediaType": "application/json",
            "contentSchema": event_object(),
            "examples": [EXAMPLE_EVENT],
        })
    );
}

#[test]
fn the_catch_up_frame_schema_is_the_event_name_and_a_signal_as_json_without_an_id() {
    let schema = serde_json::to_value(super::SseCatchUpFrame::schema()).unwrap();

    assert_eq!(super::SseCatchUpFrame::name(), "SseCatchUpFrame");
    assert_eq!(schema["required"], json!(["event", "data"]));
    let properties = &schema["properties"];
    assert_eq!(
        properties.as_object().unwrap().keys().collect::<Vec<_>>(),
        ["data", "event"]
    );
    assert_eq!(properties["event"]["enum"], json!(["CatchUp"]));
    assert_eq!(properties["event"]["examples"], json!(["CatchUp"]));
    assert!(
        EventType::new("CatchUp".to_owned()).is_err(),
        "an event type name is lower case, so no event frame can be mistaken for a signal"
    );
    let data = &properties["data"];
    assert_eq!(data["contentMediaType"], "application/json");
    assert_eq!(data["examples"], json!([super::EXAMPLE_SIGNAL]));
    let signals = data["contentSchema"]["oneOf"].as_array().unwrap();
    let shapes: Vec<(&Value, Vec<&str>)> = signals
        .iter()
        .map(|signal| {
            (
                &signal["properties"]["status"]["enum"][0],
                signal["required"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|name| name.as_str().unwrap())
                    .collect(),
            )
        })
        .collect();
    assert_eq!(
        shapes,
        [
            (&json!("live"), vec!["status", "retentionGap", "cursor"]),
            (&json!("behind"), vec!["status", "cursor"]),
            (&json!("reset"), vec!["status"]),
        ]
    );
    for signal in signals {
        assert_eq!(signal["additionalProperties"], false);
    }
    assert_eq!(
        signals[0]["properties"]["cursor"]["pattern"],
        NOTIFICATION_CURSOR_PATTERN
    );
    assert_eq!(signals[0]["properties"]["retentionGap"]["type"], "boolean");
}

#[test]
fn the_stream_frame_is_an_event_frame_or_a_catch_up_frame() {
    let schema = serde_json::to_value(super::SseStreamFrame::schema()).unwrap();

    assert_eq!(super::SseStreamFrame::name(), "SseStreamFrame");
    let alternatives: Vec<&Value> = schema["oneOf"]
        .as_array()
        .unwrap()
        .iter()
        .map(|alternative| &alternative["$ref"])
        .collect();
    assert_eq!(
        alternatives,
        [
            "#/components/schemas/SseFrame",
            "#/components/schemas/SseCatchUpFrame"
        ]
    );
}

#[test]
fn the_example_event_is_an_event_object_of_the_load_test_type() {
    let example: Value = serde_json::from_str(EXAMPLE_EVENT).unwrap();

    let mut members: Vec<&String> = example.as_object().unwrap().keys().collect();
    members.sort_unstable();
    assert_eq!(members, ["data", "id", "occurredAt", "type"]);
    assert!(EXAMPLE_EVENT.starts_with(r#"{"id":"#));
    assert_eq!(example["type"], "load.test");
    assert_eq!(
        serde_json::to_string(&example).unwrap().len(),
        EXAMPLE_EVENT.len()
    );
}

// ---- the notification cursor ----

fn violations_of(problem: &Problem) -> Vec<(String, String)> {
    let body = serde_json::to_value(problem).unwrap();
    body["violations"]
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

fn scope_of(user: Option<&str>) -> Scope {
    parse_scope(user, None).unwrap()
}

#[rstest]
#[case::absent(None)]
fn without_the_parameter_there_is_no_catch_up(#[case] raw: Option<&str>) {
    assert_eq!(
        parse_notification_cursor(&scope_of(Some("u1")), raw).unwrap(),
        None
    );
    assert_eq!(
        parse_notification_cursor(&scope_of(None), raw).unwrap(),
        None
    );
}

#[rstest]
#[case::origin("0")]
#[case::cursor("n1.0123456789abcdef.1043")]
#[case::largest_key("n1.0123456789abcdef.9007199254740991")]
fn a_well_formed_cursor_of_a_user_is_the_catch_up_of_that_user(#[case] raw: &str) {
    let (owner, cursor) = parse_notification_cursor(&scope_of(Some("u1")), Some(raw))
        .unwrap()
        .unwrap();

    assert_eq!(owner.as_str(), "u1");
    assert_eq!(cursor.as_str(), raw);
}

#[rstest]
#[case::empty("")]
#[case::decimal("5")]
#[case::leading_zero("00")]
#[case::short_epoch("n1.0123.5")]
#[case::upper_case_epoch("n1.0123456789ABCDEF.5")]
#[case::beyond_the_key("n1.0123456789abcdef.9007199254740992")]
fn a_malformed_cursor_is_one_format_violation_on_the_parameter(#[case] raw: &str) {
    let problem = parse_notification_cursor(&scope_of(Some("u1")), Some(raw)).unwrap_err();

    assert_eq!(problem.status, StatusCode::UNPROCESSABLE_ENTITY.as_u16());
    assert_eq!(
        violations_of(&problem),
        [("notificationCursor".to_owned(), "format".to_owned())]
    );
    assert!(!serde_json::to_string(&problem).unwrap().contains("n1.0123"));
}

#[test]
fn a_cursor_without_a_user_is_one_required_violation_on_the_user() {
    let problem = parse_notification_cursor(&scope_of(None), Some("0")).unwrap_err();

    assert_eq!(problem.status, StatusCode::CONFLICT.as_u16());
    assert_eq!(problem.title, "Conflict");

    assert_eq!(
        violations_of(&problem),
        [("userId".to_owned(), "required".to_owned())]
    );
}

#[test]
fn a_malformed_cursor_without_a_user_is_both_violations_by_property_path() {
    let problem = parse_notification_cursor(&scope_of(None), Some("x")).unwrap_err();

    assert_eq!(problem.status, StatusCode::UNPROCESSABLE_ENTITY.as_u16());
    assert_eq!(
        violations_of(&problem),
        [
            ("notificationCursor".to_owned(), "format".to_owned()),
            ("userId".to_owned(), "required".to_owned()),
        ]
    );
}

#[test]
fn the_notification_cursor_is_documented_with_the_missing_cases() {
    for text in ["422", "409", "503", "reset", "`userId`"] {
        assert!(NOTIFICATION_CURSOR_TEXT.contains(text), "{text}");
    }
}
