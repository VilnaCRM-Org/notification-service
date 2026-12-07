//! Tests of the envelope parser: the event object of FR-18 and the reject reasons of FR-19.

use std::time::{Duration, UNIX_EPOCH};

use event_stream_domain::{EventType, Offset, Scope, ScopeId, Sequence, StoredEvent};
use rstest::rstest;
use serde::Serialize;
use serde::de::Expected;
use uuid::Uuid;

use super::{EnvelopeVisitor, RejectReason, check_members, occurred_at_time, parse_event};

const MAX_BYTES: usize = 65_536;
const ID: &str = "8F14E45F-CEEA-467F-A8F4-3D1B5C4E1A2B";
const LOWER_ID: &str = "8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b";
const TYPE: &str = "user.created";
const AT: &str = "2026-11-14T10:00:00Z";

/// The event object written by `serde_json` from a struct whose fields are in the order of FR-18.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ExpectedEvent<'a, D> {
    id: &'a str,
    r#type: &'a str,
    occurred_at: &'a str,
    data: D,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct UserData<'a> {
    user_id: &'a str,
}

/// A record value with the four members, in this order, written compactly.
fn envelope(id: &str, event_type: &str, occurred_at: &str, data: &str) -> String {
    format!(r#"{{"id":"{id}","type":"{event_type}","occurredAt":"{occurred_at}","data":{data}}}"#)
}

fn parse(value: &str) -> Result<StoredEvent, RejectReason> {
    parse_event(Offset::new(7), Some(value.as_bytes()), MAX_BYTES)
}

#[test]
fn a_valid_value_becomes_the_event_object_with_the_sequence_after_its_offset() {
    let value = r#"{"id":"8F14E45F-CEEA-467F-A8F4-3D1B5C4E1A2B","type":"user.created","occurredAt":"2026-11-14T10:00:00Z","data":{"userId":"5f2c"},"extra":1}"#;

    let event = parse_event(Offset::new(1042), Some(value.as_bytes()), MAX_BYTES).unwrap();

    let expected = serde_json::to_string(&ExpectedEvent {
        id: LOWER_ID,
        r#type: TYPE,
        occurred_at: AT,
        data: UserData { user_id: "5f2c" },
    })
    .unwrap();
    assert_eq!(
        expected,
        r#"{"id":"8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b","type":"user.created","occurredAt":"2026-11-14T10:00:00Z","data":{"userId":"5f2c"}}"#
    );
    assert_eq!(
        event,
        StoredEvent {
            sequence: Sequence::new(1043).unwrap(),
            id: Uuid::try_parse(LOWER_ID).unwrap(),
            event_type: EventType::new(TYPE.to_owned()).unwrap(),
            scope: Scope::default(),
            json: expected,
        }
    );
}

#[test]
fn the_record_at_offset_zero_has_sequence_one() {
    let event = parse_event(
        Offset::new(0),
        Some(envelope(ID, TYPE, AT, "1").as_bytes()),
        MAX_BYTES,
    )
    .unwrap();

    assert_eq!(event.sequence, Sequence::new(1).unwrap());
}

#[test]
fn a_lower_case_id_is_accepted_and_kept() {
    let event = parse(&envelope(LOWER_ID, TYPE, AT, "1")).unwrap();

    assert_eq!(event.id, Uuid::try_parse(ID).unwrap());
    assert_eq!(event.json, envelope(LOWER_ID, TYPE, AT, "1"));
}

#[test]
fn white_space_around_the_members_is_removed_and_their_order_does_not_matter() {
    let value = format!(
        " {{ \"data\" : 1 ,\n \"occurredAt\" : \"{AT}\" , \"type\" : \"{TYPE}\" , \"id\" : \"{ID}\" }} "
    );

    assert_eq!(
        parse(&value).unwrap().json,
        envelope(LOWER_ID, TYPE, AT, "1")
    );
}

#[test]
fn a_member_name_written_with_an_escape_is_read_as_the_name_it_stands_for() {
    let value = format!(r#"{{"\u0069d":"{ID}","type":"{TYPE}","occurredAt":"{AT}","data":1}}"#);

    assert_eq!(
        parse(&value).unwrap().json,
        envelope(LOWER_ID, TYPE, AT, "1")
    );
}

#[rstest]
#[case::object(r#"{ "a" : 1 , "b" : [ true , null ] }"#, r#"{"a":1,"b":[true,null]}"#)]
#[case::empty_object("{ }", "{}")]
#[case::array(r#"[ 1 , "x y" , { "c" : "d" } ]"#, r#"[1,"x y",{"c":"d"}]"#)]
#[case::empty_array("[ ]", "[]")]
#[case::string(r#" "a \"quoted\" \\ text\n" "#, r#""a \"quoted\" \\ text\n""#)]
#[case::integer(" 42 ", "42")]
#[case::negative_decimal(" -12.5 ", "-12.5")]
#[case::true_value(" true ", "true")]
#[case::false_value(" false ", "false")]
#[case::null_value(" null ", "null")]
fn data_of_every_json_type_is_forwarded_equal_without_white_space_outside_strings(
    #[case] data: &str,
    #[case] forwarded: &str,
) {
    let event = parse(&envelope(ID, TYPE, AT, data)).unwrap();

    assert_eq!(event.json, envelope(LOWER_ID, TYPE, AT, forwarded));
}

#[test]
fn a_value_of_exactly_max_bytes_is_judged_by_the_other_rules() {
    let valid = envelope(ID, TYPE, AT, "1");
    let invalid = envelope(ID, "Bad", AT, "1");

    let accepted = parse_event(Offset::new(3), Some(valid.as_bytes()), valid.len());
    let rejected = parse_event(Offset::new(3), Some(invalid.as_bytes()), invalid.len());

    assert_eq!(accepted.unwrap().json, envelope(LOWER_ID, TYPE, AT, "1"));
    assert_eq!(rejected, Err(RejectReason::Type));
}

#[test]
fn a_value_one_byte_above_max_bytes_is_rejected_for_its_size_before_it_is_parsed() {
    let valid = envelope(ID, TYPE, AT, "1");
    let valid_with_a_trailing_space = format!("{valid} ");
    let not_utf_8 = [0xff_u8; 11];

    let too_large = parse_event(
        Offset::new(3),
        Some(valid_with_a_trailing_space.as_bytes()),
        valid.len(),
    );
    let unparsed = parse_event(Offset::new(3), Some(&not_utf_8), 10);

    assert_eq!(too_large, Err(RejectReason::TooLarge));
    assert_eq!(unparsed, Err(RejectReason::TooLarge));
}

#[test]
fn a_missing_value_is_rejected_before_its_size_is_checked() {
    assert_eq!(
        parse_event(Offset::new(3), None, MAX_BYTES),
        Err(RejectReason::Missing)
    );
    assert_eq!(
        parse_event(Offset::new(3), None, 0),
        Err(RejectReason::Missing)
    );
}

#[test]
fn a_value_that_is_not_utf_8_is_rejected_even_inside_a_member_that_is_ignored() {
    let mut value = envelope(ID, TYPE, AT, "1").into_bytes();
    value.pop();
    value.extend_from_slice(br#","extra":"x"#);
    value.push(0xff);
    value.extend_from_slice(br#""}"#);

    assert_eq!(
        parse_event(Offset::new(3), Some(&value), MAX_BYTES),
        Err(RejectReason::Shape)
    );
}

#[rstest]
#[case::empty("")]
#[case::not_json("not json")]
#[case::truncated(r#"{"id":"8F14E45F-CEEA-467F-A8F4-3D1B5C4E1A2B","type":"user.created""#)]
#[case::trailing_characters(&format!("{} x", envelope(ID, TYPE, AT, "1")))]
#[case::array(&format!("[{}]", envelope(ID, TYPE, AT, "1")))]
#[case::string(r#""text""#)]
#[case::number("42")]
#[case::null("null")]
#[case::duplicate_id(&format!(r#"{{"id":"{ID}","id":"{ID}","type":"{TYPE}","occurredAt":"{AT}","data":1}}"#))]
#[case::duplicate_escaped_name(&format!(r#"{{"id":"{ID}","\u0069d":"{ID}","type":"{TYPE}","occurredAt":"{AT}","data":1}}"#))]
#[case::duplicate_type(&format!(r#"{{"id":"{ID}","type":"{TYPE}","type":"{TYPE}","occurredAt":"{AT}","data":1}}"#))]
#[case::duplicate_occurred_at(&format!(r#"{{"id":"{ID}","type":"{TYPE}","occurredAt":"{AT}","occurredAt":"{AT}","data":1}}"#))]
#[case::duplicate_data(&format!(r#"{{"id":"{ID}","type":"{TYPE}","occurredAt":"{AT}","data":1,"data":1}}"#))]
#[case::duplicate_ignored_member(&format!(r#"{{"x":1,"id":"{ID}","type":"{TYPE}","occurredAt":"{AT}","data":1,"x":2}}"#))]
#[case::missing_id(&format!(r#"{{"type":"{TYPE}","occurredAt":"{AT}","data":1}}"#))]
#[case::number_id(&format!(r#"{{"id":42,"type":"{TYPE}","occurredAt":"{AT}","data":1}}"#))]
#[case::null_id(&format!(r#"{{"id":null,"type":"{TYPE}","occurredAt":"{AT}","data":1}}"#))]
#[case::missing_type(&format!(r#"{{"id":"{ID}","occurredAt":"{AT}","data":1}}"#))]
#[case::array_type(&format!(r#"{{"id":"{ID}","type":["{TYPE}"],"occurredAt":"{AT}","data":1}}"#))]
#[case::missing_occurred_at(&format!(r#"{{"id":"{ID}","type":"{TYPE}","data":1}}"#))]
#[case::number_occurred_at(&format!(r#"{{"id":"{ID}","type":"{TYPE}","occurredAt":0,"data":1}}"#))]
#[case::missing_data(&format!(r#"{{"id":"{ID}","type":"{TYPE}","occurredAt":"{AT}"}}"#))]
#[case::nothing_but_ignored_members(r#"{"extra":1}"#)]
fn a_value_that_is_not_an_object_with_the_four_members_once_is_rejected_as_its_shape(
    #[case] value: &str,
) {
    assert_eq!(parse(value), Err(RejectReason::Shape));
}

#[rstest]
#[case::simple("8f14e45fceea467fa8f43d1b5c4e1a2b")]
#[case::braced("{8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b}")]
#[case::urn("urn:uuid:8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b")]
#[case::not_hexadecimal("8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2g")]
#[case::hyphen_misplaced("8f14e45fc-eea-467f-a8f4-3d1b5c4e1a2b")]
#[case::too_short("8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2")]
#[case::too_long("8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2bb")]
#[case::empty("")]
fn an_id_that_is_not_a_hyphenated_uuid_is_rejected_as_the_id(#[case] id: &str) {
    assert_eq!(parse(&envelope(id, TYPE, AT, "1")), Err(RejectReason::Id));
}

#[rstest]
#[case::empty("")]
#[case::upper_case("User.Created")]
#[case::separator_at_the_end("user.")]
#[case::digit_first("1user")]
#[case::too_long(&"a".repeat(129))]
fn a_type_that_breaks_the_name_rules_is_rejected_as_the_type(#[case] event_type: &str) {
    assert_eq!(
        parse(&envelope(ID, event_type, AT, "1")),
        Err(RejectReason::Type)
    );
}

#[rstest]
#[case::other_offset("2026-11-14T10:00:00+01:00")]
#[case::negative_zero_offset("2026-11-14T10:00:00-00:00")]
#[case::no_suffix("2026-11-14T10:00:00")]
#[case::lower_case_suffix("2026-11-14T10:00:00z")]
#[case::lower_case_separator("2026-11-14t10:00:00Z")]
#[case::space_separator("2026-11-14 10:00:00Z")]
#[case::year_1969("1969-12-31T23:59:59Z")]
#[case::month_13("2026-13-14T10:00:00Z")]
#[case::day_32("2026-11-32T10:00:00Z")]
#[case::hour_24("2026-11-14T24:00:00Z")]
#[case::date_only("2026-11-14Z")]
#[case::empty("")]
#[case::suffix_only("Z")]
#[case::dot_without_digits("2026-11-14T10:00:00.Z")]
#[case::letter_in_the_fraction("2026-11-14T10:00:00.1x+00:00")]
#[case::text_between_seconds_and_suffix("2026-11-14T10:00:00ZabcZ")]
#[case::quote_between_seconds_and_suffix(r#"2026-11-14T10:00:00Z\"Z"#)]
#[case::offset_text_before_the_suffix("2026-11-14T10:00:00.1+abcdZ")]
#[case::both_suffixes("2026-11-14T10:00:00+00:00Z")]
fn an_occurred_at_that_is_not_a_utc_rfc_3339_time_from_1970_to_9999_is_rejected(
    #[case] occurred_at: &str,
) {
    assert_eq!(
        parse(&envelope(ID, TYPE, occurred_at, "1")),
        Err(RejectReason::OccurredAt)
    );
}

#[rstest]
#[case::first_second_of_1970("1970-01-01T00:00:00Z")]
#[case::last_second_of_9999("9999-12-31T23:59:59Z")]
#[case::plus_zero_offset("2026-11-14T10:00:00+00:00")]
#[case::fraction_with_z("2026-11-14T10:00:00.123Z")]
#[case::fraction_with_plus_zero_offset("2026-11-14T10:00:00.5+00:00")]
fn an_occurred_at_in_utc_from_1970_to_9999_is_forwarded_as_written(#[case] occurred_at: &str) {
    let event = parse(&envelope(ID, TYPE, occurred_at, "1")).unwrap();

    assert_eq!(event.json, envelope(LOWER_ID, TYPE, occurred_at, "1"));
}

#[rstest]
#[case::leap_second_at_any_minute("2026-11-14T10:00:60Z")]
#[case::leap_second_at_the_end_of_9999("9999-12-31T23:59:60Z")]
#[case::leap_day_of_2024("2024-02-29T10:00:00Z")]
#[case::leap_day_of_2000("2000-02-29T10:00:00Z")]
#[case::last_day_of_november("2026-11-30T10:00:00Z")]
#[case::last_second_of_a_year_with_plus_zero_offset("2026-12-31T23:59:59+00:00")]
#[case::fraction_of_10_digits("2026-11-14T10:00:00.1234567890Z")]
#[case::fraction_of_30_digits("2026-11-14T10:00:00.123456789012345678901234567890Z")]
#[case::year_1970("1970-06-15T12:30:30Z")]
#[case::month_1("2026-01-14T10:00:00Z")]
#[case::month_12("2026-12-14T10:00:00Z")]
#[case::day_1("2026-11-01T10:00:00Z")]
#[case::hour_23("2026-11-14T23:00:00Z")]
#[case::minute_59("2026-11-14T10:59:00Z")]
#[case::second_60("2026-06-30T23:59:60Z")]
#[case::last_day_of_january("2026-01-31T10:00:00Z")]
#[case::last_day_of_february_in_2026("2026-02-28T10:00:00Z")]
#[case::last_day_of_february_in_2024("2024-02-29T23:59:59Z")]
#[case::last_day_of_march("2026-03-31T10:00:00Z")]
#[case::last_day_of_april("2026-04-30T10:00:00Z")]
#[case::last_day_of_may("2026-05-31T10:00:00Z")]
#[case::last_day_of_june("2026-06-30T10:00:00Z")]
#[case::last_day_of_july("2026-07-31T10:00:00Z")]
#[case::last_day_of_august("2026-08-31T10:00:00Z")]
#[case::last_day_of_september("2026-09-30T10:00:00Z")]
#[case::last_day_of_october("2026-10-31T10:00:00Z")]
#[case::last_day_of_december("2026-12-31T10:00:00Z")]
fn an_occurred_at_on_a_day_of_the_calendar_is_forwarded_as_written(#[case] occurred_at: &str) {
    let event = parse(&envelope(ID, TYPE, occurred_at, "1")).unwrap();

    assert_eq!(event.json, envelope(LOWER_ID, TYPE, occurred_at, "1"));
}

#[rstest]
#[case::second_61("2026-11-14T10:00:61Z")]
#[case::minute_60("2026-11-14T10:60:00Z")]
#[case::hour_24_at_the_end_of_a_year("2026-12-31T24:00:00Z")]
#[case::day_31_of_november("2026-11-31T10:00:00Z")]
#[case::day_31_of_april("2026-04-31T10:00:00Z")]
#[case::leap_day_of_2026("2026-02-29T10:00:00Z")]
#[case::leap_day_of_2100("2100-02-29T10:00:00Z")]
#[case::day_30_of_february_in_2024("2024-02-30T10:00:00Z")]
#[case::month_0("2026-00-14T10:00:00Z")]
#[case::month_13_on_its_first_day("2026-13-01T10:00:00Z")]
#[case::day_0("2026-11-00T10:00:00Z")]
#[case::year_0("0000-01-01T00:00:00Z")]
#[case::year_1969("1969-06-15T12:30:30Z")]
#[case::other_offset_with_minutes("2026-11-14T10:00:00+05:30")]
#[case::day_after_the_last_of_january("2026-01-32T10:00:00Z")]
#[case::day_after_the_last_of_march("2026-03-32T10:00:00Z")]
#[case::day_after_the_last_of_may("2026-05-32T10:00:00Z")]
#[case::day_after_the_last_of_june("2026-06-31T10:00:00Z")]
#[case::day_after_the_last_of_july("2026-07-32T10:00:00Z")]
#[case::day_after_the_last_of_august("2026-08-32T10:00:00Z")]
#[case::day_after_the_last_of_september("2026-09-31T10:00:00Z")]
#[case::day_after_the_last_of_october("2026-10-32T10:00:00Z")]
#[case::day_after_the_last_of_december("2026-12-32T10:00:00Z")]
#[case::letter_in_the_year("2O26-11-14T10:00:00Z")]
#[case::letter_in_the_month("2026-1x-14T10:00:00Z")]
#[case::letter_in_the_day("2026-11-1xT10:00:00Z")]
#[case::letter_in_the_hour("2026-11-14T1x:00:00Z")]
#[case::letter_in_the_minute("2026-11-14T10:0x:00Z")]
#[case::letter_in_the_second("2026-11-14T10:00:0xZ")]
#[case::wrong_separator_after_the_year("2026/11-14T10:00:00Z")]
#[case::wrong_separator_after_the_month("2026-11/14T10:00:00Z")]
#[case::wrong_separator_after_the_day("2026-11-14_10:00:00Z")]
#[case::wrong_separator_after_the_hour("2026-11-14T10.00:00Z")]
#[case::wrong_separator_after_the_minute("2026-11-14T10:00.00Z")]
#[case::digit_in_place_of_a_separator("2026011-14T10:00:00Z")]
#[case::sign_in_place_of_the_last_digit_of_the_year("197+-11-14T10:00:00Z")]
#[case::sign_inside_the_month("2026-+1-14T10:00:00Z")]
#[case::sign_inside_the_day("2026-11-+4T10:00:00Z")]
#[case::sign_inside_the_hour("2026-11-14T+1:00:00Z")]
#[case::sign_inside_the_minute("2026-11-14T10:+0:00Z")]
#[case::sign_inside_the_second("2026-11-14T10:00:+0Z")]
#[case::full_width_digit_shifts_the_layout("\u{ff12}026-11-14T10:00:00Z")]
#[case::full_width_digit_in_place_of_two_digits_of_the_year("\u{ff12}6-11-14T10:00:00Z")]
fn an_occurred_at_outside_the_calendar_or_its_layout_is_rejected(#[case] occurred_at: &str) {
    assert_eq!(
        parse(&envelope(ID, TYPE, occurred_at, "1")),
        Err(RejectReason::OccurredAt)
    );
}

#[rstest]
#[case::missing(RejectReason::Missing, "missing value")]
#[case::too_large(RejectReason::TooLarge, "value too large")]
#[case::shape(RejectReason::Shape, "not a JSON object with the envelope members")]
#[case::id(RejectReason::Id, "invalid id")]
#[case::event_type(RejectReason::Type, "invalid type")]
#[case::occurred_at(RejectReason::OccurredAt, "invalid occurredAt")]
#[case::scope(RejectReason::Scope, "invalid scope")]
fn every_reason_is_a_fixed_text_that_holds_no_member_value(
    #[case] reason: RejectReason,
    #[case] text: &str,
) {
    assert_eq!(reason.to_string(), text);
}

#[test]
fn the_reader_of_the_envelope_names_what_it_expects() {
    let expected: &dyn Expected = &EnvelopeVisitor;

    assert_eq!(expected.to_string(), "an envelope object");
}

#[test]
fn every_reject_reason_has_its_own_fixed_snake_case_label() {
    let labels: Vec<&str> = RejectReason::ALL
        .iter()
        .map(|reason| reason.label())
        .collect();

    assert_eq!(
        labels,
        [
            "missing_value",
            "value_too_large",
            "shape",
            "invalid_id",
            "invalid_type",
            "invalid_occurred_at",
            "invalid_scope"
        ]
    );
}

// ----- scope members ---------------------------------------------------------------------------

/// A record value with the four members and the extra members `extra`, written as JSON members.
fn scoped(extra: &str) -> String {
    format!(r#"{{"id":"{ID}","type":"{TYPE}","occurredAt":"{AT}","data":{{"n":1}},{extra}}}"#)
}

fn id(value: &str) -> ScopeId {
    ScopeId::new(value.to_owned()).unwrap()
}

#[test]
fn a_value_without_scope_members_has_no_scope() {
    let event = parse(&envelope(ID, TYPE, AT, "1")).unwrap();

    assert_eq!(event.scope, Scope::default());
}

#[rstest]
#[case::user_only(r#""userId":"u1""#, Some("u1"), None)]
#[case::project_only(r#""projectId":"p1""#, None, Some("p1"))]
#[case::both(r#""userId":"u1","projectId":"p1""#, Some("u1"), Some("p1"))]
#[case::both_reversed(r#""projectId":"p1","userId":"u1""#, Some("u1"), Some("p1"))]
#[case::every_allowed_character(r#""userId":"A-z_0.9:x""#, Some("A-z_0.9:x"), None)]
fn the_scope_members_become_the_scope_of_the_event(
    #[case] members: &str,
    #[case] user: Option<&str>,
    #[case] project: Option<&str>,
) {
    let event = parse(&scoped(members)).unwrap();

    assert_eq!(event.scope, Scope::new(user.map(id), project.map(id)));
}

#[test]
fn the_scope_is_not_part_of_the_event_object() {
    let event = parse(&scoped(r#""userId":"u1","projectId":"p1""#)).unwrap();

    assert_eq!(event.json, envelope(LOWER_ID, TYPE, AT, r#"{"n":1}"#));
}

#[test]
fn a_scope_id_of_exactly_128_characters_is_accepted() {
    let long = "a".repeat(128);

    let event = parse(&scoped(&format!(r#""userId":"{long}""#))).unwrap();

    assert_eq!(event.scope, Scope::new(Some(id(&long)), None));
}

#[rstest]
#[case::empty_user(r#""userId":"""#)]
#[case::empty_project(r#""projectId":"""#)]
#[case::too_long_user(&format!(r#""userId":"{}""#, "a".repeat(129)))]
#[case::too_long_project(&format!(r#""projectId":"{}""#, "a".repeat(129)))]
#[case::space(r#""userId":"a b""#)]
#[case::slash(r#""projectId":"a/b""#)]
#[case::non_ascii(r#""userId":"\u00e9""#)]
#[case::control_character(r#""userId":"a\nb""#)]
#[case::null_user(r#""userId":null"#)]
#[case::null_project(r#""projectId":null"#)]
#[case::number(r#""userId":5"#)]
#[case::boolean(r#""projectId":true"#)]
#[case::array(r#""userId":["u1"]"#)]
#[case::object(r#""projectId":{"id":"p1"}"#)]
#[case::valid_user_and_invalid_project(r#""userId":"u1","projectId":"a b""#)]
#[case::invalid_user_and_valid_project(r#""userId":"a b","projectId":"p1""#)]
fn a_malformed_scope_member_rejects_the_record(#[case] members: &str) {
    assert_eq!(parse(&scoped(members)), Err(RejectReason::Scope));
}

#[test]
fn a_scope_member_name_that_occurs_twice_is_a_malformed_value() {
    assert_eq!(
        parse(&scoped(r#""userId":"u1","userId":"u1""#)),
        Err(RejectReason::Shape)
    );
}

#[test]
fn the_other_rules_are_checked_before_the_scope() {
    let value =
        format!(r#"{{"id":"{ID}","type":"Bad","occurredAt":"{AT}","data":1,"userId":"a b"}}"#);

    assert_eq!(parse(&value), Err(RejectReason::Type));
}

#[test]
fn member_names_of_the_scope_are_case_sensitive() {
    let event = parse(&scoped(r#""userid":"a b","PROJECTID":5"#)).unwrap();

    assert_eq!(event.scope, Scope::default());
}

#[test]
fn the_shared_member_checks_return_the_id_and_the_type_and_name_the_first_broken_rule() {
    let (id, event_type) = check_members(ID, TYPE.to_owned(), AT).unwrap();

    assert_eq!(id, Uuid::try_parse(LOWER_ID).unwrap());
    assert_eq!(event_type.as_str(), TYPE);
    assert_eq!(
        check_members("x", "Bad".to_owned(), "x").unwrap_err(),
        RejectReason::Id
    );
    assert_eq!(
        check_members(ID, "Bad".to_owned(), "x").unwrap_err(),
        RejectReason::Type
    );
    assert_eq!(
        check_members(ID, TYPE.to_owned(), "x").unwrap_err(),
        RejectReason::OccurredAt
    );
}

#[rstest]
#[case::epoch("1970-01-01T00:00:00Z", 0, 0)]
#[case::offset_suffix("1970-01-01T00:00:01+00:00", 1, 0)]
#[case::end_of_first_day("1970-01-01T23:59:59Z", 86_399, 0)]
#[case::second_day("1970-01-02T00:00:00Z", 86_400, 0)]
#[case::february("1970-02-01T00:00:00Z", 2_678_400, 0)]
#[case::first_leap_day("1972-02-29T00:00:00Z", 68_169_600, 0)]
#[case::after_a_leap_year("1973-01-01T00:00:00Z", 94_694_400, 0)]
#[case::not_leap_century("2100-03-01T00:00:00Z", 4_107_542_400, 0)]
#[case::leap_century("2000-03-01T00:00:00Z", 951_868_800, 0)]
#[case::recent("2026-11-14T10:00:00Z", 1_794_650_400, 0)]
#[case::time_of_day("2026-11-14T10:20:30Z", 1_794_651_630, 0)]
#[case::leap_second("1970-01-01T00:00:60Z", 60, 0)]
#[case::millis("1970-01-01T00:00:01.5Z", 1, 500_000_000)]
#[case::micros("1970-01-01T00:00:01.000001Z", 1, 1_000)]
#[case::nine_digits("1970-01-01T00:00:01.123456789+00:00", 1, 123_456_789)]
#[case::cut_after_nine_digits("1970-01-01T00:00:01.1234567891Z", 1, 123_456_789)]
#[case::one_digit("1970-01-01T00:00:00.9Z", 0, 900_000_000)]
fn occurred_at_time_reads_the_instant_to_the_nanosecond(
    #[case] text: &str,
    #[case] seconds: u64,
    #[case] nanos: u32,
) {
    assert_eq!(
        occurred_at_time(text),
        UNIX_EPOCH.checked_add(Duration::new(seconds, nanos))
    );
}

#[rstest]
#[case::empty("")]
#[case::not_a_time("yesterday")]
#[case::local_offset("2026-11-14T10:00:00+01:00")]
#[case::no_suffix("2026-11-14T10:00:00")]
#[case::before_the_epoch("1969-12-31T23:59:59Z")]
#[case::no_such_day("2026-02-30T10:00:00Z")]
#[case::dot_without_digits("2026-11-14T10:00:00.Z")]
fn occurred_at_time_is_none_for_a_text_that_is_not_a_utc_time(#[case] text: &str) {
    assert_eq!(occurred_at_time(text), None);
}

#[test]
fn occurred_at_time_reads_the_last_year_of_the_calendar() {
    assert_eq!(
        occurred_at_time("9999-12-31T23:59:59Z"),
        UNIX_EPOCH.checked_add(Duration::from_secs(253_402_300_799))
    );
}
