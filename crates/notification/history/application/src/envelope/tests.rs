use history_domain::{OwnerId, SkipReason};
use rstest::rstest;
use serde::de::Expected;

use super::{RawVisitor, read_envelope};

const MAX_BYTES: usize = 65_536;
const ID: &str = "8F14E45F-CEEA-467F-A8F4-3D1B5C4E1A2B";
const LOWER_ID: &str = "8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b";
const TYPE: &str = "user.created";
const AT: &str = "2026-11-14T10:00:00Z";

fn envelope(id: &str, event_type: &str, occurred_at: &str, rest: &str) -> String {
    format!(
        r#"{{"id":"{id}","type":"{event_type}","occurredAt":"{occurred_at}","data":{{"k":1}}{rest}}}"#
    )
}

fn scoped(rest: &str) -> String {
    envelope(ID, TYPE, AT, &format!(r#","userId":"u-1"{rest}"#))
}

fn read(value: &str) -> Result<super::Envelope, SkipReason> {
    read_envelope(Some(value.as_bytes()), MAX_BYTES)
}

#[test]
fn a_valid_scoped_value_gives_its_members() {
    let value = scoped(r#","projectId":"p-9","extra":[1,2]"#);

    let envelope = read(&value).unwrap();

    assert_eq!(envelope.id.to_string(), LOWER_ID);
    assert_eq!(envelope.type_code.as_str(), TYPE);
    assert_eq!(envelope.occurred_at.as_str(), AT);
    assert_eq!(envelope.owner.as_str(), "u-1");
    assert_eq!(envelope.project.as_ref().map(OwnerId::as_str), Some("p-9"));
    assert_eq!(envelope.data, serde_json::json!({"k": 1}));
}

#[test]
fn an_envelope_without_a_project_has_none() {
    let envelope = read(&scoped("")).unwrap();

    assert_eq!(envelope.project, None);
}

#[test]
fn debug_output_holds_neither_the_owner_nor_the_data() {
    let output = format!("{:?}", read(&scoped("")).unwrap());

    assert!(output.contains(LOWER_ID));
    assert!(output.contains(TYPE));
    assert!(!output.contains("u-1"));
    assert!(!output.contains("p-9"));
    assert!(!output.contains("\"k\""));
}

#[test]
fn a_record_without_a_value_is_invalid() {
    assert_eq!(
        read_envelope(None, MAX_BYTES).unwrap_err(),
        SkipReason::Invalid
    );
}

#[test]
fn a_value_over_the_limit_is_too_large_and_one_at_the_limit_is_not() {
    let value = scoped("");

    assert!(read_envelope(Some(value.as_bytes()), value.len()).is_ok());
    assert_eq!(
        read_envelope(Some(value.as_bytes()), value.len() - 1).unwrap_err(),
        SkipReason::TooLarge
    );
}

#[test]
fn the_size_is_checked_before_the_content() {
    assert_eq!(
        read_envelope(Some(b"not json at all"), 3).unwrap_err(),
        SkipReason::TooLarge
    );
}

#[test]
fn a_value_without_a_user_is_for_no_owner() {
    assert_eq!(
        read(&envelope(ID, TYPE, AT, "")).unwrap_err(),
        SkipReason::NotScoped
    );
    assert_eq!(
        read(&envelope(ID, TYPE, AT, r#","projectId":"p-9""#)).unwrap_err(),
        SkipReason::NotScoped
    );
}

#[test]
fn a_fault_is_reported_before_the_missing_user() {
    assert_eq!(
        read(&envelope("nope", TYPE, AT, "")).unwrap_err(),
        SkipReason::Invalid
    );
}

#[rstest]
#[case::not_utf8(b"\xff\xfe".to_vec())]
#[case::not_json(b"{".to_vec())]
#[case::array(b"[]".to_vec())]
#[case::number(b"1".to_vec())]
#[case::null(b"null".to_vec())]
#[case::empty(Vec::new())]
#[case::missing_id(br#"{"type":"a.b","occurredAt":"2026-11-14T10:00:00Z","data":1,"userId":"u"}"#.to_vec())]
#[case::missing_type(br#"{"id":"8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b","occurredAt":"2026-11-14T10:00:00Z","data":1,"userId":"u"}"#.to_vec())]
#[case::missing_occurred_at(br#"{"id":"8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b","type":"a.b","data":1,"userId":"u"}"#.to_vec())]
#[case::missing_data(br#"{"id":"8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b","type":"a.b","occurredAt":"2026-11-14T10:00:00Z","userId":"u"}"#.to_vec())]
#[case::number_id(br#"{"id":1,"type":"a.b","occurredAt":"2026-11-14T10:00:00Z","data":1,"userId":"u"}"#.to_vec())]
#[case::duplicate_id(br#"{"id":"8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b","id":"8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b","type":"a.b","occurredAt":"2026-11-14T10:00:00Z","data":1,"userId":"u"}"#.to_vec())]
#[case::duplicate_other_member(br#"{"x":1,"x":2,"id":"8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b","type":"a.b","occurredAt":"2026-11-14T10:00:00Z","data":1,"userId":"u"}"#.to_vec())]
fn a_value_that_is_not_an_envelope_is_invalid(#[case] value: Vec<u8>) {
    assert_eq!(
        read_envelope(Some(&value), MAX_BYTES).unwrap_err(),
        SkipReason::Invalid
    );
}

#[rstest]
#[case::no_hyphens("8f14e45fceea467fa8f43d1b5c4e1a2b")]
#[case::prefix("urn:uuid:8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b")]
#[case::short("8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2")]
#[case::empty("")]
fn an_id_that_is_not_a_hyphenated_uuid_is_invalid(#[case] id: &str) {
    assert_eq!(
        read(&envelope(id, TYPE, AT, r#","userId":"u""#)).unwrap_err(),
        SkipReason::Invalid
    );
}

#[rstest]
#[case::empty("")]
#[case::upper_case("User.Created")]
#[case::separator_at_the_end("user.")]
#[case::too_long(&"a".repeat(129))]
fn a_type_that_breaks_the_rules_is_invalid(#[case] event_type: &str) {
    assert_eq!(
        read(&envelope(ID, event_type, AT, r#","userId":"u""#)).unwrap_err(),
        SkipReason::Invalid
    );
}

#[rstest]
#[case::other_offset("2026-11-14T10:00:00+01:00")]
#[case::no_suffix("2026-11-14T10:00:00")]
#[case::year_1969("1969-12-31T23:59:59Z")]
#[case::dot_without_digits("2026-11-14T10:00:00.Z")]
#[case::empty("")]
fn an_occurred_at_that_is_not_a_utc_time_is_invalid(#[case] occurred_at: &str) {
    assert_eq!(
        read(&envelope(ID, TYPE, occurred_at, r#","userId":"u""#)).unwrap_err(),
        SkipReason::Invalid
    );
}

#[rstest]
#[case::empty_user(r#","userId":"""#)]
#[case::user_with_a_blank(r#","userId":"a b""#)]
#[case::user_of_129(&format!(r#","userId":"{}""#, "a".repeat(129)))]
#[case::number_user(r#","userId":1"#)]
#[case::null_user(r#","userId":null"#)]
#[case::empty_project(r#","userId":"u","projectId":"""#)]
#[case::number_project(r#","userId":"u","projectId":7"#)]
#[case::null_project(r#","userId":"u","projectId":null"#)]
#[case::bad_project_without_user(r#","projectId":"a b""#)]
fn a_scope_member_that_breaks_the_rules_is_invalid(#[case] rest: &str) {
    assert_eq!(
        read(&envelope(ID, TYPE, AT, rest)).unwrap_err(),
        SkipReason::Invalid
    );
}

#[test]
fn a_user_of_128_characters_is_accepted() {
    let value = envelope(ID, TYPE, AT, &format!(r#","userId":"{}""#, "a".repeat(128)));

    assert_eq!(read(&value).unwrap().owner.as_str().len(), 128);
}

#[test]
fn the_visitor_describes_what_it_expects() {
    struct Describe;
    impl std::fmt::Display for Describe {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            Expected::fmt(&RawVisitor, formatter)
        }
    }

    assert_eq!(Describe.to_string(), "an envelope object");
}
