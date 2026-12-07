//! Tests of the IAM record checks and of the mapping of IAM types to closures (D3, D4, D5).

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use event_stream_domain::{Closure, ClosureTarget, EventType, PolicyVersion, PrincipalText};
use proptest::prelude::*;
use rstest::rstest;

use super::{IamRecord, IamRejectReason, MAX_IAM_RECORD_BYTES, parse_iam_record};

const ID: &str = "8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b";
/// 2026-11-14T10:00:00Z.
const AT_SECONDS: u64 = 1_794_650_400;
const AT: &str = "2026-11-14T10:00:00Z";

fn at() -> SystemTime {
    UNIX_EPOCH
        .checked_add(Duration::from_secs(AT_SECONDS))
        .unwrap()
}

/// `seconds` of the epoch, as microseconds.
fn micros(seconds: u64) -> u64 {
    seconds.checked_mul(1_000_000).unwrap()
}

fn after(time: SystemTime, delta: Duration) -> SystemTime {
    time.checked_add(delta).unwrap()
}

fn envelope(event_type: &str, occurred_at: &str, data: &str) -> String {
    format!(r#"{{"id":"{ID}","type":"{event_type}","occurredAt":"{occurred_at}","data":{data}}}"#)
}

fn parse(value: &str) -> Result<IamRecord, IamRejectReason> {
    parse_iam_record(Some(value.as_bytes()))
}

fn text(value: &str) -> PrincipalText {
    PrincipalText::new(value.to_owned()).unwrap()
}

fn version(value: i64) -> PolicyVersion {
    PolicyVersion::from_i64(value).unwrap()
}

/// A closing record of the type that maps to `target`: a session revocation, a user cutoff or a
/// global cutoff.
fn closing(target: ClosureTarget, effective: SystemTime, policy_version: i64) -> IamRecord {
    let event_type = match target {
        ClosureTarget::Session(_) => "iam.session.revoked",
        ClosureTarget::User(_) => "iam.user_tokens.cut_off",
        ClosureTarget::All => "iam.global_tokens.cut_off",
    };
    closing_as(event_type, target, effective, policy_version)
}

fn closing_as(
    event_type: &str,
    target: ClosureTarget,
    effective: SystemTime,
    policy_version: i64,
) -> IamRecord {
    IamRecord::Close {
        closure: Closure::new(target, effective, Some(version(policy_version))),
        event_type: EventType::new(event_type.to_owned()).unwrap(),
    }
}

#[test]
fn the_reject_reasons_have_the_fixed_texts_of_d3() {
    let texts = IamRejectReason::ALL.map(|reason| reason.to_string());

    assert_eq!(
        texts,
        [
            "missing value",
            "value too large",
            "not a JSON object with the envelope members",
            "invalid id",
            "invalid type",
            "not an IAM type",
            "invalid data",
        ]
    );
}

#[test]
fn a_record_without_a_value_is_missing() {
    assert_eq!(parse_iam_record(None), Err(IamRejectReason::Missing));
}

#[test]
fn the_size_bound_is_65_536_bytes_and_is_judged_before_the_value_is_read() {
    let prefix = r#"{"id":"x","pad":""#;
    let exact = format!(
        "{prefix}{}\"}}",
        "a".repeat(MAX_IAM_RECORD_BYTES - prefix.len() - 2)
    );
    let over = format!("{exact} ");

    assert_eq!(exact.len(), MAX_IAM_RECORD_BYTES);
    assert_eq!(parse(&exact), Err(IamRejectReason::Shape));
    assert_eq!(parse(&over), Err(IamRejectReason::TooLarge));
    assert_eq!(MAX_IAM_RECORD_BYTES, 65_536);
}

#[rstest]
#[case::not_json("not json")]
#[case::array("[1]")]
#[case::empty_object("{}")]
#[case::id_not_a_string(r#"{"id":1,"type":"iam.x","occurredAt":"2026-11-14T10:00:00Z","data":{}}"#)]
#[case::missing_id(r#"{"type":"iam.x","occurredAt":"2026-11-14T10:00:00Z","data":{}}"#)]
#[case::missing_type(
    r#"{"id":"8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b","occurredAt":"2026-11-14T10:00:00Z","data":{}}"#
)]
#[case::missing_occurred_at(
    r#"{"id":"8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b","type":"iam.x","data":{}}"#
)]
#[case::missing_data(
    r#"{"id":"8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b","type":"iam.x","occurredAt":"2026-11-14T10:00:00Z"}"#
)]
#[case::duplicate_member(
    r#"{"id":"8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b","id":"8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b","type":"iam.x","occurredAt":"2026-11-14T10:00:00Z","data":{}}"#
)]
#[case::invalid_occurred_at(
    r#"{"id":"8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b","type":"iam.x","occurredAt":"yesterday","data":{}}"#
)]
fn a_value_that_is_not_the_envelope_is_a_shape_reject(#[case] value: &str) {
    assert_eq!(parse(value), Err(IamRejectReason::Shape));
}

#[test]
fn a_value_that_is_not_utf_8_is_a_shape_reject() {
    assert_eq!(
        parse_iam_record(Some(&[0x7b, 0xff, 0x7d])),
        Err(IamRejectReason::Shape)
    );
}

#[rstest]
#[case::short("8f14e45f")]
#[case::simple_form("8f14e45fceea467fa8f43d1b5c4e1a2b")]
#[case::not_hex("zzzzzzzz-ceea-467f-a8f4-3d1b5c4e1a2b")]
fn a_bad_id_is_an_id_reject(#[case] id: &str) {
    let value =
        format!(r#"{{"id":"{id}","type":"iam.session.revoked","occurredAt":"{AT}","data":{{}}}}"#);

    assert_eq!(parse(&value), Err(IamRejectReason::Id));
}

#[rstest]
#[case::empty("")]
#[case::upper_case("IAM.session.revoked")]
#[case::trailing_dot("iam.session.")]
fn a_bad_type_is_a_type_reject(#[case] event_type: &str) {
    assert_eq!(
        parse(&envelope(event_type, AT, "{}")),
        Err(IamRejectReason::Type)
    );
}

#[rstest]
#[case::user_event("user.created")]
#[case::other_prefix("iamx.session.revoked")]
#[case::no_dot("iam")]
fn a_type_without_the_iam_prefix_is_not_an_iam_type(#[case] event_type: &str) {
    assert_eq!(
        parse(&envelope(event_type, AT, "{}")),
        Err(IamRejectReason::NotIam)
    );
}

#[rstest]
#[case::null("null")]
#[case::number("1")]
#[case::text(r#""x""#)]
#[case::array("[]")]
fn data_that_is_not_an_object_is_an_invalid_data_reject_even_for_an_ignored_type(
    #[case] data: &str,
) {
    assert_eq!(
        parse(&envelope("iam.policy.resynced", AT, data)),
        Err(IamRejectReason::Data)
    );
    assert_eq!(
        parse(&envelope("iam.session.revoked", AT, data)),
        Err(IamRejectReason::Data)
    );
}

#[test]
fn the_order_of_the_checks_is_id_type_prefix_then_data() {
    let value = r#"{"id":"bad","type":"Bad","occurredAt":"bad","data":1}"#;
    assert_eq!(parse(value), Err(IamRejectReason::Id));
    let value = format!(r#"{{"id":"{ID}","type":"Bad","occurredAt":"bad","data":1}}"#);
    assert_eq!(parse(&value), Err(IamRejectReason::Type));
    let value = format!(r#"{{"id":"{ID}","type":"user.x","occurredAt":"{AT}","data":1}}"#);
    assert_eq!(parse(&value), Err(IamRejectReason::NotIam));
}

#[test]
fn a_session_revocation_closes_the_streams_of_its_session_at_occurred_at() {
    let data = r#"{"sessionId":"sid-1","userId":"u-1","policyVersion":42}"#;

    assert_eq!(
        parse(&envelope("iam.session.revoked", AT, data)),
        Ok(closing(ClosureTarget::Session(text("sid-1")), at(), 42))
    );
}

#[test]
fn a_session_revocation_does_not_need_a_user_id_and_ignores_it() {
    let data = r#"{"sessionId":"sid-1","policyVersion":0}"#;

    assert_eq!(
        parse(&envelope("iam.session.revoked", AT, data)),
        Ok(closing(ClosureTarget::Session(text("sid-1")), at(), 0))
    );
}

#[test]
fn a_user_cutoff_after_occurred_at_takes_tokens_valid_after() {
    let valid_after = AT_SECONDS.checked_add(2).unwrap();
    let data = format!(
        r#"{{"userId":"u-1","tokensValidAfter":{},"policyVersion":7}}"#,
        micros(valid_after)
    );

    assert_eq!(
        parse(&envelope("iam.user_tokens.cut_off", AT, &data)),
        Ok(closing(
            ClosureTarget::User(text("u-1")),
            after(UNIX_EPOCH, Duration::from_secs(valid_after)),
            7
        ))
    );
}

#[test]
fn a_user_cutoff_before_occurred_at_takes_occurred_at() {
    let data = format!(
        r#"{{"userId":"u-1","tokensValidAfter":{},"policyVersion":7}}"#,
        micros(AT_SECONDS.checked_sub(90).unwrap())
    );

    assert_eq!(
        parse(&envelope("iam.user_tokens.cut_off", AT, &data)),
        Ok(closing(ClosureTarget::User(text("u-1")), at(), 7))
    );
}

#[test]
fn a_cutoff_at_exactly_occurred_at_takes_that_instant_and_reads_microseconds() {
    let data = format!(
        r#"{{"userId":"u-1","tokensValidAfter":{},"policyVersion":7}}"#,
        micros(AT_SECONDS)
    );

    assert_eq!(
        parse(&envelope("iam.user_tokens.cut_off", AT, &data)),
        Ok(closing(ClosureTarget::User(text("u-1")), at(), 7))
    );
    let later = format!(
        r#"{{"userId":"u-1","tokensValidAfter":{},"policyVersion":7}}"#,
        micros(AT_SECONDS).checked_add(1).unwrap()
    );
    assert_eq!(
        parse(&envelope("iam.user_tokens.cut_off", AT, &later)),
        Ok(closing(
            ClosureTarget::User(text("u-1")),
            after(at(), Duration::from_micros(1)),
            7
        ))
    );
}

#[test]
fn a_global_cutoff_closes_every_stream_with_the_later_of_the_two_times() {
    let later = format!(
        r#"{{"tokensValidAfter":{},"policyVersion":9}}"#,
        micros(AT_SECONDS.checked_add(2).unwrap())
    );
    let before = format!(
        r#"{{"tokensValidAfter":{},"policyVersion":9}}"#,
        micros(AT_SECONDS.checked_sub(2).unwrap())
    );

    assert_eq!(
        parse(&envelope("iam.global_tokens.cut_off", AT, &later)),
        Ok(closing(
            ClosureTarget::All,
            after(at(), Duration::from_secs(2)),
            9
        ))
    );
    assert_eq!(
        parse(&envelope("iam.global_tokens.cut_off", AT, &before)),
        Ok(closing(ClosureTarget::All, at(), 9))
    );
}

#[rstest]
#[case::revoked("iam.user_role.revoked")]
#[case::updated("iam.user_role.updated")]
fn a_role_change_of_a_user_closes_the_streams_of_that_user_at_occurred_at(
    #[case] event_type: &str,
) {
    let data = r#"{"subject":{"kind":"user","id":"u-1"},"roleId":"r","policyVersion":5}"#;

    assert_eq!(
        parse(&envelope(event_type, AT, data)),
        Ok(closing_as(
            event_type,
            ClosureTarget::User(text("u-1")),
            at(),
            5
        ))
    );
}

#[rstest]
#[case::revoked("iam.user_role.revoked")]
#[case::updated("iam.user_role.updated")]
fn a_role_change_of_a_service_closes_nothing(#[case] event_type: &str) {
    let data = r#"{"subject":{"kind":"service","id":"svc"},"policyVersion":5}"#;

    assert_eq!(
        parse(&envelope(event_type, AT, data)),
        Ok(IamRecord::Ignored)
    );
}

#[rstest]
#[case::grant("iam.user_role.assigned")]
#[case::privileged("iam.privileged_role.assigned")]
#[case::role_permissions("iam.role_permissions.changed")]
#[case::role_updated("iam.role.updated")]
#[case::role_deleted("iam.role.deleted")]
#[case::orphaned("iam.permissions.orphaned")]
#[case::resynced("iam.policy.resynced")]
#[case::bulk("iam.bulk_operation.completed")]
#[case::route("iam.route.created")]
#[case::unknown("iam.something.new")]
fn an_ignored_or_unknown_iam_type_closes_nothing_whatever_its_data(#[case] event_type: &str) {
    assert_eq!(
        parse(&envelope(event_type, AT, "{}")),
        Ok(IamRecord::Ignored)
    );
    assert_eq!(
        parse(&envelope(
            event_type,
            AT,
            r#"{"sessionId":"s","userId":"u","policyVersion":1}"#
        )),
        Ok(IamRecord::Ignored)
    );
}

#[rstest]
#[case::missing("{}")]
#[case::not_a_string(r#"{"sessionId":1,"policyVersion":1}"#)]
#[case::empty(r#"{"sessionId":"","policyVersion":1}"#)]
#[case::space(r#"{"sessionId":"a b","policyVersion":1}"#)]
#[case::non_ascii(r#"{"sessionId":"é","policyVersion":1}"#)]
#[case::too_long(
    r#"{"sessionId":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","policyVersion":1}"#
)]
fn a_missing_or_malformed_session_id_is_invalid_data(#[case] data: &str) {
    assert_eq!(
        parse(&envelope("iam.session.revoked", AT, data)),
        Err(IamRejectReason::Data)
    );
}

#[test]
fn a_session_id_of_255_characters_is_accepted() {
    let id = "a".repeat(255);
    let data = format!(r#"{{"sessionId":"{id}","policyVersion":1}}"#);

    assert_eq!(
        parse(&envelope("iam.session.revoked", AT, &data)),
        Ok(closing(ClosureTarget::Session(text(&id)), at(), 1))
    );
}

#[rstest]
#[case::missing(r#"{"tokensValidAfter":1,"policyVersion":1}"#)]
#[case::not_a_string(r#"{"userId":5,"tokensValidAfter":1,"policyVersion":1}"#)]
#[case::empty(r#"{"userId":"","tokensValidAfter":1,"policyVersion":1}"#)]
#[case::no_cutoff(r#"{"userId":"u","policyVersion":1}"#)]
#[case::negative_cutoff(r#"{"userId":"u","tokensValidAfter":-1,"policyVersion":1}"#)]
#[case::fractional_cutoff(r#"{"userId":"u","tokensValidAfter":1.5,"policyVersion":1}"#)]
#[case::text_cutoff(r#"{"userId":"u","tokensValidAfter":"1","policyVersion":1}"#)]
#[case::no_version(r#"{"userId":"u","tokensValidAfter":1}"#)]
fn a_user_cutoff_with_a_missing_or_malformed_field_is_invalid_data(#[case] data: &str) {
    assert_eq!(
        parse(&envelope("iam.user_tokens.cut_off", AT, data)),
        Err(IamRejectReason::Data)
    );
}

#[rstest]
#[case::no_cutoff(r#"{"policyVersion":1}"#)]
#[case::negative_cutoff(r#"{"tokensValidAfter":-5,"policyVersion":1}"#)]
#[case::no_version(r#"{"tokensValidAfter":1}"#)]
fn a_global_cutoff_with_a_missing_or_malformed_field_is_invalid_data(#[case] data: &str) {
    assert_eq!(
        parse(&envelope("iam.global_tokens.cut_off", AT, data)),
        Err(IamRejectReason::Data)
    );
}

#[rstest]
#[case::missing("{}")]
#[case::subject_not_an_object(r#"{"subject":"u","policyVersion":1}"#)]
#[case::kind_missing(r#"{"subject":{"id":"u"},"policyVersion":1}"#)]
#[case::kind_unknown(r#"{"subject":{"kind":"robot","id":"u"},"policyVersion":1}"#)]
#[case::kind_not_a_string(r#"{"subject":{"kind":1,"id":"u"},"policyVersion":1}"#)]
#[case::id_missing(r#"{"subject":{"kind":"user"},"policyVersion":1}"#)]
#[case::id_empty(r#"{"subject":{"kind":"user","id":""},"policyVersion":1}"#)]
#[case::no_version(r#"{"subject":{"kind":"user","id":"u"}}"#)]
fn a_role_change_with_a_missing_or_malformed_field_is_invalid_data(#[case] data: &str) {
    assert_eq!(
        parse(&envelope("iam.user_role.revoked", AT, data)),
        Err(IamRejectReason::Data)
    );
}

#[rstest]
#[case::negative("-1")]
#[case::fractional("1.5")]
#[case::text(r#""1""#)]
#[case::null("null")]
#[case::above_i64("9223372036854775808")]
fn a_policy_version_that_is_not_a_non_negative_integer_is_invalid_data(#[case] number: &str) {
    let data = format!(r#"{{"sessionId":"s","policyVersion":{number}}}"#);

    assert_eq!(
        parse(&envelope("iam.session.revoked", AT, &data)),
        Err(IamRejectReason::Data)
    );
}

#[test]
fn the_largest_cutoff_microseconds_are_a_time_and_not_an_overflow() {
    let data = r#"{"userId":"u","tokensValidAfter":9223372036854775807,"policyVersion":1}"#;

    let Ok(IamRecord::Close { closure, .. }) =
        parse(&envelope("iam.user_tokens.cut_off", AT, data))
    else {
        panic!("the cutoff must close");
    };

    assert_eq!(
        closure.effective,
        after(UNIX_EPOCH, Duration::from_micros(i64::MAX.unsigned_abs()))
    );
}

#[test]
fn cutoff_microseconds_above_the_i64_range_of_the_gateway_are_invalid_data() {
    let data = r#"{"userId":"u","tokensValidAfter":9223372036854775808,"policyVersion":1}"#;

    assert_eq!(
        parse(&envelope("iam.user_tokens.cut_off", AT, data)),
        Err(IamRejectReason::Data)
    );
}

#[test]
fn the_largest_policy_version_is_accepted() {
    let data = r#"{"sessionId":"s","policyVersion":9223372036854775807}"#;

    assert_eq!(
        parse(&envelope("iam.session.revoked", AT, data)),
        Ok(closing(ClosureTarget::Session(text("s")), at(), i64::MAX))
    );
}

#[test]
fn every_closure_carries_the_policy_version_of_the_record() {
    for (event_type, data) in [
        (
            "iam.session.revoked",
            r#"{"sessionId":"s","policyVersion":11}"#,
        ),
        (
            "iam.user_tokens.cut_off",
            r#"{"userId":"u","tokensValidAfter":0,"policyVersion":11}"#,
        ),
        (
            "iam.global_tokens.cut_off",
            r#"{"tokensValidAfter":0,"policyVersion":11}"#,
        ),
        (
            "iam.user_role.updated",
            r#"{"subject":{"kind":"user","id":"u"},"policyVersion":11}"#,
        ),
    ] {
        let Ok(IamRecord::Close { closure, .. }) = parse(&envelope(event_type, AT, data)) else {
            panic!("{event_type} must close");
        };

        assert_eq!(closure.policy_version, Some(version(11)));
    }
}

proptest! {
    #[test]
    fn no_type_outside_the_table_yields_a_closure(
        suffix in "[a-z][a-z0-9]{0,6}([._][a-z0-9]{1,6}){0,3}",
    ) {
        let event_type = format!("iam.{suffix}");
        prop_assume!(![
            "iam.session.revoked",
            "iam.user_tokens.cut_off",
            "iam.global_tokens.cut_off",
            "iam.user_role.revoked",
            "iam.user_role.updated",
        ].contains(&event_type.as_str()));
        let data = r#"{"sessionId":"s","userId":"u","subject":{"kind":"user","id":"u"},"tokensValidAfter":1,"policyVersion":1}"#;

        prop_assert_eq!(parse(&envelope(&event_type, AT, data)), Ok(IamRecord::Ignored));
    }

    #[test]
    fn an_arbitrary_value_never_closes_without_a_valid_mapped_type(
        bytes in proptest::collection::vec(any::<u8>(), 0..64),
    ) {
        let closes = matches!(parse_iam_record(Some(&bytes)), Ok(IamRecord::Close { .. }));
        prop_assert!(!closes);
    }
}

mod gateway_samples {
    //! Records shaped exactly as `event_encoding.rs` of the gateway at 8342051 writes them.
    use super::*;

    const EV: &str = "0190f2a8-7b3c-7d4e-8f00-000000000001";
    const USER: &str = "0190f2a8-7b3c-7d4e-8f00-123456789abc";
    const OCC: &str = "2026-12-07T10:00:00.123456Z";
    const OCC_MICROS: u64 = 1_796_637_600_123_456;

    fn occ() -> SystemTime {
        UNIX_EPOCH
            .checked_add(Duration::from_micros(OCC_MICROS))
            .unwrap()
    }

    fn rec(t: &str, data: &str) -> String {
        format!(r#"{{"id":"{EV}","type":"{t}","occurredAt":"{OCC}","data":{data}}}"#)
    }

    #[test]
    fn session_revoked() {
        let d = format!(
            r#"{{"aggregateId":"0190f2a8-7b3c-7d4e-8f00-0000000000aa","entityVersion":null,"actor":"user:{USER}","policyVersion":42,"revocationId":"0190f2a8-7b3c-7d4e-8f00-0000000000aa","sessionId":"sid-abc.123","userId":"{USER}","source":"operator","pruneAfter":1796638500123456}}"#
        );
        assert_eq!(
            parse(&rec("iam.session.revoked", &d)),
            Ok(closing(
                ClosureTarget::Session(text("sid-abc.123")),
                occ(),
                42
            ))
        );
    }

    #[test]
    fn user_cut_off_with_margin_and_backdated() {
        let later = OCC_MICROS + 2_000_000;
        let d = format!(
            r#"{{"aggregateId":"{USER}","entityVersion":null,"actor":"system:user-service","policyVersion":43,"userId":"{USER}","tokensValidAfter":{later},"source":"user-service","pruneAfter":1796638500123456}}"#
        );
        assert_eq!(
            parse(&rec("iam.user_tokens.cut_off", &d)),
            Ok(closing(
                ClosureTarget::User(text(USER)),
                UNIX_EPOCH + Duration::from_micros(later),
                43
            ))
        );
        let earlier = OCC_MICROS - 90_000_000;
        let d = format!(
            r#"{{"aggregateId":"{USER}","entityVersion":null,"actor":"system:user-service","policyVersion":43,"userId":"{USER}","tokensValidAfter":{earlier},"source":"user-service","pruneAfter":1796638500123456}}"#
        );
        assert_eq!(
            parse(&rec("iam.user_tokens.cut_off", &d)),
            Ok(closing(ClosureTarget::User(text(USER)), occ(), 43))
        );
    }

    #[test]
    fn global_cut_off() {
        let later = OCC_MICROS + 2_000_000;
        let d = format!(
            r#"{{"aggregateId":"{EV}","entityVersion":null,"actor":"user:{USER}","policyVersion":0,"tokensValidAfter":{later}}}"#
        );
        assert_eq!(
            parse(&rec("iam.global_tokens.cut_off", &d)),
            Ok(closing(
                ClosureTarget::All,
                UNIX_EPOCH + Duration::from_micros(later),
                0
            ))
        );
    }

    #[test]
    fn user_role_revoked_and_updated() {
        let d = format!(
            r#"{{"aggregateId":"0190f2a8-7b3c-7d4e-8f00-0000000000bb","entityVersion":3,"actor":"system:user-service","policyVersion":44,"userRoleId":"0190f2a8-7b3c-7d4e-8f00-0000000000bb","subject":{{"kind":"user","id":"{USER}"}},"userId":"{USER}","roleId":"0190f2a8-7b3c-7d4e-8f00-0000000000cc","roleName":"readers","scope":"global","cause":"user_deleted"}}"#
        );
        assert_eq!(
            parse(&rec("iam.user_role.revoked", &d)),
            Ok(closing_as(
                "iam.user_role.revoked",
                ClosureTarget::User(text(USER)),
                occ(),
                44
            ))
        );
        let d = format!(
            r#"{{"aggregateId":"0190f2a8-7b3c-7d4e-8f00-0000000000bb","entityVersion":2,"actor":"user:{USER}","policyVersion":45,"userRoleId":"0190f2a8-7b3c-7d4e-8f00-0000000000bb","subject":{{"kind":"user","id":"{USER}"}},"expiresAt":1796700000000000}}"#
        );
        assert_eq!(
            parse(&rec("iam.user_role.updated", &d)),
            Ok(closing_as(
                "iam.user_role.updated",
                ClosureTarget::User(text(USER)),
                occ(),
                45
            ))
        );
        let d = r#"{"aggregateId":"0190f2a8-7b3c-7d4e-8f00-0000000000bb","entityVersion":2,"actor":"system:iam","policyVersion":45,"userRoleId":"0190f2a8-7b3c-7d4e-8f00-0000000000bb","subject":{"kind":"service","id":"billing"},"roleId":"0190f2a8-7b3c-7d4e-8f00-0000000000cc","roleName":"readers","scope":"global","cause":"role_deleted"}"#;
        assert_eq!(
            parse(&rec("iam.user_role.revoked", d)),
            Ok(IamRecord::Ignored)
        );
        let d = r#"{"aggregateId":"0190f2a8-7b3c-7d4e-8f00-0000000000bb","entityVersion":2,"actor":"system:iam","policyVersion":45,"userRoleId":"0190f2a8-7b3c-7d4e-8f00-0000000000bb","subject":{"kind":"service","id":"billing"},"expiresAt":null}"#;
        assert_eq!(
            parse(&rec("iam.user_role.updated", d)),
            Ok(IamRecord::Ignored)
        );
    }

    #[test]
    fn grants_are_ignored() {
        let d = format!(
            r#"{{"aggregateId":"0190f2a8-7b3c-7d4e-8f00-0000000000bb","entityVersion":1,"actor":"user:{USER}","policyVersion":46,"userRoleId":"0190f2a8-7b3c-7d4e-8f00-0000000000bb","subject":{{"kind":"user","id":"{USER}"}},"userId":"{USER}","roleId":"0190f2a8-7b3c-7d4e-8f00-0000000000cc","roleName":"admins","scope":"global","expiresAt":null,"privilegedKeys":["*"]}}"#
        );
        assert_eq!(
            parse(&rec("iam.privileged_role.assigned", &d)),
            Ok(IamRecord::Ignored)
        );
        assert_eq!(
            parse(&rec("iam.user_role.assigned", &d)),
            Ok(IamRecord::Ignored)
        );
    }

    #[test]
    fn epoch_occurred_at_with_six_digits() {
        let v = format!(
            r#"{{"id":"{EV}","type":"iam.session.revoked","occurredAt":"1970-01-01T00:00:00.000000Z","data":{{"policyVersion":0,"sessionId":"s"}}}}"#
        );
        assert_eq!(
            parse(&v),
            Ok(closing(ClosureTarget::Session(text("s")), UNIX_EPOCH, 0))
        );
    }
}
