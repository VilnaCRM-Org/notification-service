//! Tests of the identity read from the principal headers (D8).

use axum::http::{HeaderMap, HeaderName, HeaderValue};
use event_stream_domain::{IamHeader, PolicyVersion, PrincipalText, StreamIdentity};
use rstest::rstest;
use test_support::metrics::{IamCall, RecordingIamMetrics};

use super::{
    IamHeaders, POLICY_VERSION, SESSION, SUBJECT, SUBJECT_KIND, read_identity, stream_identity,
};

fn headers(pairs: &[(&HeaderName, &str)]) -> HeaderMap {
    let mut map = HeaderMap::new();
    for (name, value) in pairs {
        map.append((*name).clone(), HeaderValue::from_str(value).unwrap());
    }
    map
}

fn text(value: &str) -> PrincipalText {
    PrincipalText::new(value.to_owned()).unwrap()
}

fn version(value: &str) -> PolicyVersion {
    PolicyVersion::new(value).unwrap()
}

#[test]
fn the_four_header_names_are_the_gateways() {
    assert_eq!(SUBJECT.as_str(), "x-iam-subject");
    assert_eq!(SUBJECT_KIND.as_str(), "x-iam-subject-kind");
    assert_eq!(SESSION.as_str(), "x-iam-session");
    assert_eq!(POLICY_VERSION.as_str(), "x-iam-policy-version");
}

#[test]
fn a_user_with_every_header_is_the_identity_and_nothing_is_counted() {
    let metrics = RecordingIamMetrics::new();
    let request = headers(&[
        (&SUBJECT, "user-1"),
        (&SUBJECT_KIND, "user"),
        (&SESSION, "sid-9"),
        (&POLICY_VERSION, "42"),
    ]);

    let identity = stream_identity(&request, &metrics);

    assert_eq!(
        identity,
        StreamIdentity::new(
            Some(text("user-1")),
            Some(text("sid-9")),
            Some(version("42"))
        )
    );
    assert_eq!(metrics.calls(), vec![]);
}

#[test]
fn a_service_subject_is_not_kept_but_its_session_and_version_are() {
    let metrics = RecordingIamMetrics::new();
    let request = headers(&[
        (&SUBJECT, "svc"),
        (&SUBJECT_KIND, "service"),
        (&SESSION, "sid"),
        (&POLICY_VERSION, "0"),
    ]);

    let identity = stream_identity(&request, &metrics);

    assert_eq!(
        identity,
        StreamIdentity::new(None, Some(text("sid")), Some(version("0")))
    );
    assert_eq!(metrics.calls(), vec![]);
}

#[test]
fn a_service_subject_is_neither_checked_nor_counted() {
    let metrics = RecordingIamMetrics::new();
    let request = headers(&[(&SUBJECT, "a b"), (&SUBJECT_KIND, "service")]);

    let identity = stream_identity(&request, &metrics);

    assert_eq!(identity, StreamIdentity::unknown());
    assert_eq!(metrics.calls(), vec![]);
}

#[test]
fn reading_the_identity_counts_nothing_until_it_is_reported() {
    let metrics = RecordingIamMetrics::new();
    let request = headers(&[(&SUBJECT_KIND, "robot"), (&SESSION, "a b")]);

    let (identity, invalid) = read_identity(&request);

    assert_eq!(identity, StreamIdentity::unknown());
    assert_eq!(metrics.calls(), vec![]);
    invalid.report(&metrics);
    assert_eq!(
        metrics.calls(),
        vec![
            IamCall::HeaderInvalid(IamHeader::SubjectKind),
            IamCall::HeaderInvalid(IamHeader::Session),
        ]
    );
}

#[test]
fn a_subject_without_a_kind_is_not_kept_and_a_missing_header_is_not_counted() {
    let metrics = RecordingIamMetrics::new();

    let identity = stream_identity(&headers(&[(&SUBJECT, "user-1")]), &metrics);

    assert_eq!(identity, StreamIdentity::unknown());
    assert_eq!(metrics.calls(), vec![]);
}

#[test]
fn a_request_without_headers_is_the_unknown_identity() {
    let metrics = RecordingIamMetrics::new();

    assert_eq!(
        stream_identity(&HeaderMap::new(), &metrics),
        StreamIdentity::unknown()
    );
    assert_eq!(metrics.calls(), vec![]);
}

#[rstest]
#[case::subject(&SUBJECT, "a b", IamHeader::Subject)]
#[case::empty_subject(&SUBJECT, "", IamHeader::Subject)]
#[case::kind(&SUBJECT_KIND, "robot", IamHeader::SubjectKind)]
#[case::kind_case(&SUBJECT_KIND, "User", IamHeader::SubjectKind)]
#[case::session(&SESSION, "a b", IamHeader::Session)]
#[case::empty_session(&SESSION, "", IamHeader::Session)]
#[case::version_text(&POLICY_VERSION, "abc", IamHeader::PolicyVersion)]
#[case::version_negative(&POLICY_VERSION, "-1", IamHeader::PolicyVersion)]
#[case::version_overflow(&POLICY_VERSION, "9223372036854775808", IamHeader::PolicyVersion)]
#[case::version_empty(&POLICY_VERSION, "", IamHeader::PolicyVersion)]
fn an_invalid_value_is_absent_and_counted_once_for_its_header(
    #[case] name: &HeaderName,
    #[case] value: &str,
    #[case] header: IamHeader,
) {
    let metrics = RecordingIamMetrics::new();

    let identity = stream_identity(&headers(&[(name, value)]), &metrics);

    assert_eq!(identity, StreamIdentity::unknown());
    assert_eq!(metrics.calls(), vec![IamCall::HeaderInvalid(header)]);
}

#[test]
fn a_value_over_255_characters_is_invalid_and_255_is_valid() {
    let metrics = RecordingIamMetrics::new();
    let longest = "a".repeat(255);
    let too_long = "a".repeat(256);

    let valid = stream_identity(&headers(&[(&SESSION, &longest)]), &metrics);
    let invalid = stream_identity(&headers(&[(&SESSION, &too_long)]), &metrics);

    assert_eq!(valid, StreamIdentity::new(None, Some(text(&longest)), None));
    assert_eq!(invalid, StreamIdentity::unknown());
    assert_eq!(
        metrics.calls(),
        vec![IamCall::HeaderInvalid(IamHeader::Session)]
    );
}

#[test]
fn the_largest_policy_version_is_valid() {
    let metrics = RecordingIamMetrics::new();

    let identity = stream_identity(
        &headers(&[(&POLICY_VERSION, "9223372036854775807")]),
        &metrics,
    );

    assert_eq!(
        identity,
        StreamIdentity::new(None, None, Some(version("9223372036854775807")))
    );
    assert_eq!(metrics.calls(), vec![]);
}

#[test]
fn a_value_that_is_not_visible_ascii_is_invalid() {
    let metrics = RecordingIamMetrics::new();
    let mut request = HeaderMap::new();
    request.insert(SESSION, HeaderValue::from_bytes(&[0xe9]).unwrap());

    let identity = stream_identity(&request, &metrics);

    assert_eq!(identity, StreamIdentity::unknown());
    assert_eq!(
        metrics.calls(),
        vec![IamCall::HeaderInvalid(IamHeader::Session)]
    );
}

#[test]
fn a_header_sent_twice_is_invalid_even_when_both_values_are_valid() {
    let metrics = RecordingIamMetrics::new();
    let request = headers(&[(&SESSION, "one"), (&SESSION, "two")]);

    let identity = stream_identity(&request, &metrics);

    assert_eq!(identity, StreamIdentity::unknown());
    assert_eq!(
        metrics.calls(),
        vec![IamCall::HeaderInvalid(IamHeader::Session)]
    );
}

#[test]
fn every_invalid_header_is_counted_once_in_the_order_of_the_document() {
    let metrics = RecordingIamMetrics::new();
    let request = headers(&[
        (&POLICY_VERSION, "x"),
        (&SESSION, " "),
        (&SUBJECT_KIND, "x"),
        (&SUBJECT, " "),
    ]);

    let identity = stream_identity(&request, &metrics);

    assert_eq!(identity, StreamIdentity::unknown());
    assert_eq!(
        metrics.calls(),
        vec![
            IamCall::HeaderInvalid(IamHeader::Subject),
            IamCall::HeaderInvalid(IamHeader::SubjectKind),
            IamCall::HeaderInvalid(IamHeader::Session),
            IamCall::HeaderInvalid(IamHeader::PolicyVersion),
        ]
    );
}

#[test]
fn the_carried_headers_keep_only_the_four_and_read_like_the_request() {
    let metrics = RecordingIamMetrics::new();
    let other = HeaderName::from_static("x-other");
    let request = headers(&[
        (&SUBJECT, "user-1"),
        (&SUBJECT_KIND, "user"),
        (&SESSION, "sid-9"),
        (&SESSION, "sid-10"),
        (&POLICY_VERSION, "42"),
        (&other, "kept out"),
    ]);

    let carried = IamHeaders::of(&request);

    assert_eq!(carried.0.len(), 5);
    assert!(!carried.0.contains_key(&other));
    let (identity, invalid) = carried.read();
    invalid.report(&metrics);
    assert_eq!(
        identity,
        StreamIdentity::new(Some(text("user-1")), None, Some(version("42")))
    );
    assert_eq!(
        metrics.calls(),
        vec![IamCall::HeaderInvalid(IamHeader::Session)]
    );
}

#[test]
fn headers_that_carry_nothing_are_the_unknown_identity() {
    let metrics = RecordingIamMetrics::new();

    let (identity, invalid) = IamHeaders::default().read();
    invalid.report(&metrics);
    assert_eq!(identity, StreamIdentity::unknown());
    assert_eq!(metrics.calls(), vec![]);
}

mod gateway_headers {
    use axum::http::{HeaderMap, HeaderValue};
    use event_stream_domain::{NoIamMetrics, PolicyVersion, PrincipalText, StreamIdentity};

    use super::super::stream_identity;

    #[test]
    fn as_the_gateway_sets_them() {
        let mut h = HeaderMap::new();
        h.insert(
            "x-iam-subject",
            HeaderValue::from_static("0190f2a8-7b3c-7d4e-8f00-123456789abc"),
        );
        h.insert("x-iam-subject-kind", HeaderValue::from_static("user"));
        h.insert("x-iam-session", HeaderValue::from_static("sid-abc.123"));
        h.insert("x-iam-policy-version", HeaderValue::from(42_i64));
        let id = stream_identity(&h, &NoIamMetrics);
        assert_eq!(
            id,
            StreamIdentity::new(
                Some(
                    PrincipalText::new("0190f2a8-7b3c-7d4e-8f00-123456789abc".to_owned()).unwrap()
                ),
                Some(PrincipalText::new("sid-abc.123".to_owned()).unwrap()),
                Some(PolicyVersion::from_i64(42).unwrap()),
            )
        );
        h.insert("x-iam-subject", HeaderValue::from_static("billing"));
        h.insert("x-iam-subject-kind", HeaderValue::from_static("service"));
        h.remove("x-iam-session");
        h.insert("x-iam-policy-version", HeaderValue::from(i64::MAX));
        let id = stream_identity(&h, &NoIamMetrics);
        assert_eq!(
            id,
            StreamIdentity::new(None, None, Some(PolicyVersion::from_i64(i64::MAX).unwrap()))
        );
    }
}
